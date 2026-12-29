use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use tokio::net::TcpListener;

use aankh_core::hub_state::DecisionResolution;
use aankh_core::hub_state::HubState;
use aankh_core::hub_state::RoleMappingEntry;
use aankh_core::hub_state::db_path;
use aankh_core::identity::NodeKey;
use aankh_core::roster::RosterStore;
use aankh_core::run::DecisionKind;
use aankh_core::run::DecisionState;
use aankh_core::run::ExchangeAuthor;
use aankh_core::run::Resolution;
use aankh_core::run::RunState;
use aankh_core::run::StepOrigin;
use aankh_core::run::StepRecord;
use aankh_core::run::StepState;
use aankh_core::telemetry::RAW_RETENTION_MS;
use aankh_core::telemetry::ROLLUP_RETENTION_MS;
use aankh_core::wire::admin;
use aankh_core::wire::hub;
use aankh_core::wire::tls;
use aankh_protocol::telemetry::OsSnapshot;
use aankh_protocol::telemetry::SamplePayload;

use aankh_protocol::Admit;
use aankh_protocol::Message;
use aankh_protocol::Revoke;
use aankh_protocol::Role;
use aankh_protocol::RosterEntry;

const TEST_TIMEOUT: Duration = Duration::from_secs(20);
const BASE_MS: u64 = 1_700_000_000_000;

fn scratch_dir(name: &str) -> Result<PathBuf> {
    let dir = std::env::temp_dir().join(format!("aankh-hub-state-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
    Ok(dir)
}

fn free_port() -> Result<u16> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").context("bind probe port")?;
    let port = listener.local_addr().context("probe address")?.port();
    drop(listener);
    Ok(port)
}

fn entry(key: &NodeKey, name: &str) -> RosterEntry {
    RosterEntry {
        node_id: key.node_id(),
        public_key: key.public_hex(),
        name: Some(name.to_owned()),
        tags: vec!["test".to_owned()],
        role: Role::Node,
    }
}

async fn wait_until(mut probe: impl FnMut() -> bool, timeout: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if probe() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    probe()
}

fn open_roster(root: &std::path::Path) -> Result<Arc<RosterStore>> {
    let path = aankh_core::roster::db_path(root);
    let store = RosterStore::open(&path).with_context(|| format!("open roster db {}", path.display()))?;
    Ok(Arc::new(store))
}

fn open_hub_state(root: &std::path::Path) -> Result<Arc<HubState>> {
    let path = db_path(root);
    let state = HubState::open(&path).with_context(|| format!("open hub state db {}", path.display()))?;
    Ok(Arc::new(state))
}

fn sample_payload(ts_ms: u64, cpu_pct: f64) -> SamplePayload {
    SamplePayload {
        taken_at_ms: ts_ms,
        os: OsSnapshot {
            taken_at_ms: ts_ms,
            cpu_pct: Some(cpu_pct),
            mem_total_bytes: None,
            mem_used_bytes: None,
            swap_total_bytes: None,
            swap_used_bytes: None,
            memory_pressure: None,
            gpus: vec![],
        },
        engines: vec![],
    }
}

async fn start_hub(roster: Arc<RosterStore>, hub_key: &NodeKey, hub_state: Arc<HubState>) -> Result<String> {
    let port = free_port()?;
    let listener = TcpListener::bind(("127.0.0.1", port)).await.context("bind hub listener")?;
    let identity = hub::HubIdentity {
        node_id: hub_key.node_id(),
        epoch: hub::INITIAL_EPOCH,
        key: hub_key.clone(),
        storage_address: None,
    };
    let (dispatch_tx, dispatch_rx) = tokio::sync::mpsc::channel(128);
    let (event_tx, event_rx) = tokio::sync::mpsc::channel(128);
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let _event_rx = event_rx;
        let _dispatch_tx = dispatch_tx;
        let _shutdown_tx = shutdown_tx;
        let _ = hub::serve_with_listener(listener, roster, identity, hub_state, dispatch_rx, event_tx, shutdown_rx).await;
    });
    Ok(tls::format_address(&format!("127.0.0.1:{port}"), &hub_key.public_hex()))
}

#[tokio::test]
async fn registry_reflects_admissions_and_revocations() -> Result<()> {
    let root = scratch_dir("registry")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let operator = RosterEntry {
        role: Role::Operator,
        ..entry(&hub_key, "hub-rig")
    };
    roster.admit(&operator).context("self-admit hub")?;
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, Arc::clone(&hub_state)).await?;

    let newcomer = NodeKey::generate();
    let newcomer_id = newcomer.node_id();
    let admit = Message::Admit(Admit {
        public_key: newcomer.public_hex(),
        name: Some("rig-2".to_owned()),
        tags: vec!["gpu".to_owned()],
        role: Role::Node,
    });
    let outcome = admin::run_admin(&hub_address, &hub_key, admit, &newcomer_id, TEST_TIMEOUT)
        .await
        .context("run admit")?;
    ensure!(matches!(outcome, admin::AdminOutcome::Confirmed(_)), "admission not confirmed: {outcome:?}");
    let admitted = wait_until(
        || {
            hub_state
                .registry_entries()
                .is_ok_and(|entries| entries.iter().any(|candidate| candidate.node_id == newcomer_id))
        },
        TEST_TIMEOUT,
    )
    .await;
    ensure!(admitted, "registry never reflected the admission");
    let entries = hub_state.registry_entries()?;
    let found = entries
        .iter()
        .find(|candidate| candidate.node_id == newcomer_id)
        .context("registry entry vanished")?;
    ensure!(found.public_key == newcomer.public_hex(), "registry key mismatch: {found:?}");
    ensure!(found.name.as_deref() == Some("rig-2"), "registry name mismatch: {found:?}");
    ensure!(found.tags == vec!["gpu".to_owned()], "registry tags mismatch: {found:?}");

    let revoke = Message::Revoke(Revoke { node_id: newcomer_id.clone() });
    let outcome = admin::run_admin(&hub_address, &hub_key, revoke, &newcomer_id, TEST_TIMEOUT)
        .await
        .context("run revoke")?;
    ensure!(matches!(outcome, admin::AdminOutcome::Confirmed(_)), "revocation not confirmed: {outcome:?}");
    let revoked = wait_until(
        || {
            hub_state
                .registry_entries()
                .is_ok_and(|entries| !entries.iter().any(|candidate| candidate.node_id == newcomer_id))
        },
        TEST_TIMEOUT,
    )
    .await;
    ensure!(revoked, "registry never reflected the revocation");
    Ok(())
}

#[test]
fn telemetry_tiers_roll_up_and_expire() -> Result<()> {
    let root = scratch_dir("tiers")?;
    let hub_state = open_hub_state(&root)?;
    let samples = vec![
        (1u64, sample_payload(BASE_MS, 10.0)),
        (2, sample_payload(BASE_MS + 1, 20.0)),
        (3, sample_payload(BASE_MS + 2, 30.0)),
    ];
    let up_to = hub_state.record_telemetry_batch("node-a", &samples)?;
    ensure!(up_to == 3, "watermark did not advance: {up_to}");
    ensure!(hub_state.sample_count()? == 3, "raw samples missing after ingest");

    hub_state.maintain_telemetry(BASE_MS + 60_000)?;
    let rollups = hub_state.telemetry_rollups("node-a", "os", "cpu_pct", 0)?;
    ensure!(!rollups.is_empty(), "no rollups folded from complete buckets");

    hub_state.maintain_telemetry(BASE_MS + RAW_RETENTION_MS + 1_000)?;
    ensure!(hub_state.sample_count()? == 0, "raw samples did not expire at the 6h retention");
    let rollups = hub_state.telemetry_rollups("node-a", "os", "cpu_pct", 0)?;
    ensure!(!rollups.is_empty(), "rollups expired inside the 30d retention");

    hub_state.maintain_telemetry(BASE_MS + ROLLUP_RETENTION_MS + 120_000)?;
    let rollups = hub_state.telemetry_rollups("node-a", "os", "cpu_pct", 0)?;
    ensure!(rollups.is_empty(), "rollups did not expire at the 30d retention");
    let marks = hub_state.high_water_marks()?;
    ensure!(!marks.is_empty(), "high-water marks vanished with history truncation");
    Ok(())
}

#[test]
fn high_water_marks_survive_reopen_and_raw_truncation() -> Result<()> {
    let root = scratch_dir("high-water")?;
    {
        let hub_state = open_hub_state(&root)?;
        let samples = vec![(1u64, sample_payload(BASE_MS, 42.0))];
        hub_state.record_telemetry_batch("node-a", &samples)?;
        hub_state.maintain_telemetry(BASE_MS + 60_000)?;
        hub_state.maintain_telemetry(BASE_MS + RAW_RETENTION_MS + 1_000)?;
        ensure!(!hub_state.high_water_marks()?.is_empty(), "marks missing before restart");
        ensure!(hub_state.sample_count()? == 0, "raw history not truncated");
    }
    let reopened = open_hub_state(&root)?;
    let marks = reopened.high_water_marks()?;
    let cpu = marks
        .iter()
        .find(|mark| mark.metric == "cpu_pct")
        .context("cpu high-water missing after reopen")?;
    ensure!((cpu.value - 42.0).abs() < f64::EPSILON, "high-water value drifted: {}", cpu.value);
    Ok(())
}

#[test]
fn recovery_edit_rolls_back_after_partial_database_writes() -> Result<()> {
    let root = scratch_dir("edit-rollback")?;
    let state = open_hub_state(&root)?;
    state.insert_run("run", "original", RunState::AwaitingDecision)?;
    let original = StepRecord::new("original", StepOrigin::Authored);
    state.insert_step("run", &original)?;
    state.save_budgets("run", &[(0, 7)])?;
    let decision = state.open_decision("run", None, DecisionKind::Recovery, "recover")?;
    ensure!(state.resolve_decision(
        &decision,
        &DecisionResolution {
            resolution: Resolution::Edit,
            note: None,
            model: None,
            role: None,
            edit_definition: Some("replacement".to_owned()),
        }
    )?);
    let external = rusqlite::Connection::open(db_path(&root))?;
    external
        .execute_batch("CREATE TRIGGER reject_budget BEFORE INSERT ON run_loop_budgets WHEN NEW.remaining = 3 BEGIN SELECT RAISE(FAIL, 'injected'); END;")?;
    let replacement = StepRecord::new("replacement", StepOrigin::Authored);
    ensure!(
        state
            .replace_run_definition("run", "replacement", std::slice::from_ref(&replacement), &[(0, 3)], &decision)
            .is_err()
    );
    let loaded = state.load_run("run")?.context("run missing")?;
    ensure!(loaded.record.definition == "original");
    ensure!(loaded.record.state == RunState::AwaitingDecision);
    ensure!(loaded.steps == [original]);
    ensure!(loaded.budgets == [(0, 7)]);
    ensure!(state.decision(&decision)?.context("decision missing")?.state == DecisionState::Resolved);
    external.execute_batch("DROP TRIGGER reject_budget; CREATE TRIGGER reject_provenance BEFORE INSERT ON scheduler_provenance WHEN NEW.payload_json LIKE '%run.edited%' BEGIN SELECT RAISE(FAIL, 'injected'); END;")?;
    assert!(
        state
            .replace_run_definition("run", "replacement", std::slice::from_ref(&replacement), &[(0, 3)], &decision)
            .is_err()
    );
    let loaded = state.load_run("run")?.context("run missing")?;
    assert_eq!(loaded.record.definition, "original");
    assert_eq!(loaded.budgets, [(0, 7)]);
    assert_eq!(state.decision(&decision)?.context("decision missing")?.state, DecisionState::Resolved);
    assert!(state.pending_scheduler_provenance(10)?.is_empty());
    external.execute_batch("DROP TRIGGER reject_provenance;")?;
    state.replace_run_definition("run", "replacement", std::slice::from_ref(&replacement), &[(0, 3)], &decision)?;
    let loaded = state.load_run("run")?.context("run missing")?;
    ensure!(loaded.steps == [replacement]);
    ensure!(loaded.budgets == [(0, 3)]);
    ensure!(state.decision(&decision)?.context("decision missing")?.state == DecisionState::Applied);
    assert_eq!(state.pending_scheduler_provenance(10)?.len(), 2);
    Ok(())
}

#[test]
fn lab_config_crud_round_trips() -> Result<()> {
    let root = scratch_dir("lab")?;
    let hub_state = open_hub_state(&root)?;
    ensure!(hub_state.tiers()?.is_empty(), "fresh tier set not empty");
    ensure!(hub_state.add_tier("   ").is_err(), "blank tier accepted");
    hub_state.add_tier("orchestrator")?;
    hub_state.add_tier("worker")?;
    hub_state.add_tier("orchestrator")?;
    ensure!(hub_state.tiers()? == vec!["orchestrator".to_owned(), "worker".to_owned()], "tier set drifted");
    ensure!(hub_state.set_role_mapping("ghost", &[]).is_err(), "mapping for an unknown role accepted");
    ensure!(
        hub_state
            .set_role_mapping(
                "worker",
                &[RoleMappingEntry {
                    model: "  ".to_owned(),
                    footprint_bytes: None,
                    source: None,
                }]
            )
            .is_err(),
        "blank model accepted"
    );

    let mapping = vec![
        RoleMappingEntry {
            model: "fast-model".to_owned(),
            footprint_bytes: Some(8 << 30),
            source: None,
        },
        RoleMappingEntry {
            model: "slow-model".to_owned(),
            footprint_bytes: None,
            source: None,
        },
    ];
    hub_state.set_role_mapping("worker", &mapping)?;
    ensure!(hub_state.role_mapping("worker")? == mapping, "role mapping round-trip drifted");

    let replaced = vec![RoleMappingEntry {
        model: "only-model".to_owned(),
        footprint_bytes: None,
        source: None,
    }];
    hub_state.set_role_mapping("worker", &replaced)?;
    ensure!(hub_state.role_mapping("worker")? == replaced, "role mapping replace drifted");

    hub_state.remove_tier("worker")?;
    ensure!(hub_state.tiers()? == vec!["orchestrator".to_owned()], "tier removal drifted");
    ensure!(hub_state.role_mapping("worker")?.is_empty(), "tier removal left orphan mappings");
    ensure!(!hub_state.remove_tier("worker")?, "removing an absent tier must report false");

    drop(hub_state);
    let reopened = open_hub_state(&root)?;
    ensure!(reopened.tiers()? == vec!["orchestrator".to_owned()], "tier set did not persist across reopen");
    Ok(())
}

#[tokio::test]
async fn snapshot_restore_round_trips_hub_state() -> Result<()> {
    let source_root = scratch_dir("snapshot-src")?;
    let target_root = scratch_dir("snapshot-dst")?;
    let source = open_hub_state(&source_root)?;
    let target = open_hub_state(&target_root)?;
    let key = NodeKey::generate();
    let peer = entry(&key, "peer");
    source.record_admission(&peer).context("record admission")?;
    source.add_tier("orchestrator").context("add tier")?;
    source
        .set_role_mapping(
            "orchestrator",
            &[RoleMappingEntry {
                model: "qwen3:32b".to_owned(),
                footprint_bytes: Some(64 << 30),
                source: None,
            }],
        )
        .context("set role mapping")?;
    source.add_role_migration("ghost", "orchestrator").context("add role migration")?;
    source.save_workflow_def("flow-a", "{\"step\":[]}").context("save workflow def")?;
    source.insert_run("run-1", "{\"steps\":[]}", RunState::Running).context("insert run")?;
    let mut step = StepRecord::new("step-1", StepOrigin::Authored);
    step.state = StepState::Completed;
    step.output = Some("done".to_owned());
    step.dispatch_id = Some("dispatch-1".to_owned());
    step.awaiting_refire = true;
    step.pending_refire = Some("again".to_owned());
    source.insert_step("run-1", &step).context("insert step")?;
    source.save_budgets("run-1", &[(0, 3)]).context("save budgets")?;
    let decision_id = source
        .open_decision("run-1", Some("step-1"), DecisionKind::Gate, "approve?")
        .context("open decision")?;
    source
        .add_exchange(&decision_id, ExchangeAuthor::Operator, "look again")
        .context("add exchange")?;
    source
        .record_telemetry_batch("peer", &[(BASE_MS, sample_payload(BASE_MS, 42.0))])
        .context("record telemetry")?;
    source.maintain_telemetry(BASE_MS + 120_000).context("maintain telemetry")?;
    let snapshot = source.snapshot().context("snapshot source")?;
    ensure!(!snapshot.registry.is_empty(), "snapshot registry empty");
    ensure!(!snapshot.tiers.is_empty(), "snapshot tiers empty");
    ensure!(!snapshot.role_mappings.is_empty(), "snapshot role mappings empty");
    ensure!(!snapshot.role_migrations.is_empty(), "snapshot role migrations empty");
    ensure!(!snapshot.runs.is_empty(), "snapshot runs empty");
    ensure!(!snapshot.runs[0].steps.is_empty(), "snapshot run steps empty");
    ensure!(!snapshot.decisions.is_empty(), "snapshot decisions empty");
    ensure!(!snapshot.exchanges.is_empty(), "snapshot exchanges empty");
    ensure!(!snapshot.rollups.is_empty(), "snapshot rollups empty");
    ensure!(!snapshot.telemetry_durable.is_empty(), "snapshot durable watermarks empty");
    ensure!(!snapshot.workflow_defs.is_empty(), "snapshot workflow defs empty");
    target.restore(&snapshot).context("restore target")?;
    let restored = target.snapshot().context("snapshot target")?;
    ensure!(restored == snapshot, "snapshot round trip mismatch");
    Ok(())
}

#[test]
fn telemetry_rollups_stay_per_node() -> Result<()> {
    let root = scratch_dir("per-node")?;
    let hub_state = open_hub_state(&root)?;
    hub_state
        .record_telemetry_batch("node-a", &[(1u64, sample_payload(BASE_MS, 10.0))])
        .context("record node-a")?;
    hub_state
        .record_telemetry_batch("node-b", &[(1u64, sample_payload(BASE_MS, 90.0))])
        .context("record node-b")?;
    hub_state.maintain_telemetry(BASE_MS + 120_000).context("maintain telemetry")?;
    let rollups_a = hub_state.telemetry_rollups("node-a", "os", "cpu_pct", 0)?;
    let rollups_b = hub_state.telemetry_rollups("node-b", "os", "cpu_pct", 0)?;
    ensure!(rollups_a.first().map(|row| row.1) == Some(10.0), "node-a avg: {rollups_a:?}");
    ensure!(rollups_b.first().map(|row| row.1) == Some(90.0), "node-b avg: {rollups_b:?}");
    let marks = hub_state.high_water_marks()?;
    let peak_a = marks.iter().find(|mark| mark.node_id == "node-a" && mark.metric == "cpu_pct");
    let peak_b = marks.iter().find(|mark| mark.node_id == "node-b" && mark.metric == "cpu_pct");
    ensure!(peak_a.map(|mark| mark.value) == Some(10.0), "node-a high-water: {marks:?}");
    ensure!(peak_b.map(|mark| mark.value) == Some(90.0), "node-b high-water: {marks:?}");
    Ok(())
}

#[test]
fn workflow_definitions_round_trip_and_persist() -> Result<()> {
    let root = scratch_dir("workflow-defs")?;
    let hub_state = open_hub_state(&root)?;
    ensure!(hub_state.list_workflow_defs()?.is_empty(), "fresh definition list not empty");
    ensure!(hub_state.load_workflow_def("ghost")?.is_none(), "unknown definition loaded");
    hub_state.save_workflow_def("alpha", "{\"step\":[1]}").context("save alpha")?;
    hub_state.save_workflow_def("beta", "{\"step\":[2]}").context("save beta")?;
    ensure!(
        hub_state.load_workflow_def("alpha")?.as_deref() == Some("{\"step\":[1]}"),
        "definition round-trip drifted"
    );
    hub_state.save_workflow_def("alpha", "{\"step\":[3]}").context("upsert alpha")?;
    ensure!(
        hub_state.load_workflow_def("alpha")?.as_deref() == Some("{\"step\":[3]}"),
        "upsert did not replace"
    );
    let listed = hub_state.list_workflow_defs().context("list definitions")?;
    ensure!(listed.len() == 2, "definition count drifted: {listed:?}");
    ensure!(
        listed.first().is_some_and(|row| row.0 == "alpha") && listed.get(1).is_some_and(|row| row.0 == "beta"),
        "definitions not ordered by name: {listed:?}"
    );
    drop(hub_state);
    let reopened = open_hub_state(&root).context("reopen hub state")?;
    ensure!(
        reopened.load_workflow_def("alpha")?.as_deref() == Some("{\"step\":[3]}"),
        "definitions did not persist across reopen"
    );
    Ok(())
}
