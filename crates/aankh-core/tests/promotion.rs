use std::net::TcpStream;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use futures_util::SinkExt;
use futures_util::StreamExt;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use aankh_core::hub_state::HubSnapshot;
use aankh_core::hub_state::HubState;
use aankh_core::hub_state::db_path;
use aankh_core::identity::NodeKey;
use aankh_core::outbox::DEST_HUB;
use aankh_core::outbox::KIND_TELEMETRY;
use aankh_core::outbox::Outbox;
use aankh_core::outbox::OutboxConfig;
use aankh_core::promotion::HandoffChannel;
use aankh_core::promotion::HubCapability;
use aankh_core::promotion::PromoteRequest;
use aankh_core::promotion::load_claim;
use aankh_core::promotion::promote;
use aankh_core::roster::RosterStore;
use aankh_core::run::RunEngineConfig;
use aankh_core::run::StepExecution;
use aankh_core::run::StepFuture;
use aankh_core::run::StepRequest;
use aankh_core::run::StepRunner;
use aankh_core::telemetry;
use aankh_core::wire;
use aankh_core::wire::storage::CasOutcome;
use aankh_core::wire::storage::ReplicateOutcome;
use aankh_core::wire::tls;
use aankh_protocol::Challenge;
use aankh_protocol::Envelope;
use aankh_protocol::HubHandoff;
use aankh_protocol::HubRecord;
use aankh_protocol::Message;
use aankh_protocol::RefusalCode;
use aankh_protocol::Role;
use aankh_protocol::RosterEntry;
use aankh_protocol::Welcome;
use aankh_protocol::telemetry::OsSnapshot;
use aankh_protocol::telemetry::SamplePayload;

const TEST_TIMEOUT: Duration = Duration::from_secs(20);
const CLIENT_TIMEOUT: Duration = Duration::from_secs(2);

fn scratch_dir(name: &str) -> Result<PathBuf> {
    let dir = std::env::temp_dir().join(format!("aankh-promotion-{name}-{}", std::process::id()));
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

fn entry(key: &NodeKey, name: &str) -> RosterEntry {
    RosterEntry {
        node_id: key.node_id(),
        public_key: key.public_hex(),
        name: Some(name.to_owned()),
        tags: vec!["test".to_owned()],
        role: Role::Node,
        address: None,
    }
}

fn operator_entry(key: &NodeKey, name: &str) -> RosterEntry {
    RosterEntry {
        role: Role::Operator,
        ..entry(key, name)
    }
}

fn test_outbox() -> Result<Arc<Outbox>> {
    let config = OutboxConfig {
        ram_bytes: 1 << 20,
        disk_bytes: 1 << 20,
    };
    let outbox = Outbox::open(Path::new(":memory:"), config).context("open test outbox")?;
    Ok(Arc::new(outbox))
}

fn sample_payload(ts_ms: u64, cpu_pct: f64) -> String {
    let payload = SamplePayload {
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
    };
    serde_json::to_string(&payload).unwrap_or_default()
}

fn push_telemetry(outbox: &Outbox, payload: String) -> Result<()> {
    outbox.push(DEST_HUB, KIND_TELEMETRY, payload)?;
    outbox.commit()?;
    Ok(())
}

struct StorageRig {
    address: String,
    key: NodeKey,
    port: u16,
    store: Arc<wire::storage::StorageStore>,
    data_dir: PathBuf,
    task: JoinHandle<()>,
}

async fn start_storage(root: &Path, name: &str) -> Result<StorageRig> {
    let data_dir = root.join(format!("storage-{name}"));
    std::fs::create_dir_all(&data_dir).with_context(|| format!("create {}", data_dir.display()))?;
    let store = Arc::new(wire::storage::StorageStore::open(&wire::storage::db_path(&data_dir)).context("open storage store")?);
    let port = free_port()?;
    let key = NodeKey::generate();
    let address = tls::format_address(&format!("127.0.0.1:{port}"), &key.public_hex());
    let listener = TcpListener::bind(("127.0.0.1", port)).await.context("bind storage listener")?;
    let store_task = Arc::clone(&store);
    let serve_key = key.clone();
    let task = tokio::spawn(async move {
        let _ = wire::storage::serve(listener, store_task, &serve_key).await;
    });
    Ok(StorageRig {
        address,
        key,
        port,
        store,
        data_dir,
        task,
    })
}

struct CapabilityRig {
    data_dir: PathBuf,
    key: NodeKey,
    port: u16,
    address: String,
    hub_state: Arc<HubState>,
    roster: Arc<RosterStore>,
    task: JoinHandle<()>,
}

fn start_capability(root: &Path, name: &str, storage_address: &str) -> Result<CapabilityRig> {
    let data_dir = root.join(format!("machine-{name}"));
    std::fs::create_dir_all(&data_dir).with_context(|| format!("create {}", data_dir.display()))?;
    let key = NodeKey::generate();
    let port = free_port()?;
    let bind = format!("127.0.0.1:{port}");
    let address = tls::format_address(&bind, &key.public_hex());
    let hub_state = Arc::new(HubState::open(&db_path(&data_dir)).context("open hub state")?);
    let roster = Arc::new(RosterStore::open(&aankh_core::roster::db_path(&data_dir)).context("open roster")?);
    let self_entry = operator_entry(&key, name);
    roster.admit(&self_entry).context("self-admit")?;
    hub_state.record_admission(&self_entry).context("record self-admission")?;
    let capability = HubCapability {
        bind,
        hub_address: address.clone(),
        hub_state: Arc::clone(&hub_state),
        roster: Arc::clone(&roster),
        node_key: key.clone(),
        storage_address: storage_address.to_owned(),
        data_dir: data_dir.clone(),
        engine_config: RunEngineConfig::default(),
        outbox: Arc::new(Outbox::open(&data_dir.join("outbox.sqlite"), (&aankh_core::config::Outbox::default()).into()).context("open test outbox")?),
    };
    let task = tokio::spawn(capability.run());
    Ok(CapabilityRig {
        data_dir,
        key,
        port,
        address,
        hub_state,
        roster,
        task,
    })
}

type ProbeNode = (Arc<wire::node::NodeState>, Vec<JoinHandle<()>>);

fn spawn_probe_node(data_dir: &Path, key: NodeKey, hub_address: String, storage_address: String, outbox: &Arc<Outbox>) -> Result<ProbeNode> {
    let state = Arc::new(wire::node::NodeState::default());
    state.set_epoch_file(aankh_core::promotion::epoch_path(data_dir))?;
    let config = wire::node::NodeClientConfig {
        hub_address,
        storage_address: Some(storage_address),
        node_key: key,
        name: Some("probe".to_owned()),
        tags: vec!["test".to_owned()],
        weights: None,
        pressure: None,
    };
    let (outgoing_tx, outgoing_rx) = mpsc::channel(8);
    let runner: StepRunner = Arc::new(|_request: StepRequest| -> StepFuture { Box::pin(async { StepExecution::success("unused") }) });
    let node_task = tokio::spawn(wire::node::run(config, Arc::clone(&state), Arc::clone(outbox), outgoing_rx, runner));
    let push_task = tokio::spawn(telemetry::push_loop(
        Arc::clone(outbox),
        outgoing_tx,
        Duration::from_millis(50),
        Duration::from_millis(100),
    ));
    Ok((state, vec![node_task, push_task]))
}

async fn bootstrap_promote(rig: &CapabilityRig, storage_address: &str) -> Result<()> {
    promote(PromoteRequest {
        old_hub: None,
        storage: storage_address,
        hub_address: &rig.address,
        data_dir: &rig.data_dir,
        key: &rig.key,
    })
    .await?;
    Ok(())
}

#[tokio::test]
async fn bootstrap_promotion_claims_the_record_and_serves() -> Result<()> {
    let root = scratch_dir("bootstrap")?;
    let storage = start_storage(&root, "s").await?;
    let a = start_capability(&root, "a", &storage.address)?;
    storage.store.set_hub_ids([a.key.node_id()]);
    let report = promote(PromoteRequest {
        old_hub: None,
        storage: &storage.address,
        hub_address: &a.address,
        data_dir: &a.data_dir,
        key: &a.key,
    })
    .await?;
    ensure!(report.channel == HandoffChannel::Storage, "bootstrap took {:?}", report.channel);
    ensure!(report.epoch == 1, "bootstrap epoch {}", report.epoch);
    ensure!(report.record_published, "bootstrap record not published");
    let record = storage.store.hub_record()?.context("record missing")?;
    ensure!(record.node_id == a.key.node_id(), "record node mismatch");
    ensure!(record.address == a.address, "record address mismatch");
    ensure!(record.epoch == 1, "record epoch {}", record.epoch);
    let claim = load_claim(&a.data_dir)?.context("claim missing")?;
    ensure!(claim.epoch == 1 && claim.node_id == a.key.node_id(), "claim mismatch");
    let serving = wait_until(|| TcpStream::connect(("127.0.0.1", a.port)).is_ok(), TEST_TIMEOUT).await;
    ensure!(serving, "hub never came up after bootstrap promotion");
    a.task.abort();
    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn a_failed_serve_start_keeps_the_capability_tick_loop_alive() -> Result<()> {
    let root = scratch_dir("serve-start-failure")?;
    let storage = start_storage(&root, "s").await?;
    let a = start_capability(&root, "a", &storage.address)?;
    storage.store.set_hub_ids([a.key.node_id()]);
    let occupant = std::net::TcpListener::bind(("127.0.0.1", a.port)).context("occupy the hub port")?;
    bootstrap_promote(&a, &storage.address).await?;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    ensure!(!a.task.is_finished(), "the capability tick loop exited after a failed serve start");
    ensure!(load_claim(&a.data_dir)?.is_some(), "a failed serve start must not clear the claim");
    let occupied = tokio::time::timeout(Duration::from_secs(2), tls::connect(&a.address, None)).await;
    let occupied_refused = match occupied {
        Err(_) => true,
        Ok(result) => result.is_err(),
    };
    ensure!(occupied_refused, "the hub must not serve through the occupied port");
    drop(occupant);
    let deadline = tokio::time::Instant::now() + TEST_TIMEOUT;
    let mut serving = false;
    while tokio::time::Instant::now() < deadline {
        let probe = tokio::time::timeout(Duration::from_secs(2), tls::connect(&a.address, None)).await;
        if probe.is_ok_and(|result| result.is_ok()) {
            serving = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    ensure!(serving, "the hub never resumed serving after the port freed");
    ensure!(!a.task.is_finished(), "the capability tick loop exited during recovery");
    ensure!(load_claim(&a.data_dir)?.is_some(), "recovery must keep the claim");
    a.task.abort();
    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn a_demoted_hub_clears_its_claim_when_the_record_moves() -> Result<()> {
    let root = scratch_dir("demotion-claim")?;
    let storage = start_storage(&root, "s").await?;
    let a = start_capability(&root, "a", &storage.address)?;
    storage.store.set_hub_ids([a.key.node_id()]);
    bootstrap_promote(&a, &storage.address).await?;
    let serving = wait_until(|| TcpStream::connect(("127.0.0.1", a.port)).is_ok(), TEST_TIMEOUT).await;
    ensure!(serving, "hub never came up after bootstrap promotion");
    let winner = NodeKey::generate();
    storage.store.set_hub_ids([a.key.node_id(), winner.node_id()]);
    storage.store.set_hub_record(&HubRecord {
        node_id: winner.node_id(),
        address: tls::format_address("127.0.0.1:9", &winner.public_hex()),
        epoch: 2,
    })?;
    let demoted = wait_until(|| load_claim(&a.data_dir).is_ok_and(|claim| claim.is_none()), TEST_TIMEOUT).await;
    ensure!(demoted, "a demoted hub must clear its claim when the record moves to another node");
    a.task.abort();
    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn direct_promotion_moves_state_and_reforms_the_cluster() -> Result<()> {
    let root = scratch_dir("direct")?;
    let storage = start_storage(&root, "s").await?;
    let a = start_capability(&root, "a", &storage.address)?;
    storage.store.set_hub_ids([a.key.node_id()]);
    bootstrap_promote(&a, &storage.address).await?;
    let a_serving = wait_until(|| TcpStream::connect(("127.0.0.1", a.port)).is_ok(), TEST_TIMEOUT).await;
    ensure!(a_serving, "A never came up");

    let b = start_capability(&root, "b", &storage.address)?;
    storage.store.set_hub_ids([a.key.node_id(), b.key.node_id()]);
    let n_key = NodeKey::generate();
    for peer in [operator_entry(&b.key, "b"), entry(&n_key, "n")] {
        a.roster.admit(&peer).context("admit peer")?;
        a.hub_state.record_admission(&peer).context("record admission")?;
    }
    a.hub_state.add_tier("orchestrator").context("add tier")?;
    a.hub_state
        .set_role_mapping(
            "orchestrator",
            &[aankh_core::hub_state::RoleMappingEntry {
                model: "qwen3:32b".to_owned(),
                footprint_bytes: Some(64 << 30),
                source: None,
            }],
        )
        .context("set role mapping")?;
    a.hub_state
        .insert_run("run-1", "{\"steps\":[]}", aankh_core::run::RunState::Running)
        .context("insert run")?;
    let decision_id = a
        .hub_state
        .open_decision("run-1", None, aankh_core::run::DecisionKind::Gate, "approve?")
        .context("open decision")?;
    a.hub_state
        .add_exchange(&decision_id, aankh_core::run::ExchangeAuthor::Operator, "look again")
        .context("add exchange")?;

    let replicated = wait_until(
        || storage.store.roster().is_ok_and(|roster| roster.iter().any(|e| e.node_id == b.key.node_id())),
        TEST_TIMEOUT,
    )
    .await;
    ensure!(replicated, "B never replicated to storage");

    let n_dir = root.join("probe-n");
    std::fs::create_dir_all(&n_dir).context("create probe dir")?;
    let n_outbox = test_outbox()?;
    let (n_state, n_handles) = spawn_probe_node(&n_dir, n_key.clone(), a.address.clone(), storage.address.clone(), &n_outbox)?;
    let reached = wait_until(|| n_state.epoch() == 1, TEST_TIMEOUT).await;
    ensure!(reached, "N never reached epoch 1");

    let report = promote(PromoteRequest {
        old_hub: Some(&a.address),
        storage: &storage.address,
        hub_address: &b.address,
        data_dir: &b.data_dir,
        key: &b.key,
    })
    .await?;
    ensure!(report.channel == HandoffChannel::Direct, "promotion took {:?}", report.channel);
    ensure!(report.epoch == 2, "promotion epoch {}", report.epoch);
    ensure!(report.record_published, "record not published");

    let b_state = HubState::open(&db_path(&b.data_dir)).context("open B hub state")?;
    let snapshot = b_state.snapshot().context("snapshot B state")?;
    ensure!(snapshot.registry.iter().any(|e| e.node_id == a.key.node_id()), "A missing from moved registry");
    ensure!(snapshot.registry.iter().any(|e| e.node_id == n_key.node_id()), "N missing from moved registry");
    ensure!(snapshot.runs.iter().any(|r| r.run_id == "run-1"), "run-1 missing from moved state");
    ensure!(snapshot.tiers.iter().any(|t| t == "orchestrator"), "tier missing from moved state");
    ensure!(
        snapshot.decisions.iter().any(|d| d.decision_id == decision_id),
        "decision missing from moved state"
    );

    let record = storage.store.hub_record()?.context("record missing")?;
    ensure!(record.node_id == b.key.node_id() && record.epoch == 2, "record not arbitrated: {record:?}");

    let b_serving = wait_until(|| TcpStream::connect(("127.0.0.1", b.port)).is_ok(), TEST_TIMEOUT).await;
    ensure!(b_serving, "B never came up");

    let a_down = wait_until(|| TcpStream::connect(("127.0.0.1", a.port)).is_err(), TEST_TIMEOUT).await;
    ensure!(a_down, "A never demoted");

    let reregistered = wait_until(|| n_state.epoch() == 2, TEST_TIMEOUT).await;
    ensure!(reregistered, "N never re-registered at epoch 2");

    push_telemetry(&n_outbox, sample_payload(1_000, 42.0))?;
    let ingested = wait_until(|| b_state.sample_count().is_ok_and(|count| count >= 1), TEST_TIMEOUT).await;
    ensure!(ingested, "B never ingested N's telemetry");

    for handle in n_handles {
        handle.abort();
    }
    a.task.abort();
    b.task.abort();
    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn storage_fallback_promotes_when_the_direct_channel_is_down() -> Result<()> {
    let root = scratch_dir("fallback")?;
    let storage = start_storage(&root, "s").await?;
    let a = start_capability(&root, "a", &storage.address)?;
    storage.store.set_hub_ids([a.key.node_id()]);
    bootstrap_promote(&a, &storage.address).await?;
    let a_serving = wait_until(|| TcpStream::connect(("127.0.0.1", a.port)).is_ok(), TEST_TIMEOUT).await;
    ensure!(a_serving, "A never came up");

    let b = start_capability(&root, "b", &storage.address)?;
    storage.store.set_hub_ids([a.key.node_id(), b.key.node_id()]);
    let peer = entry(&b.key, "b");
    a.roster.admit(&peer).context("admit peer")?;
    a.hub_state.record_admission(&peer).context("record admission")?;
    a.hub_state.add_tier("orchestrator").context("add tier")?;
    a.hub_state
        .insert_run("run-1", "{\"steps\":[]}", aankh_core::run::RunState::Running)
        .context("insert run")?;
    let replicated = wait_until(
        || storage.store.roster().is_ok_and(|roster| roster.iter().any(|e| e.node_id == b.key.node_id())),
        TEST_TIMEOUT,
    )
    .await;
    ensure!(replicated, "B never replicated to storage");

    let revoked = NodeKey::generate();
    b.roster.admit(&operator_entry(&revoked, "revoked")).context("seed a stale local operator")?;

    let dead_port = free_port()?;
    let dead_address = tls::format_address(&format!("127.0.0.1:{dead_port}"), &a.key.public_hex());
    let report = promote(PromoteRequest {
        old_hub: Some(&dead_address),
        storage: &storage.address,
        hub_address: &b.address,
        data_dir: &b.data_dir,
        key: &b.key,
    })
    .await?;
    ensure!(report.channel == HandoffChannel::Storage, "promotion took {:?}", report.channel);
    ensure!(b.roster.role(&revoked.node_id())?.is_none(), "a key revoked elsewhere survived the promotion");
    ensure!(report.epoch == 2, "promotion epoch {}", report.epoch);
    ensure!(report.record_published, "record not published");

    let b_state = HubState::open(&db_path(&b.data_dir)).context("open B hub state")?;
    let snapshot = b_state.snapshot().context("snapshot B state")?;
    ensure!(snapshot.tiers.iter().any(|t| t == "orchestrator"), "tier missing from replicated state");
    ensure!(snapshot.runs.iter().any(|r| r.run_id == "run-1"), "run-1 missing from replicated state");
    let record = storage.store.hub_record()?.context("record missing")?;
    ensure!(record.node_id == b.key.node_id() && record.epoch == 2, "record not arbitrated: {record:?}");

    a.task.abort();
    b.task.abort();
    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn storage_outage_fences_the_hub_and_rejects_promotion() -> Result<()> {
    let root = scratch_dir("outbox")?;
    let storage = start_storage(&root, "s").await?;
    let a = start_capability(&root, "a", &storage.address)?;
    storage.store.set_hub_ids([a.key.node_id()]);
    bootstrap_promote(&a, &storage.address).await?;
    let a_serving = wait_until(|| TcpStream::connect(("127.0.0.1", a.port)).is_ok(), TEST_TIMEOUT).await;
    ensure!(a_serving, "A never came up");

    let b = start_capability(&root, "b", &storage.address)?;
    storage.store.set_hub_ids([a.key.node_id(), b.key.node_id()]);
    let peer = entry(&b.key, "b");
    a.roster.admit(&peer).context("admit peer")?;
    a.hub_state.record_admission(&peer).context("record admission")?;
    let replicated = wait_until(
        || storage.store.roster().is_ok_and(|roster| roster.iter().any(|e| e.node_id == b.key.node_id())),
        TEST_TIMEOUT,
    )
    .await;
    ensure!(replicated, "B never replicated to storage");

    let b_outbox = test_outbox()?;
    let (_b_state, b_handles) = spawn_probe_node(&b.data_dir, b.key.clone(), a.address.clone(), storage.address.clone(), &b_outbox)?;
    let learned = wait_until(
        || aankh_core::promotion::read_last_epoch(&aankh_core::promotion::epoch_path(&b.data_dir)).is_ok_and(|epoch| epoch == 1),
        TEST_TIMEOUT,
    )
    .await;
    ensure!(learned, "B backbone never learned epoch 1");

    storage.task.abort();
    let storage_down = wait_until(|| TcpStream::connect(("127.0.0.1", storage.port)).is_err(), TEST_TIMEOUT).await;
    ensure!(storage_down, "storage never went down");

    let dead_port = free_port()?;
    let dead_address = tls::format_address(&format!("127.0.0.1:{dead_port}"), &a.key.public_hex());
    let report = promote(PromoteRequest {
        old_hub: Some(&dead_address),
        storage: &storage.address,
        hub_address: &b.address,
        data_dir: &b.data_dir,
        key: &b.key,
    })
    .await;
    ensure!(report.is_err(), "promotion must fail without authority arbitration");
    ensure!(load_claim(&b.data_dir)?.is_none(), "failed promotion must not write a claim");
    ensure!(TcpStream::connect(("127.0.0.1", b.port)).is_err(), "candidate must not serve without authority");
    let a_down = wait_until(|| TcpStream::connect(("127.0.0.1", a.port)).is_err(), TEST_TIMEOUT).await;
    ensure!(a_down, "A must stop serving when authority cannot be confirmed");

    let store = Arc::new(wire::storage::StorageStore::open(&wire::storage::db_path(&storage.data_dir)).context("reopen storage store")?);
    store.set_hub_ids([a.key.node_id(), b.key.node_id()]);
    let listener = TcpListener::bind(("127.0.0.1", storage.port)).await.context("rebind storage listener")?;
    let store_task = Arc::clone(&store);
    let serve_key = storage.key.clone();
    let storage_task = tokio::spawn(async move {
        let _ = wire::storage::serve(listener, store_task, &serve_key).await;
    });

    let a_recovered = wait_until(|| TcpStream::connect(("127.0.0.1", a.port)).is_ok(), TEST_TIMEOUT).await;
    ensure!(a_recovered, "A must resume when its unchanged authority is confirmed");
    let record = store.hub_record()?.context("record missing")?;
    ensure!(record.node_id == a.key.node_id() && record.epoch == 1, "authority changed during outage");

    for handle in b_handles {
        handle.abort();
    }
    a.task.abort();
    b.task.abort();
    storage_task.abort();
    Ok(())
}

#[tokio::test]
async fn storage_arbitration_guards_epochs() -> Result<()> {
    let root = scratch_dir("arbitration")?;
    let storage = start_storage(&root, "s").await?;
    let a_key = NodeKey::generate();
    let b_key = NodeKey::generate();
    let c_key = NodeKey::generate();
    let a_address = tls::format_address("127.0.0.1:9001", &a_key.public_hex());
    let b_address = tls::format_address("127.0.0.1:9002", &b_key.public_hex());
    let c_address = tls::format_address("127.0.0.1:9003", &c_key.public_hex());
    storage.store.set_hub_ids([a_key.node_id(), b_key.node_id()]);
    let bootstrap = HubSnapshot {
        registry: vec![entry(&a_key, "a"), entry(&b_key, "b")],
        tiers: Vec::new(),
        role_mappings: Vec::new(),
        role_migrations: Vec::new(),
        runs: Vec::new(),
        decisions: Vec::new(),
        exchanges: Vec::new(),
        high_water: Vec::new(),
        rollups: Vec::new(),
        telemetry_durable: Vec::new(),
        workflow_defs: Vec::new(),
    };
    let bootstrap_json = serde_json::to_string(&bootstrap).context("serialize bootstrap snapshot")?;

    let outcome = wire::storage::replicate(&storage.address, &a_key, 1, &a_address, &bootstrap_json, CLIENT_TIMEOUT).await?;
    ensure!(outcome == ReplicateOutcome::Replicated(1), "bootstrap replication: {outcome:?}");

    let cas = wire::storage::cas_record(
        &storage.address,
        &b_key,
        1,
        &HubRecord {
            node_id: b_key.node_id(),
            address: b_address.clone(),
            epoch: 2,
        },
        CLIENT_TIMEOUT,
    )
    .await?;
    ensure!(cas == CasOutcome::Swapped(2), "CAS swap: {cas:?}");

    let stale = wire::storage::replicate(&storage.address, &a_key, 1, &a_address, &bootstrap_json, CLIENT_TIMEOUT).await?;
    ensure!(stale == ReplicateOutcome::Refused(RefusalCode::StaleAuthority), "stale replication: {stale:?}");

    let fresh = wire::storage::replicate(&storage.address, &b_key, 2, &b_address, &bootstrap_json, CLIENT_TIMEOUT).await?;
    ensure!(fresh == ReplicateOutcome::Replicated(2), "fresh replication: {fresh:?}");

    let conflict = wire::storage::cas_record(
        &storage.address,
        &b_key,
        1,
        &HubRecord {
            node_id: b_key.node_id(),
            address: b_address.clone(),
            epoch: 3,
        },
        CLIENT_TIMEOUT,
    )
    .await?;
    ensure!(conflict == CasOutcome::Conflict, "CAS conflict: {conflict:?}");

    let stray = wire::storage::discover(&storage.address, &c_key, CLIENT_TIMEOUT).await;
    ensure!(stray.is_err(), "a stray must not discover the hub: {stray:?}");
    let discovered = wire::storage::discover(&storage.address, &a_key, CLIENT_TIMEOUT)
        .await?
        .context("discovery lost the record")?;
    ensure!(
        discovered.node_id == b_key.node_id() && discovered.epoch == 2,
        "discovery returned {discovered:?}"
    );

    let unadmitted = wire::storage::replicate(&storage.address, &c_key, 3, &c_address, &bootstrap_json, CLIENT_TIMEOUT).await?;
    ensure!(
        unadmitted == ReplicateOutcome::Refused(RefusalCode::NotAuthorized),
        "unadmitted replication: {unadmitted:?}"
    );

    let unadmitted_cas = wire::storage::cas_record(
        &storage.address,
        &c_key,
        2,
        &HubRecord {
            node_id: c_key.node_id(),
            address: c_address,
            epoch: 3,
        },
        CLIENT_TIMEOUT,
    )
    .await?;
    ensure!(
        unadmitted_cas == CasOutcome::Refused(RefusalCode::NotAuthorized),
        "unadmitted CAS: {unadmitted_cas:?}"
    );

    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn losing_arbitration_preserves_the_local_snapshot_and_roster() -> Result<()> {
    async fn send(ws: &mut tls::ServerStream, node_id: &str, seq: u64, payload: Message) -> Result<()> {
        let envelope = Envelope {
            epoch: 1,
            node_id: node_id.to_owned(),
            seq,
            ack: None,
            payload,
        };
        ws.send(WsMessage::from(serde_json::to_string(&envelope)?)).await?;
        Ok(())
    }
    let root = scratch_dir("conflict-preserves-state")?;
    let storage = start_storage(&root, "s").await?;
    let old_key = NodeKey::generate();
    let winner = NodeKey::generate();
    let candidate = NodeKey::generate();
    storage.store.set_hub_ids([candidate.node_id()]);
    storage
        .store
        .set_roster(&[operator_entry(&candidate, "candidate"), operator_entry(&winner, "winner")])?;
    let winner_record = HubRecord {
        node_id: winner.node_id(),
        address: tls::format_address("127.0.0.1:1", &winner.public_hex()),
        epoch: 2,
    };
    let data_dir = root.join("candidate");
    std::fs::create_dir_all(&data_dir)?;
    let local_state = HubState::open(&db_path(&data_dir))?;
    local_state.add_tier("preserve")?;
    let local_roster = RosterStore::open(&aankh_core::roster::db_path(&data_dir))?;
    let original = operator_entry(&candidate, "candidate");
    local_roster.admit(&original)?;
    let snapshot = HubState::open(Path::new(":memory:"))?.snapshot()?;
    let snapshot_json = serde_json::to_string(&snapshot)?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let old_address = tls::format_address(&listener.local_addr()?.to_string(), &old_key.public_hex());
    storage.store.set_hub_record(&HubRecord {
        node_id: old_key.node_id(),
        address: old_address.clone(),
        epoch: 1,
    })?;
    let acceptor = tls::acceptor(&old_key)?;
    let old_id = old_key.node_id();
    let server_store = Arc::clone(&storage.store);
    let server_winner_record = winner_record.clone();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await?;
        let mut ws = tls::accept(&acceptor, stream, None).await?;
        ws.next().await.context("hello")??;
        send(&mut ws, &old_id, 1, Message::Challenge(Challenge { nonce: "00".repeat(32) })).await?;
        ws.next().await.context("auth")??;
        send(&mut ws, &old_id, 2, Message::Welcome(Welcome { roster: vec![] })).await?;
        ws.next().await.context("handoff request")??;
        server_store.set_hub_record(&server_winner_record)?;
        send(&mut ws, &old_id, 3, Message::HubHandoff(HubHandoff { epoch: 1, snapshot_json })).await?;
        Ok::<_, anyhow::Error>(())
    });
    let candidate_address = tls::format_address("127.0.0.1:2", &candidate.public_hex());
    let outcome = promote(PromoteRequest {
        old_hub: Some(&old_address),
        storage: &storage.address,
        hub_address: &candidate_address,
        data_dir: &data_dir,
        key: &candidate,
    })
    .await;
    server.await??;
    let error = match outcome {
        Ok(report) => anyhow::bail!("stale promotion unexpectedly succeeded: {report:?}"),
        Err(error) => error,
    };
    ensure!(error.to_string().contains("epoch conflict"), "promotion did not reach arbitration: {error:#}");
    ensure!(local_state.tiers()?.contains(&"preserve".to_owned()), "loser overwrote local hub state");
    ensure!(local_roster.role(&candidate.node_id())? == Some(Role::Operator), "loser overwrote local roster");
    ensure!(storage.store.hub_record()? == Some(winner_record), "winner record changed");
    ensure!(load_claim(&data_dir)?.is_none(), "loser wrote a claim");
    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn a_non_authoritative_hub_cannot_supply_a_handoff_snapshot() -> Result<()> {
    let root = scratch_dir("untrusted-handoff")?;
    let storage = start_storage(&root, "s").await?;
    let current = NodeKey::generate();
    let candidate = NodeKey::generate();
    let rogue = NodeKey::generate();
    storage.store.set_hub_ids([current.node_id(), candidate.node_id()]);
    let current_entry = operator_entry(&current, "current");
    let candidate_entry = operator_entry(&candidate, "candidate");
    storage.store.set_roster(&[current_entry.clone(), candidate_entry.clone()])?;
    storage.store.set_hub_record(&HubRecord {
        node_id: current.node_id(),
        address: tls::format_address("127.0.0.1:1", &current.public_hex()),
        epoch: 1,
    })?;
    let snapshot_state = HubState::open(Path::new(":memory:"))?;
    snapshot_state.record_admission(&current_entry)?;
    snapshot_state.record_admission(&candidate_entry)?;
    snapshot_state.add_tier("trusted")?;
    storage.store.set_hub_snapshot(&serde_json::to_string(&snapshot_state.snapshot()?)?)?;
    let rogue_listener = TcpListener::bind("127.0.0.1:0").await?;
    let rogue_address = tls::format_address(&rogue_listener.local_addr()?.to_string(), &rogue.public_hex());
    let data_dir = root.join("candidate");
    std::fs::create_dir_all(&data_dir)?;
    let candidate_address = tls::format_address("127.0.0.1:2", &candidate.public_hex());
    let report = promote(PromoteRequest {
        old_hub: Some(&rogue_address),
        storage: &storage.address,
        hub_address: &candidate_address,
        data_dir: &data_dir,
        key: &candidate,
    })
    .await?;
    ensure!(report.channel == HandoffChannel::Storage && report.epoch == 2, "untrusted hub was selected");
    ensure!(
        tokio::time::timeout(Duration::from_millis(100), rogue_listener.accept()).await.is_err(),
        "untrusted hub received a handoff request"
    );
    let local_state = HubState::open(&db_path(&data_dir))?;
    ensure!(
        local_state.tiers()?.contains(&"trusted".to_owned()),
        "trusted storage snapshot was not installed"
    );
    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn a_failed_restore_does_not_publish_the_hub_record() -> Result<()> {
    let root = scratch_dir("failed-restore")?;
    let storage = start_storage(&root, "s").await?;
    let old_key = NodeKey::generate();
    let candidate = NodeKey::generate();
    storage.store.set_hub_ids([old_key.node_id(), candidate.node_id()]);
    storage
        .store
        .set_roster(&[operator_entry(&old_key, "old"), operator_entry(&candidate, "candidate")])?;
    let snapshot = HubSnapshot {
        registry: vec![entry(&old_key, "old"), entry(&old_key, "old")],
        tiers: Vec::new(),
        role_mappings: Vec::new(),
        role_migrations: Vec::new(),
        runs: Vec::new(),
        decisions: Vec::new(),
        exchanges: Vec::new(),
        high_water: Vec::new(),
        rollups: Vec::new(),
        telemetry_durable: Vec::new(),
        workflow_defs: Vec::new(),
    };
    storage.store.set_hub_snapshot(&serde_json::to_string(&snapshot)?)?;
    let record = HubRecord {
        node_id: old_key.node_id(),
        address: tls::format_address("127.0.0.1:9001", &old_key.public_hex()),
        epoch: 1,
    };
    storage.store.set_hub_record(&record)?;

    let data_dir = root.join("candidate");
    std::fs::create_dir_all(&data_dir)?;
    let candidate_address = tls::format_address("127.0.0.1:9002", &candidate.public_hex());
    let outcome = promote(PromoteRequest {
        old_hub: None,
        storage: &storage.address,
        hub_address: &candidate_address,
        data_dir: &data_dir,
        key: &candidate,
    })
    .await;
    let error = match outcome {
        Ok(report) => anyhow::bail!("invalid snapshot unexpectedly promoted: {report:?}"),
        Err(error) => error,
    };
    ensure!(error.to_string().contains("validate"), "promotion failed before snapshot validation: {error:#}");
    ensure!(storage.store.hub_record()? == Some(record), "the hub record must not move");
    ensure!(load_claim(&data_dir)?.is_none(), "no claim may be written");

    storage.task.abort();
    Ok(())
}
