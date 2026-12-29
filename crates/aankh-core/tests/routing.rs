use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use aankh_core::hub_state::HubState;
use aankh_core::hub_state::RoleMappingEntry;
use aankh_core::hub_state::db_path;
use aankh_core::run::RunEngine;
use aankh_core::run::RunEngineConfig;
use aankh_core::run::RunState;
use aankh_core::run::StepOrigin;
use aankh_core::run::StepRecord;
use aankh_core::wire::hub::HubEvent;
use aankh_core::workflow::EdgeDef;
use aankh_core::workflow::StepDef;
use aankh_core::workflow::StepKind;
use aankh_core::workflow::Workflow;
use aankh_protocol::telemetry::EngineRecord;
use aankh_protocol::telemetry::HealthRecord;
use aankh_protocol::telemetry::ModelInfo;
use aankh_protocol::telemetry::ModelState;
use aankh_protocol::telemetry::OsSnapshot;
use aankh_protocol::telemetry::SamplePayload;

use aankh_protocol::Message;
use aankh_protocol::Role;
use aankh_protocol::RosterEntry;
use aankh_protocol::StepDispatch;
use aankh_protocol::StepResult;

const NODE: &str = "test-node";
const NODE_A: &str = "node-a";
const NODE_B: &str = "node-b";
const DISPATCH_TIMEOUT: Duration = Duration::from_secs(5);
const SETTLE_TIMEOUT: Duration = Duration::from_secs(5);

struct Harness {
    hub_state: Arc<HubState>,
    dispatch_tx: mpsc::Sender<(String, Message)>,
    dispatch_rx: mpsc::Receiver<(String, Message)>,
}

type EngineBundle = (Arc<RunEngine>, mpsc::Sender<HubEvent>, JoinHandle<()>);

fn scratch_dir(name: &str) -> Result<PathBuf> {
    let dir = std::env::temp_dir().join(format!("aankh-routing-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
    Ok(dir)
}

fn fake_engine(name: &str, health: HealthRecord, models: &[(&str, ModelState)]) -> EngineRecord {
    EngineRecord {
        engine: name.to_owned(),
        profile: "basalt".to_owned(),
        captured_at_ms: 0,
        health,
        requests_running: Some(0),
        requests_waiting: None,
        kv: None,
        decode_tok_per_sec: None,
        prompt_tok_per_sec: None,
        models: models
            .iter()
            .map(|(name, state)| ModelInfo {
                name: (*name).to_owned(),
                state: *state,
            })
            .collect(),
    }
}

fn os_snapshot(mem_total: u64, mem_used: u64) -> OsSnapshot {
    OsSnapshot {
        taken_at_ms: 0,
        cpu_pct: Some(10.0),
        mem_total_bytes: Some(mem_total),
        mem_used_bytes: Some(mem_used),
        swap_total_bytes: None,
        swap_used_bytes: None,
        memory_pressure: None,
        gpus: vec![],
    }
}

fn seed_node(hub_state: &HubState, node_id: &str, seq: u64, mem_total: u64, mem_used: u64, engines: Vec<EngineRecord>) -> Result<()> {
    let os = os_snapshot(mem_total, mem_used);
    hub_state
        .record_telemetry_batch(node_id, &[(seq, SamplePayload { taken_at_ms: seq, os, engines })])
        .context("seed telemetry")?;
    Ok(())
}

fn register_node(hub_state: &HubState, node_id: &str, name: Option<&str>, tags: &[&str]) -> Result<()> {
    hub_state
        .record_admission(&RosterEntry {
            node_id: node_id.to_owned(),
            public_key: "k".to_owned(),
            name: name.map(str::to_owned),
            tags: tags.iter().map(|tag| (*tag).to_owned()).collect(),
            role: Role::Node,
        })
        .context("record admission")?;
    Ok(())
}

fn set_mapping(hub_state: &HubState, role: &str, models: &[(&str, Option<u64>)]) -> Result<()> {
    let entries = models
        .iter()
        .map(|(model, footprint)| RoleMappingEntry {
            model: (*model).to_owned(),
            footprint_bytes: *footprint,
            source: None,
        })
        .collect::<Vec<_>>();
    hub_state.set_role_mapping(role, &entries).context("set role mapping")?;
    Ok(())
}

impl Harness {
    fn new(name: &str) -> Result<Self> {
        let root = scratch_dir(name).context("create scratch dir")?;
        let hub_state = Arc::new(HubState::open(&db_path(&root)).context("open hub state db")?);
        seed_node(
            &hub_state,
            NODE,
            1,
            64 * 1024 * 1024 * 1024,
            8 * 1024 * 1024 * 1024,
            vec![fake_engine("fake-engine", HealthRecord::ready(), &[])],
        )?;
        let (dispatch_tx, dispatch_rx) = mpsc::channel(128);
        Ok(Self {
            hub_state,
            dispatch_tx,
            dispatch_rx,
        })
    }

    fn build_engine(&self, node_step_cap: usize) -> Result<EngineBundle> {
        let (event_tx, event_rx) = mpsc::channel(128);
        let config = RunEngineConfig {
            tick: Duration::from_millis(20),
            retry_delay: Duration::from_millis(10),
            orphan_grace: Duration::from_secs(2),
            node_step_cap,
        };
        let engine = Arc::new(RunEngine::new(Arc::clone(&self.hub_state), config, self.dispatch_tx.clone()).context("build engine")?);
        let task = tokio::spawn(Arc::clone(&engine).run(event_rx));
        Ok((engine, event_tx, task))
    }

    async fn next_dispatch_any(&mut self) -> Result<(String, StepDispatch)> {
        loop {
            let received = tokio::time::timeout(DISPATCH_TIMEOUT, self.dispatch_rx.recv())
                .await
                .context("dispatch wait elapsed")?;
            let Some((node_id, message)) = received else {
                anyhow::bail!("dispatch channel closed");
            };
            if let Message::StepDispatch(dispatch) = message {
                return Ok((node_id, dispatch));
            }
        }
    }

    async fn next_dispatch(&mut self) -> Result<StepDispatch> {
        let (node_id, dispatch) = self.next_dispatch_any().await?;
        ensure!(node_id == NODE, "dispatch routed to {node_id}");
        Ok(dispatch)
    }

    async fn no_more_dispatches(&mut self, quiet: Duration) -> Result<()> {
        let deadline = tokio::time::Instant::now() + quiet;
        loop {
            let received = tokio::time::timeout_at(deadline, self.dispatch_rx.recv()).await;
            match received {
                Err(_) => return Ok(()),
                Ok(Some((_, Message::StepDispatch(_)))) => anyhow::bail!("an unexpected dispatch arrived during the quiet window"),
                Ok(Some(_)) => {}
                Ok(None) => anyhow::bail!("dispatch channel closed"),
            }
        }
    }

    fn step(&self, run_id: &str, step_id: &str) -> Result<Option<StepRecord>> {
        let loaded = self.hub_state.load_run(run_id).context("load run")?.context("run missing")?;
        Ok(loaded.steps.into_iter().find(|step| step.step_id == step_id))
    }

    async fn wait_queued_reason(&self, run_id: &str, step_id: &str, needle: &str) -> Result<String> {
        let deadline = tokio::time::Instant::now() + SETTLE_TIMEOUT;
        while tokio::time::Instant::now() < deadline {
            if let Some(reason) = self.step(run_id, step_id)?.and_then(|step| step.queued_reason)
                && reason.contains(needle)
            {
                return Ok(reason);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        anyhow::bail!("step {step_id} never carried a queued reason containing {needle:?}")
    }
}

fn connect(event_tx: &mpsc::Sender<HubEvent>) -> Result<()> {
    event_tx.try_send(HubEvent::NodeConnected(NODE.to_owned())).context("send connect event")
}

fn connect_node(event_tx: &mpsc::Sender<HubEvent>, node_id: &str) -> Result<()> {
    event_tx.try_send(HubEvent::NodeConnected(node_id.to_owned())).context("send connect event")
}

fn send(event_tx: &mpsc::Sender<HubEvent>, result: StepResult) -> Result<()> {
    send_from(event_tx, NODE, result)
}

fn send_from(event_tx: &mpsc::Sender<HubEvent>, node_id: &str, mut result: StepResult) -> Result<()> {
    static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    result.outbox_id = NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let (reply, _received) = tokio::sync::oneshot::channel();
    event_tx
        .try_send(HubEvent::DurableStepResult {
            sender: node_id.to_owned(),
            result,
            reply,
        })
        .context("send step result")
}

fn ok(dispatch: &StepDispatch, output: &str) -> StepResult {
    StepResult {
        run_id: dispatch.run_id.clone(),
        step_id: dispatch.step_id.clone(),
        attempt: dispatch.attempt,
        dispatch_id: dispatch.dispatch_id.clone(),
        output: Some(output.to_owned()),
        port: None,
        error: None,
        request: None,
        outbox_id: 0,
    }
}

fn crash(dispatch: &StepDispatch, error: &str) -> StepResult {
    StepResult {
        run_id: dispatch.run_id.clone(),
        step_id: dispatch.step_id.clone(),
        attempt: dispatch.attempt,
        dispatch_id: dispatch.dispatch_id.clone(),
        output: None,
        port: None,
        error: Some(error.to_owned()),
        request: None,
        outbox_id: 0,
    }
}

fn step_def(id: &str, prompt: &str) -> StepDef {
    StepDef {
        id: id.to_owned(),
        kind: StepKind::Inference,
        prompt: prompt.to_owned(),
        model: None,
        role: None,
        pin: None,
        max_attempts: None,
        cap: None,
    }
}

fn gate_def(id: &str, prompt: &str) -> StepDef {
    StepDef {
        id: id.to_owned(),
        kind: StepKind::Hitl,
        prompt: prompt.to_owned(),
        model: None,
        role: None,
        pin: None,
        max_attempts: None,
        cap: None,
    }
}

fn dep(from: &str, to: &str) -> EdgeDef {
    EdgeDef {
        from: from.to_owned(),
        to: to.to_owned(),
        port: None,
        hardness: None,
        minimum: None,
        budget: None,
    }
}

#[tokio::test]
async fn model_pin_and_unpin_use_verified_content_id() -> Result<()> {
    let mut harness = Harness::new("content-pin")?;
    harness.hub_state.add_tier("heavy")?;
    let digest = "ab".repeat(32);
    let source = aankh_protocol::SourceSpec {
        registry: "registry".to_owned(),
        repo: "repo".to_owned(),
        tag: None,
        quant: None,
        sha256: digest.clone(),
    };
    harness.hub_state.set_role_mapping(
        "heavy",
        &[RoleMappingEntry {
            model: "display-model".to_owned(),
            footprint_bytes: None,
            source: Some(source),
        }],
    )?;
    seed_node(
        &harness.hub_state,
        NODE,
        2,
        64 * 1024 * 1024 * 1024,
        8 * 1024 * 1024 * 1024,
        vec![fake_engine("fake-engine", HealthRecord::ready(), &[("display-model", ModelState::NotLoaded)])],
    )?;
    let (engine, event_tx, _task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    let mut step = step_def("alpha", "do work");
    step.role = Some("heavy".to_owned());
    engine.submit(&Workflow {
        steps: vec![step],
        edges: vec![],
    })?;
    let expected = format!("sha256:{digest}");
    let mut pin_seen = false;
    let dispatch = loop {
        let (_, message) = tokio::time::timeout(DISPATCH_TIMEOUT, harness.dispatch_rx.recv())
            .await?
            .context("dispatch channel closed")?;
        match message {
            Message::WeightUse(pin) => {
                ensure!(pin.in_use && pin.model == expected, "wrong content pin");
                pin_seen = true;
            }
            Message::StepDispatch(dispatch) => break dispatch,
            _ => {}
        }
    };
    ensure!(pin_seen, "content pin missing");
    ensure!(dispatch.model.as_deref() == Some("display-model"), "display model changed");
    send(&event_tx, ok(&dispatch, "done"))?;
    let (_, message) = tokio::time::timeout(DISPATCH_TIMEOUT, harness.dispatch_rx.recv())
        .await?
        .context("unpin channel closed")?;
    ensure!(
        matches!(message, Message::WeightUse(unpin) if !unpin.in_use && unpin.model == expected),
        "wrong content unpin"
    );
    Ok(())
}

#[tokio::test]
async fn role_top_candidate_lands_on_configured_model() -> Result<()> {
    let mut harness = Harness::new("role-top")?;
    harness.hub_state.add_tier("heavy")?;
    set_mapping(&harness.hub_state, "heavy", &[("m-a", None), ("m-b", None)])?;
    seed_node(
        &harness.hub_state,
        NODE,
        2,
        64 * 1024 * 1024 * 1024,
        8 * 1024 * 1024 * 1024,
        vec![fake_engine(
            "fake-engine",
            HealthRecord::ready(),
            &[("m-a", ModelState::NotLoaded), ("m-b", ModelState::NotLoaded)],
        )],
    )?;
    let (engine, event_tx, _task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    let mut step = step_def("alpha", "do work");
    step.role = Some("heavy".to_owned());
    let run_id = engine.submit(&Workflow {
        steps: vec![step],
        edges: vec![],
    })?;
    let dispatch = harness.next_dispatch().await?;
    ensure!(dispatch.model.as_deref() == Some("m-a"), "dispatch model was {:?}", dispatch.model);
    ensure!(dispatch.engine.as_deref() == Some("fake-engine"), "dispatch engine was {:?}", dispatch.engine);
    let record = harness.step(&run_id, "alpha")?.context("step missing")?;
    ensure!(record.queued_reason.is_none(), "queued reason persisted: {:?}", record.queued_reason);
    Ok(())
}

#[tokio::test]
async fn strict_mapping_never_falls_through() -> Result<()> {
    let mut harness = Harness::new("strict")?;
    harness.hub_state.add_tier("heavy")?;
    set_mapping(&harness.hub_state, "heavy", &[("m-a", None), ("m-b", None)])?;
    seed_node(
        &harness.hub_state,
        NODE,
        2,
        64 * 1024 * 1024 * 1024,
        8 * 1024 * 1024 * 1024,
        vec![fake_engine("fake-engine", HealthRecord::ready(), &[("m-b", ModelState::NotLoaded)])],
    )?;
    let (engine, event_tx, _task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    let mut step = step_def("alpha", "do work");
    step.role = Some("heavy".to_owned());
    let run_id = engine.submit(&Workflow {
        steps: vec![step],
        edges: vec![],
    })?;
    let reason = harness.wait_queued_reason(&run_id, "alpha", "m-a").await?;
    ensure!(reason.contains("does not list"), "reason was {reason}");
    harness.no_more_dispatches(Duration::from_millis(200)).await?;
    Ok(())
}

#[tokio::test]
async fn migration_applies_to_open_run() -> Result<()> {
    let mut harness = Harness::new("migration-open")?;
    seed_node(
        &harness.hub_state,
        NODE,
        2,
        64 * 1024 * 1024 * 1024,
        8 * 1024 * 1024 * 1024,
        vec![fake_engine("fake-engine", HealthRecord::ready(), &[("m-x", ModelState::NotLoaded)])],
    )?;
    let (engine, event_tx, _task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    let mut step = step_def("alpha", "do work");
    step.role = Some("old".to_owned());
    let run_id = engine.submit(&Workflow {
        steps: vec![step],
        edges: vec![],
    })?;
    harness.wait_queued_reason(&run_id, "alpha", "old").await?;
    harness.hub_state.add_tier("new")?;
    set_mapping(&harness.hub_state, "new", &[("m-x", None)])?;
    harness.hub_state.add_role_migration("old", "new")?;
    let dispatch = harness.next_dispatch().await?;
    ensure!(dispatch.model.as_deref() == Some("m-x"), "dispatch model was {:?}", dispatch.model);
    Ok(())
}

#[tokio::test]
async fn migration_applies_to_saved_run() -> Result<()> {
    let mut harness = Harness::new("migration-saved")?;
    let mut step = step_def("alpha", "do work");
    step.role = Some("old".to_owned());
    let workflow = Workflow {
        steps: vec![step],
        edges: vec![],
    };
    let definition = serde_json::to_string(&workflow).context("serialize workflow")?;
    seed_node(
        &harness.hub_state,
        NODE,
        2,
        64 * 1024 * 1024 * 1024,
        8 * 1024 * 1024 * 1024,
        vec![fake_engine("fake-engine", HealthRecord::ready(), &[("m-x", ModelState::NotLoaded)])],
    )?;
    harness.hub_state.insert_run("run-saved", &definition, RunState::Queued)?;
    harness.hub_state.insert_steps("run-saved", &[StepRecord::new("alpha", StepOrigin::Authored)])?;
    harness.hub_state.add_tier("new")?;
    set_mapping(&harness.hub_state, "new", &[("m-x", None)])?;
    harness.hub_state.add_role_migration("old", "new")?;
    let (_engine, event_tx, _task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    let dispatch = harness.next_dispatch().await?;
    ensure!(dispatch.run_id == "run-saved", "dispatch run was {}", dispatch.run_id);
    ensure!(dispatch.model.as_deref() == Some("m-x"), "dispatch model was {:?}", dispatch.model);
    Ok(())
}

#[tokio::test]
async fn disconnected_node_queues_with_reason_then_recovers() -> Result<()> {
    let mut harness = Harness::new("epoch")?;
    let (engine, event_tx, _task) = harness.build_engine(2)?;
    let workflow = Workflow {
        steps: vec![step_def("alpha", "do work")],
        edges: vec![],
    };
    let run_id = engine.submit(&workflow)?;
    let reason = harness.wait_queued_reason(&run_id, "alpha", "no nodes").await?;
    ensure!(reason.contains("connected"), "reason was {reason}");
    connect(&event_tx)?;
    let dispatch = harness.next_dispatch().await?;
    ensure!(dispatch.step_id == "alpha", "dispatch step was {}", dispatch.step_id);
    Ok(())
}

#[tokio::test]
async fn node_cap_filter_routes_overflow_to_other_node() -> Result<()> {
    let mut harness = Harness::new("cap-filter")?;
    register_node(&harness.hub_state, NODE_A, Some("a-node"), &[])?;
    register_node(&harness.hub_state, NODE_B, Some("b-node"), &[])?;
    seed_node(
        &harness.hub_state,
        NODE_A,
        1,
        1024,
        128,
        vec![fake_engine("engine-a", HealthRecord::ready(), &[])],
    )?;
    seed_node(
        &harness.hub_state,
        NODE_B,
        1,
        1024,
        900,
        vec![fake_engine("engine-b", HealthRecord::ready(), &[])],
    )?;
    let (engine, event_tx, _task) = harness.build_engine(2)?;
    connect_node(&event_tx, NODE_A)?;
    connect_node(&event_tx, NODE_B)?;
    let workflow = Workflow {
        steps: vec![step_def("s1", "one"), step_def("s2", "two"), step_def("s3", "three")],
        edges: vec![],
    };
    engine.submit(&workflow)?;
    let mut on_a = 0;
    let mut on_b = 0;
    for _ in 0..3 {
        let (node_id, _dispatch) = harness.next_dispatch_any().await?;
        match node_id.as_str() {
            NODE_A => on_a += 1,
            NODE_B => on_b += 1,
            other => anyhow::bail!("unexpected node {other}"),
        }
    }
    ensure!(on_a == 2 && on_b == 1, "cap filter routed {on_a} to {NODE_A} and {on_b} to {NODE_B}");
    Ok(())
}

fn approve_model(hub: &HubState, model: &str) -> Result<()> {
    hub.add_tier("default")?;
    hub.set_role_mapping(
        "default",
        &[RoleMappingEntry {
            model: model.to_owned(),
            footprint_bytes: None,
            source: Some(aankh_protocol::SourceSpec {
                registry: "registry".to_owned(),
                repo: model.to_owned(),
                tag: None,
                quant: None,
                sha256: "ab".repeat(32),
            }),
        }],
    )?;
    Ok(())
}

#[tokio::test]
async fn residency_scores_above_headroom() -> Result<()> {
    let mut harness = Harness::new("residency")?;
    approve_model(&harness.hub_state, "m")?;
    register_node(&harness.hub_state, NODE_A, Some("a-node"), &[])?;
    register_node(&harness.hub_state, NODE_B, Some("b-node"), &[])?;
    seed_node(
        &harness.hub_state,
        NODE_A,
        1,
        1024,
        1000,
        vec![fake_engine("engine-a", HealthRecord::ready(), &[("m", ModelState::Loaded)])],
    )?;
    seed_node(
        &harness.hub_state,
        NODE_B,
        1,
        1024 * 1024,
        1024,
        vec![fake_engine("engine-b", HealthRecord::ready(), &[("m", ModelState::NotLoaded)])],
    )?;
    let (engine, event_tx, _task) = harness.build_engine(2)?;
    connect_node(&event_tx, NODE_A)?;
    connect_node(&event_tx, NODE_B)?;
    let mut step = step_def("alpha", "do work");
    step.model = Some("m".to_owned());
    let _run_id = engine.submit(&Workflow {
        steps: vec![step],
        edges: vec![],
    })?;
    let (node_id, dispatch) = harness.next_dispatch_any().await?;
    ensure!(node_id == NODE_A, "resident node lost to headroom: routed to {node_id}");
    ensure!(dispatch.engine.as_deref() == Some("engine-a"), "engine was {:?}", dispatch.engine);
    Ok(())
}

#[tokio::test]
async fn hub_triggers_load_for_listed_model() -> Result<()> {
    let mut harness = Harness::new("load-trigger")?;
    approve_model(&harness.hub_state, "m-cold")?;
    seed_node(
        &harness.hub_state,
        NODE,
        2,
        64 * 1024 * 1024 * 1024,
        8 * 1024 * 1024 * 1024,
        vec![fake_engine("fake-engine", HealthRecord::ready(), &[("m-cold", ModelState::NotLoaded)])],
    )?;
    let (engine, event_tx, _task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    let mut step = step_def("alpha", "do work");
    step.model = Some("m-cold".to_owned());
    engine.submit(&Workflow {
        steps: vec![step],
        edges: vec![],
    })?;
    let dispatch = harness.next_dispatch().await?;
    ensure!(dispatch.model.as_deref() == Some("m-cold"), "dispatch model was {:?}", dispatch.model);
    ensure!(dispatch.engine.as_deref() == Some("fake-engine"), "dispatch engine was {:?}", dispatch.engine);
    Ok(())
}

#[tokio::test]
async fn queued_reason_surfaces_and_clears_on_recovery() -> Result<()> {
    let mut harness = Harness::new("recover")?;
    seed_node(
        &harness.hub_state,
        NODE,
        2,
        64 * 1024 * 1024 * 1024,
        8 * 1024 * 1024 * 1024,
        vec![fake_engine("fake-engine", HealthRecord::down("dead"), &[])],
    )?;
    let (engine, event_tx, _task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    let workflow = Workflow {
        steps: vec![step_def("alpha", "do work")],
        edges: vec![],
    };
    let run_id = engine.submit(&workflow)?;
    let reason = harness.wait_queued_reason(&run_id, "alpha", "down").await?;
    ensure!(reason.contains("fake-engine"), "reason was {reason}");
    seed_node(
        &harness.hub_state,
        NODE,
        3,
        64 * 1024 * 1024 * 1024,
        8 * 1024 * 1024 * 1024,
        vec![fake_engine("fake-engine", HealthRecord::ready(), &[])],
    )?;
    let dispatch = harness.next_dispatch().await?;
    ensure!(dispatch.step_id == "alpha", "dispatch step was {}", dispatch.step_id);
    let record = harness.step(&run_id, "alpha")?.context("step missing")?;
    ensure!(
        record.queued_reason.is_none(),
        "queued reason persisted after dispatch: {:?}",
        record.queued_reason
    );
    Ok(())
}

#[tokio::test]
async fn hard_pin_forces_node_and_survives_retry() -> Result<()> {
    let mut harness = Harness::new("pin")?;
    register_node(&harness.hub_state, NODE_A, Some("a-node"), &[])?;
    register_node(&harness.hub_state, NODE_B, Some("b-node"), &[])?;
    seed_node(
        &harness.hub_state,
        NODE_A,
        1,
        1024,
        128,
        vec![fake_engine("engine-a", HealthRecord::ready(), &[])],
    )?;
    seed_node(
        &harness.hub_state,
        NODE_B,
        1,
        1024,
        900,
        vec![fake_engine("engine-b", HealthRecord::ready(), &[])],
    )?;
    let (engine, event_tx, _task) = harness.build_engine(2)?;
    connect_node(&event_tx, NODE_A)?;
    connect_node(&event_tx, NODE_B)?;
    let mut step = step_def("alpha", "do work");
    step.pin = Some("b-node".to_owned());
    step.max_attempts = Some(2);
    engine.submit(&Workflow {
        steps: vec![step],
        edges: vec![],
    })?;
    let (node_id, first) = harness.next_dispatch_any().await?;
    ensure!(node_id == NODE_B, "pin ignored: routed to {node_id}");
    send_from(&event_tx, NODE_B, crash(&first, "boom"))?;
    let (node_id, retry) = harness.next_dispatch_any().await?;
    ensure!(node_id == NODE_B, "retry escaped the pin: routed to {node_id}");
    ensure!(retry.attempt == 2, "retry attempt was {}", retry.attempt);
    Ok(())
}

#[tokio::test]
async fn unknown_pin_queues_with_reason() -> Result<()> {
    let harness = Harness::new("pin-unknown")?;
    let (engine, event_tx, _task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    let mut step = step_def("alpha", "do work");
    step.pin = Some("ghost".to_owned());
    let run_id = engine.submit(&Workflow {
        steps: vec![step],
        edges: vec![],
    })?;
    let reason = harness.wait_queued_reason(&run_id, "alpha", "ghost").await?;
    ensure!(reason.contains("roster"), "reason was {reason}");
    Ok(())
}

#[tokio::test]
async fn tags_never_affect_routing() -> Result<()> {
    let mut harness = Harness::new("tags")?;
    register_node(&harness.hub_state, NODE_A, Some("a-node"), &["budget"])?;
    register_node(&harness.hub_state, NODE_B, Some("b-node"), &["premium"])?;
    seed_node(
        &harness.hub_state,
        NODE_A,
        1,
        1024,
        128,
        vec![fake_engine("engine", HealthRecord::ready(), &[])],
    )?;
    seed_node(
        &harness.hub_state,
        NODE_B,
        1,
        1024,
        128,
        vec![fake_engine("engine", HealthRecord::ready(), &[])],
    )?;
    let (engine, event_tx, _task) = harness.build_engine(2)?;
    connect_node(&event_tx, NODE_A)?;
    connect_node(&event_tx, NODE_B)?;
    engine.submit(&Workflow {
        steps: vec![step_def("alpha", "do work")],
        edges: vec![],
    })?;
    let (node_id, _dispatch) = harness.next_dispatch_any().await?;
    ensure!(node_id == NODE_A, "tags influenced routing: chose {node_id}");
    Ok(())
}

#[tokio::test]
async fn pool_members_inherit_role() -> Result<()> {
    let mut harness = Harness::new("pool-role")?;
    harness.hub_state.add_tier("heavy")?;
    set_mapping(&harness.hub_state, "heavy", &[("m-a", None)])?;
    seed_node(
        &harness.hub_state,
        NODE,
        2,
        64 * 1024 * 1024 * 1024,
        8 * 1024 * 1024 * 1024,
        vec![fake_engine("fake-engine", HealthRecord::ready(), &[("m-a", ModelState::NotLoaded)])],
    )?;
    let (engine, event_tx, _task) = harness.build_engine(4)?;
    connect(&event_tx)?;
    let mut pool = step_def("split", "split the work");
    pool.kind = StepKind::Pool;
    pool.cap = Some(2);
    pool.role = Some("heavy".to_owned());
    let workflow = Workflow {
        steps: vec![step_def("source", "source"), pool, step_def("merge", "merge")],
        edges: vec![dep("source", "split"), dep("split", "merge")],
    };
    engine.submit(&workflow)?;
    let source = harness.next_dispatch().await?;
    send(&event_tx, ok(&source, "r1\nr2\nr3"))?;
    let first = harness.next_dispatch().await?;
    ensure!(first.step_id == "split#1", "first worker was {}", first.step_id);
    ensure!(first.model.as_deref() == Some("m-a"), "worker model was {:?}", first.model);
    let second = harness.next_dispatch().await?;
    ensure!(second.step_id == "split#2", "second worker was {}", second.step_id);
    ensure!(second.model.as_deref() == Some("m-a"), "worker model was {:?}", second.model);
    Ok(())
}

#[tokio::test]
async fn gate_step_with_role_is_rejected() -> Result<()> {
    let harness = Harness::new("gate-role")?;
    let (engine, _event_tx, _task) = harness.build_engine(2)?;
    let mut gate = gate_def("ask", "confirm");
    gate.role = Some("heavy".to_owned());
    let submitted = engine.submit(&Workflow {
        steps: vec![gate],
        edges: vec![],
    });
    ensure!(submitted.is_err(), "gate step with role was accepted");
    Ok(())
}

#[tokio::test]
async fn model_and_role_together_is_rejected() -> Result<()> {
    let harness = Harness::new("both")?;
    let (engine, _event_tx, _task) = harness.build_engine(2)?;
    let mut step = step_def("alpha", "do work");
    step.model = Some("m".to_owned());
    step.role = Some("heavy".to_owned());
    let submitted = engine.submit(&Workflow {
        steps: vec![step],
        edges: vec![],
    });
    ensure!(submitted.is_err(), "step with model and role was accepted");
    Ok(())
}
