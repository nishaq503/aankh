use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use aankh_protocol::telemetry::EngineRecord;
use aankh_protocol::telemetry::HealthRecord;
use aankh_protocol::telemetry::ModelInfo;
use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use aankh_core::hub_state::HubState;
use aankh_core::hub_state::db_path;
use aankh_core::run::RunEngine;
use aankh_core::run::RunEngineConfig;
use aankh_core::run::RunState;
use aankh_core::run::StepOrigin;
use aankh_core::run::StepRecord;
use aankh_core::run::StepState;
use aankh_core::wire::hub::HubEvent;
use aankh_core::workflow::EdgeDef;
use aankh_core::workflow::Hardness;
use aankh_core::workflow::StepDef;
use aankh_core::workflow::StepKind;
use aankh_core::workflow::Workflow;
use aankh_protocol::telemetry::OsSnapshot;
use aankh_protocol::telemetry::SamplePayload;

use aankh_protocol::Message;
use aankh_protocol::StepDispatch;
use aankh_protocol::StepResult;

const NODE: &str = "test-node";
const DISPATCH_TIMEOUT: Duration = Duration::from_secs(5);
const SETTLE_TIMEOUT: Duration = Duration::from_secs(5);

struct Harness {
    root: PathBuf,
    hub_state: Arc<HubState>,
    dispatch_tx: mpsc::Sender<(String, Message)>,
    dispatch_rx: mpsc::Receiver<(String, Message)>,
}

fn scratch_dir(name: &str) -> Result<PathBuf> {
    let dir = std::env::temp_dir().join(format!("aankh-run-engine-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
    Ok(dir)
}

fn connect(event_tx: &mpsc::Sender<HubEvent>) -> Result<()> {
    event_tx.try_send(HubEvent::NodeConnected(NODE.to_owned())).context("send connect event")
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

fn fake_engine(name: &str, health: HealthRecord, models: Vec<ModelInfo>) -> EngineRecord {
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
        models,
    }
}

fn seed_telemetry(hub_state: &HubState, node_id: &str, seq: u64, engines: Vec<EngineRecord>) -> Result<()> {
    let os = OsSnapshot {
        taken_at_ms: seq,
        cpu_pct: Some(10.0),
        mem_total_bytes: Some(64 * 1024 * 1024 * 1024),
        mem_used_bytes: Some(8 * 1024 * 1024 * 1024),
        swap_total_bytes: None,
        swap_used_bytes: None,
        memory_pressure: None,
        gpus: vec![],
    };
    hub_state
        .record_telemetry_batch(node_id, &[(seq, SamplePayload { taken_at_ms: seq, os, engines })])
        .context("seed telemetry")?;
    Ok(())
}

type EngineBundle = (Arc<RunEngine>, mpsc::Sender<HubEvent>, JoinHandle<()>);

impl Harness {
    fn new(name: &str) -> Result<Self> {
        let root = scratch_dir(name).context("create scratch dir")?;
        let hub_state = Arc::new(HubState::open(&db_path(&root)).context("open hub state db")?);
        seed_telemetry(&hub_state, NODE, 1, vec![fake_engine("fake-engine", HealthRecord::ready(), vec![])])?;
        let (dispatch_tx, dispatch_rx) = mpsc::channel(128);
        Ok(Self {
            root,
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

    async fn next_dispatch(&mut self) -> Result<StepDispatch> {
        loop {
            let received = tokio::time::timeout(DISPATCH_TIMEOUT, self.dispatch_rx.recv())
                .await
                .context("dispatch wait elapsed")?;
            let Some((node_id, message)) = received else {
                anyhow::bail!("dispatch channel closed");
            };
            ensure!(node_id == NODE, "dispatch routed to {node_id}");
            if let Message::StepDispatch(dispatch) = message {
                return Ok(dispatch);
            }
        }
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

    async fn wait_run_state(&self, run_id: &str, expected: RunState) -> Result<()> {
        let deadline = tokio::time::Instant::now() + SETTLE_TIMEOUT;
        while tokio::time::Instant::now() < deadline {
            let current = self
                .hub_state
                .load_run(run_id)
                .context("load run")?
                .is_some_and(|loaded| loaded.record.state == expected);
            if current {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        anyhow::bail!("run {run_id} never reached {expected:?}");
    }

    async fn wait_step_state(&self, run_id: &str, step_id: &str, expected: StepState) -> Result<()> {
        let deadline = tokio::time::Instant::now() + SETTLE_TIMEOUT;
        while tokio::time::Instant::now() < deadline {
            let current = self.step(run_id, step_id).is_ok_and(|step| step.is_some_and(|step| step.state == expected));
            if current {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        anyhow::bail!("step {step_id} never reached {expected:?}");
    }

    fn steps(&self, run_id: &str) -> Result<Vec<StepRecord>> {
        let loaded = self.hub_state.load_run(run_id).context("load run")?.context("run missing")?;
        Ok(loaded.steps)
    }

    fn step(&self, run_id: &str, step_id: &str) -> Result<Option<StepRecord>> {
        Ok(self.steps(run_id)?.into_iter().find(|step| step.step_id == step_id))
    }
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

fn port(dispatch: &StepDispatch, port: &str, output: &str) -> StepResult {
    StepResult {
        run_id: dispatch.run_id.clone(),
        step_id: dispatch.step_id.clone(),
        attempt: dispatch.attempt,
        dispatch_id: dispatch.dispatch_id.clone(),
        output: Some(output.to_owned()),
        port: Some(port.to_owned()),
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
async fn failed_submission_rolls_back_run_steps_budgets_and_provenance() -> Result<()> {
    let harness = Harness::new("submission-atomic")?;
    let (engine, _events, task) = harness.build_engine(1)?;
    let db = rusqlite::Connection::open(db_path(&harness.root))?;
    db.execute_batch("CREATE TRIGGER fail_submission BEFORE INSERT ON scheduler_provenance BEGIN SELECT RAISE(FAIL, 'injected'); END;")?;
    let workflow = Workflow {
        steps: vec![step_def("first", "prompt")],
        edges: vec![],
    };
    assert!(engine.submit(&workflow).is_err());
    assert!(harness.hub_state.open_runs()?.is_empty());
    assert!(harness.hub_state.pending_scheduler_provenance(10)?.is_empty());
    db.execute_batch("DROP TRIGGER fail_submission;")?;
    let run_id = engine.submit(&workflow)?;
    let run = harness.hub_state.load_run(&run_id)?.context("submitted run missing")?;
    assert_eq!(run.steps.len(), 1);
    assert_eq!(harness.hub_state.pending_scheduler_provenance(10)?.len(), 1);
    task.abort();
    Ok(())
}

#[tokio::test]
async fn durable_result_failure_does_not_dispatch_and_replay_is_safe() -> Result<()> {
    let mut harness = Harness::new("durable-rollback")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    let workflow = Workflow {
        steps: vec![step_def("first", "first"), step_def("second", "second")],
        edges: vec![dep("first", "second")],
    };
    let run_id = engine.submit(&workflow)?;
    let dispatch = harness.next_dispatch().await?;
    let mut result = ok(&dispatch, "committed output");
    result.outbox_id = 1;
    let before = harness.hub_state.pending_scheduler_provenance(100)?.len();
    let db = rusqlite::Connection::open(db_path(&harness.root))?;
    db.execute_batch("CREATE TRIGGER fail_scheduler_provenance BEFORE INSERT ON scheduler_provenance BEGIN SELECT RAISE(FAIL, 'injected'); END;")?;
    let (reply, received) = tokio::sync::oneshot::channel();
    event_tx
        .send(HubEvent::DurableStepResult {
            sender: NODE.into(),
            result: result.clone(),
            reply,
        })
        .await?;
    assert!(received.await?.is_err());
    assert_eq!(harness.step(&run_id, "first")?.context("first missing")?.state, StepState::Running);
    assert_eq!(harness.hub_state.pending_scheduler_provenance(100)?.len(), before);
    harness.no_more_dispatches(Duration::from_millis(100)).await?;
    db.execute_batch("DROP TRIGGER fail_scheduler_provenance;")?;
    let (reply, received) = tokio::sync::oneshot::channel();
    event_tx
        .send(HubEvent::DurableStepResult {
            sender: NODE.into(),
            result: result.clone(),
            reply,
        })
        .await?;
    assert!(received.await??);
    let next = harness.next_dispatch().await?;
    assert_eq!(next.step_id, "second");
    assert_eq!(next.context.as_deref(), Some("committed output"));
    let count = harness.hub_state.pending_scheduler_provenance(100)?.len();
    let (reply, received) = tokio::sync::oneshot::channel();
    event_tx
        .send(HubEvent::DurableStepResult {
            sender: NODE.into(),
            result,
            reply,
        })
        .await?;
    assert!(received.await??);
    assert_eq!(harness.hub_state.pending_scheduler_provenance(100)?.len(), count);
    harness.no_more_dispatches(Duration::from_millis(100)).await?;
    Ok(())
}

#[tokio::test]
async fn uncommitted_result_is_applied_after_hub_restart() -> Result<()> {
    let mut harness = Harness::new("durable-uncommitted-restart")?;
    let (engine, event_tx, engine_task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    let run_id = engine.submit(&Workflow {
        steps: vec![step_def("first", "first"), step_def("second", "second")],
        edges: vec![dep("first", "second")],
    })?;
    let dispatch = harness.next_dispatch().await?;
    let mut result = ok(&dispatch, "after restart");
    result.outbox_id = 900_005;
    engine_task.abort();
    drop(engine);
    drop(event_tx);
    harness.hub_state = Arc::new(HubState::open(&db_path(&harness.root))?);
    let (_engine, event_tx, _task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    let (reply, received) = tokio::sync::oneshot::channel();
    event_tx
        .send(HubEvent::DurableStepResult {
            sender: NODE.into(),
            result,
            reply,
        })
        .await?;
    assert!(received.await??);
    let next = harness.next_dispatch().await?;
    assert_eq!(next.run_id, run_id);
    assert_eq!(next.step_id, "second");
    assert_eq!(next.context.as_deref(), Some("after restart"));
    Ok(())
}

#[tokio::test]
async fn committed_result_restarts_unpublished_dispatch() -> Result<()> {
    let mut harness = Harness::new("durable-dispatch-restart")?;
    let (engine, event_tx, engine_task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    let run_id = engine.submit(&Workflow {
        steps: vec![step_def("first", "first"), step_def("second", "second")],
        edges: vec![dep("first", "second")],
    })?;
    let dispatch = harness.next_dispatch().await?;
    let mut result = ok(&dispatch, "committed");
    result.outbox_id = 900_003;
    for (sender, candidate) in [
        ("wrong-node", result.clone()),
        (
            NODE,
            StepResult {
                attempt: result.attempt + 1,
                ..result.clone()
            },
        ),
        (
            NODE,
            StepResult {
                dispatch_id: "wrong-dispatch".into(),
                ..result.clone()
            },
        ),
    ] {
        let (reply, received) = tokio::sync::oneshot::channel();
        event_tx
            .send(HubEvent::DurableStepResult {
                sender: sender.into(),
                result: candidate,
                reply,
            })
            .await?;
        assert!(!received.await??);
    }
    let db = rusqlite::Connection::open(db_path(&harness.root))?;
    db.execute_batch("CREATE TRIGGER fail_second_dispatch BEFORE INSERT ON run_steps WHEN NEW.step_id = 'second' AND NEW.state = 'running' BEGIN SELECT RAISE(FAIL, 'injected'); END;")?;
    let (reply, received) = tokio::sync::oneshot::channel();
    event_tx
        .send(HubEvent::DurableStepResult {
            sender: NODE.into(),
            result: result.clone(),
            reply,
        })
        .await?;
    assert!(received.await??);
    harness.no_more_dispatches(Duration::from_millis(100)).await?;
    assert_eq!(harness.step(&run_id, "second")?.context("second missing")?.state, StepState::Queued);
    let count = harness.hub_state.pending_scheduler_provenance(100)?.len();
    let (reply, received) = tokio::sync::oneshot::channel();
    let forged = StepResult {
        output: Some("different".into()),
        ..result.clone()
    };
    event_tx
        .send(HubEvent::DurableStepResult {
            sender: NODE.into(),
            result: forged,
            reply,
        })
        .await?;
    assert!(!received.await??);
    assert_eq!(harness.hub_state.pending_scheduler_provenance(100)?.len(), count);
    engine_task.abort();
    drop(engine);
    drop(event_tx);
    db.execute_batch("DROP TRIGGER fail_second_dispatch;")?;
    drop(db);
    harness.hub_state = Arc::new(HubState::open(&db_path(&harness.root))?);
    let (_engine, event_tx, _task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    let (reply, received) = tokio::sync::oneshot::channel();
    event_tx
        .send(HubEvent::DurableStepResult {
            sender: NODE.into(),
            result,
            reply,
        })
        .await?;
    assert!(received.await??);
    let next = harness.next_dispatch().await?;
    assert_eq!(next.step_id, "second");
    assert_eq!(next.context.as_deref(), Some("committed"));
    assert_eq!(harness.hub_state.pending_scheduler_provenance(100)?.len(), count + 1);
    Ok(())
}

#[tokio::test]
async fn durable_request_rolls_back_decision_and_replays_after_restart() -> Result<()> {
    let mut harness = Harness::new("durable-request")?;
    let (engine, event_tx, engine_task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    let run_id = engine.submit(&Workflow {
        steps: vec![step_def("first", "first")],
        edges: vec![],
    })?;
    let dispatch = harness.next_dispatch().await?;
    let mut result = ok(&dispatch, "unused");
    result.outbox_id = 900_001;
    result.output = None;
    result.request = Some("please clarify".into());
    let before = harness.hub_state.pending_scheduler_provenance(100)?.len();
    let db = rusqlite::Connection::open(db_path(&harness.root))?;
    db.execute_batch("CREATE TRIGGER fail_request_exchange BEFORE INSERT ON hitl_exchanges BEGIN SELECT RAISE(FAIL, 'injected'); END;")?;
    let (reply, received) = tokio::sync::oneshot::channel();
    event_tx
        .send(HubEvent::DurableStepResult {
            sender: NODE.into(),
            result: result.clone(),
            reply,
        })
        .await?;
    assert!(received.await?.is_err());
    assert!(harness.hub_state.pending_decisions(&run_id)?.is_empty());
    assert_eq!(harness.step(&run_id, "first")?.context("first missing")?.state, StepState::Running);
    assert_eq!(harness.hub_state.pending_scheduler_provenance(100)?.len(), before);
    harness.no_more_dispatches(Duration::from_millis(100)).await?;
    db.execute_batch("DROP TRIGGER fail_request_exchange;")?;
    let (reply, received) = tokio::sync::oneshot::channel();
    event_tx
        .send(HubEvent::DurableStepResult {
            sender: NODE.into(),
            result: result.clone(),
            reply,
        })
        .await?;
    assert!(received.await??);
    let decisions = harness.hub_state.pending_decisions(&run_id)?;
    assert_eq!(decisions.len(), 1);
    assert_eq!(harness.hub_state.exchanges(&decisions[0].decision_id)?.len(), 1);
    let count = harness.hub_state.pending_scheduler_provenance(100)?.len();
    engine_task.abort();
    drop(engine);
    drop(event_tx);
    drop(db);
    harness.hub_state = Arc::new(HubState::open(&db_path(&harness.root))?);
    let (_engine, event_tx, _task) = harness.build_engine(2)?;
    let (reply, received) = tokio::sync::oneshot::channel();
    event_tx
        .send(HubEvent::DurableStepResult {
            sender: NODE.into(),
            result,
            reply,
        })
        .await?;
    assert!(received.await??);
    assert_eq!(harness.hub_state.pending_decisions(&run_id)?.len(), 1);
    assert_eq!(harness.hub_state.exchanges(&decisions[0].decision_id)?.len(), 1);
    assert_eq!(harness.hub_state.pending_scheduler_provenance(100)?.len(), count);
    Ok(())
}

#[tokio::test]
async fn durable_result_rolls_back_new_gates_and_workers() -> Result<()> {
    for (name, kind, trigger) in [
        (
            "durable-new-gate",
            StepKind::Hitl,
            "CREATE TRIGGER fail_effect BEFORE INSERT ON hitl_decisions BEGIN SELECT RAISE(FAIL, 'injected'); END;",
        ),
        (
            "durable-new-worker",
            StepKind::Pool,
            "CREATE TRIGGER fail_effect BEFORE INSERT ON run_steps WHEN NEW.step_id = 'next#1' BEGIN SELECT RAISE(FAIL, 'injected'); END;",
        ),
    ] {
        let mut harness = Harness::new(name)?;
        let (engine, event_tx, _task) = harness.build_engine(2)?;
        connect(&event_tx)?;
        let mut next = step_def("next", "next");
        next.kind = kind;
        if kind == StepKind::Pool {
            next.cap = Some(1);
        }
        let run_id = engine.submit(&Workflow {
            steps: vec![step_def("source", "source"), next],
            edges: vec![dep("source", "next")],
        })?;
        let dispatch = harness.next_dispatch().await?;
        let mut result = ok(&dispatch, "work");
        result.outbox_id = 900_004;
        let db = rusqlite::Connection::open(db_path(&harness.root))?;
        db.execute_batch(trigger)?;
        let (reply, received) = tokio::sync::oneshot::channel();
        event_tx
            .send(HubEvent::DurableStepResult {
                sender: NODE.into(),
                result: result.clone(),
                reply,
            })
            .await?;
        assert!(received.await?.is_err());
        assert_eq!(harness.step(&run_id, "source")?.context("source missing")?.state, StepState::Running);
        assert_eq!(harness.step(&run_id, "next")?.context("next missing")?.state, StepState::Queued);
        assert!(harness.step(&run_id, "next#1")?.is_none());
        assert!(harness.hub_state.pending_decisions(&run_id)?.is_empty());
        harness.no_more_dispatches(Duration::from_millis(100)).await?;
        db.execute_batch("DROP TRIGGER fail_effect;")?;
        let (reply, received) = tokio::sync::oneshot::channel();
        event_tx
            .send(HubEvent::DurableStepResult {
                sender: NODE.into(),
                result,
                reply,
            })
            .await?;
        assert!(received.await??);
        if kind == StepKind::Pool {
            assert_eq!(harness.next_dispatch().await?.step_id, "next#1");
        } else {
            assert_eq!(harness.hub_state.pending_decisions(&run_id)?.len(), 1);
        }
    }
    Ok(())
}

#[tokio::test]
async fn durable_worker_fanin_rolls_back_before_dispatch() -> Result<()> {
    let mut harness = Harness::new("durable-worker")?;
    let (engine, event_tx, _task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    let mut pool = step_def("pool", "pool");
    pool.kind = StepKind::Pool;
    pool.cap = Some(1);
    let run_id = engine.submit(&Workflow {
        steps: vec![step_def("source", "source"), pool, step_def("merge", "merge")],
        edges: vec![dep("source", "pool"), dep("pool", "merge")],
    })?;
    let source = harness.next_dispatch().await?;
    send(&event_tx, ok(&source, "work"))?;
    let worker = harness.next_dispatch().await?;
    assert_eq!(worker.step_id, "pool#1");
    let mut result = ok(&worker, "worker output");
    result.outbox_id = 900_002;
    let before = harness.hub_state.pending_scheduler_provenance(100)?.len();
    let db = rusqlite::Connection::open(db_path(&harness.root))?;
    db.execute_batch("CREATE TRIGGER fail_worker_provenance BEFORE INSERT ON scheduler_provenance BEGIN SELECT RAISE(FAIL, 'injected'); END;")?;
    let (reply, received) = tokio::sync::oneshot::channel();
    event_tx
        .send(HubEvent::DurableStepResult {
            sender: NODE.into(),
            result: result.clone(),
            reply,
        })
        .await?;
    assert!(received.await?.is_err());
    assert_eq!(harness.step(&run_id, "pool#1")?.context("worker missing")?.state, StepState::Running);
    assert_eq!(harness.step(&run_id, "pool")?.context("pool missing")?.state, StepState::Running);
    assert_eq!(harness.hub_state.pending_scheduler_provenance(100)?.len(), before);
    harness.no_more_dispatches(Duration::from_millis(100)).await?;
    db.execute_batch("DROP TRIGGER fail_worker_provenance;")?;
    let (reply, received) = tokio::sync::oneshot::channel();
    event_tx
        .send(HubEvent::DurableStepResult {
            sender: NODE.into(),
            result,
            reply,
        })
        .await?;
    assert!(received.await??);
    let merge = harness.next_dispatch().await?;
    assert_eq!(merge.step_id, "merge");
    assert_eq!(merge.context.as_deref(), Some("worker output"));
    Ok(())
}

#[tokio::test]
async fn loopback_refires_source_and_completes_run() -> Result<()> {
    let mut harness = Harness::new("loopback")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let workflow = Workflow {
        steps: vec![step_def("draft", "draft"), step_def("review", "review")],
        edges: vec![
            dep("draft", "review"),
            EdgeDef {
                from: "review".to_owned(),
                to: "draft".to_owned(),
                port: Some("revise".to_owned()),
                hardness: None,
                minimum: None,
                budget: Some(2),
            },
        ],
    };
    let run_id = engine.submit(&workflow).context("submit")?;
    connect(&event_tx)?;

    let first = harness.next_dispatch().await?;
    ensure!(first.step_id == "draft", "first dispatch was {}", first.step_id);
    send(&event_tx, ok(&first, "draft v1"))?;

    let review = harness.next_dispatch().await?;
    ensure!(review.step_id == "review", "second dispatch was {}", review.step_id);
    ensure!(
        review.context.as_deref() == Some("draft v1"),
        "predecessor output missing: {:?}",
        review.context
    );
    send(&event_tx, port(&review, "revise", "needs work"))?;

    let redraft = harness.next_dispatch().await?;
    ensure!(redraft.step_id == "draft", "third dispatch was {}", redraft.step_id);
    ensure!(
        redraft.context.as_deref() == Some("needs work"),
        "loopback output was not injected: {:?}",
        redraft.context
    );
    send(&event_tx, ok(&redraft, "draft v2"))?;

    let rereview = harness.next_dispatch().await?;
    ensure!(rereview.step_id == "review", "fourth dispatch was {}", rereview.step_id);
    send(&event_tx, ok(&rereview, "approved"))?;

    harness.wait_run_state(&run_id, RunState::Completed).await?;
    let draft = harness.step(&run_id, "draft")?.context("draft step missing")?;
    ensure!(draft.state == StepState::Completed && draft.iterations == 1, "draft ended {draft:?}");
    let review = harness.step(&run_id, "review")?.context("review step missing")?;
    ensure!(review.state == StepState::Completed && review.iterations == 1, "review ended {review:?}");
    Ok(())
}

#[tokio::test]
async fn branch_target_goes_inactive_when_condition_never_met() -> Result<()> {
    let mut harness = Harness::new("branch-inactive")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let workflow = Workflow {
        steps: vec![step_def("check", "check"), step_def("happy", "happy"), step_def("rescue", "rescue")],
        edges: vec![
            dep("check", "happy"),
            EdgeDef {
                from: "check".to_owned(),
                to: "rescue".to_owned(),
                port: Some("bad".to_owned()),
                hardness: None,
                minimum: None,
                budget: None,
            },
        ],
    };
    let run_id = engine.submit(&workflow).context("submit")?;
    connect(&event_tx)?;

    let check = harness.next_dispatch().await?;
    ensure!(check.step_id == "check", "first dispatch was {}", check.step_id);
    send(&event_tx, ok(&check, "all good"))?;

    let happy = harness.next_dispatch().await?;
    ensure!(happy.step_id == "happy", "dependency dispatch was {}", happy.step_id);
    send(&event_tx, ok(&happy, "happy done"))?;

    harness.wait_run_state(&run_id, RunState::Completed).await?;
    let rescue = harness.step(&run_id, "rescue")?.context("rescue step missing")?;
    ensure!(rescue.state == StepState::Inactive, "rescue ended {:?}", rescue.state);
    Ok(())
}

#[tokio::test]
async fn satisfied_branch_fires_and_hard_dependency_skips() -> Result<()> {
    let mut harness = Harness::new("branch-fired")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let workflow = Workflow {
        steps: vec![step_def("check", "check"), step_def("happy", "happy"), step_def("rescue", "rescue")],
        edges: vec![
            dep("check", "happy"),
            EdgeDef {
                from: "check".to_owned(),
                to: "rescue".to_owned(),
                port: Some("bad".to_owned()),
                hardness: None,
                minimum: None,
                budget: None,
            },
        ],
    };
    let run_id = engine.submit(&workflow).context("submit")?;
    connect(&event_tx)?;

    let check = harness.next_dispatch().await?;
    ensure!(check.step_id == "check", "first dispatch was {}", check.step_id);
    send(&event_tx, port(&check, "bad", "broken"))?;

    let rescue = harness.next_dispatch().await?;
    ensure!(rescue.step_id == "rescue", "branch dispatch was {}", rescue.step_id);
    ensure!(rescue.context.as_deref() == Some("broken"), "branch output missing: {:?}", rescue.context);
    send(&event_tx, ok(&rescue, "rescued"))?;

    harness.wait_step_state(&run_id, "rescue", StepState::Completed).await?;
    harness.wait_run_state(&run_id, RunState::AwaitingDecision).await?;
    let check = harness.step(&run_id, "check")?.context("check step missing")?;
    ensure!(
        check.state == StepState::Failed && check.port.as_deref() == Some("bad"),
        "check ended {check:?}"
    );
    let happy = harness.step(&run_id, "happy")?.context("happy step missing")?;
    ensure!(happy.state == StepState::Skipped, "happy ended {:?}", happy.state);
    let rescue = harness.step(&run_id, "rescue")?.context("rescue step missing")?;
    ensure!(rescue.state == StepState::Completed, "rescue ended {:?}", rescue.state);
    Ok(())
}

#[tokio::test]
async fn loop_budget_exhaustion_crystallizes_and_cascades() -> Result<()> {
    let mut harness = Harness::new("budget-exhaustion")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let workflow = Workflow {
        steps: vec![step_def("polish", "polish"), step_def("ship", "ship")],
        edges: vec![
            dep("polish", "ship"),
            EdgeDef {
                from: "polish".to_owned(),
                to: "polish".to_owned(),
                port: Some("again".to_owned()),
                hardness: None,
                minimum: None,
                budget: Some(1),
            },
        ],
    };
    let run_id = engine.submit(&workflow).context("submit")?;
    connect(&event_tx)?;

    let polish = harness.next_dispatch().await?;
    ensure!(polish.step_id == "polish", "first dispatch was {}", polish.step_id);
    send(&event_tx, port(&polish, "again", "not done"))?;

    harness.wait_run_state(&run_id, RunState::AwaitingDecision).await?;
    harness.no_more_dispatches(Duration::from_millis(300)).await?;
    let polish = harness.step(&run_id, "polish")?.context("polish step missing")?;
    ensure!(
        polish.state == StepState::Failed && polish.port.as_deref() == Some("again"),
        "polish ended {polish:?}"
    );
    let ship = harness.step(&run_id, "ship")?.context("ship step missing")?;
    ensure!(ship.state == StepState::Skipped, "ship ended {:?}", ship.state);
    Ok(())
}

#[tokio::test]
async fn exhausted_nonself_loopback_does_not_dispatch_target() -> Result<()> {
    let mut harness = Harness::new("nonself-exhaustion")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let workflow = Workflow {
        steps: vec![step_def("draft", "draft"), step_def("review", "review")],
        edges: vec![
            dep("draft", "review"),
            EdgeDef {
                from: "review".to_owned(),
                to: "draft".to_owned(),
                port: Some("revise".to_owned()),
                hardness: None,
                minimum: None,
                budget: Some(1),
            },
        ],
    };
    let run_id = engine.submit(&workflow)?;
    connect(&event_tx)?;
    let draft = harness.next_dispatch().await?;
    send(&event_tx, ok(&draft, "draft"))?;
    let review = harness.next_dispatch().await?;
    send(&event_tx, port(&review, "revise", "bad"))?;
    harness.wait_run_state(&run_id, RunState::CompletedWithFailures).await?;
    harness.no_more_dispatches(Duration::from_millis(100)).await?;
    Ok(())
}

#[tokio::test]
async fn simultaneous_loopbacks_do_not_fire_when_one_budget_exhausts() -> Result<()> {
    let mut harness = Harness::new("simultaneous-exhaustion")?;
    let (engine, event_tx, _task) = harness.build_engine(2)?;
    let workflow = Workflow {
        steps: vec![step_def("a", "a"), step_def("b", "b"), step_def("review", "review")],
        edges: vec![
            dep("a", "b"),
            dep("b", "review"),
            EdgeDef {
                from: "review".to_owned(),
                to: "a".to_owned(),
                port: Some("revise".to_owned()),
                hardness: None,
                minimum: None,
                budget: Some(2),
            },
            EdgeDef {
                from: "review".to_owned(),
                to: "b".to_owned(),
                port: Some("revise".to_owned()),
                hardness: None,
                minimum: None,
                budget: Some(1),
            },
        ],
    };
    let run_id = engine.submit(&workflow)?;
    connect(&event_tx)?;
    let a = harness.next_dispatch().await?;
    send(&event_tx, ok(&a, "a"))?;
    let b = harness.next_dispatch().await?;
    send(&event_tx, ok(&b, "b"))?;
    let review = harness.next_dispatch().await?;
    send(&event_tx, port(&review, "revise", "bad"))?;
    harness.wait_run_state(&run_id, RunState::CompletedWithFailures).await?;
    harness.no_more_dispatches(Duration::from_millis(100)).await?;
    Ok(())
}

#[tokio::test]
async fn soft_minimum_controls_dispatch() -> Result<()> {
    for (minimum, expect_skip) in [(1, true), (0, false)] {
        let mut harness = Harness::new(if expect_skip { "soft-one" } else { "soft-zero" })?;
        let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
        let mut source = step_def("source", "source");
        source.max_attempts = Some(1);
        let mut edge = dep("source", "target");
        edge.hardness = Some(Hardness::Soft);
        edge.minimum = Some(minimum);
        let run_id = engine.submit(&Workflow {
            steps: vec![source, step_def("target", "target")],
            edges: vec![edge],
        })?;
        connect(&event_tx)?;
        let source = harness.next_dispatch().await?;
        send(&event_tx, crash(&source, "failed"))?;
        if expect_skip {
            harness.wait_step_state(&run_id, "target", StepState::Skipped).await?;
            harness.no_more_dispatches(Duration::from_millis(100)).await?;
        } else {
            let target = harness.next_dispatch().await?;
            ensure!(target.step_id == "target" && target.context.is_none(), "unexpected target {target:?}");
            send(&event_tx, ok(&target, "done"))?;
            harness.wait_run_state(&run_id, RunState::CompletedWithFailures).await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn empty_pool_exhausts_its_materialization_attempts() -> Result<()> {
    let mut harness = Harness::new("empty-pool")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let mut pool = step_def("pool", "pool");
    pool.kind = StepKind::Pool;
    pool.cap = Some(2);
    pool.max_attempts = Some(2);
    let run_id = engine.submit(&Workflow {
        steps: vec![step_def("source", "source"), pool],
        edges: vec![dep("source", "pool")],
    })?;
    connect(&event_tx)?;
    let source = harness.next_dispatch().await?;
    send(&event_tx, ok(&source, "  \n"))?;
    harness.wait_run_state(&run_id, RunState::CompletedWithFailures).await?;
    let pool = harness.step(&run_id, "pool")?.context("pool missing")?;
    ensure!(pool.state == StepState::Failed && pool.attempts == 2, "pool ended {pool:?}");
    Ok(())
}

#[tokio::test]
async fn nested_pool_receives_completed_member_outputs() -> Result<()> {
    let mut harness = Harness::new("nested-pool")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let mut first = step_def("first", "first");
    first.kind = StepKind::Pool;
    first.cap = Some(2);
    let mut second = step_def("second", "second");
    second.kind = StepKind::Pool;
    second.cap = Some(2);
    let run_id = engine.submit(&Workflow {
        steps: vec![step_def("source", "source"), first, second],
        edges: vec![dep("source", "first"), dep("first", "second")],
    })?;
    connect(&event_tx)?;
    let source = harness.next_dispatch().await?;
    send(&event_tx, ok(&source, "a\nb"))?;
    let a = harness.next_dispatch().await?;
    let b = harness.next_dispatch().await?;
    send(&event_tx, ok(&a, "nested-a"))?;
    send(&event_tx, ok(&b, "nested-b"))?;
    let nested_a = harness.next_dispatch().await?;
    let nested_b = harness.next_dispatch().await?;
    ensure!(
        nested_a.context.as_deref() == Some("nested-a") && nested_b.context.as_deref() == Some("nested-b"),
        "nested contexts: {:?} {:?}",
        nested_a.context,
        nested_b.context
    );
    send(&event_tx, ok(&nested_a, "done-a"))?;
    send(&event_tx, ok(&nested_b, "done-b"))?;
    harness.wait_run_state(&run_id, RunState::Completed).await?;
    Ok(())
}

#[tokio::test]
async fn restart_settles_persisted_terminal_steps() -> Result<()> {
    let harness = Harness::new("restart-terminal")?;
    let workflow = Workflow {
        steps: vec![step_def("only", "only")],
        edges: vec![],
    };
    harness
        .hub_state
        .insert_run("persisted", &serde_json::to_string(&workflow)?, RunState::Running)?;
    let mut step = StepRecord::new("only", StepOrigin::Authored);
    step.state = StepState::Completed;
    step.output = Some("done".to_owned());
    harness.hub_state.insert_step("persisted", &step)?;
    let (_engine, _event_tx, _task) = harness.build_engine(2)?;
    harness.wait_run_state("persisted", RunState::Completed).await?;
    Ok(())
}

#[tokio::test]
async fn retryable_crash_retries_then_crystallizes() -> Result<()> {
    let mut harness = Harness::new("retry")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let mut fragile = step_def("fragile", "fragile");
    fragile.max_attempts = Some(2);
    let workflow = Workflow {
        steps: vec![fragile],
        edges: vec![],
    };
    let run_id = engine.submit(&workflow).context("submit")?;
    connect(&event_tx)?;

    let first = harness.next_dispatch().await?;
    ensure!(first.attempt == 1, "first attempt was {}", first.attempt);
    send(&event_tx, crash(&first, "engine exploded"))?;

    let second = harness.next_dispatch().await?;
    ensure!(second.attempt == 2, "second attempt was {}", second.attempt);
    send(&event_tx, crash(&second, "engine exploded again"))?;

    harness.wait_run_state(&run_id, RunState::CompletedWithFailures).await?;
    harness.no_more_dispatches(Duration::from_millis(300)).await?;
    let fragile = harness.step(&run_id, "fragile")?.context("fragile step missing")?;
    ensure!(fragile.state == StepState::Failed && fragile.attempts == 2, "fragile ended {fragile:?}");
    Ok(())
}

#[tokio::test]
async fn worker_pool_truncates_to_cap_and_fans_in() -> Result<()> {
    let mut harness = Harness::new("pool-cap")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let mut pool = step_def("split", "split the work");
    pool.kind = StepKind::Pool;
    pool.cap = Some(2);
    let workflow = Workflow {
        steps: vec![step_def("source", "source"), pool, step_def("merge", "merge")],
        edges: vec![dep("source", "split"), dep("split", "merge")],
    };
    let run_id = engine.submit(&workflow).context("submit")?;
    connect(&event_tx)?;

    let source = harness.next_dispatch().await?;
    ensure!(source.step_id == "source", "first dispatch was {}", source.step_id);
    send(&event_tx, ok(&source, "r1\nr2\nr3"))?;

    let first_worker = harness.next_dispatch().await?;
    ensure!(first_worker.step_id == "split#1", "first worker was {}", first_worker.step_id);
    ensure!(first_worker.context.as_deref() == Some("r1"), "worker context was {:?}", first_worker.context);
    ensure!(first_worker.prompt == "split the work", "worker prompt was {}", first_worker.prompt);
    let second_worker = harness.next_dispatch().await?;
    ensure!(second_worker.step_id == "split#2", "second worker was {}", second_worker.step_id);
    ensure!(second_worker.context.as_deref() == Some("r2"), "worker context was {:?}", second_worker.context);
    send(&event_tx, ok(&first_worker, "r1 done"))?;
    send(&event_tx, ok(&second_worker, "r2 done"))?;

    let merge = harness.next_dispatch().await?;
    ensure!(merge.step_id == "merge", "fan-in dispatch was {}", merge.step_id);
    ensure!(
        merge.context.as_deref() == Some("r1 done\nr2 done"),
        "pool outputs missing: {:?}",
        merge.context
    );
    send(&event_tx, ok(&merge, "merged"))?;

    harness.wait_run_state(&run_id, RunState::Completed).await?;
    ensure!(harness.step(&run_id, "split#3")?.is_none(), "cap breach: split#3 exists");
    let pool = harness.step(&run_id, "split")?.context("pool step missing")?;
    ensure!(pool.state == StepState::Completed, "pool ended {:?}", pool.state);
    Ok(())
}

#[tokio::test]
async fn hard_dependency_failure_skips_the_downstream_chain() -> Result<()> {
    let mut harness = Harness::new("cascade")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let mut fragile = step_def("alpha", "alpha");
    fragile.max_attempts = Some(1);
    let workflow = Workflow {
        steps: vec![fragile, step_def("beta", "beta"), step_def("gamma", "gamma")],
        edges: vec![dep("alpha", "beta"), dep("beta", "gamma")],
    };
    let run_id = engine.submit(&workflow).context("submit")?;
    connect(&event_tx)?;

    let alpha = harness.next_dispatch().await?;
    ensure!(alpha.step_id == "alpha", "first dispatch was {}", alpha.step_id);
    send(&event_tx, crash(&alpha, "hard down"))?;

    harness.wait_run_state(&run_id, RunState::AwaitingDecision).await?;
    harness.no_more_dispatches(Duration::from_millis(300)).await?;
    let beta = harness.step(&run_id, "beta")?.context("beta step missing")?;
    ensure!(beta.state == StepState::Skipped, "beta ended {:?}", beta.state);
    let gamma = harness.step(&run_id, "gamma")?.context("gamma step missing")?;
    ensure!(gamma.state == StepState::Skipped, "gamma ended {:?}", gamma.state);
    Ok(())
}

#[tokio::test]
async fn node_step_cap_bounds_concurrent_dispatches() -> Result<()> {
    let mut harness = Harness::new("node-cap")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let workflow = Workflow {
        steps: vec![step_def("s1", "s1"), step_def("s2", "s2"), step_def("s3", "s3")],
        edges: vec![],
    };
    let run_id = engine.submit(&workflow).context("submit")?;
    connect(&event_tx)?;

    let first = harness.next_dispatch().await?;
    let second = harness.next_dispatch().await?;
    harness.no_more_dispatches(Duration::from_millis(200)).await?;

    send(&event_tx, ok(&first, "done"))?;
    let third = harness.next_dispatch().await?;
    ensure!(
        third.step_id != first.step_id && third.step_id != second.step_id,
        "third dispatch repeated {}",
        third.step_id
    );
    send(&event_tx, ok(&second, "done"))?;
    send(&event_tx, ok(&third, "done"))?;

    harness.wait_run_state(&run_id, RunState::Completed).await?;
    Ok(())
}

fn revise_loop(steps: &[&str]) -> Workflow {
    let mut edges: Vec<EdgeDef> = steps.windows(2).map(|pair| dep(pair[0], pair[1])).collect();
    edges.push(EdgeDef {
        from: steps.last().copied().unwrap_or_default().to_owned(),
        to: steps.first().copied().unwrap_or_default().to_owned(),
        port: Some("revise".to_owned()),
        hardness: None,
        minimum: None,
        budget: Some(2),
    });
    Workflow {
        steps: steps.iter().map(|id| step_def(id, id)).collect(),
        edges,
    }
}

async fn expect_step(harness: &mut Harness, step_id: &str) -> Result<StepDispatch> {
    let dispatch = harness.next_dispatch().await?;
    ensure!(dispatch.step_id == step_id, "dispatched {}, want {step_id}", dispatch.step_id);
    Ok(dispatch)
}

#[tokio::test]
async fn result_from_an_unassigned_node_is_ignored() -> Result<()> {
    let mut harness = Harness::new("wrong-node")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let workflow = Workflow {
        steps: vec![step_def("lone", "lone")],
        edges: vec![],
    };
    let run_id = engine.submit(&workflow).context("submit")?;
    connect(&event_tx)?;
    let dispatch = expect_step(&mut harness, "lone").await?;
    send_from(&event_tx, "intruder", ok(&dispatch, "forged"))?;
    send(&event_tx, ok(&dispatch, "genuine"))?;
    harness.wait_run_state(&run_id, RunState::Completed).await?;
    let lone = harness.step(&run_id, "lone")?.context("lone step missing")?;
    ensure!(lone.output.as_deref() == Some("genuine"), "forged result landed: {lone:?}");
    Ok(())
}

#[tokio::test]
async fn stale_dispatch_is_ignored_after_a_requeue_resets_attempts() -> Result<()> {
    let mut harness = Harness::new("stale-dispatch")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let run_id = engine.submit(&revise_loop(&["draft", "review"])).context("submit")?;
    connect(&event_tx)?;
    let first = expect_step(&mut harness, "draft").await?;
    send(&event_tx, ok(&first, "draft v1"))?;
    let review = expect_step(&mut harness, "review").await?;
    send(&event_tx, port(&review, "revise", "needs work"))?;
    let redraft = expect_step(&mut harness, "draft").await?;
    ensure!(redraft.attempt == first.attempt, "attempts did not reset: {}", redraft.attempt);
    ensure!(redraft.dispatch_id != first.dispatch_id, "dispatch id repeated");
    send(&event_tx, ok(&first, "stale"))?;
    send(&event_tx, ok(&redraft, "draft v2"))?;
    expect_step(&mut harness, "review").await?;
    let draft = harness.step(&run_id, "draft")?.context("draft step missing")?;
    ensure!(draft.output.as_deref() == Some("draft v2"), "stale result landed: {draft:?}");
    Ok(())
}

#[tokio::test]
async fn loopback_over_three_steps_reruns_the_whole_path() -> Result<()> {
    let mut harness = Harness::new("loop-path")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let run_id = engine.submit(&revise_loop(&["draft", "polish", "review"])).context("submit")?;
    connect(&event_tx)?;
    for round in ["v1", "v2"] {
        let draft = expect_step(&mut harness, "draft").await?;
        send(&event_tx, ok(&draft, round))?;
        let polish = expect_step(&mut harness, "polish").await?;
        send(&event_tx, ok(&polish, round))?;
        let review = expect_step(&mut harness, "review").await?;
        let verdict = if round == "v1" {
            port(&review, "revise", "needs work")
        } else {
            ok(&review, "approved")
        };
        send(&event_tx, verdict)?;
    }
    harness.wait_run_state(&run_id, RunState::Completed).await?;
    let steps = harness.steps(&run_id)?;
    ensure!(
        steps.iter().all(|step| step.state == StepState::Completed && step.iterations == 1),
        "path did not fully re-run: {steps:?}"
    );
    Ok(())
}

#[tokio::test]
async fn pending_rerun_survives_reopening_hub_state() -> Result<()> {
    let mut harness = Harness::new("loop-restart")?;
    let (engine, event_tx, engine_task) = harness.build_engine(2)?;
    let run_id = engine.submit(&revise_loop(&["draft", "polish", "review"])).context("submit")?;
    connect(&event_tx)?;
    let draft = expect_step(&mut harness, "draft").await?;
    send(&event_tx, ok(&draft, "v1"))?;
    let polish = expect_step(&mut harness, "polish").await?;
    send(&event_tx, ok(&polish, "v1"))?;
    let review = expect_step(&mut harness, "review").await?;
    send(&event_tx, port(&review, "revise", "needs work"))?;
    let redraft = expect_step(&mut harness, "draft").await?;

    engine_task.abort();
    drop(engine);
    drop(event_tx);
    harness.hub_state = Arc::new(HubState::open(&db_path(&harness.root)).context("reopen hub state db")?);

    let (_engine, event_tx, _engine_task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    send(&event_tx, ok(&redraft, "v2"))?;
    let repolish = expect_step(&mut harness, "polish").await?;
    send(&event_tx, ok(&repolish, "v2"))?;
    let rereview = expect_step(&mut harness, "review").await?;
    send(&event_tx, ok(&rereview, "approved"))?;
    harness.wait_run_state(&run_id, RunState::Completed).await
}

#[tokio::test]
async fn restart_reconciles_and_redelivered_result_lands_once() -> Result<()> {
    let mut harness = Harness::new("reconcile")?;
    let workflow = Workflow {
        steps: vec![step_def("lone", "lone")],
        edges: vec![],
    };
    let (engine, event_tx, engine_task) = harness.build_engine(2)?;
    let run_id = engine.submit(&workflow).context("submit")?;
    connect(&event_tx)?;
    let dispatch = harness.next_dispatch().await?;
    ensure!(dispatch.step_id == "lone", "first dispatch was {}", dispatch.step_id);

    engine_task.abort();
    drop(engine);
    drop(event_tx);

    let (_engine, event_tx, _engine_task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    send(&event_tx, ok(&dispatch, "recovered after restart"))?;

    harness.wait_run_state(&run_id, RunState::Completed).await?;
    harness.no_more_dispatches(Duration::from_millis(300)).await?;
    let lone = harness.step(&run_id, "lone")?.context("lone step missing")?;
    ensure!(lone.state == StepState::Completed && lone.attempts == 1, "lone ended {lone:?}");
    let provenance = harness.hub_state.pending_scheduler_provenance(100)?;
    assert!(provenance.iter().any(
        |(_, message)| matches!(message, Message::RunTranscript(transcript) if transcript.content == "prompt:\nlone\n\noutput:\nrecovered after restart")
    ));
    Ok(())
}

fn seed_node_telemetry(hub_state: &HubState, node_id: &str, seq: u64, mem_used_bytes: u64, engines: Vec<EngineRecord>) -> Result<()> {
    let os = OsSnapshot {
        taken_at_ms: seq,
        cpu_pct: Some(10.0),
        mem_total_bytes: Some(64 * 1024 * 1024 * 1024),
        mem_used_bytes: Some(mem_used_bytes),
        swap_total_bytes: None,
        swap_used_bytes: None,
        memory_pressure: None,
        gpus: vec![],
    };
    hub_state
        .record_telemetry_batch(node_id, &[(seq, SamplePayload { taken_at_ms: seq, os, engines })])
        .with_context(|| format!("seed telemetry for {node_id}"))?;
    Ok(())
}

async fn dispatch_on(harness: &mut Harness, expected_node: &str) -> Result<StepDispatch> {
    loop {
        let received = tokio::time::timeout(DISPATCH_TIMEOUT, harness.dispatch_rx.recv())
            .await
            .with_context(|| format!("dispatch wait elapsed for {expected_node}"))?;
        let Some((node_id, message)) = received else {
            anyhow::bail!("the dispatch channel closed");
        };
        ensure!(node_id == expected_node, "dispatch routed to {node_id}, expected {expected_node}");
        if let Message::StepDispatch(dispatch) = message {
            return Ok(dispatch);
        }
    }
}

#[tokio::test]
async fn retry_migrates_to_another_eligible_node() -> Result<()> {
    use aankh_protocol::telemetry::Liveness;
    use aankh_protocol::telemetry::Readiness;
    const PRIMARY: &str = NODE;
    const BACKUP: &str = "backup-node";
    let mut harness = Harness::new("retry-migrate")?;
    seed_node_telemetry(
        &harness.hub_state,
        BACKUP,
        1,
        60 * 1024 * 1024 * 1024,
        vec![fake_engine("backup-engine", HealthRecord::ready(), vec![])],
    )?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    event_tx
        .try_send(HubEvent::NodeConnected(BACKUP.to_owned()))
        .with_context(|| format!("connect {BACKUP}"))?;
    let mut fragile = step_def("fragile", "fragile");
    fragile.max_attempts = Some(3);
    let workflow = Workflow {
        steps: vec![fragile],
        edges: vec![],
    };
    let run_id = engine.submit(&workflow).context("submit workflow")?;
    let first = dispatch_on(&mut harness, PRIMARY).await?;
    ensure!(first.attempt == 1, "first attempt was {}", first.attempt);
    send(&event_tx, crash(&first, "engine exploded"))?;
    seed_node_telemetry(
        &harness.hub_state,
        PRIMARY,
        2,
        8 * 1024 * 1024 * 1024,
        vec![fake_engine(
            "primary-engine",
            HealthRecord {
                liveness: Liveness::Down,
                readiness: Readiness::Down,
                reason: Some("crashed".to_owned()),
                detail: None,
            },
            vec![],
        )],
    )?;
    let second = dispatch_on(&mut harness, BACKUP).await?;
    ensure!(second.attempt == 2, "second attempt was {}", second.attempt);
    send_from(&event_tx, BACKUP, ok(&second, "recovered on the backup"))?;
    harness.wait_run_state(&run_id, RunState::Completed).await?;
    let record = harness.step(&run_id, "fragile")?.context("fragile step missing")?;
    ensure!(record.state == StepState::Completed, "fragile ended {:?}, want Completed", record.state);
    ensure!(record.attempts == 2, "fragile attempts {}, want 2", record.attempts);
    ensure!(
        record.output.as_deref() == Some("recovered on the backup"),
        "the retry must have run on the backup node: {:?}",
        record.output
    );
    Ok(())
}
