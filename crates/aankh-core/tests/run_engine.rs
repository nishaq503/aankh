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
use aankh_core::run::StepRecord;
use aankh_core::run::StepState;
use aankh_core::wire::hub::HubEvent;
use aankh_core::workflow::EdgeDef;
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
    dispatch_tx: mpsc::UnboundedSender<(String, Message)>,
    dispatch_rx: mpsc::UnboundedReceiver<(String, Message)>,
}

fn scratch_dir(name: &str) -> Result<PathBuf> {
    let dir = std::env::temp_dir().join(format!("aankh-run-engine-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
    Ok(dir)
}

fn connect(event_tx: &mpsc::UnboundedSender<HubEvent>) -> Result<()> {
    event_tx.send(HubEvent::NodeConnected(NODE.to_owned())).context("send connect event")
}

fn send(event_tx: &mpsc::UnboundedSender<HubEvent>, result: StepResult) -> Result<()> {
    send_from(event_tx, NODE, result)
}

fn send_from(event_tx: &mpsc::UnboundedSender<HubEvent>, node_id: &str, result: StepResult) -> Result<()> {
    event_tx.send(HubEvent::StepResult(node_id.to_owned(), result)).context("send step result")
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
        gpus: vec![],
    };
    hub_state
        .record_telemetry_batch(node_id, &[(seq, SamplePayload { taken_at_ms: seq, os, engines })])
        .context("seed telemetry")?;
    Ok(())
}

type EngineBundle = (Arc<RunEngine>, mpsc::UnboundedSender<HubEvent>, JoinHandle<()>);

impl Harness {
    fn new(name: &str) -> Result<Self> {
        let root = scratch_dir(name).context("create scratch dir")?;
        let hub_state = Arc::new(HubState::open(&db_path(&root)).context("open hub state db")?);
        seed_telemetry(&hub_state, NODE, 1, vec![fake_engine("fake-engine", HealthRecord::ready(), vec![])])?;
        let (dispatch_tx, dispatch_rx) = mpsc::unbounded_channel();
        Ok(Self {
            root,
            hub_state,
            dispatch_tx,
            dispatch_rx,
        })
    }

    fn build_engine(&self, node_step_cap: usize) -> Result<EngineBundle> {
        let (event_tx, event_rx) = mpsc::unbounded_channel();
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
        .send(HubEvent::NodeConnected(BACKUP.to_owned()))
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
