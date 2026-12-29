use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use aankh_protocol::telemetry::EngineRecord;
use aankh_protocol::telemetry::HealthRecord;
use aankh_protocol::telemetry::ModelInfo;
use aankh_protocol::telemetry::ModelState;
use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use aankh_core::hub_state::DecisionResolution;
use aankh_core::hub_state::HubState;
use aankh_core::hub_state::RoleMappingEntry;
use aankh_core::hub_state::db_path;
use aankh_core::run::DecisionKind;
use aankh_core::run::DecisionState;
use aankh_core::run::ExchangeAuthor;
use aankh_core::run::HitlDecision;
use aankh_core::run::Resolution;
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
    hub_state: Arc<HubState>,
    dispatch_tx: mpsc::Sender<(String, Message)>,
    dispatch_rx: mpsc::Receiver<(String, Message)>,
}

type EngineBundle = (Arc<RunEngine>, mpsc::Sender<HubEvent>, JoinHandle<()>);

fn scratch_dir(name: &str) -> Result<PathBuf> {
    let dir = std::env::temp_dir().join(format!("aankh-hitl-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
    Ok(dir)
}

fn connect(event_tx: &mpsc::Sender<HubEvent>) -> Result<()> {
    event_tx.try_send(HubEvent::NodeConnected(NODE.to_owned())).context("send connect event")
}

fn send(event_tx: &mpsc::Sender<HubEvent>, mut result: StepResult) -> Result<()> {
    static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    result.outbox_id = NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let (reply, _received) = tokio::sync::oneshot::channel();
    event_tx
        .try_send(HubEvent::DurableStepResult {
            sender: NODE.to_owned(),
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

impl Harness {
    fn new(name: &str) -> Result<Self> {
        let root = scratch_dir(name).context("create scratch dir")?;
        let hub_state = Arc::new(HubState::open(&db_path(&root)).context("open hub state db")?);
        seed_telemetry(
            &hub_state,
            NODE,
            1,
            vec![fake_engine(
                "fake-engine",
                HealthRecord::ready(),
                vec![
                    ModelInfo {
                        name: "authored-model".to_owned(),
                        state: ModelState::NotLoaded,
                    },
                    ModelInfo {
                        name: "pinned-model".to_owned(),
                        state: ModelState::NotLoaded,
                    },
                ],
            )],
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
        anyhow::bail!("step {step_id} of run {run_id} never reached {expected:?}");
    }

    fn steps(&self, run_id: &str) -> Result<Vec<StepRecord>> {
        let loaded = self.hub_state.load_run(run_id).context("load run")?.context("run missing")?;
        Ok(loaded.steps)
    }

    fn step(&self, run_id: &str, step_id: &str) -> Result<Option<StepRecord>> {
        Ok(self.steps(run_id)?.into_iter().find(|step| step.step_id == step_id))
    }
}

async fn wait_decision(harness: &Harness, run_id: &str, kind: DecisionKind) -> Result<HitlDecision> {
    let deadline = tokio::time::Instant::now() + SETTLE_TIMEOUT;
    while tokio::time::Instant::now() < deadline {
        let decisions = harness.hub_state.open_decisions(run_id).context("scan open decisions")?;
        if let Some(decision) = decisions.into_iter().find(|candidate| candidate.kind == kind) {
            return Ok(decision);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    anyhow::bail!("no open {} decision for run {run_id}", kind.as_str())
}

fn resolve(harness: &Harness, decision_id: &str, resolution: &DecisionResolution) -> Result<bool> {
    harness.hub_state.resolve_decision(decision_id, resolution).context("resolve decision")
}

fn decision_state(harness: &Harness, decision_id: &str) -> Result<Option<DecisionState>> {
    Ok(harness.hub_state.decision(decision_id).context("load decision")?.map(|decision| decision.state))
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

fn ask(dispatch: &StepDispatch, question: &str) -> StepResult {
    StepResult {
        run_id: dispatch.run_id.clone(),
        step_id: dispatch.step_id.clone(),
        attempt: dispatch.attempt,
        dispatch_id: dispatch.dispatch_id.clone(),
        output: None,
        port: None,
        error: None,
        request: Some(question.to_owned()),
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
async fn cascade_pauses_for_recovery_and_rerun_resumes() -> Result<()> {
    let mut harness = Harness::new("rerun")?;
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
    let decision = wait_decision(&harness, &run_id, DecisionKind::Recovery).await?;
    ensure!(decision.step_id.is_none(), "recovery decision carried a step");
    harness.no_more_dispatches(Duration::from_millis(200)).await?;

    let resolved = resolve(
        &harness,
        &decision.decision_id,
        &DecisionResolution {
            resolution: Resolution::Rerun,
            note: None,
            model: None,
            role: None,
            edit_definition: None,
        },
    )?;
    ensure!(resolved, "recovery decision was not open");
    let alpha2 = harness.next_dispatch().await?;
    ensure!(alpha2.step_id == "alpha", "rerun re-dispatched {}", alpha2.step_id);
    ensure!(alpha2.attempt == 1, "rerun dispatch attempt was {}", alpha2.attempt);
    send(&event_tx, ok(&alpha2, "recovered"))?;

    let beta = harness.next_dispatch().await?;
    ensure!(beta.step_id == "beta", "beta dispatch was {}", beta.step_id);
    send(&event_tx, ok(&beta, "done"))?;
    let gamma = harness.next_dispatch().await?;
    ensure!(gamma.step_id == "gamma", "gamma dispatch was {}", gamma.step_id);
    send(&event_tx, ok(&gamma, "done"))?;

    harness.wait_run_state(&run_id, RunState::Completed).await?;
    ensure!(
        decision_state(&harness, &decision.decision_id)?.is_some_and(|state| state == DecisionState::Applied),
        "decision never applied"
    );
    Ok(())
}

#[tokio::test]
async fn recovery_reruns_failed_pool_members_before_fanin() -> Result<()> {
    let mut harness = Harness::new("rerun-pool-members")?;
    let (engine, event_tx, _task) = harness.build_engine(2)?;
    let mut pool = step_def("pool", "pool");
    pool.kind = StepKind::Pool;
    pool.cap = Some(2);
    pool.max_attempts = Some(1);
    let mut edge = dep("pool", "merge");
    edge.minimum = Some(2);
    let run_id = engine.submit(&Workflow {
        steps: vec![step_def("source", "source"), pool, step_def("merge", "merge")],
        edges: vec![dep("source", "pool"), edge],
    })?;
    connect(&event_tx)?;
    let source = harness.next_dispatch().await?;
    send(&event_tx, ok(&source, "a\nb"))?;
    let first = harness.next_dispatch().await?;
    let second = harness.next_dispatch().await?;
    send(&event_tx, ok(&first, "first"))?;
    send(&event_tx, crash(&second, "failed"))?;
    let decision = wait_decision(&harness, &run_id, DecisionKind::Recovery).await?;
    ensure!(
        resolve(
            &harness,
            &decision.decision_id,
            &DecisionResolution {
                resolution: Resolution::Rerun,
                note: None,
                model: None,
                role: None,
                edit_definition: None,
            }
        )?,
        "decision not resolved"
    );
    let retried = harness.next_dispatch().await?;
    ensure!(
        retried.step_id == second.step_id && retried.context == second.context,
        "wrong retried member {retried:?}"
    );
    send(&event_tx, ok(&retried, "second"))?;
    let merge = harness.next_dispatch().await?;
    ensure!(
        merge.step_id == "merge" && merge.context.as_deref() == Some("first\nsecond"),
        "wrong fan-in {merge:?}"
    );
    send(&event_tx, ok(&merge, "merged"))?;
    harness.wait_run_state(&run_id, RunState::Completed).await?;
    Ok(())
}

#[tokio::test]
async fn recovery_edit_drops_workers_when_pool_becomes_inference() -> Result<()> {
    let mut harness = Harness::new("edit-pool")?;
    let (engine, event_tx, _task) = harness.build_engine(2)?;
    let mut pool = step_def("pool", "pool");
    pool.kind = StepKind::Pool;
    pool.cap = Some(1);
    pool.max_attempts = Some(1);
    let run_id = engine.submit(&Workflow {
        steps: vec![step_def("source", "source"), pool, step_def("merge", "merge")],
        edges: vec![dep("source", "pool"), dep("pool", "merge")],
    })?;
    connect(&event_tx)?;
    let source = harness.next_dispatch().await?;
    send(&event_tx, ok(&source, "one"))?;
    let member = harness.next_dispatch().await?;
    send(&event_tx, crash(&member, "failed"))?;
    let decision = wait_decision(&harness, &run_id, DecisionKind::Recovery).await?;
    let edited = r#"{"step":[{"id":"pool","kind":"inference","prompt":"replacement"}],"edge":[]}"#;
    ensure!(
        resolve(
            &harness,
            &decision.decision_id,
            &DecisionResolution {
                resolution: Resolution::Edit,
                note: None,
                model: None,
                role: None,
                edit_definition: Some(edited.to_owned()),
            }
        )?,
        "decision not resolved"
    );
    harness.wait_run_state(&run_id, RunState::Completed).await?;
    ensure!(harness.step(&run_id, "pool#1")?.is_none(), "obsolete worker survived replacement");
    Ok(())
}

#[tokio::test]
async fn recovery_cancel_terminates_run() -> Result<()> {
    let mut harness = Harness::new("cancel")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let mut fragile = step_def("alpha", "alpha");
    fragile.max_attempts = Some(1);
    let workflow = Workflow {
        steps: vec![fragile, step_def("beta", "beta")],
        edges: vec![dep("alpha", "beta")],
    };
    let run_id = engine.submit(&workflow).context("submit")?;
    connect(&event_tx)?;
    let alpha = harness.next_dispatch().await?;
    send(&event_tx, crash(&alpha, "hard down"))?;
    harness.wait_run_state(&run_id, RunState::AwaitingDecision).await?;
    let decision = wait_decision(&harness, &run_id, DecisionKind::Recovery).await?;

    let resolved = resolve(
        &harness,
        &decision.decision_id,
        &DecisionResolution {
            resolution: Resolution::Cancel,
            note: None,
            model: None,
            role: None,
            edit_definition: None,
        },
    )?;
    ensure!(resolved, "recovery decision was not open");
    harness.wait_run_state(&run_id, RunState::Cancelled).await?;
    harness.no_more_dispatches(Duration::from_millis(200)).await?;
    ensure!(harness.hub_state.open_decisions(&run_id)?.is_empty(), "open decisions remain after cancel");
    Ok(())
}

#[tokio::test]
async fn recovery_force_proceed_runs_skipped_steps_with_missing_input() -> Result<()> {
    let mut harness = Harness::new("force")?;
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
    send(&event_tx, crash(&alpha, "hard down"))?;
    harness.wait_run_state(&run_id, RunState::AwaitingDecision).await?;
    let decision = wait_decision(&harness, &run_id, DecisionKind::Recovery).await?;

    let resolved = resolve(
        &harness,
        &decision.decision_id,
        &DecisionResolution {
            resolution: Resolution::ForceProceed,
            note: None,
            model: None,
            role: None,
            edit_definition: None,
        },
    )?;
    ensure!(resolved, "recovery decision was not open");
    let beta = harness.next_dispatch().await?;
    ensure!(beta.step_id == "beta", "force-proceed dispatched {}", beta.step_id);
    ensure!(beta.context.is_none(), "forced beta carried context");
    send(&event_tx, ok(&beta, "done"))?;
    let gamma = harness.next_dispatch().await?;
    ensure!(gamma.step_id == "gamma", "force-proceed dispatched {}", gamma.step_id);
    send(&event_tx, ok(&gamma, "done"))?;

    harness.wait_run_state(&run_id, RunState::CompletedWithFailures).await?;
    let alpha = harness.step(&run_id, "alpha")?.context("alpha missing")?;
    ensure!(alpha.state == StepState::Failed, "alpha ended {:?}", alpha.state);
    Ok(())
}

#[tokio::test]
async fn recovery_edit_resumes_with_replacement_definition() -> Result<()> {
    let mut harness = Harness::new("edit")?;
    let (engine, event_tx, engine_task) = harness.build_engine(2)?;
    let mut fragile = step_def("alpha", "alpha");
    fragile.max_attempts = Some(1);
    let workflow = Workflow {
        steps: vec![fragile, step_def("beta", "beta"), step_def("gamma", "gamma")],
        edges: vec![dep("alpha", "beta"), dep("beta", "gamma")],
    };
    let run_id = engine.submit(&workflow).context("submit")?;
    connect(&event_tx)?;
    let alpha = harness.next_dispatch().await?;
    send(&event_tx, crash(&alpha, "hard down"))?;
    harness.wait_run_state(&run_id, RunState::AwaitingDecision).await?;
    let decision = wait_decision(&harness, &run_id, DecisionKind::Recovery).await?;

    let edited = r#"{"step": [{"id": "beta", "kind": "inference", "prompt": "beta"}], "edge": [{"from": "beta", "to": "beta", "port": "again", "budget": 2}]}"#;
    let resolved = resolve(
        &harness,
        &decision.decision_id,
        &DecisionResolution {
            resolution: Resolution::Edit,
            note: None,
            model: None,
            role: None,
            edit_definition: Some(edited.to_owned()),
        },
    )?;
    ensure!(resolved, "recovery decision was not open");

    let beta = harness.next_dispatch().await?;
    ensure!(beta.step_id == "beta", "edited run dispatched {}", beta.step_id);
    send(&event_tx, port(&beta, "again", "draft"))?;
    let beta = harness.next_dispatch().await?;
    ensure!(
        beta.step_id == "beta" && beta.context.as_deref() == Some("draft"),
        "edited loop did not refire with its output"
    );
    let stored = harness.hub_state.load_run(&run_id)?.context("edited run missing")?;
    ensure!(stored.record.definition == edited, "edited definition was not persisted");
    ensure!(stored.budgets == [(0, 1)], "edited loop budget was not decremented");
    engine_task.abort();
    let _ = engine_task.await;
    drop(engine);
    drop(event_tx);
    let (_engine, event_tx, _engine_task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    send(&event_tx, port(&beta, "again", "still incomplete"))?;
    harness.wait_run_state(&run_id, RunState::CompletedWithFailures).await?;
    ensure!(harness.step(&run_id, "alpha")?.is_none(), "stale alpha row survived the edit");
    ensure!(harness.step(&run_id, "gamma")?.is_none(), "stale gamma row survived the edit");
    let stored = harness.hub_state.load_run(&run_id)?.context("restarted edited run missing")?;
    ensure!(
        stored.record.definition == edited && stored.budgets == [(0, 0)],
        "restarted edited loop did not exhaust its remaining budget"
    );
    Ok(())
}

#[tokio::test]
async fn rerun_model_override_applies_to_first_iteration_only() -> Result<()> {
    let mut harness = Harness::new("override")?;
    let source = |repo: &str, byte: &str| aankh_protocol::SourceSpec {
        registry: "registry".to_owned(),
        repo: repo.to_owned(),
        tag: None,
        quant: None,
        sha256: byte.repeat(32),
    };
    let authored = source("authored", "ab");
    let pinned = source("pinned", "cd");
    harness.hub_state.add_tier("default")?;
    harness.hub_state.set_role_mapping(
        "default",
        &[
            RoleMappingEntry {
                model: "authored-model".to_owned(),
                footprint_bytes: None,
                source: Some(authored.clone()),
            },
            RoleMappingEntry {
                model: "pinned-model".to_owned(),
                footprint_bytes: None,
                source: Some(pinned.clone()),
            },
        ],
    )?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let mut polish = step_def("polish", "polish");
    polish.model = Some("authored-model".to_owned());
    polish.max_attempts = Some(1);
    let workflow = Workflow {
        steps: vec![polish, step_def("ship", "ship")],
        edges: vec![
            dep("polish", "ship"),
            EdgeDef {
                from: "polish".to_owned(),
                to: "polish".to_owned(),
                port: Some("again".to_owned()),
                hardness: None,
                minimum: None,
                budget: Some(2),
            },
        ],
    };
    let run_id = engine.submit(&workflow).context("submit")?;
    connect(&event_tx)?;
    let first = harness.next_dispatch().await?;
    ensure!(first.model.as_deref() == Some("authored-model"), "first dispatch model was {:?}", first.model);
    send(&event_tx, crash(&first, "hard down"))?;
    harness.wait_run_state(&run_id, RunState::AwaitingDecision).await?;
    let decision = wait_decision(&harness, &run_id, DecisionKind::Recovery).await?;

    let resolved = resolve(
        &harness,
        &decision.decision_id,
        &DecisionResolution {
            resolution: Resolution::Rerun,
            note: None,
            model: Some("pinned-model".to_owned()),
            role: None,
            edit_definition: None,
        },
    )?;
    ensure!(resolved, "recovery decision was not open");
    let retried = harness.next_dispatch().await?;
    ensure!(retried.step_id == "polish", "rerun dispatched {}", retried.step_id);
    ensure!(retried.model.as_deref() == Some("pinned-model"), "rerun dispatch model was {:?}", retried.model);
    ensure!(retried.source.as_ref() == Some(&pinned), "rerun did not carry the override's approved source");
    send(&event_tx, port(&retried, "again", "iterate"))?;

    let second = harness.next_dispatch().await?;
    ensure!(second.step_id == "polish", "loopback dispatched {}", second.step_id);
    ensure!(
        second.model.as_deref() == Some("authored-model"),
        "second iteration model was {:?}",
        second.model
    );
    ensure!(
        second.source.as_ref() == Some(&authored),
        "next iteration did not restore the authored model's approved source"
    );
    send(&event_tx, ok(&second, "clean"))?;

    let ship = harness.next_dispatch().await?;
    ensure!(ship.step_id == "ship", "ship dispatch was {}", ship.step_id);
    ensure!(ship.model.is_none(), "ship inherited the override");
    send(&event_tx, ok(&ship, "done"))?;
    harness.wait_run_state(&run_id, RunState::Completed).await?;
    Ok(())
}

#[tokio::test]
async fn rerun_role_override_swaps_model_for_first_iteration_only() -> Result<()> {
    let mut harness = Harness::new("role-swap")?;
    seed_telemetry(
        &harness.hub_state,
        NODE,
        2,
        vec![fake_engine(
            "fake-engine",
            HealthRecord::ready(),
            vec![
                ModelInfo {
                    name: "m-a".to_owned(),
                    state: ModelState::NotLoaded,
                },
                ModelInfo {
                    name: "m-b".to_owned(),
                    state: ModelState::NotLoaded,
                },
            ],
        )],
    )?;
    harness.hub_state.add_tier("heavy")?;
    harness.hub_state.set_role_mapping(
        "heavy",
        &[RoleMappingEntry {
            model: "m-a".to_owned(),
            footprint_bytes: None,
            source: None,
        }],
    )?;
    harness.hub_state.add_tier("light")?;
    harness.hub_state.set_role_mapping(
        "light",
        &[RoleMappingEntry {
            model: "m-b".to_owned(),
            footprint_bytes: None,
            source: None,
        }],
    )?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let mut polish = step_def("polish", "polish");
    polish.role = Some("heavy".to_owned());
    polish.max_attempts = Some(1);
    let workflow = Workflow {
        steps: vec![polish, step_def("ship", "ship")],
        edges: vec![
            dep("polish", "ship"),
            EdgeDef {
                from: "polish".to_owned(),
                to: "polish".to_owned(),
                port: Some("again".to_owned()),
                hardness: None,
                minimum: None,
                budget: Some(2),
            },
        ],
    };
    let run_id = engine.submit(&workflow).context("submit")?;
    connect(&event_tx)?;
    let first = harness.next_dispatch().await?;
    ensure!(first.model.as_deref() == Some("m-a"), "first dispatch model was {:?}", first.model);
    send(&event_tx, crash(&first, "hard down"))?;
    harness.wait_run_state(&run_id, RunState::AwaitingDecision).await?;
    let decision = wait_decision(&harness, &run_id, DecisionKind::Recovery).await?;

    let resolved = resolve(
        &harness,
        &decision.decision_id,
        &DecisionResolution {
            resolution: Resolution::Rerun,
            note: None,
            model: None,
            role: Some("light".to_owned()),
            edit_definition: None,
        },
    )?;
    ensure!(resolved, "recovery decision was not open");
    let retried = harness.next_dispatch().await?;
    ensure!(retried.step_id == "polish", "rerun dispatched {}", retried.step_id);
    ensure!(retried.model.as_deref() == Some("m-b"), "rerun dispatch model was {:?}", retried.model);
    send(&event_tx, port(&retried, "again", "iterate"))?;

    let second = harness.next_dispatch().await?;
    ensure!(second.step_id == "polish", "loopback dispatched {}", second.step_id);
    ensure!(second.model.as_deref() == Some("m-a"), "second iteration model was {:?}", second.model);
    send(&event_tx, ok(&second, "clean"))?;

    let ship = harness.next_dispatch().await?;
    ensure!(ship.step_id == "ship", "ship dispatch was {}", ship.step_id);
    ensure!(ship.model.is_none(), "ship inherited the override");
    send(&event_tx, ok(&ship, "done"))?;
    harness.wait_run_state(&run_id, RunState::Completed).await?;
    Ok(())
}
#[tokio::test]
async fn hitl_gate_step_blocks_then_approve_completes() -> Result<()> {
    let mut harness = Harness::new("gate-approve")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let workflow = Workflow {
        steps: vec![step_def("draft", "draft"), gate_def("approve", "approve?"), step_def("ship", "ship")],
        edges: vec![dep("draft", "approve"), dep("approve", "ship")],
    };
    let run_id = engine.submit(&workflow).context("submit")?;
    connect(&event_tx)?;
    let draft = harness.next_dispatch().await?;
    ensure!(draft.step_id == "draft", "first dispatch was {}", draft.step_id);
    send(&event_tx, ok(&draft, "drafted"))?;

    harness.wait_step_state(&run_id, "approve", StepState::AwaitingDecision).await?;
    let decision = wait_decision(&harness, &run_id, DecisionKind::Gate).await?;
    ensure!(decision.step_id.as_deref() == Some("approve"), "gate decision step was {:?}", decision.step_id);
    ensure!(decision.prompt == "approve?", "gate prompt was {}", decision.prompt);
    harness.wait_run_state(&run_id, RunState::AwaitingDecision).await?;
    harness.no_more_dispatches(Duration::from_millis(200)).await?;

    let resolved = resolve(
        &harness,
        &decision.decision_id,
        &DecisionResolution {
            resolution: Resolution::Approve,
            note: Some("ship it".to_owned()),
            model: None,
            role: None,
            edit_definition: None,
        },
    )?;
    ensure!(resolved, "gate decision was not open");
    let ship = harness.next_dispatch().await?;
    ensure!(ship.step_id == "ship", "approve released {}", ship.step_id);
    send(&event_tx, ok(&ship, "done"))?;

    harness.wait_run_state(&run_id, RunState::Completed).await?;
    let gate = harness.step(&run_id, "approve")?.context("gate missing")?;
    ensure!(
        gate.state == StepState::Completed && gate.output.as_deref() == Some("ship it"),
        "gate ended {gate:?}"
    );
    Ok(())
}

#[tokio::test]
async fn hitl_gate_reject_cascades_to_recovery() -> Result<()> {
    let mut harness = Harness::new("gate-reject")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let workflow = Workflow {
        steps: vec![step_def("draft", "draft"), gate_def("approve", "approve?"), step_def("ship", "ship")],
        edges: vec![dep("draft", "approve"), dep("approve", "ship")],
    };
    let run_id = engine.submit(&workflow).context("submit")?;
    connect(&event_tx)?;
    let draft = harness.next_dispatch().await?;
    send(&event_tx, ok(&draft, "drafted"))?;
    harness.wait_step_state(&run_id, "approve", StepState::AwaitingDecision).await?;
    let gate_decision = wait_decision(&harness, &run_id, DecisionKind::Gate).await?;

    let resolved = resolve(
        &harness,
        &gate_decision.decision_id,
        &DecisionResolution {
            resolution: Resolution::Reject,
            note: None,
            model: None,
            role: None,
            edit_definition: None,
        },
    )?;
    ensure!(resolved, "gate decision was not open");
    harness.wait_step_state(&run_id, "approve", StepState::Failed).await?;
    harness.wait_step_state(&run_id, "ship", StepState::Skipped).await?;
    let recovery = wait_decision(&harness, &run_id, DecisionKind::Recovery).await?;
    ensure!(
        decision_state(&harness, &gate_decision.decision_id)?.is_some_and(|state| state == DecisionState::Applied),
        "gate decision never applied"
    );

    let resolved = resolve(
        &harness,
        &recovery.decision_id,
        &DecisionResolution {
            resolution: Resolution::Rerun,
            note: None,
            model: None,
            role: None,
            edit_definition: None,
        },
    )?;
    ensure!(resolved, "recovery decision was not open");
    let reopened = wait_decision(&harness, &run_id, DecisionKind::Gate).await?;
    ensure!(reopened.decision_id != gate_decision.decision_id, "gate was not reopened");
    let approved = resolve(
        &harness,
        &reopened.decision_id,
        &DecisionResolution {
            resolution: Resolution::Approve,
            note: None,
            model: None,
            role: None,
            edit_definition: None,
        },
    )?;
    ensure!(approved, "reopened gate was not open");
    let ship = harness.next_dispatch().await?;
    ensure!(ship.step_id == "ship", "released {}", ship.step_id);
    send(&event_tx, ok(&ship, "done"))?;
    harness.wait_run_state(&run_id, RunState::Completed).await?;
    Ok(())
}

#[tokio::test]
async fn runtime_request_joins_queue_and_answer_continues() -> Result<()> {
    let mut harness = Harness::new("request")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let workflow = Workflow {
        steps: vec![step_def("worker", "worker")],
        edges: vec![],
    };
    let run_id = engine.submit(&workflow).context("submit")?;
    connect(&event_tx)?;
    let dispatch = harness.next_dispatch().await?;
    send(&event_tx, ask(&dispatch, "which model?"))?;

    harness.wait_step_state(&run_id, "worker", StepState::AwaitingDecision).await?;
    let decision = wait_decision(&harness, &run_id, DecisionKind::Request).await?;
    ensure!(decision.prompt == "which model?", "request prompt was {}", decision.prompt);
    harness.wait_run_state(&run_id, RunState::AwaitingDecision).await?;
    let exchanges = harness.hub_state.exchanges(&decision.decision_id)?;
    ensure!(
        exchanges.len() == 1 && exchanges[0].author == ExchangeAuthor::Agent && exchanges[0].text == "which model?",
        "exchange was {exchanges:?}"
    );
    harness.no_more_dispatches(Duration::from_millis(200)).await?;

    let resolved = resolve(
        &harness,
        &decision.decision_id,
        &DecisionResolution {
            resolution: Resolution::Answer,
            note: Some("use small".to_owned()),
            model: None,
            role: None,
            edit_definition: None,
        },
    )?;
    ensure!(resolved, "request decision was not open");
    let resumed = harness.next_dispatch().await?;
    ensure!(resumed.step_id == "worker", "resumed {}", resumed.step_id);
    let context = resumed.context.clone().context("resumed dispatch lacked context")?;
    ensure!(
        context.contains("agent: which model?") && context.contains("operator: use small"),
        "context was {context}"
    );
    send(&event_tx, ok(&resumed, "done"))?;

    harness.wait_run_state(&run_id, RunState::Completed).await?;
    ensure!(
        decision_state(&harness, &decision.decision_id)?.is_some_and(|state| state == DecisionState::Applied),
        "decision never applied"
    );
    Ok(())
}

#[tokio::test]
async fn reframe_re_presents_with_note_and_history() -> Result<()> {
    let mut harness = Harness::new("reframe")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let workflow = Workflow {
        steps: vec![step_def("worker", "worker")],
        edges: vec![],
    };
    let run_id = engine.submit(&workflow).context("submit")?;
    connect(&event_tx)?;
    let dispatch = harness.next_dispatch().await?;
    send(&event_tx, ask(&dispatch, "which model?"))?;
    harness.wait_step_state(&run_id, "worker", StepState::AwaitingDecision).await?;
    let decision = wait_decision(&harness, &run_id, DecisionKind::Request).await?;

    harness
        .hub_state
        .add_exchange(&decision.decision_id, ExchangeAuthor::Operator, "scope: small only")?;
    let resumed = harness.next_dispatch().await?;
    ensure!(resumed.step_id == "worker", "reframe resumed {}", resumed.step_id);
    let context = resumed.context.clone().context("reframe dispatch lacked context")?;
    ensure!(
        context.contains("agent: which model?") && context.contains("operator: scope: small only"),
        "context was {context}"
    );

    send(&event_tx, ask(&resumed, "and which variant?"))?;
    harness.wait_step_state(&run_id, "worker", StepState::AwaitingDecision).await?;
    let re = harness.hub_state.decision(&decision.decision_id)?.context("decision vanished")?;
    ensure!(re.state == DecisionState::Open, "decision closed after reframe");
    ensure!(re.prompt == "and which variant?", "prompt was {}", re.prompt);
    let exchanges = harness.hub_state.exchanges(&decision.decision_id)?;
    ensure!(exchanges.len() == 3, "exchange had {} turns", exchanges.len());
    ensure!(
        exchanges[2].author == ExchangeAuthor::Agent && exchanges[2].text == "and which variant?",
        "third turn was {:?}",
        exchanges[2]
    );

    let resolved = resolve(
        &harness,
        &decision.decision_id,
        &DecisionResolution {
            resolution: Resolution::Answer,
            note: Some("variant B".to_owned()),
            model: None,
            role: None,
            edit_definition: None,
        },
    )?;
    ensure!(resolved, "request decision was not open");
    let resumed = harness.next_dispatch().await?;
    ensure!(resumed.step_id == "worker", "answered resumed {}", resumed.step_id);
    let context = resumed.context.clone().context("answered dispatch lacked context")?;
    ensure!(context.contains("operator: variant B"), "context was {context}");
    send(&event_tx, ok(&resumed, "done"))?;
    harness.wait_run_state(&run_id, RunState::Completed).await?;
    Ok(())
}

#[tokio::test]
async fn restart_preserves_open_decisions() -> Result<()> {
    let mut harness = Harness::new("restart-hitl")?;
    let workflow = Workflow {
        steps: vec![step_def("draft", "draft"), gate_def("approve", "approve?"), step_def("ship", "ship")],
        edges: vec![dep("draft", "approve"), dep("approve", "ship")],
    };
    let (engine, event_tx, engine_task) = harness.build_engine(2)?;
    let run_id = engine.submit(&workflow).context("submit")?;
    connect(&event_tx)?;
    let draft = harness.next_dispatch().await?;
    send(&event_tx, ok(&draft, "drafted"))?;
    harness.wait_step_state(&run_id, "approve", StepState::AwaitingDecision).await?;
    let decision = wait_decision(&harness, &run_id, DecisionKind::Gate).await?;

    engine_task.abort();
    drop(engine);
    drop(event_tx);

    let (_engine, event_tx, _engine_task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    let re = harness.hub_state.decision(&decision.decision_id)?.context("decision vanished")?;
    ensure!(re.state == DecisionState::Open, "decision state after restart was {:?}", re.state);
    harness.no_more_dispatches(Duration::from_millis(200)).await?;

    let resolved = resolve(
        &harness,
        &decision.decision_id,
        &DecisionResolution {
            resolution: Resolution::Approve,
            note: None,
            model: None,
            role: None,
            edit_definition: None,
        },
    )?;
    ensure!(resolved, "gate decision was not open after restart");
    let ship = harness.next_dispatch().await?;
    ensure!(ship.step_id == "ship", "approve after restart released {}", ship.step_id);
    send(&event_tx, ok(&ship, "done"))?;
    harness.wait_run_state(&run_id, RunState::Completed).await?;
    Ok(())
}

#[tokio::test]
async fn restart_applies_resolved_gate_decision() -> Result<()> {
    let mut harness = Harness::new("restart-resolved-gate")?;
    let workflow = Workflow {
        steps: vec![gate_def("gate", "approve?"), step_def("ship", "ship")],
        edges: vec![dep("gate", "ship")],
    };
    let (engine, event_tx, task) = harness.build_engine(2)?;
    let run_id = engine.submit(&workflow)?;
    let decision = wait_decision(&harness, &run_id, DecisionKind::Gate).await?;
    task.abort();
    let _ = task.await;
    drop(engine);
    drop(event_tx);
    ensure!(
        resolve(
            &harness,
            &decision.decision_id,
            &DecisionResolution {
                resolution: Resolution::Approve,
                note: Some("approved".to_owned()),
                model: None,
                role: None,
                edit_definition: None,
            }
        )?,
        "decision not resolved"
    );
    let (_engine, event_tx, _task) = harness.build_engine(2)?;
    connect(&event_tx)?;
    let ship = harness.next_dispatch().await?;
    ensure!(ship.step_id == "ship" && ship.context.as_deref() == Some("approved"), "wrong dispatch {ship:?}");
    send(&event_tx, ok(&ship, "done"))?;
    harness.wait_run_state(&run_id, RunState::Completed).await?;
    Ok(())
}

#[tokio::test]
async fn gate_with_unmet_minimum_is_skipped_not_asked() -> Result<()> {
    let mut harness = Harness::new("gate-skipped")?;
    let (engine, event_tx, _engine_task) = harness.build_engine(2)?;
    let mut fragile = step_def("alpha", "alpha");
    fragile.max_attempts = Some(1);
    let workflow = Workflow {
        steps: vec![fragile, gate_def("approve", "approve?"), step_def("ship", "ship")],
        edges: vec![dep("alpha", "approve"), dep("approve", "ship")],
    };
    let run_id = engine.submit(&workflow).context("submit")?;
    connect(&event_tx)?;
    let alpha = harness.next_dispatch().await?;
    send(&event_tx, crash(&alpha, "hard down"))?;

    harness.wait_run_state(&run_id, RunState::AwaitingDecision).await?;
    harness.wait_step_state(&run_id, "approve", StepState::Skipped).await?;
    let decisions = harness.hub_state.open_decisions(&run_id)?;
    ensure!(
        decisions.len() == 1 && decisions[0].kind == DecisionKind::Recovery,
        "open decisions were {decisions:?}"
    );
    Ok(())
}
