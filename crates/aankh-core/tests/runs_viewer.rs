use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use futures_util::SinkExt;
use futures_util::StreamExt;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use aankh_core::hub_state::HubState;
use aankh_core::hub_state::db_path;
use aankh_core::identity::NodeKey;
use aankh_core::roster::RosterStore;
use aankh_core::run::DecisionKind;
use aankh_core::run::ExchangeAuthor;
use aankh_core::run::RunEngine;
use aankh_core::run::RunEngineConfig;
use aankh_core::run::RunState;
use aankh_core::run::StepOrigin;
use aankh_core::run::StepRecord;
use aankh_core::run::StepState;
use aankh_core::wire::hub;
use aankh_core::wire::tls;
use aankh_core::workflow::StepDef;
use aankh_core::workflow::StepKind;
use aankh_core::workflow::Workflow;

use aankh_protocol::Auth;
use aankh_protocol::Envelope;
use aankh_protocol::Hello;
use aankh_protocol::Message;
use aankh_protocol::PROTOCOL_VERSION;
use aankh_protocol::RefusalCode;
use aankh_protocol::Role;
use aankh_protocol::RosterEntry;
use aankh_protocol::SeqState;
use aankh_protocol::challenge_sign_bytes;
use aankh_protocol::cockpit::HitlReframe;
use aankh_protocol::cockpit::HitlResolve;
use aankh_protocol::cockpit::LoopBudget;
use aankh_protocol::cockpit::RunsSnapshot;
use aankh_protocol::hello_sign_bytes;

const TEST_TIMEOUT: Duration = Duration::from_secs(20);

fn scratch_dir(name: &str) -> Result<PathBuf> {
    let dir = std::env::temp_dir().join(format!("aankh-runs-viewer-{name}-{}", std::process::id()));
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

fn operator_entry(key: &NodeKey, name: &str) -> RosterEntry {
    RosterEntry {
        role: Role::Operator,
        ..entry(key, name)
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

async fn start_hub(roster: Arc<RosterStore>, hub_key: &NodeKey, hub_state: Arc<HubState>) -> Result<String> {
    let port = free_port()?;
    let listener = TcpListener::bind(("127.0.0.1", port)).await.context("bind hub listener")?;
    let identity = hub::HubIdentity {
        node_id: hub_key.node_id(),
        epoch: hub::INITIAL_EPOCH,
        key: hub_key.clone(),
        storage_address: None,
    };
    let (dispatch_tx, dispatch_rx) = mpsc::channel(128);
    let (event_tx, event_rx) = mpsc::channel(128);
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let _event_rx = event_rx;
        let _dispatch_tx = dispatch_tx;
        let _shutdown_tx = shutdown_tx;
        let _ = hub::serve_with_listener(listener, roster, identity, hub_state, dispatch_rx, event_tx, shutdown_rx).await;
    });
    Ok(tls::format_address(&format!("127.0.0.1:{port}"), &hub_key.public_hex()))
}

async fn send_frame<S>(ws: &mut WebSocketStream<S>, seq: &mut SeqState, node_id: &str, payload: Message) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let envelope = Envelope {
        epoch: 0,
        node_id: node_id.to_owned(),
        seq: seq.next_seq(),
        ack: seq.ack(),
        payload,
    };
    let text = serde_json::to_string(&envelope).context("encode viewer frame")?;
    ws.send(WsMessage::from(text)).await.context("send viewer frame")?;
    ws.flush().await.context("flush viewer frame")?;
    Ok(())
}

async fn recv_frame<S>(ws: &mut WebSocketStream<S>) -> Result<Message>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let frame = ws.next().await.context("viewer frame")?;
            let frame = frame.context("viewer stream")?;
            let WsMessage::Text(data) = frame else { continue };
            let envelope: Envelope = serde_json::from_str(data.as_ref()).context("decode viewer envelope")?;
            return Ok(envelope.payload);
        }
    })
    .await
    .context("viewer timed out waiting for a frame")?
}

async fn connect_node(hub_address: &str, key: &NodeKey, name: &str, viewer: bool) -> Result<(tls::ClientStream, SeqState)> {
    let mut ws = tls::connect(hub_address, None).await.context("connect hub")?;
    let mut seq = SeqState::default();
    let node_id = key.node_id();
    let mut hello = Hello {
        protocol_version: PROTOCOL_VERSION,
        node_id: node_id.clone(),
        public_key: key.public_hex(),
        name: Some(name.to_owned()),
        tags: vec![],
        viewer,
        signature: String::new(),
    };
    let signature = key.sign(&hello_sign_bytes(&hello));
    hello.signature = aankh_protocol::hex::encode(&signature.to_bytes());
    send_frame(&mut ws, &mut seq, &node_id, Message::Hello(hello)).await?;
    let Message::Challenge(challenge) = recv_frame(&mut ws).await? else {
        anyhow::bail!("handshake: expected a challenge");
    };
    let challenge_signature = key.sign(&challenge_sign_bytes(&node_id, &challenge.nonce));
    let auth = Auth {
        signature: aankh_protocol::hex::encode(&challenge_signature.to_bytes()),
    };
    send_frame(&mut ws, &mut seq, &node_id, Message::Auth(auth)).await?;
    let Message::Welcome(_welcome) = recv_frame(&mut ws).await? else {
        anyhow::bail!("handshake: expected a welcome");
    };
    Ok((ws, seq))
}

async fn recv_runs<S>(ws: &mut WebSocketStream<S>) -> Result<RunsSnapshot>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        match recv_frame(ws).await? {
            Message::RunsSnapshot(snapshot) => return Ok(snapshot),
            Message::CockpitNodeStatus(_) | Message::RosterUpdate(_) => {}
            other => anyhow::bail!("unexpected viewer frame {other:?}"),
        }
    }
}

async fn recv_hitl_outcome<S>(ws: &mut WebSocketStream<S>) -> Result<Message>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        match recv_frame(ws).await? {
            outcome @ (Message::HitlResolved(_) | Message::HitlReframed(_) | Message::HitlRejected(_)) => return Ok(outcome),
            Message::RunsSnapshot(_) | Message::CockpitNodeStatus(_) | Message::RosterUpdate(_) => {}
            other => anyhow::bail!("unexpected viewer frame {other:?}"),
        }
    }
}

fn gate_workflow() -> Workflow {
    Workflow {
        steps: vec![StepDef {
            id: "gate".to_owned(),
            kind: StepKind::Hitl,
            prompt: "ship it?".to_owned(),
            model: None,
            role: None,
            pin: None,
            max_attempts: None,
            cap: None,
        }],
        edges: vec![],
    }
}

#[tokio::test]
async fn runs_snapshot_surfaces_states_budgets_and_decisions() -> Result<()> {
    let root = scratch_dir("runs-snapshot")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let cockpit_key = NodeKey::generate();
    let cockpit_id = cockpit_key.node_id();
    roster.admit(&entry(&hub_key, "hub-rig")).context("self-admit hub")?;
    roster.admit(&operator_entry(&cockpit_key, "cockpit")).context("admit cockpit")?;
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, Arc::clone(&hub_state)).await?;

    let definition = serde_json::to_string(&gate_workflow()).context("serialize definition")?;
    hub_state.insert_run("run-old", &definition, RunState::CompletedWithFailures)?;
    let mut failed = StepRecord::new("gate", StepOrigin::Authored);
    failed.state = StepState::Failed;
    failed.attempts = 3;
    failed.output = Some("boom".to_owned());
    hub_state.upsert_step("run-old", &failed)?;
    let mut queued = StepRecord::new("later", StepOrigin::Authored);
    queued.queued_reason = Some("no nodes are connected".to_owned());
    hub_state.upsert_step("run-old", &queued)?;
    hub_state.save_budgets("run-old", &[(0, 2)])?;
    hub_state.insert_run("run-new", &definition, RunState::AwaitingDecision)?;
    let decision_id = hub_state.open_decision("run-new", Some("gate"), DecisionKind::Gate, "ship it?")?;
    hub_state.add_exchange(&decision_id, ExchangeAuthor::Agent, "need a call")?;

    let (mut ws, mut seq) = connect_node(&hub_address, &cockpit_key, "cockpit", true).await?;
    send_frame(&mut ws, &mut seq, &cockpit_id, Message::RunsRequest).await?;
    let snapshot = recv_runs(&mut ws).await?;
    ensure!(snapshot.runs.len() == 2, "run count: {snapshot:?}");
    let newer = &snapshot.runs[0];
    let older = &snapshot.runs[1];
    ensure!(newer.run_id == "run-new" && newer.state == "awaiting_decision", "newest run first: {newer:?}");
    ensure!(older.run_id == "run-old" && older.state == "completed_with_failures", "older run: {older:?}");
    ensure!(older.definition == definition, "definition round-trip: {older:?}");
    let gate = older.steps.iter().find(|step| step.step_id == "gate").context("gate step missing")?;
    ensure!(
        gate.state == "failed" && gate.attempts == 3 && gate.output.as_deref() == Some("boom") && gate.origin == "authored",
        "gate step: {gate:?}"
    );
    let later = older.steps.iter().find(|step| step.step_id == "later").context("later step missing")?;
    ensure!(
        later.queued_reason.as_deref() == Some("no nodes are connected"),
        "queued reason surfacing: {later:?}"
    );
    ensure!(older.budgets == vec![LoopBudget { edge_index: 0, remaining: 2 }], "loop budgets: {older:?}");
    let decision = snapshot.decisions.first().context("decision missing")?;
    ensure!(decision.decision_id == decision_id, "decision id: {decision:?}");
    ensure!(
        decision.kind == "gate" && decision.state == "open" && decision.prompt == "ship it?",
        "decision fields: {decision:?}"
    );
    ensure!(
        decision.run_id == "run-new" && decision.step_id.as_deref() == Some("gate"),
        "decision linkage: {decision:?}"
    );
    let turn = decision.exchanges.first().context("exchange missing")?;
    ensure!(turn.author == "agent" && turn.text == "need a call" && turn.seq == 1, "exchange: {turn:?}");

    hub_state.update_run_state("run-old", RunState::Cancelled)?;
    let pushed = loop {
        let candidate = recv_runs(&mut ws).await?;
        if candidate.runs.iter().any(|run| run.run_id == "run-old" && run.state == "cancelled") {
            break candidate;
        }
    };
    ensure!(pushed.decisions.len() == 1, "pushed snapshot kept the decision: {pushed:?}");
    Ok(())
}

#[tokio::test]
async fn hitl_resolve_and_reframe_round_trip_over_the_wire() -> Result<()> {
    let root = scratch_dir("hitl-wire")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let cockpit_key = NodeKey::generate();
    let cockpit_id = cockpit_key.node_id();
    roster.admit(&entry(&hub_key, "hub-rig")).context("self-admit hub")?;
    roster.admit(&operator_entry(&cockpit_key, "cockpit")).context("admit cockpit")?;

    let port = free_port()?;
    let listener = TcpListener::bind(("127.0.0.1", port)).await.context("bind hub listener")?;
    let identity = hub::HubIdentity {
        node_id: hub_key.node_id(),
        epoch: hub::INITIAL_EPOCH,
        key: hub_key.clone(),
        storage_address: None,
    };
    let (dispatch_tx, dispatch_rx) = mpsc::channel(128);
    let (event_tx, event_rx) = mpsc::channel(128);
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let hub_state_wire = Arc::clone(&hub_state);
    let config = RunEngineConfig {
        tick: Duration::from_millis(20),
        retry_delay: Duration::from_millis(10),
        orphan_grace: Duration::from_secs(2),
        node_step_cap: 2,
    };
    let engine = Arc::new(RunEngine::new(Arc::clone(&hub_state), config, dispatch_tx).context("build engine")?);
    tokio::spawn(Arc::clone(&engine).run(event_rx));
    tokio::spawn(async move {
        let _shutdown_tx = shutdown_tx;
        let _ = hub::serve_with_listener(listener, roster, identity, hub_state_wire, dispatch_rx, event_tx, shutdown_rx).await;
    });
    let hub_address = tls::format_address(&format!("127.0.0.1:{port}"), &hub_key.public_hex());

    let run_id = engine.submit(&gate_workflow()).context("submit gate run")?;
    let deadline = tokio::time::Instant::now() + TEST_TIMEOUT;
    let decision_id = loop {
        let decisions = hub_state.open_decisions(&run_id).context("scan open decisions")?;
        if let Some(decision) = decisions.first() {
            break decision.decision_id.clone();
        }
        ensure!(tokio::time::Instant::now() < deadline, "no open decision for run {run_id} ever appeared");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    let (mut ws, mut seq) = connect_node(&hub_address, &cockpit_key, "cockpit", true).await?;
    send_frame(&mut ws, &mut seq, &cockpit_id, Message::RunsRequest).await?;
    let snapshot = recv_runs(&mut ws).await?;
    let run = snapshot.runs.iter().find(|run| run.run_id == run_id).context("run missing from snapshot")?;
    ensure!(run.state == "awaiting_decision", "run state: {run:?}");
    let decision = snapshot
        .decisions
        .iter()
        .find(|decision| decision.decision_id == decision_id)
        .context("decision missing from snapshot")?;
    ensure!(decision.kind == "gate" && decision.prompt == "ship it?", "decision: {decision:?}");

    let reframe = HitlReframe {
        decision_id: decision_id.clone(),
        note: "  look again  ".to_owned(),
    };
    send_frame(&mut ws, &mut seq, &cockpit_id, Message::HitlReframe(reframe)).await?;
    let Message::HitlReframed(reframed) = recv_hitl_outcome(&mut ws).await? else {
        anyhow::bail!("expected a reframe ack");
    };
    ensure!(reframed.decision_id == decision_id, "reframe ack: {reframed:?}");
    send_frame(&mut ws, &mut seq, &cockpit_id, Message::RunsRequest).await?;
    let snapshot = recv_runs(&mut ws).await?;
    let decision = snapshot
        .decisions
        .iter()
        .find(|decision| decision.decision_id == decision_id)
        .context("decision vanished after reframe")?;
    let turn = decision.exchanges.last().context("reframe note missing")?;
    ensure!(turn.author == "operator" && turn.text == "look again", "reframe turn: {turn:?}");

    let mismatched = HitlResolve {
        decision_id: decision_id.clone(),
        choice: "rerun".to_owned(),
        note: None,
        model: None,
        role: None,
        definition: None,
    };
    send_frame(&mut ws, &mut seq, &cockpit_id, Message::HitlResolve(mismatched)).await?;
    let Message::HitlRejected(rejected) = recv_hitl_outcome(&mut ws).await? else {
        anyhow::bail!("expected a rejection for the mismatched choice");
    };
    ensure!(
        rejected.decision_id == decision_id && rejected.reason.contains("does not accept choice"),
        "mismatched rejection: {rejected:?}"
    );

    let approve = HitlResolve {
        decision_id: decision_id.clone(),
        choice: "approve".to_owned(),
        note: Some("ship it".to_owned()),
        model: None,
        role: None,
        definition: None,
    };
    send_frame(&mut ws, &mut seq, &cockpit_id, Message::HitlResolve(approve)).await?;
    let Message::HitlResolved(resolved) = recv_hitl_outcome(&mut ws).await? else {
        anyhow::bail!("expected a resolve ack");
    };
    ensure!(resolved.decision_id == decision_id, "resolve ack: {resolved:?}");

    let completed = wait_until(
        || {
            hub_state
                .load_run(&run_id)
                .is_ok_and(|loaded| loaded.is_some_and(|loaded| loaded.record.state == RunState::Completed))
        },
        TEST_TIMEOUT,
    )
    .await;
    ensure!(completed, "run never completed after the wire resolve");

    let twice = HitlResolve {
        decision_id: decision_id.clone(),
        choice: "approve".to_owned(),
        note: None,
        model: None,
        role: None,
        definition: None,
    };
    send_frame(&mut ws, &mut seq, &cockpit_id, Message::HitlResolve(twice)).await?;
    let Message::HitlRejected(rejected) = recv_hitl_outcome(&mut ws).await? else {
        anyhow::bail!("expected a rejection for the double resolve");
    };
    ensure!(rejected.reason.contains("not open"), "double resolve rejection: {rejected:?}");
    Ok(())
}

#[tokio::test]
async fn non_viewer_is_refused_runs_and_hitl_frames() -> Result<()> {
    let root = scratch_dir("viewer-gate")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let node_key = NodeKey::generate();
    let node_id = node_key.node_id();
    roster.admit(&entry(&hub_key, "hub-rig")).context("self-admit hub")?;
    roster.admit(&entry(&node_key, "rig-b")).context("admit node")?;
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, hub_state).await?;

    let frames = [
        Message::RunsRequest,
        Message::HitlResolve(HitlResolve {
            decision_id: "d1".to_owned(),
            choice: "approve".to_owned(),
            note: None,
            model: None,
            role: None,
            definition: None,
        }),
        Message::HitlReframe(HitlReframe {
            decision_id: "d1".to_owned(),
            note: "hi".to_owned(),
        }),
    ];
    for payload in frames {
        let (mut ws, mut seq) = connect_node(&hub_address, &node_key, "rig-b", false).await?;
        send_frame(&mut ws, &mut seq, &node_id, payload).await?;
        let Message::Refused(refused) = recv_frame(&mut ws).await? else {
            anyhow::bail!("expected a refusal for the viewer-only frame");
        };
        ensure!(refused.code == RefusalCode::NotAuthorized, "refusal code: {refused:?}");
    }
    Ok(())
}
