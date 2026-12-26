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
use tokio_tungstenite::accept_async;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use aankh_core::hub_state::HubState;
use aankh_core::hub_state::db_path;
use aankh_core::identity::NodeKey;
use aankh_core::outbox::DEST_HUB;
use aankh_core::outbox::KIND_TELEMETRY;
use aankh_core::outbox::Outbox;
use aankh_core::outbox::OutboxConfig;
use aankh_core::roster::RosterStore;
use aankh_core::run::StepExecution;
use aankh_core::run::StepFuture;
use aankh_core::run::StepRequest;
use aankh_core::run::StepRunner;
use aankh_core::telemetry;
use aankh_core::wire::admin;
use aankh_core::wire::hub;
use aankh_core::wire::node;
use aankh_protocol::telemetry::OsSnapshot;
use aankh_protocol::telemetry::SamplePayload;

use aankh_protocol::Admit;
use aankh_protocol::Auth;
use aankh_protocol::Challenge;
use aankh_protocol::Envelope;
use aankh_protocol::Hello;
use aankh_protocol::Message;
use aankh_protocol::PROTOCOL_VERSION;
use aankh_protocol::RefusalCode;
use aankh_protocol::Revoke;
use aankh_protocol::RosterEntry;
use aankh_protocol::RosterOutcome;
use aankh_protocol::RosterUpdate;
use aankh_protocol::SeqState;
use aankh_protocol::StoragePressure;
use aankh_protocol::TelemetryBatch;
use aankh_protocol::TelemetrySample;
use aankh_protocol::Welcome;
use aankh_protocol::WorkflowSubmit;
use aankh_protocol::challenge_sign_bytes;
use aankh_protocol::cockpit::CockpitTelemetry;
use aankh_protocol::cockpit::LabMapping;
use aankh_protocol::cockpit::LabMappingEntry;
use aankh_protocol::cockpit::LabMigration;
use aankh_protocol::cockpit::LabUpdate;
use aankh_protocol::hello_sign_bytes;
use adapter::contract::now_ms;

const TEST_TIMEOUT: Duration = Duration::from_secs(20);

const ROGUE_ID: &str = "0000000000000000000000000000dead";

fn scratch_dir(name: &str) -> Result<PathBuf> {
    let dir = std::env::temp_dir().join(format!("aankh-wire-{name}-{}", std::process::id()));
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

fn test_outbox() -> Result<Arc<Outbox>> {
    let config = OutboxConfig {
        ram_bytes: 1 << 20,
        disk_bytes: 1 << 20,
    };
    let outbox = Outbox::open(std::path::Path::new(":memory:"), config).context("open test outbox")?;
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
            gpus: vec![],
        },
        engines: vec![],
    };
    serde_json::to_string(&payload).unwrap_or_default()
}

fn batch_from(outbox: &Outbox) -> Result<TelemetryBatch> {
    let rows = outbox.pending(DEST_HUB, KIND_TELEMETRY, 16)?;
    Ok(TelemetryBatch {
        samples: rows.into_iter().map(|(seq, payload)| TelemetrySample { seq, payload }).collect(),
    })
}

async fn start_hub(roster: Arc<RosterStore>, hub_key: &NodeKey, hub_state: Arc<HubState>) -> Result<String> {
    let port = free_port()?;
    let listener = TcpListener::bind(("127.0.0.1", port)).await.context("bind hub listener")?;
    let identity = hub::HubIdentity {
        node_id: hub_key.node_id(),
        epoch: hub::INITIAL_EPOCH,
    };
    let (dispatch_tx, dispatch_rx) = mpsc::unbounded_channel();
    let (event_tx, _event_rx) = mpsc::unbounded_channel();
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let _dispatch_tx = dispatch_tx;
        let _shutdown_tx = shutdown_tx;
        let _ = hub::serve_with_listener(listener, roster, identity, hub_state, dispatch_rx, event_tx, shutdown_rx).await;
    });
    Ok(format!("ws://127.0.0.1:{port}"))
}

fn spawn_node(hub_address: &str, key: NodeKey, name: &str, outbox: Arc<Outbox>, outgoing: mpsc::Receiver<TelemetryBatch>) -> Arc<node::NodeState> {
    let state = Arc::new(node::NodeState::default());
    let config = node::NodeClientConfig {
        hub_address: hub_address.to_owned(),
        storage_address: None,
        node_key: key,
        name: Some(name.to_owned()),
        tags: vec!["test".to_owned()],
        weights: None,
        pressure: None,
    };
    let runner: StepRunner = Arc::new(|_request: StepRequest| -> StepFuture { Box::pin(async { StepExecution::success("unused") }) });
    tokio::spawn(node::run(config, Arc::clone(&state), outbox, outgoing, runner));
    state
}

async fn raw_hello_refusal(hub_address: &str, hello: Hello) -> Option<RefusalCode> {
    let (mut ws, _response) = connect_async::<&str>(hub_address).await.ok()?;
    let node_id = hello.node_id.clone();
    let mut seq = SeqState::default();
    let envelope = Envelope {
        epoch: 0,
        node_id,
        seq: seq.next_seq(),
        ack: seq.ack(),
        payload: Message::Hello(hello),
    };
    let text = serde_json::to_string(&envelope).ok()?;
    ws.send(WsMessage::from(text)).await.ok()?;
    ws.flush().await.ok()?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(frame) = ws.next().await {
            let Ok(frame) = frame else { continue };
            let WsMessage::Text(data) = frame else { continue };
            let envelope: Envelope = serde_json::from_str(data.as_ref()).ok()?;
            if let Message::Refused(refused) = envelope.payload {
                return Some(refused.code);
            }
        }
        None
    })
    .await
    .ok()?
}

#[tokio::test]
async fn admitted_node_welcomes_with_full_roster() -> Result<()> {
    let root = scratch_dir("welcome")?;
    let roster = open_roster(&root)?;
    let hub_key = NodeKey::generate();
    let node_key = NodeKey::generate();
    let node_id = node_key.node_id();
    roster.admit(&entry(&hub_key, "hub-rig")).context("self-admit hub")?;
    roster.admit(&entry(&node_key, "rig-2")).context("admit node")?;
    let hub_state = open_hub_state(&root)?;
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, hub_state).await?;
    let (_tx, rx) = mpsc::channel(8);
    let state = spawn_node(&hub_address, node_key, "rig-2", test_outbox()?, rx);

    let established = wait_until(|| state.epoch() == hub::INITIAL_EPOCH, TEST_TIMEOUT).await;
    ensure!(established, "node never welcomed: refusal {:?}", state.last_refusal());
    let seen = state.roster();
    ensure!(seen.len() == 2, "welcome roster: {seen:?}");
    ensure!(seen.iter().any(|e| e.node_id == node_id), "own entry missing: {seen:?}");
    Ok(())
}

#[tokio::test]
async fn roster_update_propagates_to_connected_nodes() -> Result<()> {
    let root = scratch_dir("propagation")?;
    let roster = open_roster(&root)?;
    let hub_key = NodeKey::generate();
    let rig1_key = NodeKey::generate();
    let rig2_key = NodeKey::generate();
    let rig2_id = rig2_key.node_id();
    roster.admit(&entry(&hub_key, "hub-rig")).context("self-admit hub")?;
    roster.admit(&entry(&rig1_key, "rig-1")).context("admit rig-1")?;
    let hub_state = open_hub_state(&root)?;
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, hub_state).await?;
    let (_tx, rx) = mpsc::channel(8);
    let state = spawn_node(&hub_address, rig1_key, "rig-1", test_outbox()?, rx);

    let established = wait_until(|| state.epoch() == hub::INITIAL_EPOCH, TEST_TIMEOUT).await;
    ensure!(established, "rig-1 never welcomed: refusal {:?}", state.last_refusal());

    roster.admit(&entry(&rig2_key, "rig-2")).context("admit rig-2")?;
    let propagated = wait_until(|| state.roster().iter().any(|e| e.node_id == rig2_id), TEST_TIMEOUT).await;
    ensure!(propagated, "rig-2 never propagated: {:?}", state.roster());
    Ok(())
}

#[tokio::test]
async fn revocation_propagates_and_kicks_the_live_node() -> Result<()> {
    let root = scratch_dir("revocation")?;
    let roster = open_roster(&root)?;
    let hub_key = NodeKey::generate();
    let rig1_key = NodeKey::generate();
    let rig2_key = NodeKey::generate();
    let rig2_id = rig2_key.node_id();
    for (key, name) in [(&hub_key, "hub-rig"), (&rig1_key, "rig-1"), (&rig2_key, "rig-2")] {
        roster.admit(&entry(key, name)).with_context(|| format!("admit {name}"))?;
    }
    let hub_state = open_hub_state(&root)?;
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, hub_state).await?;
    let (_tx1, rx1) = mpsc::channel(8);
    let state1 = spawn_node(&hub_address, rig1_key, "rig-1", test_outbox()?, rx1);
    let (_tx2, rx2) = mpsc::channel(8);
    let state2 = spawn_node(&hub_address, rig2_key, "rig-2", test_outbox()?, rx2);
    let both = wait_until(|| state1.epoch() == hub::INITIAL_EPOCH && state2.epoch() == hub::INITIAL_EPOCH, TEST_TIMEOUT).await;
    ensure!(both, "nodes never welcomed: {:?} {:?}", state1.last_refusal(), state2.last_refusal());

    let revoked = roster.revoke(&rig2_id).context("revoke rig-2")?;
    ensure!(revoked, "revoking an admitted node must report a change");

    let pruned = wait_until(|| !state1.roster().iter().any(|e| e.node_id == rig2_id), TEST_TIMEOUT).await;
    ensure!(pruned, "rig-1 never pruned rig-2: {:?}", state1.roster());
    let re_refused = wait_until(|| state2.last_refusal() == Some(RefusalCode::NotAdmitted), TEST_TIMEOUT).await;
    ensure!(re_refused, "revoked node never re-refused: {:?}", state2.last_refusal());
    Ok(())
}

#[tokio::test]
async fn spoofed_peers_are_refused() -> Result<()> {
    let root = scratch_dir("spoof")?;
    let roster = open_roster(&root)?;
    let hub_key = NodeKey::generate();
    let victim_key = NodeKey::generate();
    let attacker_key = NodeKey::generate();
    roster.admit(&entry(&hub_key, "hub-rig")).context("self-admit hub")?;
    roster.admit(&entry(&victim_key, "victim")).context("admit victim")?;
    let hub_state = open_hub_state(&root)?;
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, hub_state).await?;

    let mut hello = Hello {
        protocol_version: PROTOCOL_VERSION,
        node_id: victim_key.node_id(),
        public_key: victim_key.public_hex(),
        name: Some("spoof".to_owned()),
        tags: vec![],
        viewer: false,
        signature: String::new(),
    };
    let signature = attacker_key.sign(&hello_sign_bytes(&hello));
    hello.signature = aankh_protocol::hex::encode(&signature.to_bytes());
    let refusal = raw_hello_refusal(&hub_address, hello).await;
    ensure!(
        refusal == Some(RefusalCode::BadSignature),
        "forged hello signature must be refused: {refusal:?}"
    );

    let mut hello = Hello {
        protocol_version: PROTOCOL_VERSION,
        node_id: victim_key.node_id(),
        public_key: attacker_key.public_hex(),
        name: Some("spoof".to_owned()),
        tags: vec![],
        viewer: false,
        signature: String::new(),
    };
    let signature = attacker_key.sign(&hello_sign_bytes(&hello));
    hello.signature = aankh_protocol::hex::encode(&signature.to_bytes());
    let refusal = raw_hello_refusal(&hub_address, hello).await;
    ensure!(refusal == Some(RefusalCode::KeyMismatch), "key/node_id mismatch must be refused: {refusal:?}");
    Ok(())
}

#[tokio::test]
async fn unadmitted_node_is_discovery_only() -> Result<()> {
    let root = scratch_dir("discovery")?;
    let roster = open_roster(&root)?;
    let hub_key = NodeKey::generate();
    let outsider_key = NodeKey::generate();
    roster.admit(&entry(&hub_key, "hub-rig")).context("self-admit hub")?;
    let hub_state = open_hub_state(&root)?;
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, hub_state).await?;
    let (_tx, rx) = mpsc::channel(8);
    let state = spawn_node(&hub_address, outsider_key, "outsider", test_outbox()?, rx);

    let refused = wait_until(|| state.last_refusal() == Some(RefusalCode::NotAdmitted), TEST_TIMEOUT).await;
    ensure!(refused, "outsider never refused: {:?}", state.last_refusal());
    ensure!(state.roster().is_empty(), "outsider must not receive a roster: {:?}", state.roster());
    ensure!(state.epoch() == 0, "outsider must not learn an epoch");
    Ok(())
}

#[tokio::test]
async fn version_mismatch_is_refused() -> Result<()> {
    let root = scratch_dir("version")?;
    let roster = open_roster(&root)?;
    let hub_key = NodeKey::generate();
    let node_key = NodeKey::generate();
    roster.admit(&entry(&hub_key, "hub-rig")).context("self-admit hub")?;
    roster.admit(&entry(&node_key, "rig-2")).context("admit node")?;
    let hub_state = open_hub_state(&root)?;
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, hub_state).await?;

    let mut hello = Hello {
        protocol_version: (2 << 16) | 1,
        node_id: node_key.node_id(),
        public_key: node_key.public_hex(),
        name: Some("future".to_owned()),
        tags: vec![],
        viewer: false,
        signature: String::new(),
    };
    let signature = node_key.sign(&hello_sign_bytes(&hello));
    hello.signature = aankh_protocol::hex::encode(&signature.to_bytes());
    let refusal = raw_hello_refusal(&hub_address, hello).await;
    ensure!(
        refusal == Some(RefusalCode::VersionMismatch),
        "future major version must be refused: {refusal:?}"
    );
    Ok(())
}

#[tokio::test]
async fn stale_epoch_hub_frames_are_rejected() -> Result<()> {
    let port = free_port()?;
    let listener = TcpListener::bind(("127.0.0.1", port)).await.context("bind fake hub")?;
    let hub_address = format!("ws://127.0.0.1:{port}");
    let hub_key = NodeKey::generate();
    let (obs_tx, mut obs_rx) = mpsc::channel(4);
    tokio::spawn(async move {
        let Ok((stream, _peer)) = listener.accept().await else {
            return;
        };
        tokio::spawn(async move {
            let Ok(mut ws) = accept_async(stream).await else {
                return;
            };
            if recv_raw(&mut ws).await.is_none() {
                return;
            }
            send_raw(&mut ws, 5, "fake-hub", 1, Message::Challenge(Challenge { nonce: "00".repeat(32) })).await;
            if recv_raw(&mut ws).await.is_none() {
                return;
            }
            send_raw(
                &mut ws,
                5,
                "fake-hub",
                2,
                Message::Welcome(Welcome {
                    roster: vec![entry(&hub_key, "hub-rig")],
                }),
            )
            .await;
            let rogue = RosterEntry {
                node_id: ROGUE_ID.to_owned(),
                public_key: "00".repeat(32),
                name: Some("rogue".to_owned()),
                tags: vec![],
            };
            send_raw(
                &mut ws,
                3,
                "fake-hub",
                3,
                Message::RosterUpdate(RosterUpdate {
                    added: vec![rogue],
                    revoked: vec![],
                }),
            )
            .await;
            let dropped = recv_raw(&mut ws).await.is_none();
            let _ = obs_tx.send(dropped).await;
        });
    });
    let node_key = NodeKey::generate();
    let (_tx, rx) = mpsc::channel(8);
    let state = spawn_node(&hub_address, node_key, "rig-x", test_outbox()?, rx);

    let stale = wait_until(|| state.stale_rejections() >= 1, TEST_TIMEOUT).await;
    ensure!(stale, "stale-epoch frame was not rejected");
    let seen = state.roster();
    ensure!(seen.iter().all(|e| e.node_id != ROGUE_ID), "rogue entry must not be applied: {seen:?}");
    ensure!(state.epoch() == 5, "epoch must come from the welcome");
    let dropped = tokio::time::timeout(Duration::from_secs(5), obs_rx.recv()).await.ok().flatten();
    ensure!(dropped == Some(true), "the node must drop the session with a stale-epoch hub: {dropped:?}");
    Ok(())
}

async fn recv_raw<S>(ws: &mut WebSocketStream<S>) -> Option<Envelope>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    while let Some(frame) = ws.next().await {
        let Ok(frame) = frame else { continue };
        let WsMessage::Text(data) = frame else { continue };
        if let Ok(envelope) = serde_json::from_str::<Envelope>(data.as_ref()) {
            return Some(envelope);
        }
    }
    None
}

async fn send_raw<S>(ws: &mut WebSocketStream<S>, epoch: u64, node_id: &str, seq: u64, payload: Message)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let envelope = Envelope {
        epoch,
        node_id: node_id.to_owned(),
        seq,
        ack: None,
        payload,
    };
    let Ok(text) = serde_json::to_string(&envelope) else {
        return;
    };
    let _ = ws.send(WsMessage::from(text)).await;
    let _ = ws.flush().await;
}

#[tokio::test]
async fn two_nodes_push_telemetry_to_hub() -> Result<()> {
    let root = scratch_dir("telemetry-demo")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let rig1_key = NodeKey::generate();
    let rig2_key = NodeKey::generate();
    let rig1_id = rig1_key.node_id();
    let rig2_id = rig2_key.node_id();
    for (key, name) in [(&hub_key, "hub-rig"), (&rig1_key, "rig-1"), (&rig2_key, "rig-2")] {
        roster.admit(&entry(key, name)).with_context(|| format!("admit {name}"))?;
    }
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, Arc::clone(&hub_state)).await?;

    let outbox1 = test_outbox()?;
    let (tx1, rx1) = mpsc::channel(8);
    let state1 = spawn_node(&hub_address, rig1_key, "rig-1", Arc::clone(&outbox1), rx1);
    let outbox2 = test_outbox()?;
    let (tx2, rx2) = mpsc::channel(8);
    let state2 = spawn_node(&hub_address, rig2_key, "rig-2", Arc::clone(&outbox2), rx2);
    let both = wait_until(|| state1.epoch() == hub::INITIAL_EPOCH && state2.epoch() == hub::INITIAL_EPOCH, TEST_TIMEOUT).await;
    ensure!(both, "nodes never welcomed: {:?} {:?}", state1.last_refusal(), state2.last_refusal());

    outbox1.push(DEST_HUB, KIND_TELEMETRY, sample_payload(1_000, 10.0))?;
    outbox1.push(DEST_HUB, KIND_TELEMETRY, sample_payload(2_000, 20.0))?;
    outbox1.commit()?;
    let batch1 = batch_from(&outbox1)?;
    tx1.send(batch1).await.context("send rig-1 batch")?;
    outbox2.push(DEST_HUB, KIND_TELEMETRY, sample_payload(3_000, 30.0))?;
    outbox2.commit()?;
    let batch2 = batch_from(&outbox2)?;
    tx2.send(batch2).await.context("send rig-2 batch")?;

    let drained = wait_until(
        || {
            outbox1.pending(DEST_HUB, KIND_TELEMETRY, 16).is_ok_and(|rows| rows.is_empty())
                && outbox2.pending(DEST_HUB, KIND_TELEMETRY, 16).is_ok_and(|rows| rows.is_empty())
        },
        TEST_TIMEOUT,
    )
    .await;
    ensure!(drained, "the outboxes never drained by hub acks");

    let recent = hub_state.recent_samples(16)?;
    let rig1_count = recent.iter().filter(|(node_id, ..)| *node_id == rig1_id).count();
    let rig2_count = recent.iter().filter(|(node_id, ..)| *node_id == rig2_id).count();
    ensure!(
        rig1_count == 2 && rig2_count == 1,
        "hub storage attribution: rig-1={rig1_count}, rig-2={rig2_count}"
    );
    Ok(())
}

#[tokio::test]
async fn telemetry_backfills_after_reconnect_without_losing_history() -> Result<()> {
    let root = scratch_dir("backfill")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let rig_key = NodeKey::generate();
    let rig_id = rig_key.node_id();
    roster.admit(&entry(&hub_key, "hub-rig")).context("self-admit hub")?;
    roster.admit(&entry(&rig_key, "rig-b")).context("admit rig-b")?;

    let port = free_port()?;
    let hub_address = format!("ws://127.0.0.1:{port}");
    let outbox = test_outbox()?;
    let (tx, rx) = mpsc::channel(8);
    let state = spawn_node(&hub_address, rig_key, "rig-b", Arc::clone(&outbox), rx);
    for (ts, cpu) in [(1_000, 10.0), (2_000, 20.0), (3_000, 30.0)] {
        outbox.push(DEST_HUB, KIND_TELEMETRY, sample_payload(ts, cpu))?;
    }
    outbox.commit()?;
    tokio::spawn(telemetry::push_loop(
        Arc::clone(&outbox),
        tx.clone(),
        Duration::from_millis(50),
        Duration::from_millis(100),
    ));

    tokio::time::sleep(Duration::from_millis(300)).await;
    let listener = TcpListener::bind(("127.0.0.1", port)).await.context("bind hub listener")?;
    let identity = hub::HubIdentity {
        node_id: hub_key.node_id(),
        epoch: hub::INITIAL_EPOCH,
    };
    let hub_roster = Arc::clone(&roster);
    let hub_store = Arc::clone(&hub_state);
    let (dispatch_tx, dispatch_rx) = mpsc::unbounded_channel();
    let (event_tx, _event_rx) = mpsc::unbounded_channel();
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let _dispatch_tx = dispatch_tx;
        let _shutdown_tx = shutdown_tx;
        let _ = hub::serve_with_listener(listener, hub_roster, identity, hub_store, dispatch_rx, event_tx, shutdown_rx).await;
    });

    let connected = wait_until(|| state.epoch() == hub::INITIAL_EPOCH, TEST_TIMEOUT).await;
    ensure!(connected, "node never connected once the hub came up");
    let backfilled = wait_until(|| hub_state.sample_count().ok() == Some(3), TEST_TIMEOUT).await;
    ensure!(backfilled, "backfill never landed all three samples");
    let drained = wait_until(|| outbox.pending(DEST_HUB, KIND_TELEMETRY, 16).is_ok_and(|rows| rows.is_empty()), TEST_TIMEOUT).await;
    ensure!(drained, "the outbox never drained after the ack");

    let redelivered = TelemetryBatch {
        samples: vec![
            TelemetrySample {
                seq: 1,
                payload: sample_payload(1_000, 10.0),
            },
            TelemetrySample {
                seq: 2,
                payload: sample_payload(2_000, 20.0),
            },
        ],
    };
    tx.send(redelivered).await.context("send the redelivered batch")?;
    tokio::time::sleep(Duration::from_millis(700)).await;
    let counted = hub_state.sample_count()?;
    ensure!(counted == 3, "a redelivered batch must not double-count: {counted}");
    let recent = hub_state.recent_samples(16)?;
    let attributed = recent.iter().filter(|(node_id, ..)| *node_id == rig_id).count();
    ensure!(attributed == 3, "attribution to the node: {attributed}");
    Ok(())
}

#[tokio::test]
async fn admin_rejects_stale_epoch_authority() -> Result<()> {
    let port = free_port()?;
    let listener = TcpListener::bind(("127.0.0.1", port)).await.context("bind fake hub")?;
    let hub_address = format!("ws://127.0.0.1:{port}");
    let hub_key = NodeKey::generate();
    tokio::spawn(async move {
        let Ok((stream, _peer)) = listener.accept().await else {
            return;
        };
        tokio::spawn(async move {
            let Ok(mut ws) = accept_async(stream).await else {
                return;
            };
            if recv_raw(&mut ws).await.is_none() {
                return;
            }
            send_raw(&mut ws, 5, "fake-hub", 1, Message::Challenge(Challenge { nonce: "00".repeat(32) })).await;
            if recv_raw(&mut ws).await.is_none() {
                return;
            }
            send_raw(
                &mut ws,
                5,
                "fake-hub",
                2,
                Message::Welcome(Welcome {
                    roster: vec![entry(&hub_key, "hub-rig")],
                }),
            )
            .await;
            send_raw(
                &mut ws,
                3,
                "fake-hub",
                3,
                Message::RosterUpdate(RosterUpdate {
                    added: vec![],
                    revoked: vec![],
                }),
            )
            .await;
            tokio::time::sleep(Duration::from_secs(2)).await;
        });
    });
    let admin_key = NodeKey::generate();
    let command = Message::Admit(Admit {
        public_key: "00".repeat(32),
        name: None,
        tags: vec![],
    });
    let outcome = admin::run_admin(&hub_address, &admin_key, command, "someone", Duration::from_secs(5)).await;
    let message = match outcome {
        Ok(outcome) => format!("unexpectedly confirmed: {outcome:?}"),
        Err(error) => error.to_string(),
    };
    ensure!(message.contains("stale epoch"), "admin must reject the stale-epoch hub loudly: {message}");
    Ok(())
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

#[tokio::test]
async fn admitted_viewer_gets_cockpit_snapshot_status_and_telemetry() -> Result<()> {
    let root = scratch_dir("cockpit-viewer")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let rig_key = NodeKey::generate();
    let rig_id = rig_key.node_id();
    let cockpit_key = NodeKey::generate();
    let cockpit_id = cockpit_key.node_id();
    for (key, name) in [(&hub_key, "hub-rig"), (&rig_key, "rig-b"), (&cockpit_key, "cockpit")] {
        roster.admit(&entry(key, name)).with_context(|| format!("admit {name}"))?;
    }

    let port = free_port()?;
    let listener = TcpListener::bind(("127.0.0.1", port)).await.context("bind hub listener")?;
    let identity = hub::HubIdentity {
        node_id: hub_key.node_id(),
        epoch: hub::INITIAL_EPOCH,
    };
    let (dispatch_tx, dispatch_rx) = mpsc::unbounded_channel();
    let (event_tx, _event_rx) = mpsc::unbounded_channel();
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let hub_state_wire = Arc::clone(&hub_state);
    tokio::spawn(async move {
        let _dispatch_tx = dispatch_tx;
        let _shutdown_tx = shutdown_tx;
        let _ = hub::serve_with_listener(listener, roster, identity, hub_state_wire, dispatch_rx, event_tx, shutdown_rx).await;
    });
    let hub_address = format!("ws://127.0.0.1:{port}");

    let (mut ws, _response) = connect_async::<&str>(&hub_address).await.context("viewer connect")?;
    let mut seq = SeqState::default();
    let mut hello = Hello {
        protocol_version: PROTOCOL_VERSION,
        node_id: cockpit_id.clone(),
        public_key: cockpit_key.public_hex(),
        name: Some("cockpit".to_owned()),
        tags: vec![],
        viewer: true,
        signature: String::new(),
    };
    let signature = cockpit_key.sign(&hello_sign_bytes(&hello));
    hello.signature = aankh_protocol::hex::encode(&signature.to_bytes());
    send_frame(&mut ws, &mut seq, &cockpit_id, Message::Hello(hello)).await?;
    let Message::Challenge(challenge) = recv_frame(&mut ws).await? else {
        anyhow::bail!("viewer handshake: expected a challenge");
    };
    let challenge_signature = cockpit_key.sign(&challenge_sign_bytes(&cockpit_id, &challenge.nonce));
    let auth = Auth {
        signature: aankh_protocol::hex::encode(&challenge_signature.to_bytes()),
    };
    send_frame(&mut ws, &mut seq, &cockpit_id, Message::Auth(auth)).await?;
    let Message::Welcome(welcome) = recv_frame(&mut ws).await? else {
        anyhow::bail!("viewer handshake: expected a welcome");
    };
    ensure!(welcome.roster.len() == 3, "viewer welcome roster: {welcome:?}");

    send_frame(&mut ws, &mut seq, &cockpit_id, Message::CockpitRequest).await?;
    let request_reply = recv_frame(&mut ws).await?;
    let Message::CockpitSnapshot(snapshot) = request_reply else {
        anyhow::bail!("viewer: expected the first snapshot, got {request_reply:?}");
    };
    let rig_before = snapshot.nodes.iter().find(|node| node.entry.node_id == rig_id);
    ensure!(rig_before.is_some_and(|node| !node.connected), "rig-b must start disconnected: {snapshot:?}");
    ensure!(
        snapshot.nodes.iter().any(|node| node.entry.node_id == cockpit_id && node.connected),
        "the viewer sees its own link: {snapshot:?}"
    );

    let base = now_ms().saturating_sub(120_000) / telemetry::ROLLUP_BUCKET_MS * telemetry::ROLLUP_BUCKET_MS;
    let outbox = test_outbox()?;
    let (tx, rx) = mpsc::channel(8);
    let _state = spawn_node(&hub_address, rig_key, "rig-b", Arc::clone(&outbox), rx);
    outbox.push(DEST_HUB, KIND_TELEMETRY, sample_payload(base, 10.0))?;
    outbox.push(DEST_HUB, KIND_TELEMETRY, sample_payload(base + 1_000, 20.0))?;
    outbox.commit()?;
    tokio::spawn(telemetry::push_loop(
        Arc::clone(&outbox),
        tx,
        Duration::from_millis(50),
        Duration::from_millis(100),
    ));

    let ingested = wait_until(|| hub_state.sample_count().is_ok_and(|count| count == 2), TEST_TIMEOUT).await;
    ensure!(ingested, "rig-b telemetry never reached the hub");

    let mut fanout: Vec<CockpitTelemetry> = Vec::new();
    loop {
        match recv_frame(&mut ws).await? {
            Message::CockpitNodeStatus(status) if status.node_id == rig_id && status.connected => break,
            Message::CockpitTelemetry(batch) => fanout.push(batch),
            _ => {}
        }
    }

    send_frame(&mut ws, &mut seq, &cockpit_id, Message::CockpitRequest).await?;
    let snapshot = loop {
        match recv_frame(&mut ws).await? {
            Message::CockpitSnapshot(candidate) => break candidate,
            Message::CockpitTelemetry(batch) => fanout.push(batch),
            _ => {}
        }
    };
    let rig = snapshot.nodes.iter().find(|node| node.entry.node_id == rig_id);
    ensure!(rig.is_some_and(|node| node.connected), "rig-b must show connected: {snapshot:?}");
    ensure!(
        rig.is_some_and(|node| node.latest.as_ref().is_some_and(|payload| payload.taken_at_ms == base + 1_000)),
        "rig-b latest sample: {rig:?}"
    );
    let streamed: usize = fanout.iter().map(|batch| batch.samples.len()).sum();
    ensure!(streamed == 2, "telemetry fanout to the viewer: {fanout:?}");
    ensure!(fanout.iter().all(|batch| batch.node_id == rig_id), "fanout attribution: {fanout:?}");

    hub_state.maintain_telemetry(now_ms()).context("maintain telemetry")?;
    send_frame(&mut ws, &mut seq, &cockpit_id, Message::CockpitRequest).await?;
    let snapshot = loop {
        if let Message::CockpitSnapshot(candidate) = recv_frame(&mut ws).await? {
            break candidate;
        }
    };
    let series = snapshot
        .series
        .iter()
        .find(|series| series.node_id == rig_id && series.scope == "os" && series.metric == "cpu_pct");
    ensure!(
        series.is_some_and(|series| { series.points.len() == 1 && (series.points[0].avg - 15.0).abs() < 1e-9 && (series.points[0].max - 20.0).abs() < 1e-9 }),
        "one-hour series: {snapshot:?}"
    );
    let peak = snapshot
        .high_water
        .iter()
        .find(|mark| mark.node_id == rig_id && mark.scope == "os" && mark.metric == "cpu_pct");
    ensure!(peak.is_some_and(|mark| (mark.value - 20.0).abs() < 1e-9), "high-water: {snapshot:?}");
    Ok(())
}

#[tokio::test]
async fn viewer_workflow_submit_is_stored_and_validated() -> Result<()> {
    let root = scratch_dir("workflow-submit")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let cockpit_key = NodeKey::generate();
    let cockpit_id = cockpit_key.node_id();
    for (key, name) in [(&hub_key, "hub-rig"), (&cockpit_key, "cockpit")] {
        roster.admit(&entry(key, name)).with_context(|| format!("admit {name}"))?;
    }
    let port = free_port()?;
    let listener = TcpListener::bind(("127.0.0.1", port)).await.context("bind hub listener")?;
    let identity = hub::HubIdentity {
        node_id: hub_key.node_id(),
        epoch: hub::INITIAL_EPOCH,
    };
    let (dispatch_tx, dispatch_rx) = mpsc::unbounded_channel();
    let (event_tx, _event_rx) = mpsc::unbounded_channel();
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let hub_state_wire = Arc::clone(&hub_state);
    tokio::spawn(async move {
        let _dispatch_tx = dispatch_tx;
        let _shutdown_tx = shutdown_tx;
        let _ = hub::serve_with_listener(listener, roster, identity, hub_state_wire, dispatch_rx, event_tx, shutdown_rx).await;
    });
    let hub_address = format!("ws://127.0.0.1:{port}");
    let (mut ws, _response) = connect_async::<&str>(&hub_address).await.context("viewer connect")?;
    let mut seq = SeqState::default();
    let mut hello = Hello {
        protocol_version: PROTOCOL_VERSION,
        node_id: cockpit_id.clone(),
        public_key: cockpit_key.public_hex(),
        name: Some("cockpit".to_owned()),
        tags: vec![],
        viewer: true,
        signature: String::new(),
    };
    let signature = cockpit_key.sign(&hello_sign_bytes(&hello));
    hello.signature = aankh_protocol::hex::encode(&signature.to_bytes());
    send_frame(&mut ws, &mut seq, &cockpit_id, Message::Hello(hello)).await?;
    let Message::Challenge(challenge) = recv_frame(&mut ws).await? else {
        anyhow::bail!("viewer handshake: expected a challenge");
    };
    let challenge_signature = cockpit_key.sign(&challenge_sign_bytes(&cockpit_id, &challenge.nonce));
    let auth = Auth {
        signature: aankh_protocol::hex::encode(&challenge_signature.to_bytes()),
    };
    send_frame(&mut ws, &mut seq, &cockpit_id, Message::Auth(auth)).await?;
    let Message::Welcome(_) = recv_frame(&mut ws).await? else {
        anyhow::bail!("viewer handshake: expected a welcome");
    };

    let definition = serde_json::json!({
        "step": [
            { "id": "build", "kind": "inference", "prompt": "Build it." },
            { "id": "ship", "kind": "inference", "prompt": "Ship it." }
        ],
        "edge": [{ "from": "build", "to": "ship" }]
    });
    send_frame(
        &mut ws,
        &mut seq,
        &cockpit_id,
        Message::WorkflowSubmit(WorkflowSubmit {
            name: "demo-flow".to_owned(),
            definition: definition.to_string(),
        }),
    )
    .await?;
    let stored = loop {
        if let Message::WorkflowStored(stored) = recv_frame(&mut ws).await? {
            break stored;
        }
    };
    ensure!(stored.name == "demo-flow", "stored under {}", stored.name);
    let persisted = hub_state.load_workflow_def("demo-flow")?.context("definition missing from storage")?;
    let reparsed: serde_json::Value = serde_json::from_str(&persisted).context("stored definition is not json")?;
    ensure!(reparsed["step"].as_array().is_some_and(|steps| steps.len() == 2), "stored steps: {persisted}");

    send_frame(
        &mut ws,
        &mut seq,
        &cockpit_id,
        Message::WorkflowSubmit(WorkflowSubmit {
            name: "broken".to_owned(),
            definition: "{\"step\":[]}".to_owned(),
        }),
    )
    .await?;
    let rejected = loop {
        if let Message::WorkflowRejected(rejected) = recv_frame(&mut ws).await? {
            break rejected;
        }
    };
    ensure!(rejected.name == "broken", "rejected under {}", rejected.name);
    ensure!(rejected.reason.contains("no steps"), "reason: {}", rejected.reason);
    ensure!(hub_state.load_workflow_def("broken")?.is_none(), "rejected definition must not be stored");
    Ok(())
}

async fn connect_peer(
    hub_address: &str,
    key: &NodeKey,
    viewer: bool,
) -> Result<(WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>, SeqState)> {
    let (mut ws, _response) = connect_async::<&str>(hub_address).await.context("peer connect")?;
    let mut seq = SeqState::default();
    let node_id = key.node_id();
    let mut hello = Hello {
        protocol_version: PROTOCOL_VERSION,
        node_id: node_id.clone(),
        public_key: key.public_hex(),
        name: Some("peer".to_owned()),
        tags: vec![],
        viewer,
        signature: String::new(),
    };
    let signature = key.sign(&hello_sign_bytes(&hello));
    hello.signature = aankh_protocol::hex::encode(&signature.to_bytes());
    send_frame(&mut ws, &mut seq, &node_id, Message::Hello(hello)).await?;
    let Message::Challenge(challenge) = recv_frame(&mut ws).await? else {
        anyhow::bail!("peer handshake: expected a challenge");
    };
    let challenge_signature = key.sign(&challenge_sign_bytes(&node_id, &challenge.nonce));
    let auth = Auth {
        signature: aankh_protocol::hex::encode(&challenge_signature.to_bytes()),
    };
    send_frame(&mut ws, &mut seq, &node_id, Message::Auth(auth)).await?;
    let Message::Welcome(_) = recv_frame(&mut ws).await? else {
        anyhow::bail!("peer handshake: expected a welcome");
    };
    Ok((ws, seq))
}

#[tokio::test]
async fn viewer_edits_lab_config_over_the_wire() -> Result<()> {
    let root = scratch_dir("viewer-lab")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let cockpit_key = NodeKey::generate();
    roster.admit(&entry(&hub_key, "hub-rig"))?;
    roster.admit(&entry(&cockpit_key, "cockpit"))?;
    let hub_address = start_hub(roster, &hub_key, hub_state.clone()).await?;
    let (mut ws, mut seq) = connect_peer(&hub_address, &cockpit_key, true).await?;
    let cockpit_id = cockpit_key.node_id();

    let update = LabUpdate {
        tiers: vec!["large".to_owned(), "small".to_owned()],
        mappings: vec![LabMapping {
            role: "large".to_owned(),
            entries: vec![LabMappingEntry {
                model: "m1".to_owned(),
                footprint_bytes: Some(8 << 30),
                source: None,
            }],
        }],
        migrations: vec![LabMigration {
            from: "retired".to_owned(),
            to: "large".to_owned(),
        }],
    };
    send_frame(&mut ws, &mut seq, &cockpit_id, Message::LabUpdate(update)).await?;
    let outcome = loop {
        if let Message::LabOutcome(outcome) = recv_frame(&mut ws).await? {
            break outcome;
        }
    };
    ensure!(outcome.applied, "lab update rejected: {:?}", outcome.reason);

    send_frame(&mut ws, &mut seq, &cockpit_id, Message::LabRequest).await?;
    let snapshot = loop {
        if let Message::LabSnapshot(snapshot) = recv_frame(&mut ws).await? {
            break snapshot;
        }
    };
    ensure!(snapshot.tiers == vec!["large".to_owned(), "small".to_owned()], "tiers: {:?}", snapshot.tiers);
    ensure!(
        snapshot.mappings.len() == 1 && snapshot.mappings[0].role == "large",
        "mappings: {:?}",
        snapshot.mappings
    );
    ensure!(
        snapshot.mappings[0].entries[0].footprint_bytes == Some(8 << 30),
        "footprint lost: {:?}",
        snapshot.mappings
    );
    ensure!(
        snapshot.migrations
            == vec![LabMigration {
                from: "retired".to_owned(),
                to: "large".to_owned()
            }],
        "migrations: {:?}",
        snapshot.migrations
    );

    let invalid = LabUpdate {
        tiers: vec!["large".to_owned()],
        mappings: vec![LabMapping {
            role: "ghost".to_owned(),
            entries: vec![],
        }],
        migrations: vec![],
    };
    send_frame(&mut ws, &mut seq, &cockpit_id, Message::LabUpdate(invalid)).await?;
    let outcome = loop {
        if let Message::LabOutcome(outcome) = recv_frame(&mut ws).await? {
            break outcome;
        }
    };
    ensure!(!outcome.applied, "a mapping for a role outside the tier set must be rejected");
    ensure!(
        outcome.reason.as_deref().is_some_and(|reason| reason.contains("tier set")),
        "reason: {:?}",
        outcome.reason
    );
    Ok(())
}

#[tokio::test]
async fn viewer_introduction_and_revocation_get_roster_acks() -> Result<()> {
    let root = scratch_dir("viewer-roster")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let cockpit_key = NodeKey::generate();
    let rig_key = NodeKey::generate();
    let rig_id = rig_key.node_id();
    roster.admit(&entry(&hub_key, "hub-rig"))?;
    roster.admit(&entry(&cockpit_key, "cockpit"))?;
    let hub_address = start_hub(roster, &hub_key, hub_state).await?;
    let (mut ws, mut seq) = connect_peer(&hub_address, &cockpit_key, true).await?;
    let cockpit_id = cockpit_key.node_id();

    let admit = Admit {
        public_key: rig_key.public_hex(),
        name: Some("rig-b".to_owned()),
        tags: vec!["gpu".to_owned()],
    };
    send_frame(&mut ws, &mut seq, &cockpit_id, Message::Admit(admit)).await?;
    let ack = loop {
        if let Message::RosterAck(ack) = recv_frame(&mut ws).await? {
            break ack;
        }
    };
    ensure!(ack.outcome == RosterOutcome::Admitted(rig_id.clone()), "ack: {:?}", ack.outcome);

    send_frame(&mut ws, &mut seq, &cockpit_id, Message::CockpitRequest).await?;
    let snapshot = loop {
        if let Message::CockpitSnapshot(snapshot) = recv_frame(&mut ws).await? {
            break snapshot;
        }
    };
    ensure!(
        snapshot.nodes.iter().any(|node| node.entry.node_id == rig_id),
        "admitted node missing from the snapshot"
    );

    send_frame(&mut ws, &mut seq, &cockpit_id, Message::Revoke(Revoke { node_id: rig_id.clone() })).await?;
    let ack = loop {
        if let Message::RosterAck(ack) = recv_frame(&mut ws).await? {
            break ack;
        }
    };
    ensure!(ack.outcome == RosterOutcome::Revoked(rig_id.clone()), "ack: {:?}", ack.outcome);

    send_frame(&mut ws, &mut seq, &cockpit_id, Message::Revoke(Revoke { node_id: "missing".to_owned() })).await?;
    let ack = loop {
        if let Message::RosterAck(ack) = recv_frame(&mut ws).await? {
            break ack;
        }
    };
    ensure!(ack.outcome == RosterOutcome::Refused(RefusalCode::UnknownNode), "ack: {:?}", ack.outcome);

    send_frame(&mut ws, &mut seq, &cockpit_id, Message::CockpitRequest).await?;
    let Message::CockpitSnapshot(_) = recv_frame(&mut ws).await? else {
        anyhow::bail!("the viewer session must survive refusals");
    };
    Ok(())
}

#[tokio::test]
async fn storage_pressure_surfaces_in_the_cockpit_snapshot() -> Result<()> {
    let root = scratch_dir("viewer-pressure")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let storage_key = NodeKey::generate();
    let storage_id = storage_key.node_id();
    let cockpit_key = NodeKey::generate();
    roster.admit(&entry(&hub_key, "hub-rig"))?;
    roster.admit(&entry(&storage_key, "storage-rig"))?;
    roster.admit(&entry(&cockpit_key, "cockpit"))?;
    let hub_address = start_hub(roster, &hub_key, hub_state).await?;

    let (mut node_ws, mut node_seq) = connect_peer(&hub_address, &storage_key, false).await?;
    let pressure = StoragePressure {
        free_bytes: 1024,
        threshold_bytes: 4096,
        under_pressure: true,
    };
    send_frame(&mut node_ws, &mut node_seq, &storage_id, Message::StoragePressure(pressure)).await?;

    let (mut ws, mut seq) = connect_peer(&hub_address, &cockpit_key, true).await?;
    let cockpit_id = cockpit_key.node_id();
    let mut storage = None;
    for _ in 0..20 {
        send_frame(&mut ws, &mut seq, &cockpit_id, Message::CockpitRequest).await?;
        if let Message::CockpitSnapshot(snapshot) = recv_frame(&mut ws).await? {
            ensure!(snapshot.hub_node_id == hub_key.node_id(), "hub identity: {}", snapshot.hub_node_id);
            if let Some(state) = snapshot.storage {
                storage = Some(state);
                break;
            }
        }
    }
    let storage = storage.context("storage pressure never surfaced")?;
    ensure!(storage.node_id == storage_id, "storage node: {}", storage.node_id);
    ensure!(
        storage.under_pressure && storage.free_bytes == 1024 && storage.threshold_bytes == 4096,
        "storage: {storage:?}"
    );
    Ok(())
}
