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
use aankh_core::outbox::DEST_HUB;
use aankh_core::outbox::KIND_STEP;
use aankh_core::outbox::KIND_TELEMETRY;
use aankh_core::outbox::Outbox;
use aankh_core::outbox::OutboxConfig;
use aankh_core::roster::RosterStore;
use aankh_core::run::StepExecution;
use aankh_core::run::StepFuture;
use aankh_core::run::StepRequest;
use aankh_core::run::StepRunner;
use aankh_core::telemetry;
use aankh_core::wire;
use aankh_core::wire::admin;
use aankh_core::wire::hub;
use aankh_core::wire::node;
use aankh_core::wire::tls;
use aankh_protocol::telemetry::OsSnapshot;
use aankh_protocol::telemetry::SamplePayload;

use aankh_protocol::Admit;
use aankh_protocol::Auth;
use aankh_protocol::Challenge;
use aankh_protocol::Envelope;
use aankh_protocol::Hello;
use aankh_protocol::HubRecord;
use aankh_protocol::JoinAction;
use aankh_protocol::JoinReport;
use aankh_protocol::JoinResolve;
use aankh_protocol::Message;
use aankh_protocol::PROTOCOL_VERSION;
use aankh_protocol::PeerConfirmOutcome;
use aankh_protocol::PeerConfirmStatus;
use aankh_protocol::RefusalCode;
use aankh_protocol::Revoke;
use aankh_protocol::Role;
use aankh_protocol::RosterAck;
use aankh_protocol::RosterEntry;
use aankh_protocol::RosterOutcome;
use aankh_protocol::RosterUpdate;
use aankh_protocol::SeqState;
use aankh_protocol::StepDispatch;
use aankh_protocol::StepResult;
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
use aankh_protocol::cockpit::RunsSnapshot;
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
        role: Role::Node,
        address: None,
    }
}

fn entry_at(key: &NodeKey, name: &str, address: &str) -> RosterEntry {
    RosterEntry {
        address: Some(address.to_owned()),
        ..entry(key, name)
    }
}

async fn start_peer(roster: Arc<RosterStore>, key: &NodeKey) -> Result<(String, tokio::task::JoinHandle<()>)> {
    let port = free_port()?;
    let listener = TcpListener::bind(("127.0.0.1", port)).await.context("bind peer listener")?;
    let address = tls::format_address(&format!("127.0.0.1:{port}"), &key.public_hex());
    let serve_roster = Arc::clone(&roster);
    let serve_key = key.clone();
    let handle = tokio::spawn(async move {
        let _ = wire::peer::serve(listener, serve_roster, &serve_key).await;
    });
    Ok((address, handle))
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
            memory_pressure: None,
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
        key: hub_key.clone(),
    };
    let (dispatch_tx, dispatch_rx) = mpsc::channel(128);
    let (event_tx, mut event_rx) = mpsc::channel(128);
    tokio::spawn(async move { while event_rx.recv().await.is_some() {} });
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let _dispatch_tx = dispatch_tx;
        let _shutdown_tx = shutdown_tx;
        let _ = hub::serve_with_listener(listener, roster, identity, hub_state, dispatch_rx, event_tx, shutdown_rx).await;
    });
    Ok(tls::format_address(&format!("127.0.0.1:{port}"), &hub_key.public_hex()))
}

fn spawn_node(hub_address: &str, key: NodeKey, name: &str, outbox: Arc<Outbox>, outgoing: mpsc::Receiver<TelemetryBatch>) -> Result<Arc<node::NodeState>> {
    spawn_node_at_epoch(hub_address, key, name, outbox, outgoing, hub::INITIAL_EPOCH)
}

fn start_node_storage(hub_address: &str, key: &NodeKey, name: &str, epoch: u64) -> Result<(String, Arc<wire::storage::StorageStore>)> {
    let root = scratch_dir(&format!("storage-fixture-{}", key.node_id()))?;
    let store = Arc::new(wire::storage::StorageStore::open(&wire::storage::db_path(&root))?);
    store.set_roster(&[entry(key, name)])?;
    let address = tls::parse_address(hub_address)?;
    store.set_hub_record(&HubRecord {
        node_id: aankh_protocol::derive_node_id(&address.public_key),
        address: hub_address.to_owned(),
        epoch,
    })?;
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    listener.set_nonblocking(true)?;
    let storage_key = NodeKey::generate();
    let storage_address = tls::format_address(&listener.local_addr()?.to_string(), &storage_key.public_hex());
    let listener = TcpListener::from_std(listener)?;
    let serve_store = Arc::clone(&store);
    tokio::spawn(async move {
        let _ = wire::storage::serve(listener, serve_store, &storage_key).await;
    });
    Ok((storage_address, store))
}

fn spawn_node_at_epoch(
    hub_address: &str,
    key: NodeKey,
    name: &str,
    outbox: Arc<Outbox>,
    outgoing: mpsc::Receiver<TelemetryBatch>,
    epoch: u64,
) -> Result<Arc<node::NodeState>> {
    let (storage_address, _) = start_node_storage(hub_address, &key, name, epoch)?;
    let state = Arc::new(node::NodeState::default());
    let config = node::NodeClientConfig {
        hub_address: hub_address.to_owned(),
        storage_address: Some(storage_address),
        node_key: key,
        name: Some(name.to_owned()),
        tags: vec!["test".to_owned()],
        weights: None,
        pressure: None,
    };
    let runner: StepRunner = Arc::new(|_request: StepRequest| -> StepFuture { Box::pin(async { StepExecution::success("unused") }) });
    tokio::spawn(node::run(config, Arc::clone(&state), outbox, outgoing, runner));
    Ok(state)
}

async fn raw_hello_refusal(hub_address: &str, hello: Hello) -> Option<RefusalCode> {
    let mut ws = tls::connect(hub_address, None).await.ok()?;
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
    let state = spawn_node(&hub_address, node_key, "rig-2", test_outbox()?, rx)?;

    let established = wait_until(|| state.epoch() == hub::INITIAL_EPOCH, TEST_TIMEOUT).await;
    ensure!(established, "node never welcomed: refusal {:?}", state.last_refusal());
    let seen = state.roster();
    ensure!(seen.len() == 2, "welcome roster: {seen:?}");
    ensure!(seen.iter().any(|e| e.node_id == node_id), "own entry missing: {seen:?}");
    Ok(())
}

#[tokio::test]
async fn failing_handshakes_never_wedge_the_hub_listener() -> Result<()> {
    let root = scratch_dir("handshake-failure")?;
    let roster = open_roster(&root)?;
    let hub_key = NodeKey::generate();
    let node_key = NodeKey::generate();
    roster.admit(&entry(&hub_key, "hub-rig")).context("self-admit hub")?;
    roster.admit(&entry(&node_key, "rig-2")).context("admit node")?;
    let hub_state = open_hub_state(&root)?;
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, hub_state).await?;

    let storm: Vec<_> = (0..hub::MAX_PENDING_HANDSHAKES + 6)
        .map(|_| {
            let hub_address = hub_address.clone();
            tokio::spawn(async move {
                if let Ok(mut ws) = tls::connect(&hub_address, None).await {
                    let _ = ws.send(WsMessage::from("not json".to_owned())).await;
                    let _ = ws.flush().await;
                }
            })
        })
        .collect();
    for task in storm {
        let _ = task.await;
    }

    let (_tx, rx) = mpsc::channel(8);
    let state = spawn_node(&hub_address, node_key, "rig-2", test_outbox()?, rx)?;
    let established = wait_until(|| state.epoch() == hub::INITIAL_EPOCH, TEST_TIMEOUT).await;
    ensure!(established, "node never welcomed after failed handshakes: refusal {:?}", state.last_refusal());
    Ok(())
}

#[tokio::test]
async fn the_hub_wire_server_stops_when_the_engine_dispatch_channel_closes() -> Result<()> {
    let root = scratch_dir("dispatch-close")?;
    let roster = open_roster(&root)?;
    let hub_key = NodeKey::generate();
    roster.admit(&entry(&hub_key, "hub-rig")).context("self-admit hub")?;
    let hub_state = open_hub_state(&root)?;
    let port = free_port()?;
    let listener = TcpListener::bind(("127.0.0.1", port)).await.context("bind hub listener")?;
    let identity = hub::HubIdentity {
        node_id: hub_key.node_id(),
        epoch: hub::INITIAL_EPOCH,
        key: hub_key,
    };
    let (dispatch_tx, dispatch_rx) = mpsc::channel(8);
    let (event_tx, event_rx) = mpsc::channel(8);
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let server = tokio::spawn(async move { hub::serve_with_listener(listener, roster, identity, hub_state, dispatch_rx, event_tx, shutdown_rx).await });
    let _keep_events = event_rx;
    let serving = wait_until(|| std::net::TcpStream::connect(("127.0.0.1", port)).is_ok(), TEST_TIMEOUT).await;
    ensure!(serving, "the hub listener never came up");
    ensure!(!server.is_finished(), "the serve task exited before the dispatch channel closed");
    drop(dispatch_tx);
    let joined = tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .context("the serve task never stopped after the dispatch channel closed")?;
    joined.context("the serve task panicked")?.context("the serve task must stop cleanly")?;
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
    let state = spawn_node(&hub_address, rig1_key, "rig-1", test_outbox()?, rx)?;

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
    let state1 = spawn_node(&hub_address, rig1_key, "rig-1", test_outbox()?, rx1)?;
    let (_tx2, rx2) = mpsc::channel(8);
    let state2 = spawn_node(&hub_address, rig2_key, "rig-2", test_outbox()?, rx2)?;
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
    let state = spawn_node(&hub_address, outsider_key, "outsider", test_outbox()?, rx)?;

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
    let hub_key = NodeKey::generate();
    let hub_address = tls::format_address(&format!("127.0.0.1:{port}"), &hub_key.public_hex());
    let acceptor = tls::acceptor(&hub_key)?;
    let hub_id = hub_key.node_id();
    let (obs_tx, mut obs_rx) = mpsc::channel(4);
    tokio::spawn(async move {
        let Ok((stream, _peer)) = listener.accept().await else {
            return;
        };
        tokio::spawn(async move {
            let Ok(mut ws) = tls::accept(&acceptor, stream, None).await else {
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
                &hub_id,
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
                role: Role::Node,
                address: None,
            };
            send_raw(
                &mut ws,
                3,
                &hub_id,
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
    let state = spawn_node_at_epoch(&hub_address, node_key, "rig-x", test_outbox()?, rx, 5)?;

    let stale = wait_until(|| state.stale_rejections() >= 1, TEST_TIMEOUT).await;
    ensure!(stale, "stale-epoch frame was not rejected");
    let seen = state.roster();
    ensure!(seen.iter().all(|e| e.node_id != ROGUE_ID), "rogue entry must not be applied: {seen:?}");
    ensure!(state.epoch() == 5, "epoch must come from the welcome");
    let dropped = tokio::time::timeout(Duration::from_secs(5), obs_rx.recv()).await.ok().flatten();
    ensure!(dropped == Some(true), "the node must drop the session with a stale-epoch hub: {dropped:?}");
    Ok(())
}

#[tokio::test]
async fn persisted_epoch_rejects_stale_welcome_before_redelivery() -> Result<()> {
    let root = scratch_dir("persisted-epoch")?;
    let epoch_path = aankh_core::promotion::epoch_path(&root);
    aankh_core::promotion::write_last_epoch(&epoch_path, 5)?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let hub_key = NodeKey::generate();
    let hub_id = hub_key.node_id();
    let address = tls::format_address(&listener.local_addr()?.to_string(), &hub_key.public_hex());
    let acceptor = tls::acceptor(&hub_key)?;
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await?;
        let mut ws = tls::accept(&acceptor, stream, None).await?;
        recv_raw(&mut ws).await.context("hello")?;
        send_raw(&mut ws, 4, &hub_id, 1, Message::Challenge(Challenge { nonce: "00".repeat(32) })).await;
        recv_raw(&mut ws).await.context("auth")?;
        send_raw(&mut ws, 4, &hub_id, 2, Message::Welcome(Welcome { roster: vec![] })).await;
        let received = tokio::time::timeout(Duration::from_secs(2), recv_raw(&mut ws)).await?;
        Ok::<_, anyhow::Error>(received)
    });
    let outbox = test_outbox()?;
    let result = StepResult {
        run_id: "run".to_owned(),
        step_id: "step".to_owned(),
        attempt: 1,
        dispatch_id: "dispatch".to_owned(),
        output: Some("result".to_owned()),
        port: None,
        error: None,
        request: None,
        outbox_id: 0,
    };
    outbox.push(DEST_HUB, KIND_STEP, serde_json::to_string(&result)?)?;
    outbox.commit()?;
    let state = Arc::new(node::NodeState::default());
    state.set_epoch_file(epoch_path)?;
    ensure!(state.epoch() == 5, "persisted epoch was not restored");
    let config = node::NodeClientConfig {
        hub_address: address,
        storage_address: None,
        node_key: NodeKey::generate(),
        name: None,
        tags: vec![],
        weights: None,
        pressure: None,
    };
    let (_tx, rx) = mpsc::channel(8);
    let runner: StepRunner = Arc::new(|_request: StepRequest| -> StepFuture { Box::pin(async { StepExecution::success("unused") }) });
    let node_task = tokio::spawn(node::run(config, Arc::clone(&state), Arc::clone(&outbox), rx, runner));
    ensure!(server.await??.is_none(), "stale hub received a queued step result");
    ensure!(state.stale_rejections() > 0 && state.epoch() == 5, "stale welcome was accepted");
    ensure!(outbox.pending(DEST_HUB, KIND_STEP, 1)?.len() == 1, "queued result was lost");
    node_task.abort();
    Ok(())
}

#[tokio::test]
async fn storage_record_rejects_a_different_hub_at_the_same_epoch() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let hub_key = NodeKey::generate();
    let hub_id = hub_key.node_id();
    let address = tls::format_address(&listener.local_addr()?.to_string(), &hub_key.public_hex());
    let node_key = NodeKey::generate();
    let (storage_address, store) = start_node_storage(&address, &node_key, "node", 1)?;
    let current = NodeKey::generate();
    store.set_hub_record(&HubRecord {
        node_id: current.node_id(),
        address: tls::format_address("127.0.0.1:1", &current.public_hex()),
        epoch: 1,
    })?;
    let acceptor = tls::acceptor(&hub_key)?;
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await?;
        let mut ws = tls::accept(&acceptor, stream, None).await?;
        recv_raw(&mut ws).await.context("hello")?;
        send_raw(&mut ws, 1, &hub_id, 1, Message::Challenge(Challenge { nonce: "00".repeat(32) })).await;
        recv_raw(&mut ws).await.context("auth")?;
        send_raw(&mut ws, 1, &hub_id, 2, Message::Welcome(Welcome { roster: vec![] })).await;
        let received = tokio::time::timeout(Duration::from_secs(3), recv_raw(&mut ws)).await?;
        Ok::<_, anyhow::Error>(received)
    });
    let outbox = test_outbox()?;
    let result = StepResult {
        run_id: "run".to_owned(),
        step_id: "step".to_owned(),
        attempt: 1,
        dispatch_id: "dispatch".to_owned(),
        output: Some("result".to_owned()),
        port: None,
        error: None,
        request: None,
        outbox_id: 0,
    };
    outbox.push(DEST_HUB, KIND_STEP, serde_json::to_string(&result)?)?;
    outbox.commit()?;
    let state = Arc::new(node::NodeState::default());
    let config = node::NodeClientConfig {
        hub_address: address,
        storage_address: Some(storage_address),
        node_key,
        name: None,
        tags: vec![],
        weights: None,
        pressure: None,
    };
    let (_tx, rx) = mpsc::channel(8);
    let runner: StepRunner = Arc::new(|_request: StepRequest| -> StepFuture { Box::pin(async { StepExecution::success("unused") }) });
    let task = tokio::spawn(node::run(config, Arc::clone(&state), Arc::clone(&outbox), rx, runner));
    ensure!(server.await??.is_none(), "mismatched hub received the queued result");
    ensure!(state.epoch() == 0 && state.roster().is_empty(), "mismatched hub was accepted");
    ensure!(outbox.pending(DEST_HUB, KIND_STEP, 1)?.len() == 1, "queued result was lost");
    task.abort();
    Ok(())
}

#[test]
fn corrupt_persisted_epoch_fails_closed() -> Result<()> {
    let root = scratch_dir("corrupt-epoch")?;
    let path = aankh_core::promotion::epoch_path(&root);
    std::fs::write(&path, "not valid json")?;
    let state = node::NodeState::default();
    ensure!(state.set_epoch_file(path).is_err(), "corrupt epoch was silently ignored");
    Ok(())
}

#[tokio::test]
async fn changed_storage_authority_fences_a_live_hub_dispatch() -> Result<()> {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let hub_key = NodeKey::generate();
    let hub_id = hub_key.node_id();
    let address = tls::format_address(&listener.local_addr()?.to_string(), &hub_key.public_hex());
    let node_key = NodeKey::generate();
    let (storage_address, store) = start_node_storage(&address, &node_key, "node", 1)?;
    let acceptor = tls::acceptor(&hub_key)?;
    let (send_dispatch, wait_dispatch) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await?;
        let mut ws = tls::accept(&acceptor, stream, None).await?;
        recv_raw(&mut ws).await.context("hello")?;
        send_raw(&mut ws, 1, &hub_id, 1, Message::Challenge(Challenge { nonce: "00".repeat(32) })).await;
        recv_raw(&mut ws).await.context("auth")?;
        send_raw(&mut ws, 1, &hub_id, 2, Message::Welcome(Welcome { roster: vec![] })).await;
        wait_dispatch.await?;
        send_raw(
            &mut ws,
            1,
            &hub_id,
            3,
            Message::StepDispatch(StepDispatch {
                run_id: "run".to_owned(),
                step_id: "step".to_owned(),
                attempt: 1,
                dispatch_id: "dispatch".to_owned(),
                prompt: "run this".to_owned(),
                context: None,
                model: None,
                engine: None,
                source: None,
            }),
        )
        .await;
        let next = tokio::time::timeout(Duration::from_secs(3), recv_raw(&mut ws)).await?;
        Ok::<_, anyhow::Error>(next)
    });
    let state = Arc::new(node::NodeState::default());
    let ran = Arc::new(AtomicBool::new(false));
    let runner: StepRunner = {
        let ran = Arc::clone(&ran);
        Arc::new(move |_request: StepRequest| -> StepFuture {
            ran.store(true, Ordering::SeqCst);
            Box::pin(async { StepExecution::success("unexpected") })
        })
    };
    let config = node::NodeClientConfig {
        hub_address: address,
        storage_address: Some(storage_address),
        node_key,
        name: None,
        tags: vec![],
        weights: None,
        pressure: None,
    };
    let (_tx, rx) = mpsc::channel(8);
    let node_task = tokio::spawn(node::run(config, Arc::clone(&state), test_outbox()?, rx, runner));
    ensure!(wait_until(|| state.epoch() == 1, Duration::from_secs(5)).await, "node did not connect");
    let replacement = NodeKey::generate();
    store.set_hub_record(&HubRecord {
        node_id: replacement.node_id(),
        address: tls::format_address("127.0.0.1:1", &replacement.public_hex()),
        epoch: 2,
    })?;
    send_dispatch.send(()).map_err(|()| anyhow::anyhow!("server stopped"))?;
    ensure!(server.await??.is_none(), "node sent data to the displaced hub");
    ensure!(!ran.load(Ordering::SeqCst), "node executed a displaced hub's dispatch");
    node_task.abort();
    Ok(())
}

#[tokio::test]
async fn model_dispatch_without_verified_source_never_runs() -> Result<()> {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let hub_key = NodeKey::generate();
    let hub_id = hub_key.node_id();
    let address = tls::format_address(&listener.local_addr()?.to_string(), &hub_key.public_hex());
    let node_key = NodeKey::generate();
    let (storage_address, _) = start_node_storage(&address, &node_key, "node", 1)?;
    let acceptor = tls::acceptor(&hub_key)?;
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await?;
        let mut ws = tls::accept(&acceptor, stream, None).await?;
        recv_raw(&mut ws).await.context("hello")?;
        send_raw(&mut ws, 1, &hub_id, 1, Message::Challenge(Challenge { nonce: "00".repeat(32) })).await;
        recv_raw(&mut ws).await.context("auth")?;
        send_raw(&mut ws, 1, &hub_id, 2, Message::Welcome(Welcome { roster: vec![] })).await;
        send_raw(
            &mut ws,
            1,
            &hub_id,
            3,
            Message::StepDispatch(StepDispatch {
                run_id: "run".to_owned(),
                step_id: "step".to_owned(),
                attempt: 1,
                dispatch_id: "dispatch".to_owned(),
                prompt: "run this".to_owned(),
                context: None,
                model: Some("model".to_owned()),
                engine: None,
                source: None,
            }),
        )
        .await;
        let frame = tokio::time::timeout(Duration::from_secs(5), recv_raw(&mut ws)).await?.context("step result")?;
        Ok::<_, anyhow::Error>(frame.payload)
    });
    let ran = Arc::new(AtomicBool::new(false));
    let runner: StepRunner = {
        let ran = Arc::clone(&ran);
        Arc::new(move |_request: StepRequest| -> StepFuture {
            ran.store(true, Ordering::SeqCst);
            Box::pin(async { StepExecution::success("unexpected") })
        })
    };
    let config = node::NodeClientConfig {
        hub_address: address,
        storage_address: Some(storage_address),
        node_key,
        name: None,
        tags: vec![],
        weights: None,
        pressure: None,
    };
    let (_tx, rx) = mpsc::channel(8);
    let task = tokio::spawn(node::run(config, Arc::new(node::NodeState::default()), test_outbox()?, rx, runner));
    let result = server.await??;
    ensure!(
        matches!(&result, Message::StepResult(StepResult { error: Some(_), .. })),
        "missing explicit rejection: {result:?}"
    );
    ensure!(!ran.load(Ordering::SeqCst), "unverified model was executed");
    task.abort();
    Ok(())
}

#[tokio::test]
async fn admin_handshake_times_out_while_waiting_for_challenge_or_welcome() -> Result<()> {
    for send_challenge in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let key = NodeKey::generate();
        let address = tls::format_address(&listener.local_addr()?.to_string(), &key.public_hex());
        let acceptor = tls::acceptor(&key)?;
        let hub_id = key.node_id();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await?;
            let mut ws = tls::accept(&acceptor, stream, None).await?;
            recv_raw(&mut ws).await.context("hello")?;
            if send_challenge {
                send_raw(&mut ws, 1, &hub_id, 1, Message::Challenge(Challenge { nonce: "00".repeat(32) })).await;
                recv_raw(&mut ws).await.context("auth")?;
            }
            let _ = recv_raw(&mut ws).await;
            Ok::<_, anyhow::Error>(())
        });
        let command = Message::Revoke(Revoke { node_id: "unused".to_owned() });
        let outcome = admin::run_admin(&address, &NodeKey::generate(), command, "unused", Duration::from_millis(250)).await;
        ensure!(outcome.is_err(), "stalled handshake did not time out");
        server.await??;
    }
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
    let state1 = spawn_node(&hub_address, rig1_key, "rig-1", Arc::clone(&outbox1), rx1)?;
    let outbox2 = test_outbox()?;
    let (tx2, rx2) = mpsc::channel(8);
    let state2 = spawn_node(&hub_address, rig2_key, "rig-2", Arc::clone(&outbox2), rx2)?;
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
    let hub_address = tls::format_address(&format!("127.0.0.1:{port}"), &hub_key.public_hex());
    let outbox = test_outbox()?;
    let (tx, rx) = mpsc::channel(8);
    let state = spawn_node(&hub_address, rig_key, "rig-b", Arc::clone(&outbox), rx)?;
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
        key: hub_key.clone(),
    };
    let hub_roster = Arc::clone(&roster);
    let hub_store = Arc::clone(&hub_state);
    let (dispatch_tx, dispatch_rx) = mpsc::channel(128);
    let (event_tx, mut event_rx) = mpsc::channel(128);
    tokio::spawn(async move { while event_rx.recv().await.is_some() {} });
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
    let hub_key = NodeKey::generate();
    let hub_address = tls::format_address(&format!("127.0.0.1:{port}"), &hub_key.public_hex());
    let acceptor = tls::acceptor(&hub_key)?;
    tokio::spawn(async move {
        let Ok((stream, _peer)) = listener.accept().await else {
            return;
        };
        tokio::spawn(async move {
            let Ok(mut ws) = tls::accept(&acceptor, stream, None).await else {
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
        role: Role::Node,
        address: None,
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
    for (key, name) in [(&hub_key, "hub-rig"), (&rig_key, "rig-b")] {
        roster.admit(&entry(key, name)).with_context(|| format!("admit {name}"))?;
    }
    roster.admit(&operator_entry(&cockpit_key, "cockpit")).context("admit cockpit")?;

    let port = free_port()?;
    let listener = TcpListener::bind(("127.0.0.1", port)).await.context("bind hub listener")?;
    let identity = hub::HubIdentity {
        node_id: hub_key.node_id(),
        epoch: hub::INITIAL_EPOCH,
        key: hub_key.clone(),
    };
    let (dispatch_tx, dispatch_rx) = mpsc::channel(128);
    let (event_tx, mut event_rx) = mpsc::channel(128);
    tokio::spawn(async move { while event_rx.recv().await.is_some() {} });
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let hub_state_wire = Arc::clone(&hub_state);
    tokio::spawn(async move {
        let _dispatch_tx = dispatch_tx;
        let _shutdown_tx = shutdown_tx;
        let _ = hub::serve_with_listener(listener, roster, identity, hub_state_wire, dispatch_rx, event_tx, shutdown_rx).await;
    });
    let hub_address = tls::format_address(&format!("127.0.0.1:{port}"), &hub_key.public_hex());

    let mut ws = tls::connect(&hub_address, None).await.context("viewer connect")?;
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
    let _state = spawn_node(&hub_address, rig_key, "rig-b", Arc::clone(&outbox), rx)?;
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
    roster.admit(&entry(&hub_key, "hub-rig")).context("admit hub")?;
    roster.admit(&operator_entry(&cockpit_key, "cockpit")).context("admit cockpit")?;
    let port = free_port()?;
    let listener = TcpListener::bind(("127.0.0.1", port)).await.context("bind hub listener")?;
    let identity = hub::HubIdentity {
        node_id: hub_key.node_id(),
        epoch: hub::INITIAL_EPOCH,
        key: hub_key.clone(),
    };
    let (dispatch_tx, dispatch_rx) = mpsc::channel(128);
    let (event_tx, mut event_rx) = mpsc::channel(128);
    tokio::spawn(async move { while event_rx.recv().await.is_some() {} });
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let hub_state_wire = Arc::clone(&hub_state);
    tokio::spawn(async move {
        let _dispatch_tx = dispatch_tx;
        let _shutdown_tx = shutdown_tx;
        let _ = hub::serve_with_listener(listener, roster, identity, hub_state_wire, dispatch_rx, event_tx, shutdown_rx).await;
    });
    let hub_address = tls::format_address(&format!("127.0.0.1:{port}"), &hub_key.public_hex());
    let mut ws = tls::connect(&hub_address, None).await.context("viewer connect")?;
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

async fn connect_peer(hub_address: &str, key: &NodeKey, viewer: bool) -> Result<(tls::ClientStream, SeqState)> {
    let mut ws = tls::connect(hub_address, None).await.context("peer connect")?;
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
    roster.admit(&operator_entry(&cockpit_key, "cockpit"))?;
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
    roster.admit(&operator_entry(&cockpit_key, "cockpit"))?;
    let hub_address = start_hub(roster, &hub_key, hub_state).await?;
    let (mut ws, mut seq) = connect_peer(&hub_address, &cockpit_key, true).await?;
    let cockpit_id = cockpit_key.node_id();

    let admit = Admit {
        public_key: rig_key.public_hex(),
        name: Some("rig-b".to_owned()),
        tags: vec!["gpu".to_owned()],
        role: Role::Node,
        address: None,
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
    roster.admit(&operator_entry(&cockpit_key, "cockpit"))?;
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

async fn recv_roster_ack<S>(ws: &mut WebSocketStream<S>) -> Result<RosterAck>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        match recv_frame(ws).await? {
            Message::RosterAck(ack) => return Ok(ack),
            Message::CockpitNodeStatus(_) | Message::RosterUpdate(_) | Message::CockpitTelemetry(_) => {}
            other => anyhow::bail!("unexpected frame {other:?}"),
        }
    }
}

async fn recv_journey_runs<S>(ws: &mut WebSocketStream<S>, settled: impl Fn(&RunsSnapshot) -> bool) -> Result<RunsSnapshot>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        match recv_frame(ws).await? {
            Message::RunsSnapshot(snapshot) if settled(&snapshot) => return Ok(snapshot),
            Message::RunsSnapshot(_) | Message::CockpitNodeStatus(_) | Message::RosterUpdate(_) | Message::CockpitTelemetry(_) => {}
            other => anyhow::bail!("unexpected viewer frame {other:?}"),
        }
    }
}

#[tokio::test]
async fn join_failure_surfaces_with_retry_and_degraded_continuation() -> Result<()> {
    let root = scratch_dir("join-failure")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let rig1_key = NodeKey::generate();
    let rig1_id = rig1_key.node_id();
    let rig2_key = NodeKey::generate();
    let rig2_id = rig2_key.node_id();
    let cockpit_key = NodeKey::generate();
    let cockpit_id = cockpit_key.node_id();
    for (key, name) in [(&hub_key, "hub-rig"), (&rig1_key, "rig-1")] {
        roster.admit(&entry(key, name)).with_context(|| format!("admit {name}"))?;
    }
    roster.admit(&operator_entry(&cockpit_key, "cockpit")).context("admit cockpit")?;
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, Arc::clone(&hub_state)).await?;

    let outbox1 = test_outbox()?;
    let (tx1, rx1) = mpsc::channel(8);
    let state1 = spawn_node(&hub_address, rig1_key.clone(), "rig-1", Arc::clone(&outbox1), rx1)?;
    let established = wait_until(|| state1.epoch() == hub::INITIAL_EPOCH, TEST_TIMEOUT).await;
    ensure!(established, "rig-1 never welcomed: {:?}", state1.last_refusal());

    let (mut ws, mut seq) = connect_peer(&hub_address, &cockpit_key, true).await?;

    send_frame(
        &mut ws,
        &mut seq,
        &cockpit_id,
        Message::Admit(Admit {
            public_key: "zz".repeat(32),
            name: Some("broken".to_owned()),
            tags: vec![],
            role: Role::Node,
            address: None,
        }),
    )
    .await?;
    let ack = recv_roster_ack(&mut ws).await?;
    ensure!(
        ack.outcome == RosterOutcome::Refused(RefusalCode::Malformed),
        "a malformed introduction must be refused explicitly: {:?}",
        ack.outcome
    );

    send_frame(&mut ws, &mut seq, &cockpit_id, Message::CockpitRequest).await?;
    let snapshot = loop {
        match recv_frame(&mut ws).await? {
            Message::CockpitSnapshot(snapshot) => break snapshot,
            Message::CockpitNodeStatus(_) | Message::RosterUpdate(_) | Message::CockpitTelemetry(_) => {}
            other => anyhow::bail!("unexpected frame {other:?}"),
        }
    };
    ensure!(
        snapshot.nodes.iter().any(|node| node.entry.node_id == rig1_id && node.connected),
        "the partial cluster must keep serving after a refused introduction: {snapshot:?}"
    );

    let before = hub_state.sample_count().context("count samples")?;
    outbox1.push(DEST_HUB, KIND_TELEMETRY, sample_payload(9_000, 40.0)).context("queue telemetry")?;
    outbox1.commit().context("commit telemetry")?;
    tx1.send(batch_from(&outbox1)?).await?;
    let continued = wait_until(|| hub_state.sample_count().is_ok_and(|count| count > before), TEST_TIMEOUT).await;
    ensure!(continued, "telemetry must keep flowing after the refused introduction");

    let outbox2 = test_outbox()?;
    let (_tx2, rx2) = mpsc::channel(8);
    let state2 = spawn_node(&hub_address, rig2_key.clone(), "rig-2", outbox2, rx2)?;
    let discovery_only = wait_until(|| state2.last_refusal() == Some(RefusalCode::NotAdmitted), TEST_TIMEOUT).await;
    ensure!(discovery_only, "an unadmitted node must be refused: {:?}", state2.last_refusal());
    ensure!(
        state2.roster().is_empty() && state2.epoch() == 0,
        "an unadmitted node stays discovery-only: {:?}",
        state2.roster()
    );

    send_frame(
        &mut ws,
        &mut seq,
        &cockpit_id,
        Message::Admit(Admit {
            public_key: rig2_key.public_hex(),
            name: Some("rig-2".to_owned()),
            tags: vec!["gpu".to_owned()],
            role: Role::Node,
            address: None,
        }),
    )
    .await?;
    let ack = recv_roster_ack(&mut ws).await?;
    ensure!(
        ack.outcome == RosterOutcome::Admitted(rig2_id.clone()),
        "the retry must admit rig-2: {:?}",
        ack.outcome
    );

    let joined = wait_until(|| state2.epoch() == hub::INITIAL_EPOCH, TEST_TIMEOUT).await;
    ensure!(joined, "rig-2 never joined after the retry: {:?}", state2.last_refusal());
    ensure!(
        state2.roster().iter().any(|entry| entry.node_id == rig1_id),
        "rig-2 must receive the full roster: {:?}",
        state2.roster()
    );
    Ok(())
}

#[tokio::test]
async fn boot_degrades_until_storage_and_hub_appear() -> Result<()> {
    let root = scratch_dir("boot")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let node_key = NodeKey::generate();
    roster.admit(&entry(&hub_key, "hub-rig")).context("admit hub")?;
    roster.admit(&entry(&node_key, "boot-rig")).context("admit node")?;
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, Arc::clone(&hub_state)).await?;

    let storage_port = free_port().context("free storage port")?;
    let storage_key = NodeKey::generate();
    let storage_address = tls::format_address(&format!("127.0.0.1:{storage_port}"), &storage_key.public_hex());
    let attempts: Arc<tokio::sync::Mutex<Vec<std::time::Instant>>> = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let (counting_stop_tx, mut counting_stop_rx) = tokio::sync::watch::channel(false);
    let counting = TcpListener::bind(("127.0.0.1", storage_port)).await.context("bind counting listener")?;
    let counting_task = {
        let attempts = Arc::clone(&attempts);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    accepted = counting.accept() => {
                        let Ok((stream, _peer)) = accepted else {
                            break;
                        };
                        attempts.lock().await.push(std::time::Instant::now());
                        drop(stream);
                    }
                    _ = counting_stop_rx.changed() => break,
                }
            }
        })
    };

    let outbox = test_outbox()?;
    for seq in 1..=3u64 {
        outbox
            .push(DEST_HUB, KIND_TELEMETRY, sample_payload(seq, 10.0))
            .with_context(|| format!("queue telemetry {seq}"))?;
    }
    outbox.commit().context("commit telemetry")?;
    let (tx, rx) = mpsc::channel(8);
    let telemetry_task = tokio::spawn(telemetry::push_loop(
        Arc::clone(&outbox),
        tx,
        Duration::from_millis(50),
        Duration::from_millis(100),
    ));

    let state = Arc::new(node::NodeState::default());
    let config = node::NodeClientConfig {
        hub_address: String::new(),
        storage_address: Some(storage_address),
        node_key: node_key.clone(),
        name: Some("boot-rig".to_owned()),
        tags: vec!["test".to_owned()],
        weights: None,
        pressure: None,
    };
    let runner: StepRunner = Arc::new(|_request: StepRequest| -> StepFuture { Box::pin(async { StepExecution::success("unused") }) });
    tokio::spawn(node::run(config, Arc::clone(&state), Arc::clone(&outbox), rx, runner));

    let mut timestamps = Vec::new();
    let deadline = tokio::time::Instant::now() + TEST_TIMEOUT;
    while timestamps.len() < 3 && tokio::time::Instant::now() < deadline {
        timestamps = attempts.lock().await.clone();
        if timestamps.len() < 3 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    ensure!(timestamps.len() >= 3, "the node must keep retrying discovery while storage is down");
    let first_gap = timestamps[1].duration_since(timestamps[0]).as_secs_f64();
    let second_gap = timestamps[2].duration_since(timestamps[1]).as_secs_f64();
    ensure!((0.9..=2.0).contains(&first_gap), "the first backoff must grow, got {first_gap:.2}s");
    ensure!((1.9..=4.5).contains(&second_gap), "the second backoff must double, got {second_gap:.2}s");
    ensure!(
        state.epoch() == 0 && state.last_refusal().is_none(),
        "the node must stay unconnected while storage is down: {:?}",
        state.last_refusal()
    );
    let buffered = outbox.pending(DEST_HUB, KIND_TELEMETRY, 16).context("inspect outbox")?;
    ensure!(buffered.len() == 3, "telemetry must buffer through the outage, got {}", buffered.len());

    counting_stop_tx.send(true).context("stop counting listener")?;
    counting_task.await.context("join counting listener")?;
    let storage_dir = root.join("boot-storage");
    std::fs::create_dir_all(&storage_dir).context("create storage dir")?;
    let store = Arc::new(wire::storage::StorageStore::open(&wire::storage::db_path(&storage_dir)).context("open storage")?);
    store
        .set_roster(&[entry(&hub_key, "hub-rig"), entry(&node_key, "boot-rig")])
        .context("seed storage roster")?;
    store
        .set_hub_record(&HubRecord {
            node_id: hub_key.node_id(),
            address: hub_address.clone(),
            epoch: hub::INITIAL_EPOCH,
        })
        .context("seed hub record")?;
    let storage_listener = TcpListener::bind(("127.0.0.1", storage_port)).await.context("bind storage")?;
    tokio::spawn(async move {
        let _ = wire::storage::serve(storage_listener, store, &storage_key).await;
    });

    let joined = wait_until(|| state.epoch() == hub::INITIAL_EPOCH, TEST_TIMEOUT).await;
    ensure!(joined, "the node must join once storage and the hub are up: {:?}", state.last_refusal());
    ensure!(
        state.roster().iter().any(|entry| entry.node_id == hub_key.node_id()),
        "the node must register with the full roster: {:?}",
        state.roster()
    );
    let delivered = wait_until(|| hub_state.sample_count().is_ok_and(|count| count >= 3), TEST_TIMEOUT).await;
    ensure!(
        delivered,
        "buffered telemetry must arrive after joining, got {}",
        hub_state.sample_count().unwrap_or(0)
    );
    let drained = wait_until(|| outbox.pending(DEST_HUB, KIND_TELEMETRY, 16).is_ok_and(|rows| rows.is_empty()), TEST_TIMEOUT).await;
    ensure!(drained, "delivered telemetry rows must be acknowledged");
    telemetry_task.abort();
    Ok(())
}

#[tokio::test]
async fn operator_journey_from_admission_to_completed_run() -> Result<()> {
    use aankh_core::run::RunEngine;
    use aankh_core::run::RunEngineConfig;
    use aankh_core::run::RunState;
    use aankh_core::run::StepOrigin;
    use aankh_core::run::StepRecord;
    use aankh_core::run::initial_budgets;
    use aankh_core::run::new_run_id;
    use aankh_core::workflow::Workflow;
    use aankh_protocol::cockpit::HitlResolve;
    use aankh_protocol::telemetry::EngineRecord;
    use aankh_protocol::telemetry::HealthRecord;

    let root = scratch_dir("journey")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let cockpit_key = NodeKey::generate();
    let cockpit_id = cockpit_key.node_id();
    let rig_key = NodeKey::generate();
    let rig_id = rig_key.node_id();
    roster.admit(&entry(&hub_key, "hub-rig")).context("admit hub")?;
    roster.admit(&operator_entry(&cockpit_key, "cockpit")).context("admit cockpit")?;

    let port = free_port().context("free hub port")?;
    let listener = TcpListener::bind(("127.0.0.1", port)).await.context("bind hub")?;
    let identity = hub::HubIdentity {
        node_id: hub_key.node_id(),
        epoch: hub::INITIAL_EPOCH,
        key: hub_key.clone(),
    };
    let (dispatch_tx, dispatch_rx) = mpsc::channel(128);
    let (event_tx, event_rx) = mpsc::channel(128);
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let config = RunEngineConfig {
        tick: Duration::from_millis(20),
        retry_delay: Duration::from_millis(10),
        orphan_grace: Duration::from_secs(2),
        node_step_cap: 2,
    };
    let engine = Arc::new(RunEngine::new(Arc::clone(&hub_state), config, dispatch_tx).context("build engine")?);
    tokio::spawn(Arc::clone(&engine).run(event_rx));
    let hub_state_wire = Arc::clone(&hub_state);
    let hub_roster = Arc::clone(&roster);
    tokio::spawn(async move {
        let _shutdown_tx = shutdown_tx;
        let _ = hub::serve_with_listener(listener, hub_roster, identity, hub_state_wire, dispatch_rx, event_tx, shutdown_rx).await;
    });
    let hub_address = tls::format_address(&format!("127.0.0.1:{port}"), &hub_key.public_hex());

    let (mut ws, mut seq) = connect_peer(&hub_address, &cockpit_key, true).await?;
    send_frame(
        &mut ws,
        &mut seq,
        &cockpit_id,
        Message::Admit(Admit {
            public_key: rig_key.public_hex(),
            name: Some("rig-b".to_owned()),
            tags: vec!["gpu".to_owned()],
            role: Role::Node,
            address: None,
        }),
    )
    .await?;
    let ack = recv_roster_ack(&mut ws).await?;
    ensure!(ack.outcome == RosterOutcome::Admitted(rig_id.clone()), "admission ack: {:?}", ack.outcome);

    let outbox = test_outbox()?;
    let (tx, rx) = mpsc::channel(8);
    let state = spawn_node(&hub_address, rig_key.clone(), "rig-b", Arc::clone(&outbox), rx)?;
    let joined = wait_until(|| state.epoch() == hub::INITIAL_EPOCH, TEST_TIMEOUT).await;
    ensure!(joined, "rig never welcomed: {:?}", state.last_refusal());
    let os = OsSnapshot {
        taken_at_ms: now_ms(),
        cpu_pct: Some(10.0),
        mem_total_bytes: Some(64 * 1024 * 1024 * 1024),
        mem_used_bytes: Some(8 * 1024 * 1024 * 1024),
        swap_total_bytes: None,
        swap_used_bytes: None,
        memory_pressure: None,
        gpus: vec![],
    };
    let engine_record = EngineRecord {
        engine: "fake-engine".to_owned(),
        profile: "basalt".to_owned(),
        captured_at_ms: now_ms(),
        health: HealthRecord::ready(),
        requests_running: Some(0),
        requests_waiting: None,
        kv: None,
        decode_tok_per_sec: None,
        prompt_tok_per_sec: None,
        models: vec![],
    };
    outbox
        .push(
            DEST_HUB,
            KIND_TELEMETRY,
            serde_json::to_string(&SamplePayload {
                taken_at_ms: now_ms(),
                os,
                engines: vec![engine_record],
            })
            .context("serialize telemetry")?,
        )
        .context("queue telemetry")?;
    outbox.commit().context("commit telemetry")?;
    tx.send(batch_from(&outbox)?).await?;
    let telemetry = wait_until(|| hub_state.sample_count().is_ok_and(|count| count >= 1), TEST_TIMEOUT).await;
    ensure!(telemetry, "rig telemetry never reached the hub");

    let definition = serde_json::json!({
        "step": [
            { "id": "build", "kind": "inference", "prompt": "Build it." },
            { "id": "gate", "kind": "hitl", "prompt": "ship it?" }
        ],
        "edge": [{ "from": "build", "to": "gate" }]
    });
    send_frame(
        &mut ws,
        &mut seq,
        &cockpit_id,
        Message::WorkflowSubmit(WorkflowSubmit {
            name: "journey-flow".to_owned(),
            definition: definition.to_string(),
        }),
    )
    .await?;
    let stored = loop {
        match recv_frame(&mut ws).await? {
            Message::WorkflowStored(stored) => break stored,
            Message::WorkflowRejected(rejected) => anyhow::bail!("workflow rejected: {}", rejected.reason),
            Message::CockpitNodeStatus(_) | Message::RosterUpdate(_) | Message::CockpitTelemetry(_) | Message::RunsSnapshot(_) => {}
            other => anyhow::bail!("unexpected frame {other:?}"),
        }
    };
    ensure!(stored.name == "journey-flow", "stored under {}", stored.name);

    let text = hub_state
        .load_workflow_def("journey-flow")
        .context("read stored definition")?
        .context("stored definition missing")?;
    let workflow: Workflow = serde_json::from_str(&text).context("parse stored definition")?;
    let classified = workflow.validate().context("validate stored definition")?;
    let run_id = new_run_id();
    let records: Vec<StepRecord> = classified.steps.iter().map(|step| StepRecord::new(&step.id, StepOrigin::Authored)).collect();
    let budgets = initial_budgets(&classified);
    hub_state.insert_run(&run_id, &text, RunState::Queued).context("insert run")?;
    hub_state.insert_steps(&run_id, &records).context("insert steps")?;
    hub_state.save_budgets(&run_id, &budgets).context("save budgets")?;

    let decision_id = {
        let deadline = tokio::time::Instant::now() + TEST_TIMEOUT;
        loop {
            let decisions = hub_state.open_decisions(&run_id).context("open decisions")?;
            if let Some(decision) = decisions.first() {
                break decision.decision_id.clone();
            }
            ensure!(tokio::time::Instant::now() < deadline, "no open decision for run {run_id}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    send_frame(&mut ws, &mut seq, &cockpit_id, Message::RunsRequest).await?;
    let run_id_for_predicate = run_id.clone();
    let snapshot = recv_journey_runs(&mut ws, move |snapshot| {
        snapshot
            .runs
            .iter()
            .any(|run| run.run_id == run_id_for_predicate && run.state == "awaiting_decision")
    })
    .await?;
    let run = snapshot.runs.iter().find(|run| run.run_id == run_id).context("run missing")?;
    let build = run.steps.iter().find(|step| step.step_id == "build").context("build step missing")?;
    ensure!(
        build.state == "completed" && build.output.as_deref() == Some("unused"),
        "build step must have run on the rig: {build:?}"
    );
    let decision = snapshot
        .decisions
        .iter()
        .find(|decision| decision.decision_id == decision_id)
        .context("decision missing")?;
    ensure!(
        decision.kind == "gate" && decision.state == "open" && decision.prompt == "ship it?",
        "decision must block on the gate: {decision:?}"
    );

    send_frame(
        &mut ws,
        &mut seq,
        &cockpit_id,
        Message::HitlResolve(HitlResolve {
            decision_id: decision_id.clone(),
            choice: "approve".to_owned(),
            note: Some("ship it".to_owned()),
            model: None,
            role: None,
            definition: None,
        }),
    )
    .await?;
    let resolved = loop {
        match recv_frame(&mut ws).await? {
            Message::HitlResolved(resolved) => break resolved,
            Message::RunsSnapshot(_) | Message::CockpitNodeStatus(_) | Message::RosterUpdate(_) | Message::CockpitTelemetry(_) => {}
            other => anyhow::bail!("unexpected frame {other:?}"),
        }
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
    ensure!(completed, "the run never completed after the wire resolve");

    send_frame(&mut ws, &mut seq, &cockpit_id, Message::RunsRequest).await?;
    let run_id_for_predicate = run_id.clone();
    let snapshot = recv_journey_runs(&mut ws, move |snapshot| {
        snapshot.runs.iter().any(|run| run.run_id == run_id_for_predicate && run.state == "completed")
    })
    .await?;
    let run = snapshot.runs.iter().find(|run| run.run_id == run_id).context("run missing")?;
    ensure!(run.state == "completed", "final run state: {run:?}");
    let build = run.steps.iter().find(|step| step.step_id == "build").context("build step missing")?;
    ensure!(build.state == "completed" && build.attempts == 1, "build step ended {build:?}");
    Ok(())
}

#[tokio::test]
async fn admitted_non_operator_viewer_is_refused() -> Result<()> {
    let root = scratch_dir("viewer-role")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let node_key = NodeKey::generate();
    roster.admit(&entry(&hub_key, "hub-rig"))?;
    roster.admit(&entry(&node_key, "rig-1"))?;
    let hub_address = start_hub(roster, &hub_key, hub_state).await?;

    let refused = connect_peer(&hub_address, &node_key, true).await;
    ensure!(refused.is_err(), "a node-role key must not open a viewer session");
    let mut hello = Hello {
        protocol_version: PROTOCOL_VERSION,
        node_id: node_key.node_id(),
        public_key: node_key.public_hex(),
        name: None,
        tags: vec![],
        viewer: true,
        signature: String::new(),
    };
    hello.signature = aankh_protocol::hex::encode(&node_key.sign(&hello_sign_bytes(&hello)).to_bytes());
    let mut ws = tls::connect(&hub_address, None).await?;
    let mut seq = SeqState::default();
    let node_id = node_key.node_id();
    send_frame(&mut ws, &mut seq, &node_id, Message::Hello(hello)).await?;
    let Message::Challenge(challenge) = recv_frame(&mut ws).await? else {
        anyhow::bail!("expected a challenge");
    };
    let signature = aankh_protocol::hex::encode(&node_key.sign(&challenge_sign_bytes(&node_id, &challenge.nonce)).to_bytes());
    send_frame(&mut ws, &mut seq, &node_id, Message::Auth(Auth { signature })).await?;
    let reply = recv_frame(&mut ws).await?;
    ensure!(
        matches!(&reply, Message::Refused(refused) if refused.code == RefusalCode::NotAuthorized),
        "viewer refusal: {reply:?}"
    );
    Ok(())
}

#[tokio::test]
async fn operator_frames_from_a_node_and_node_frames_from_a_viewer_are_refused() -> Result<()> {
    let root = scratch_dir("frame-role")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let node_key = NodeKey::generate();
    let operator_key = NodeKey::generate();
    roster.admit(&entry(&hub_key, "hub-rig"))?;
    roster.admit(&entry(&node_key, "rig-1"))?;
    roster.admit(&operator_entry(&operator_key, "cockpit"))?;
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, Arc::clone(&hub_state)).await?;
    let before = roster.entries()?;

    let forbidden = [
        Message::Admit(Admit {
            public_key: NodeKey::generate().public_hex(),
            name: None,
            tags: vec![],
            role: Role::Operator,
            address: None,
        }),
        Message::Revoke(Revoke { node_id: hub_key.node_id() }),
        Message::CockpitRequest,
        Message::RunsRequest,
        Message::LabRequest,
        Message::LabUpdate(LabUpdate {
            tiers: vec!["large".to_owned()],
            mappings: vec![],
            migrations: vec![],
        }),
        Message::WorkflowSubmit(WorkflowSubmit {
            name: "evil".to_owned(),
            definition: "{\"step\":[{\"id\":\"a\",\"kind\":\"inference\",\"prompt\":\"p\"}]}".to_owned(),
        }),
        Message::HitlResolve(aankh_protocol::cockpit::HitlResolve {
            decision_id: "d".to_owned(),
            choice: "approve".to_owned(),
            note: None,
            model: None,
            role: None,
            definition: None,
        }),
        Message::HubHandoffRequest,
    ];
    for frame in forbidden {
        let (mut ws, mut seq) = connect_peer(&hub_address, &node_key, false).await?;
        let label = format!("{frame:?}");
        send_frame(&mut ws, &mut seq, &node_key.node_id(), frame).await?;
        let reply = recv_frame(&mut ws).await?;
        ensure!(
            matches!(&reply, Message::Refused(refused) if refused.code == RefusalCode::NotAuthorized),
            "{label} from a node answered {reply:?}"
        );
    }
    ensure!(roster.entries()? == before, "refused frames must not change the roster");
    ensure!(hub_state.load_workflow_def("evil")?.is_none(), "refused workflow must not be stored");
    ensure!(hub_state.tiers()?.is_empty(), "refused lab update must not apply");

    let (mut ws, mut seq) = connect_peer(&hub_address, &operator_key, true).await?;
    send_frame(
        &mut ws,
        &mut seq,
        &operator_key.node_id(),
        Message::TelemetryBatch(TelemetryBatch {
            samples: vec![TelemetrySample {
                seq: 1,
                payload: sample_payload(1_000, 10.0),
            }],
        }),
    )
    .await?;
    let reply = recv_frame(&mut ws).await?;
    ensure!(
        matches!(&reply, Message::Refused(refused) if refused.code == RefusalCode::NotAuthorized),
        "viewer telemetry answered {reply:?}"
    );
    ensure!(hub_state.sample_count()? == 0, "viewer telemetry must not be recorded");
    Ok(())
}

#[tokio::test]
async fn client_rejects_a_server_with_a_different_key_and_plain_ws() -> Result<()> {
    let root = scratch_dir("pinning")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let hub_address = start_hub(roster, &hub_key, hub_state).await?;
    let authority = tls::parse_address(&hub_address)?.authority.to_owned();

    ensure!(tls::connect(&hub_address, None).await.is_ok(), "the pinned key must connect");
    let impostor = tls::format_address(&authority, &NodeKey::generate().public_hex());
    ensure!(tls::connect(&impostor, None).await.is_err(), "a different server key must be rejected");
    ensure!(tls::connect(&format!("ws://{authority}"), None).await.is_err(), "plain ws must be rejected");
    Ok(())
}

#[tokio::test]
async fn revocation_between_challenge_and_auth_denies_the_session() -> Result<()> {
    let root = scratch_dir("revoke-mid-handshake")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let node_key = NodeKey::generate();
    let node_id = node_key.node_id();
    roster.admit(&entry(&hub_key, "hub-rig"))?;
    roster.admit(&entry(&node_key, "rig-1"))?;
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, hub_state).await?;

    let mut hello = Hello {
        protocol_version: PROTOCOL_VERSION,
        node_id: node_id.clone(),
        public_key: node_key.public_hex(),
        name: None,
        tags: vec![],
        viewer: false,
        signature: String::new(),
    };
    hello.signature = aankh_protocol::hex::encode(&node_key.sign(&hello_sign_bytes(&hello)).to_bytes());
    let mut ws = tls::connect(&hub_address, None).await?;
    let mut seq = SeqState::default();
    send_frame(&mut ws, &mut seq, &node_id, Message::Hello(hello)).await?;
    let Message::Challenge(challenge) = recv_frame(&mut ws).await? else {
        anyhow::bail!("expected a challenge");
    };
    roster.revoke(&node_id)?;
    let signature = aankh_protocol::hex::encode(&node_key.sign(&challenge_sign_bytes(&node_id, &challenge.nonce)).to_bytes());
    send_frame(&mut ws, &mut seq, &node_id, Message::Auth(Auth { signature })).await?;
    let reply = recv_frame(&mut ws).await?;
    ensure!(
        matches!(&reply, Message::Refused(refused) if refused.code == RefusalCode::NotAdmitted),
        "revoked peer answered {reply:?}"
    );
    Ok(())
}

async fn next_join_report<S>(ws: &mut WebSocketStream<S>) -> Result<JoinReport>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            if let Message::JoinReport(report) = recv_frame(ws).await? {
                return Ok(report);
            }
        }
    })
    .await
    .context("timed out waiting for a join report")?
}

#[tokio::test]
async fn join_fanout_confirms_every_peer_and_reports_to_the_cockpit() -> Result<()> {
    let root = scratch_dir("join-confirm")?;
    let roster = open_roster(&root)?;
    let hub_key = NodeKey::generate();
    let peer1_key = NodeKey::generate();
    let peer2_key = NodeKey::generate();
    let joiner_key = NodeKey::generate();
    let joiner_id = joiner_key.node_id();
    let cockpit_key = NodeKey::generate();
    let cockpit_id = cockpit_key.node_id();
    roster.admit(&operator_entry(&hub_key, "hub-rig")).context("self-admit hub")?;
    let (peer1_address, _peer1) = start_peer(Arc::clone(&roster), &peer1_key).await?;
    let (peer2_address, _peer2) = start_peer(Arc::clone(&roster), &peer2_key).await?;
    roster.admit(&entry_at(&peer1_key, "peer-1", &peer1_address)).context("admit peer-1")?;
    roster.admit(&entry_at(&peer2_key, "peer-2", &peer2_address)).context("admit peer-2")?;
    roster.admit(&entry(&joiner_key, "joiner")).context("admit joiner")?;
    roster.admit(&operator_entry(&cockpit_key, "cockpit")).context("admit cockpit")?;
    let hub_state = open_hub_state(&root)?;
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, hub_state).await?;

    let mut ws = tls::connect(&hub_address, None).await.context("viewer connect")?;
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
    hello.signature = aankh_protocol::hex::encode(&cockpit_key.sign(&hello_sign_bytes(&hello)).to_bytes());
    send_frame(&mut ws, &mut seq, &cockpit_id, Message::Hello(hello)).await?;
    let Message::Challenge(challenge) = recv_frame(&mut ws).await? else {
        anyhow::bail!("viewer handshake: expected a challenge");
    };
    let auth = Auth {
        signature: aankh_protocol::hex::encode(&cockpit_key.sign(&challenge_sign_bytes(&cockpit_id, &challenge.nonce)).to_bytes()),
    };
    send_frame(&mut ws, &mut seq, &cockpit_id, Message::Auth(auth)).await?;
    let Message::Welcome(_) = recv_frame(&mut ws).await? else {
        anyhow::bail!("viewer handshake: expected a welcome");
    };

    let (_tx, rx) = mpsc::channel(8);
    let state = spawn_node(&hub_address, joiner_key, "joiner", test_outbox()?, rx)?;
    let established = wait_until(|| state.epoch() == hub::INITIAL_EPOCH, TEST_TIMEOUT).await;
    ensure!(established, "joiner never welcomed: refusal {:?}", state.last_refusal());
    let completed = wait_until(|| state.join_complete(), TEST_TIMEOUT).await;
    ensure!(completed, "join never completed: {:?}", state.join_report());
    let report = state.join_report().context("join report missing")?;
    ensure!(report.node_id == joiner_id, "report identity: {report:?}");
    ensure!(report.peers.len() == 2, "peer statuses: {report:?}");
    ensure!(
        report.peers.iter().all(|peer| peer.outcome == PeerConfirmOutcome::Confirmed),
        "peer outcomes: {report:?}"
    );

    let reported = next_join_report(&mut ws).await?;
    ensure!(reported.node_id == joiner_id, "cockpit report identity: {reported:?}");
    ensure!(reported.peers.len() == 2, "cockpit peer statuses: {reported:?}");
    ensure!(
        reported.peers.iter().all(|peer| peer.outcome == PeerConfirmOutcome::Confirmed),
        "cockpit peer outcomes: {reported:?}"
    );
    Ok(())
}

#[tokio::test]
async fn join_fanout_reports_unreachable_when_a_peer_is_down() -> Result<()> {
    let root = scratch_dir("join-confirm-down")?;
    let roster = open_roster(&root)?;
    let hub_key = NodeKey::generate();
    let peer1_key = NodeKey::generate();
    let peer1_id = peer1_key.node_id();
    let peer2_key = NodeKey::generate();
    let peer2_id = peer2_key.node_id();
    let joiner_key = NodeKey::generate();
    roster.admit(&operator_entry(&hub_key, "hub-rig")).context("self-admit hub")?;
    let (peer1_address, _peer1) = start_peer(Arc::clone(&roster), &peer1_key).await?;
    let dead_address = tls::format_address(&format!("127.0.0.1:{}", free_port()?), &peer2_key.public_hex());
    roster.admit(&entry_at(&peer1_key, "peer-1", &peer1_address)).context("admit peer-1")?;
    roster.admit(&entry_at(&peer2_key, "peer-2", &dead_address)).context("admit peer-2")?;
    roster.admit(&entry(&joiner_key, "joiner")).context("admit joiner")?;
    let hub_state = open_hub_state(&root)?;
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, hub_state).await?;
    let (_tx, rx) = mpsc::channel(8);
    let state = spawn_node(&hub_address, joiner_key, "joiner", test_outbox()?, rx)?;
    let established = wait_until(|| state.epoch() == hub::INITIAL_EPOCH, TEST_TIMEOUT).await;
    ensure!(established, "joiner never welcomed: refusal {:?}", state.last_refusal());
    let reported = wait_until(|| state.join_report().is_some(), TEST_TIMEOUT).await;
    ensure!(reported, "join report never arrived: refusal {:?}", state.last_refusal());
    let report = state.join_report().context("join report missing")?;
    ensure!(!state.join_complete(), "a down peer must block join completion");
    let peer1 = report.peers.iter().find(|peer| peer.node_id == peer1_id);
    ensure!(
        peer1.is_some_and(|peer| peer.outcome == PeerConfirmOutcome::Confirmed),
        "peer-1 outcome: {report:?}"
    );
    let peer2 = report.peers.iter().find(|peer| peer.node_id == peer2_id);
    ensure!(
        peer2.is_some_and(|peer| peer.outcome == PeerConfirmOutcome::Unreachable),
        "peer-2 outcome: {report:?}"
    );
    Ok(())
}

fn spawn_node_with_store(
    hub_address: &str,
    key: NodeKey,
    name: &str,
    store: &Arc<RosterStore>,
) -> Result<(Arc<node::NodeState>, mpsc::Sender<TelemetryBatch>)> {
    let (storage_address, _) = start_node_storage(hub_address, &key, name, hub::INITIAL_EPOCH)?;
    let state = Arc::new(node::NodeState::default());
    state.set_roster_store(Arc::clone(store));
    let config = node::NodeClientConfig {
        hub_address: hub_address.to_owned(),
        storage_address: Some(storage_address),
        node_key: key,
        name: Some(name.to_owned()),
        tags: vec!["test".to_owned()],
        weights: None,
        pressure: None,
    };
    let runner: StepRunner = Arc::new(|_request: StepRequest| -> StepFuture { Box::pin(async { StepExecution::success("unused") }) });
    let (tx, rx) = mpsc::channel(8);
    tokio::spawn(node::run(config, Arc::clone(&state), test_outbox()?, rx, runner));
    Ok((state, tx))
}

#[tokio::test]
async fn join_fanout_confirms_a_peer_whose_roster_store_is_node_local() -> Result<()> {
    let hub_root = scratch_dir("join-confirm-local-store-hub")?;
    let peer_root = scratch_dir("join-confirm-local-store-peer")?;
    let hub_roster = open_roster(&hub_root)?;
    let peer_roster = open_roster(&peer_root)?;
    let hub_key = NodeKey::generate();
    let peer_key = NodeKey::generate();
    let peer_id = peer_key.node_id();
    let joiner_key = NodeKey::generate();
    hub_roster.admit(&operator_entry(&hub_key, "hub-rig")).context("self-admit hub")?;
    let (peer_address, _peer_task) = start_peer(Arc::clone(&peer_roster), &peer_key).await?;
    hub_roster.admit(&entry_at(&peer_key, "peer", &peer_address)).context("admit peer")?;
    hub_roster.admit(&entry(&joiner_key, "joiner")).context("admit joiner")?;
    let hub_state = open_hub_state(&hub_root)?;
    let hub_address = start_hub(Arc::clone(&hub_roster), &hub_key, hub_state).await?;

    let (peer_state, _peer_outgoing) = spawn_node_with_store(&hub_address, peer_key, "peer", &peer_roster)?;
    let established = wait_until(|| peer_state.epoch() == hub::INITIAL_EPOCH, TEST_TIMEOUT).await;
    ensure!(established, "peer never welcomed: refusal {:?}", peer_state.last_refusal());
    let mirrored = wait_until(
        || peer_roster.entries().is_ok_and(|entries| entries.iter().any(|entry| entry.node_id == peer_id)),
        TEST_TIMEOUT,
    )
    .await;
    ensure!(mirrored, "peer never mirrored the hub roster into its local store");

    let (_tx, rx) = mpsc::channel(8);
    let joiner_state = spawn_node(&hub_address, joiner_key, "joiner", test_outbox()?, rx)?;
    let reported = wait_until(|| joiner_state.join_report().is_some(), TEST_TIMEOUT).await;
    ensure!(reported, "join report never arrived: refusal {:?}", joiner_state.last_refusal());
    let report = joiner_state.join_report().context("join report missing")?;
    ensure!(
        report
            .peers
            .iter()
            .any(|peer| peer.node_id == peer_id && peer.outcome == PeerConfirmOutcome::Confirmed),
        "node-local peer confirmation must succeed: {report:?}"
    );
    Ok(())
}

#[tokio::test]
async fn roster_update_repairs_the_peer_nodes_local_roster_store() -> Result<()> {
    let hub_root = scratch_dir("join-confirm-update-hub")?;
    let peer_root = scratch_dir("join-confirm-update-peer")?;
    let hub_roster = open_roster(&hub_root)?;
    let peer_roster = open_roster(&peer_root)?;
    let hub_key = NodeKey::generate();
    let peer_key = NodeKey::generate();
    let peer_id = peer_key.node_id();
    let late_key = NodeKey::generate();
    let late_id = late_key.node_id();
    hub_roster.admit(&operator_entry(&hub_key, "hub-rig")).context("self-admit hub")?;
    let (peer_address, _peer_task) = start_peer(Arc::clone(&peer_roster), &peer_key).await?;
    hub_roster.admit(&entry_at(&peer_key, "peer", &peer_address)).context("admit peer")?;
    let hub_state = open_hub_state(&hub_root)?;
    let hub_address = start_hub(Arc::clone(&hub_roster), &hub_key, hub_state).await?;

    let (peer_state, _peer_outgoing) = spawn_node_with_store(&hub_address, peer_key, "peer", &peer_roster)?;
    let established = wait_until(|| peer_state.epoch() == hub::INITIAL_EPOCH, TEST_TIMEOUT).await;
    ensure!(established, "peer never welcomed: refusal {:?}", peer_state.last_refusal());

    hub_roster.admit(&entry(&late_key, "late")).context("admit late node")?;
    let propagated = wait_until(|| peer_state.roster().iter().any(|entry| entry.node_id == late_id), TEST_TIMEOUT).await;
    ensure!(propagated, "late node never propagated to the peer: {:?}", peer_state.roster());

    let (_tx, rx) = mpsc::channel(8);
    let late_state = spawn_node(&hub_address, late_key, "late", test_outbox()?, rx)?;
    let reported = wait_until(|| late_state.join_report().is_some(), TEST_TIMEOUT).await;
    ensure!(reported, "late join report never arrived: refusal {:?}", late_state.last_refusal());
    let report = late_state.join_report().context("join report missing")?;
    ensure!(
        report
            .peers
            .iter()
            .any(|peer| peer.node_id == peer_id && peer.outcome == PeerConfirmOutcome::Confirmed),
        "confirmation of a peer admitted after the peer's welcome must succeed: {report:?}"
    );
    Ok(())
}

#[tokio::test]
async fn peer_channel_refuses_a_key_outside_the_roster() -> Result<()> {
    let root = scratch_dir("join-confirm-spoof")?;
    let roster = open_roster(&root)?;
    let hub_key = NodeKey::generate();
    let peer1_key = NodeKey::generate();
    let rogue_key = NodeKey::generate();
    roster.admit(&operator_entry(&hub_key, "hub-rig")).context("self-admit hub")?;
    let (peer1_address, _peer1) = start_peer(Arc::clone(&roster), &peer1_key).await?;
    roster.admit(&entry_at(&peer1_key, "peer-1", &peer1_address)).context("admit peer-1")?;
    let target = entry_at(&peer1_key, "peer-1", &peer1_address);
    let status = wire::peer::confirm(&target, &rogue_key, Some("rogue"), &[], Duration::from_secs(5)).await;
    ensure!(
        status.outcome == PeerConfirmOutcome::Refused(RefusalCode::NotAdmitted),
        "rogue dial outcome: {status:?}"
    );
    Ok(())
}

#[tokio::test]
async fn peer_confirmation_times_out_when_a_dialer_goes_silent() -> Result<()> {
    let port = free_port()?;
    let peer_key = NodeKey::generate();
    let listener = TcpListener::bind(("127.0.0.1", port)).await.context("bind silent peer")?;
    let acceptor = tls::acceptor(&peer_key).context("build silent peer acceptor")?;
    tokio::spawn(async move {
        while let Ok((stream, _peer)) = listener.accept().await {
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                if let Ok(mut ws) = tls::accept(&acceptor, stream, None).await {
                    while ws.next().await.is_some() {}
                }
            });
        }
    });
    let address = tls::format_address(&format!("127.0.0.1:{port}"), &peer_key.public_hex());
    let target = entry_at(&peer_key, "silent-peer", &address);
    let status = wire::peer::confirm(&target, &NodeKey::generate(), Some("joiner"), &[], Duration::from_millis(500)).await;
    ensure!(
        status.outcome == PeerConfirmOutcome::Unreachable,
        "a peer that completes TLS but never answers must time out: {status:?}"
    );
    Ok(())
}

struct JoinFailureFixture {
    roster: Arc<RosterStore>,
    hub_state: Arc<HubState>,
    hub_address: String,
    peer2_key: NodeKey,
    peer2_port: u16,
    joiner_key: NodeKey,
    cockpit_key: NodeKey,
}

async fn join_failure_fixture(name: &str) -> Result<JoinFailureFixture> {
    let root = scratch_dir(name)?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let peer1_key = NodeKey::generate();
    let peer2_key = NodeKey::generate();
    let joiner_key = NodeKey::generate();
    let cockpit_key = NodeKey::generate();
    roster.admit(&operator_entry(&hub_key, "hub-rig")).context("self-admit hub")?;
    let (peer1_address, _peer1) = start_peer(Arc::clone(&roster), &peer1_key).await?;
    let peer2_port = free_port()?;
    let dead_address = tls::format_address(&format!("127.0.0.1:{peer2_port}"), &peer2_key.public_hex());
    roster.admit(&entry_at(&peer1_key, "peer-1", &peer1_address)).context("admit peer-1")?;
    roster.admit(&entry_at(&peer2_key, "peer-2", &dead_address)).context("admit peer-2")?;
    roster.admit(&entry(&joiner_key, "joiner")).context("admit joiner")?;
    roster.admit(&operator_entry(&cockpit_key, "cockpit")).context("admit cockpit")?;
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, Arc::clone(&hub_state)).await?;
    Ok(JoinFailureFixture {
        roster,
        hub_state,
        hub_address,
        peer2_key,
        peer2_port,
        joiner_key,
        cockpit_key,
    })
}

async fn spawn_joined_node(hub_address: &str, key: NodeKey) -> Result<(Arc<node::NodeState>, mpsc::Sender<TelemetryBatch>)> {
    let (tx, rx) = mpsc::channel(8);
    let state = spawn_node(hub_address, key, "joiner", test_outbox()?, rx)?;
    let established = wait_until(|| state.epoch() == hub::INITIAL_EPOCH, TEST_TIMEOUT).await;
    ensure!(established, "joiner never welcomed: refusal {:?}", state.last_refusal());
    let reported = wait_until(|| state.join_report().is_some(), TEST_TIMEOUT).await;
    ensure!(reported, "join report never arrived: refusal {:?}", state.last_refusal());
    Ok((state, tx))
}

#[tokio::test]
async fn join_abort_revokes_the_introduction_and_returns_the_node_to_discovery() -> Result<()> {
    let fixture = join_failure_fixture("join-abort").await?;
    let joiner_id = fixture.joiner_key.node_id();
    let (mut ws, mut seq) = connect_peer(&fixture.hub_address, &fixture.cockpit_key, true).await?;
    let (state, _outgoing) = spawn_joined_node(&fixture.hub_address, fixture.joiner_key.clone()).await?;
    let report = state.join_report().context("join report missing")?;
    ensure!(!state.join_complete(), "a down peer must block join completion");
    ensure!(
        report.peers.iter().any(|peer| peer.outcome == PeerConfirmOutcome::Unreachable),
        "peer-2 must be unreachable: {report:?}"
    );
    send_frame(
        &mut ws,
        &mut seq,
        &fixture.cockpit_key.node_id(),
        Message::Revoke(Revoke { node_id: joiner_id.clone() }),
    )
    .await?;
    loop {
        if let Message::RosterAck(RosterAck {
            outcome: RosterOutcome::Revoked(revoked),
        }) = recv_frame(&mut ws).await?
        {
            ensure!(revoked == joiner_id, "revoked identity mismatch: {revoked}");
            break;
        }
    }
    let roster_clean = fixture.roster.entries()?.iter().all(|entry| entry.node_id != joiner_id);
    ensure!(roster_clean, "abort must drop the joiner from the roster");
    let registry_clean = fixture.hub_state.registry_entries()?.iter().all(|entry| entry.node_id != joiner_id);
    ensure!(registry_clean, "abort must drop the joiner from the registry");
    let unadmitted = wait_until(|| state.last_refusal() == Some(RefusalCode::NotAdmitted), TEST_TIMEOUT).await;
    ensure!(
        unadmitted,
        "the aborted node must return to un-admitted discovery retry: refusal {:?}",
        state.last_refusal()
    );
    Ok(())
}

#[tokio::test]
async fn join_proceed_degraded_completes_the_join_and_keeps_the_unreachable_mark() -> Result<()> {
    let fixture = join_failure_fixture("join-degraded").await?;
    let joiner_id = fixture.joiner_key.node_id();
    let peer2_id = fixture.peer2_key.node_id();
    let (mut ws, mut seq) = connect_peer(&fixture.hub_address, &fixture.cockpit_key, true).await?;
    let (state, _outgoing) = spawn_joined_node(&fixture.hub_address, fixture.joiner_key.clone()).await?;
    ensure!(!state.join_complete(), "a down peer must block join completion");
    let initial = next_join_report(&mut ws).await?;
    ensure!(initial.node_id == joiner_id, "report identity: {initial:?}");
    ensure!(
        initial.peers.iter().any(|peer| peer.outcome == PeerConfirmOutcome::Unreachable),
        "the initial report must carry the unreachable mark: {initial:?}"
    );
    send_frame(
        &mut ws,
        &mut seq,
        &fixture.cockpit_key.node_id(),
        Message::JoinResolve(JoinResolve {
            node_id: joiner_id.clone(),
            action: JoinAction::ProceedDegraded,
        }),
    )
    .await?;
    let completed = wait_until(|| state.join_complete(), TEST_TIMEOUT).await;
    ensure!(completed, "proceed degraded must complete the join: {:?}", state.join_report());
    let report = state.join_report().context("join report missing")?;
    let peer2 = report.peers.iter().find(|peer| peer.node_id == peer2_id);
    ensure!(
        peer2.is_some_and(|peer| peer.outcome == PeerConfirmOutcome::Unreachable),
        "the failed peer must stay marked unreachable: {report:?}"
    );
    let listener = TcpListener::bind(("127.0.0.1", fixture.peer2_port)).await.context("bind recovered peer")?;
    let serve_roster = Arc::clone(&fixture.roster);
    let serve_key = fixture.peer2_key.clone();
    tokio::spawn(async move {
        let _ = wire::peer::serve(listener, serve_roster, &serve_key).await;
    });
    send_frame(
        &mut ws,
        &mut seq,
        &fixture.cockpit_key.node_id(),
        Message::JoinResolve(JoinResolve {
            node_id: joiner_id.clone(),
            action: JoinAction::Retry,
        }),
    )
    .await?;
    let repaired = next_join_report(&mut ws).await?;
    ensure!(repaired.node_id == joiner_id, "repaired report identity: {repaired:?}");
    ensure!(
        repaired.peers.iter().all(|peer| peer.outcome == PeerConfirmOutcome::Confirmed),
        "a successful retry must re-report every peer as confirmed: {repaired:?}"
    );
    ensure!(state.join_complete(), "join must stay complete after the repair");
    Ok(())
}

#[tokio::test]
async fn join_retry_reconfirms_a_peer_that_recovered() -> Result<()> {
    let root = scratch_dir("join-retry")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let peer1_key = NodeKey::generate();
    let peer2_key = NodeKey::generate();
    let peer2_id = peer2_key.node_id();
    let joiner_key = NodeKey::generate();
    let joiner_id = joiner_key.node_id();
    let cockpit_key = NodeKey::generate();
    roster.admit(&operator_entry(&hub_key, "hub-rig")).context("self-admit hub")?;
    let (peer1_address, _peer1) = start_peer(Arc::clone(&roster), &peer1_key).await?;
    let peer2_port = free_port()?;
    let peer2_address = tls::format_address(&format!("127.0.0.1:{peer2_port}"), &peer2_key.public_hex());
    roster.admit(&entry_at(&peer1_key, "peer-1", &peer1_address)).context("admit peer-1")?;
    roster.admit(&entry_at(&peer2_key, "peer-2", &peer2_address)).context("admit peer-2")?;
    roster.admit(&entry(&joiner_key, "joiner")).context("admit joiner")?;
    roster.admit(&operator_entry(&cockpit_key, "cockpit")).context("admit cockpit")?;
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, hub_state).await?;
    let (mut ws, mut seq) = connect_peer(&hub_address, &cockpit_key, true).await?;
    let (state, _outgoing) = spawn_joined_node(&hub_address, joiner_key.clone()).await?;
    let report = state.join_report().context("join report missing")?;
    let peer2 = report.peers.iter().find(|peer| peer.node_id == peer2_id);
    ensure!(
        peer2.is_some_and(|peer| peer.outcome == PeerConfirmOutcome::Unreachable),
        "peer-2 must start unreachable: {report:?}"
    );
    let listener = TcpListener::bind(("127.0.0.1", peer2_port)).await.context("bind recovered peer")?;
    let serve_roster = Arc::clone(&roster);
    let serve_key = peer2_key.clone();
    tokio::spawn(async move {
        let _ = wire::peer::serve(listener, serve_roster, &serve_key).await;
    });
    send_frame(
        &mut ws,
        &mut seq,
        &cockpit_key.node_id(),
        Message::JoinResolve(JoinResolve {
            node_id: joiner_id.clone(),
            action: JoinAction::Retry,
        }),
    )
    .await?;
    let reconfirmed = wait_until(
        || {
            state
                .join_report()
                .is_some_and(|report| report.peers.iter().all(|peer| peer.outcome == PeerConfirmOutcome::Confirmed))
        },
        TEST_TIMEOUT,
    )
    .await;
    ensure!(reconfirmed, "retry must reconfirm the recovered peer: {:?}", state.join_report());
    ensure!(state.join_complete(), "join must complete after a successful retry");
    let _ = next_join_report(&mut ws).await?;
    let re_reported = next_join_report(&mut ws).await?;
    ensure!(
        re_reported.node_id == joiner_id,
        "the repaired report must belong to the joiner: {re_reported:?}"
    );
    ensure!(
        re_reported.peers.iter().all(|peer| peer.outcome == PeerConfirmOutcome::Confirmed),
        "the cockpit must receive the repaired report: {re_reported:?}"
    );
    Ok(())
}

#[tokio::test]
async fn join_report_claiming_another_node_is_dropped_before_viewers() -> Result<()> {
    let root = scratch_dir("join-report-forge")?;
    let roster = open_roster(&root)?;
    let hub_key = NodeKey::generate();
    let sender_key = NodeKey::generate();
    let sender_id = sender_key.node_id();
    let victim_key = NodeKey::generate();
    let victim_id = victim_key.node_id();
    let cockpit_key = NodeKey::generate();
    roster.admit(&operator_entry(&hub_key, "hub-rig")).context("self-admit hub")?;
    roster.admit(&entry(&sender_key, "sender")).context("admit sender")?;
    roster.admit(&entry(&victim_key, "victim")).context("admit victim")?;
    roster.admit(&operator_entry(&cockpit_key, "cockpit")).context("admit cockpit")?;
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, open_hub_state(&root)?).await?;
    let (mut viewer, _) = connect_peer(&hub_address, &cockpit_key, true).await?;
    let (mut node, mut node_seq) = connect_peer(&hub_address, &sender_key, false).await?;
    let forged = JoinReport {
        node_id: victim_id.clone(),
        peers: vec![PeerConfirmStatus {
            node_id: victim_id.clone(),
            outcome: PeerConfirmOutcome::Confirmed,
        }],
    };
    send_frame(&mut node, &mut node_seq, &sender_id, Message::JoinReport(forged)).await?;
    let genuine = JoinReport {
        node_id: sender_id.clone(),
        peers: vec![PeerConfirmStatus {
            node_id: victim_id,
            outcome: PeerConfirmOutcome::Unreachable,
        }],
    };
    send_frame(&mut node, &mut node_seq, &sender_id, Message::JoinReport(genuine)).await?;
    let first = next_join_report(&mut viewer).await?;
    ensure!(first.node_id == sender_id, "a forged report must never reach the viewers: {first:?}");
    ensure!(
        first.peers.iter().all(|peer| peer.outcome == PeerConfirmOutcome::Unreachable),
        "the forwarded report must be the sender's own: {first:?}"
    );
    Ok(())
}

#[tokio::test]
async fn revoking_a_node_purges_its_buffered_dispatches() -> Result<()> {
    let root = scratch_dir("revoke-purge")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let worker_key = NodeKey::generate();
    let worker_id = worker_key.node_id();
    let operator_key = NodeKey::generate();
    roster.admit(&operator_entry(&hub_key, "hub-rig")).context("self-admit hub")?;
    roster.admit(&entry(&worker_key, "worker")).context("admit worker")?;
    roster.admit(&operator_entry(&operator_key, "operator")).context("admit operator")?;
    let hub_address = start_hub(Arc::clone(&roster), &hub_key, Arc::clone(&hub_state)).await?;
    let dispatch = StepDispatch {
        run_id: "run-1".to_owned(),
        step_id: "step-1".to_owned(),
        attempt: 1,
        dispatch_id: "dispatch-1".to_owned(),
        prompt: "work".to_owned(),
        context: None,
        model: None,
        engine: None,
        source: None,
    };
    hub_state.buffer_dispatch(&worker_id, &dispatch)?;
    let key = ("run-1".to_owned(), "step-1".to_owned());
    ensure!(hub_state.buffered_dispatch_keys()?.contains(&key), "the dispatch must start buffered");
    let (mut ws, mut seq) = connect_peer(&hub_address, &operator_key, false).await?;
    send_frame(&mut ws, &mut seq, &operator_key.node_id(), Message::Revoke(Revoke { node_id: worker_id })).await?;
    let purged = wait_until(|| hub_state.buffered_dispatch_keys().is_ok_and(|keys| !keys.contains(&key)), TEST_TIMEOUT).await;
    ensure!(
        purged,
        "revoking a node must purge its buffered dispatches; otherwise its steps stay orphan-exempt forever"
    );
    Ok(())
}

struct DispatchHub {
    address: String,
    dispatch_tx: mpsc::Sender<(String, Message)>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    serve: tokio::task::JoinHandle<()>,
}

async fn start_dispatch_hub(roster: Arc<RosterStore>, hub_key: &NodeKey, hub_state: Arc<HubState>) -> Result<DispatchHub> {
    let port = free_port()?;
    let listener = TcpListener::bind(("127.0.0.1", port)).await.context("bind hub listener")?;
    let identity = hub::HubIdentity {
        node_id: hub_key.node_id(),
        epoch: hub::INITIAL_EPOCH,
        key: hub_key.clone(),
    };
    let (dispatch_tx, dispatch_rx) = mpsc::channel(128);
    let (event_tx, mut event_rx) = mpsc::channel(128);
    tokio::spawn(async move { while event_rx.recv().await.is_some() {} });
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let serve = tokio::spawn(async move {
        let _ = hub::serve_with_listener(listener, roster, identity, hub_state, dispatch_rx, event_tx, shutdown_rx).await;
    });
    let address = tls::format_address(&format!("127.0.0.1:{port}"), &hub_key.public_hex());
    Ok(DispatchHub {
        address,
        dispatch_tx,
        shutdown_tx,
        serve,
    })
}

fn buffered_test_dispatch(run_id: &str, step_id: &str, dispatch_id: &str) -> StepDispatch {
    StepDispatch {
        run_id: run_id.to_owned(),
        step_id: step_id.to_owned(),
        attempt: 1,
        dispatch_id: dispatch_id.to_owned(),
        prompt: "Build it.".to_owned(),
        context: None,
        model: None,
        engine: Some("fake-engine".to_owned()),
        source: None,
    }
}

fn seed_dispatched_step(hub_state: &HubState, run_id: &str, step_id: &str, node_id: &str, dispatch_id: &str) -> Result<()> {
    use aankh_core::run::RunState;
    use aankh_core::run::StepOrigin;
    use aankh_core::run::StepRecord;
    use aankh_core::run::StepState;

    let definition = serde_json::json!({
        "step": [{ "id": step_id, "kind": "inference", "prompt": "Build it." }],
        "edge": []
    })
    .to_string();
    let mut record = StepRecord::new(step_id, StepOrigin::Authored);
    record.state = StepState::Running;
    record.node_id = Some(node_id.to_owned());
    record.dispatch_id = Some(dispatch_id.to_owned());
    record.attempts = 1;
    hub_state
        .insert_run(run_id, &definition, RunState::Running)
        .with_context(|| format!("insert run {run_id}"))?;
    hub_state
        .insert_steps(run_id, std::slice::from_ref(&record))
        .with_context(|| format!("insert steps for {run_id}"))?;
    Ok(())
}

#[tokio::test]
async fn dispatch_to_a_disconnected_node_buffers_and_flushes_on_resume() -> Result<()> {
    let root = scratch_dir("buffer-flush")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let rig_key = NodeKey::generate();
    let rig_id = rig_key.node_id();
    roster.admit(&entry(&hub_key, "hub-rig")).context("admit hub")?;
    roster.admit(&entry(&rig_key, "rig-b")).context("admit rig")?;
    let hub = start_dispatch_hub(Arc::clone(&roster), &hub_key, Arc::clone(&hub_state)).await?;
    seed_dispatched_step(&hub_state, "run-buffer", "step-1", &rig_id, "dispatch-1")?;

    hub.dispatch_tx
        .send((
            rig_id.clone(),
            Message::StepDispatch(buffered_test_dispatch("run-buffer", "step-1", "dispatch-1")),
        ))
        .await
        .context("queue dispatch")?;
    let buffered = wait_until(
        || {
            hub_state
                .buffered_dispatch_keys()
                .is_ok_and(|keys| keys.contains(&("run-buffer".to_owned(), "step-1".to_owned())))
        },
        TEST_TIMEOUT,
    )
    .await;
    ensure!(buffered, "a dispatch to a disconnected node must be buffered in hub state");

    let (mut ws, _seq) = connect_peer(&hub.address, &rig_key, false).await?;
    let delivered = loop {
        match recv_frame(&mut ws).await? {
            Message::StepDispatch(dispatch) => break dispatch,
            Message::RosterUpdate(_) | Message::CockpitNodeStatus(_) => {}
            other => anyhow::bail!("unexpected frame {other:?}"),
        }
    };
    ensure!(
        delivered.run_id == "run-buffer" && delivered.step_id == "step-1" && delivered.dispatch_id == "dispatch-1",
        "flushed dispatch: {delivered:?}"
    );
    let drained = hub_state.buffered_dispatch_keys().context("read buffer after flush")?;
    ensure!(drained.is_empty(), "the buffer must drain once the dispatch is delivered: {drained:?}");
    Ok(())
}

#[tokio::test]
async fn buffered_dispatch_survives_a_hub_restart() -> Result<()> {
    let root = scratch_dir("buffer-restart")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let rig_key = NodeKey::generate();
    let rig_id = rig_key.node_id();
    roster.admit(&entry(&hub_key, "hub-rig")).context("admit hub")?;
    roster.admit(&entry(&rig_key, "rig-b")).context("admit rig")?;
    let hub = start_dispatch_hub(Arc::clone(&roster), &hub_key, Arc::clone(&hub_state)).await?;
    seed_dispatched_step(&hub_state, "run-restart", "step-1", &rig_id, "dispatch-1")?;
    hub.dispatch_tx
        .send((
            rig_id.clone(),
            Message::StepDispatch(buffered_test_dispatch("run-restart", "step-1", "dispatch-1")),
        ))
        .await
        .context("queue dispatch")?;
    let buffered = wait_until(
        || {
            hub_state
                .buffered_dispatch_keys()
                .is_ok_and(|keys| keys.contains(&("run-restart".to_owned(), "step-1".to_owned())))
        },
        TEST_TIMEOUT,
    )
    .await;
    ensure!(buffered, "the dispatch must be buffered before the restart");

    hub.shutdown_tx.send(true).context("shut the hub down")?;
    hub.serve.await.context("join the hub serve task")?;
    drop(hub_state);
    let hub_state = open_hub_state(&root)?;
    let survived = hub_state.buffered_dispatch_keys().context("read the buffer after restart")?;
    ensure!(
        survived.contains(&("run-restart".to_owned(), "step-1".to_owned())),
        "a hub restart must not lose the buffered dispatch: {survived:?}"
    );

    let hub = start_dispatch_hub(Arc::clone(&roster), &hub_key, Arc::clone(&hub_state)).await?;
    let (mut ws, _seq) = connect_peer(&hub.address, &rig_key, false).await?;
    let delivered = loop {
        match recv_frame(&mut ws).await? {
            Message::StepDispatch(dispatch) => break dispatch,
            Message::RosterUpdate(_) | Message::CockpitNodeStatus(_) => {}
            other => anyhow::bail!("unexpected frame {other:?}"),
        }
    };
    ensure!(delivered.dispatch_id == "dispatch-1", "flushed dispatch after restart: {delivered:?}");
    Ok(())
}

#[tokio::test]
async fn a_cancelled_runs_buffered_dispatch_is_dropped_at_flush() -> Result<()> {
    use aankh_core::run::RunState;
    use aankh_core::run::StepState;

    let root = scratch_dir("buffer-cancel")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    let rig_key = NodeKey::generate();
    let rig_id = rig_key.node_id();
    roster.admit(&entry(&hub_key, "hub-rig")).context("admit hub")?;
    roster.admit(&entry(&rig_key, "rig-b")).context("admit rig")?;
    let hub = start_dispatch_hub(Arc::clone(&roster), &hub_key, Arc::clone(&hub_state)).await?;
    seed_dispatched_step(&hub_state, "run-cancel", "step-1", &rig_id, "dispatch-1")?;
    hub.dispatch_tx
        .send((
            rig_id.clone(),
            Message::StepDispatch(buffered_test_dispatch("run-cancel", "step-1", "dispatch-1")),
        ))
        .await
        .context("queue dispatch")?;
    let buffered = wait_until(
        || {
            hub_state
                .buffered_dispatch_keys()
                .is_ok_and(|keys| keys.contains(&("run-cancel".to_owned(), "step-1".to_owned())))
        },
        TEST_TIMEOUT,
    )
    .await;
    ensure!(buffered, "the dispatch must be buffered before the cancel");

    hub_state.update_run_state("run-cancel", RunState::Cancelled).context("cancel the run")?;
    let loaded = hub_state.load_run("run-cancel").context("load the run for cancel")?.context("run missing")?;
    let mut step = loaded.steps.into_iter().find(|step| step.step_id == "step-1").context("step missing")?;
    step.state = StepState::Cancelled;
    hub_state.upsert_step("run-cancel", &step).context("cancel the step")?;

    let (mut ws, _seq) = connect_peer(&hub.address, &rig_key, false).await?;
    let dropped = wait_until(|| hub_state.buffered_dispatch_keys().is_ok_and(|keys| keys.is_empty()), TEST_TIMEOUT).await;
    ensure!(dropped, "a cancelled run's buffered dispatch must be dropped at flush");
    let extra_key = NodeKey::generate();
    roster.admit(&entry(&extra_key, "rig-c")).context("admit rig-c")?;
    loop {
        match tokio::time::timeout(Duration::from_secs(5), recv_frame(&mut ws)).await {
            Ok(Ok(Message::StepDispatch(dispatch))) => anyhow::bail!("a cancelled run's buffered dispatch must not be delivered: {dispatch:?}"),
            Ok(Ok(Message::RosterUpdate(_))) => break,
            Ok(Ok(_)) => {}
            Ok(Err(error)) => return Err(error),
            Err(_) => anyhow::bail!("no roster update arrived to probe the resumed session"),
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_buffered_dispatch_does_not_age_out_into_an_orphan_failure() -> Result<()> {
    use aankh_core::run::RunEngine;
    use aankh_core::run::RunEngineConfig;
    use aankh_core::run::StepState;

    let root = scratch_dir("buffer-orphan")?;
    let roster = open_roster(&root)?;
    let hub_state = open_hub_state(&root)?;
    let hub_key = NodeKey::generate();
    roster.admit(&entry(&hub_key, "hub-rig")).context("admit hub")?;
    seed_dispatched_step(&hub_state, "run-orphan", "step-1", "rig-gone", "dispatch-1")?;
    hub_state
        .buffer_dispatch("rig-gone", &buffered_test_dispatch("run-orphan", "step-1", "dispatch-1"))
        .context("buffer the dispatch")?;

    let config = RunEngineConfig {
        tick: Duration::from_millis(20),
        retry_delay: Duration::from_millis(10),
        orphan_grace: Duration::from_millis(500),
        node_step_cap: 2,
    };
    let (dispatch_tx, dispatch_rx) = mpsc::channel(128);
    let (event_tx, event_rx) = mpsc::channel(128);
    let _dispatch_rx = dispatch_rx;
    let _event_tx = event_tx;
    let engine = Arc::new(RunEngine::new(Arc::clone(&hub_state), config, dispatch_tx).context("build engine")?);
    tokio::spawn(Arc::clone(&engine).run(event_rx));

    tokio::time::sleep(Duration::from_millis(2_000)).await;
    let loaded = hub_state.load_run("run-orphan").context("load the run")?.context("run missing")?;
    let step = loaded.steps.iter().find(|step| step.step_id == "step-1").context("step missing")?;
    ensure!(
        step.state == StepState::Running && step.node_id.as_deref() == Some("rig-gone") && step.attempts == 1,
        "a buffered dispatch must not age out: {step:?}"
    );
    let buffered = hub_state.buffered_dispatch_keys().context("read the buffer")?;
    ensure!(
        buffered.contains(&("run-orphan".to_owned(), "step-1".to_owned())),
        "the buffered dispatch must still be held: {buffered:?}"
    );
    Ok(())
}
