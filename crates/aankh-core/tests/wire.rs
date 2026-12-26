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
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use aankh_core::identity::NodeKey;
use aankh_core::roster::RosterStore;
use aankh_core::wire::hub;
use aankh_core::wire::node;

use aankh_protocol::Challenge;
use aankh_protocol::Envelope;
use aankh_protocol::Hello;
use aankh_protocol::Message;
use aankh_protocol::PROTOCOL_VERSION;
use aankh_protocol::RefusalCode;
use aankh_protocol::RosterEntry;
use aankh_protocol::RosterUpdate;
use aankh_protocol::SeqState;
use aankh_protocol::Welcome;
use aankh_protocol::hello_sign_bytes;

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

async fn start_hub(roster: Arc<RosterStore>, hub_key: &NodeKey) -> Result<String> {
    let port = free_port()?;
    let listener = TcpListener::bind(("127.0.0.1", port)).await.context("bind hub listener")?;
    let identity = hub::HubIdentity {
        node_id: hub_key.node_id(),
        epoch: hub::INITIAL_EPOCH,
    };
    tokio::spawn(async move {
        let _ = hub::serve_with_listener(listener, roster, identity).await;
    });
    Ok(format!("ws://127.0.0.1:{port}"))
}

fn spawn_node(hub_address: &str, key: NodeKey, name: &str) -> Arc<node::NodeState> {
    let state = Arc::new(node::NodeState::default());
    let config = node::NodeClientConfig {
        hub_address: hub_address.to_owned(),
        node_key: key,
        name: Some(name.to_owned()),
        tags: vec!["test".to_owned()],
    };
    tokio::spawn(node::run(config, Arc::clone(&state)));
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
    let hub_address = start_hub(Arc::clone(&roster), &hub_key).await?;
    let state = spawn_node(&hub_address, node_key, "rig-2");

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
    let hub_address = start_hub(Arc::clone(&roster), &hub_key).await?;
    let state = spawn_node(&hub_address, rig1_key, "rig-1");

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
    let hub_address = start_hub(Arc::clone(&roster), &hub_key).await?;
    let state1 = spawn_node(&hub_address, rig1_key, "rig-1");
    let state2 = spawn_node(&hub_address, rig2_key, "rig-2");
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
    let hub_address = start_hub(Arc::clone(&roster), &hub_key).await?;

    let mut hello = Hello {
        protocol_version: PROTOCOL_VERSION,
        node_id: victim_key.node_id(),
        public_key: victim_key.public_hex(),
        name: Some("spoof".to_owned()),
        tags: vec![],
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
    let hub_address = start_hub(Arc::clone(&roster), &hub_key).await?;
    let state = spawn_node(&hub_address, outsider_key, "outsider");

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
    let hub_address = start_hub(Arc::clone(&roster), &hub_key).await?;

    let mut hello = Hello {
        protocol_version: (2 << 16) | 1,
        node_id: node_key.node_id(),
        public_key: node_key.public_hex(),
        name: Some("future".to_owned()),
        tags: vec![],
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
            tokio::time::sleep(Duration::from_secs(2)).await;
        });
    });
    let node_key = NodeKey::generate();
    let state = spawn_node(&hub_address, node_key, "rig-x");

    let stale = wait_until(|| state.stale_rejections() >= 1, TEST_TIMEOUT).await;
    ensure!(stale, "stale-epoch frame was not rejected");
    let seen = state.roster();
    ensure!(seen.iter().all(|e| e.node_id != ROGUE_ID), "rogue entry must not be applied: {seen:?}");
    ensure!(state.epoch() == 5, "epoch must come from the welcome");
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
