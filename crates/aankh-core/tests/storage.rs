use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use aankh_core::outbox::DEST_STORAGE;
use aankh_core::outbox::KIND_WEIGHTS;
use aankh_core::outbox::Outbox;
use aankh_core::outbox::OutboxConfig;
use aankh_core::weights;
use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use futures_util::SinkExt;
use futures_util::StreamExt;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use aankh_core::hub_state::HubSnapshot;
use aankh_core::identity::NodeKey;
use aankh_core::wire;
use aankh_protocol::Auth;
use aankh_protocol::Challenge;
use aankh_protocol::Envelope;
use aankh_protocol::Hello;
use aankh_protocol::HubCurrentHub;
use aankh_protocol::HubReplicate;
use aankh_protocol::Message;
use aankh_protocol::PROTOCOL_VERSION;
use aankh_protocol::RefusalCode;
use aankh_protocol::RosterEntry;
use aankh_protocol::RunArtifact;
use aankh_protocol::RunProvenance;
use aankh_protocol::RunTranscript;
use aankh_protocol::SeqState;
use aankh_protocol::WeightGet;
use aankh_protocol::WeightPut;
use aankh_protocol::WeightUse;
use aankh_protocol::challenge_sign_bytes;
use aankh_protocol::hello_sign_bytes;

fn scratch_dir(name: &str) -> Result<PathBuf> {
    let dir = std::env::temp_dir().join(format!("aankh-storage-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
    Ok(dir)
}

fn entry(key: &NodeKey, name: &str) -> RosterEntry {
    RosterEntry {
        node_id: key.node_id(),
        public_key: key.public_hex(),
        name: Some(name.to_owned()),
        tags: vec!["test".to_owned()],
    }
}

struct StorageRig {
    address: String,
    store: Arc<wire::storage::StorageStore>,
    task: JoinHandle<()>,
}

async fn start_storage(root: &Path, name: &str) -> Result<StorageRig> {
    let data_dir = root.join(format!("storage-{name}"));
    std::fs::create_dir_all(&data_dir).with_context(|| format!("create {}", data_dir.display()))?;
    let store = Arc::new(wire::storage::StorageStore::open(&wire::storage::db_path(&data_dir)).context("open the storage store")?);
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.context("bind the storage listener")?;
    let port = listener.local_addr().context("the storage address")?.port();
    let address = format!("ws://127.0.0.1:{port}");
    let store_task = Arc::clone(&store);
    let task = tokio::spawn(async move {
        let _ = wire::storage::serve(listener, store_task).await;
    });
    Ok(StorageRig { address, store, task })
}

struct RawClient {
    ws: WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    seq: SeqState,
    node_id: String,
}

async fn raw_client(address: &str, key: &NodeKey) -> Result<RawClient> {
    let (mut ws, _response) = connect_async::<&str>(address).await.context("dial storage")?;
    let node_id = key.node_id();
    let mut seq = SeqState::default();
    let mut hello = Hello {
        protocol_version: PROTOCOL_VERSION,
        node_id: node_id.clone(),
        public_key: key.public_hex(),
        name: None,
        tags: Vec::new(),
        viewer: false,
        signature: String::new(),
    };
    let hello_signature = key.sign(&hello_sign_bytes(&hello));
    hello.signature = aankh_protocol::hex::encode(&hello_signature.to_bytes());
    send_frame(&mut ws, &mut seq, &node_id, Message::Hello(hello)).await?;
    let challenge: Challenge = match recv_frame(&mut ws).await?.payload {
        Message::Challenge(challenge) => challenge,
        other => anyhow::bail!("storage sent {other:?} instead of a challenge"),
    };
    let auth_signature = key.sign(&challenge_sign_bytes(&node_id, &challenge.nonce));
    let auth = Message::Auth(Auth {
        signature: aankh_protocol::hex::encode(&auth_signature.to_bytes()),
    });
    send_frame(&mut ws, &mut seq, &node_id, auth).await?;
    Ok(RawClient { ws, seq, node_id })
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
    let text = serde_json::to_string(&envelope).context("encode the storage frame")?;
    ws.send(WsMessage::from(text)).await.context("send the storage frame")?;
    ws.flush().await.context("flush the storage frame")?;
    Ok(())
}

async fn recv_frame<S>(ws: &mut WebSocketStream<S>) -> Result<Envelope>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let frame = ws.next().await.context("the storage frame")?;
            let frame = frame.context("the storage stream")?;
            let WsMessage::Text(data) = frame else { continue };
            let envelope: Envelope = serde_json::from_str(data.as_ref()).context("decode the storage envelope")?;
            return Ok(envelope);
        }
    })
    .await
    .context("timed out waiting for a storage frame")?
}

async fn request(client: &mut RawClient, payload: Message) -> Result<()> {
    send_frame(&mut client.ws, &mut client.seq, &client.node_id, payload).await
}

async fn respond(client: &mut RawClient) -> Result<Message> {
    Ok(recv_frame(&mut client.ws).await?.payload)
}

#[tokio::test]
async fn stray_machine_is_refused_on_the_data_plane_while_the_roster_is_empty() -> Result<()> {
    let root = scratch_dir("gating")?;
    let storage = start_storage(&root, "gating").await?;
    let hub_key = NodeKey::generate();
    let peer_key = NodeKey::generate();
    let stray_key = NodeKey::generate();

    let data_plane_requests = [
        Message::WeightGet(WeightGet {
            model: "m".to_owned(),
            offset: 0,
        }),
        Message::WeightPut(WeightPut {
            model: "m".to_owned(),
            bytes: String::new(),
            size_bytes: 0,
            seq: 0,
            chunks: 1,
        }),
        Message::WeightUse(WeightUse {
            model: "m".to_owned(),
            in_use: true,
        }),
        Message::RunProvenance(RunProvenance {
            run_id: "r".to_owned(),
            events: Vec::new(),
        }),
        Message::RunTranscript(RunTranscript {
            run_id: "r".to_owned(),
            step_id: "s".to_owned(),
            attempt: 1,
            content: String::new(),
        }),
        Message::RunArtifact(RunArtifact {
            run_id: "r".to_owned(),
            path: "f".to_owned(),
            bytes: String::new(),
        }),
    ];
    for payload in data_plane_requests {
        let mut stray = raw_client(&storage.address, &stray_key).await?;
        request(&mut stray, payload).await?;
        let Message::Refused(refused) = respond(&mut stray).await? else {
            anyhow::bail!("the data plane must answer a stray machine while the roster is empty");
        };
        ensure!(
            refused.code == RefusalCode::NotAdmitted,
            "stray data-plane refusal must be NotAdmitted, got {}",
            refused.code
        );
    }

    let mut stray = raw_client(&storage.address, &stray_key).await?;
    request(&mut stray, Message::HubDiscover).await?;
    let Message::HubCurrentHub(HubCurrentHub { record }) = respond(&mut stray).await? else {
        anyhow::bail!("discovery must answer a stray machine");
    };
    ensure!(record.is_none(), "fresh storage must hold no hub record: {record:?}");

    let bootstrap = HubSnapshot {
        registry: vec![entry(&hub_key, "hub"), entry(&peer_key, "peer")],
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
    let snapshot_json = serde_json::to_string(&bootstrap).context("serialize the bootstrap snapshot")?;
    request(
        &mut stray,
        Message::HubReplicate(HubReplicate {
            epoch: 1,
            address: "ws://127.0.0.1:9".to_owned(),
            snapshot_json,
        }),
    )
    .await?;
    let Message::HubReplicated(ack) = respond(&mut stray).await? else {
        anyhow::bail!("the bootstrap replication must pass while the roster is empty");
    };
    ensure!(ack.epoch == 1, "bootstrap epoch {}", ack.epoch);

    let mut member = raw_client(&storage.address, &peer_key).await?;
    request(
        &mut member,
        Message::WeightGet(WeightGet {
            model: "missing".to_owned(),
            offset: 0,
        }),
    )
    .await?;
    let Message::Refused(refused) = respond(&mut member).await? else {
        anyhow::bail!("an admitted weight fetch must be answered after replication");
    };
    ensure!(refused.code == RefusalCode::WeightNotFound, "admitted weight fetch refusal: {}", refused.code);

    request(
        &mut stray,
        Message::WeightGet(WeightGet {
            model: "missing".to_owned(),
            offset: 0,
        }),
    )
    .await?;
    let Message::Refused(refused) = respond(&mut stray).await? else {
        anyhow::bail!("a stray weight fetch must be answered");
    };
    ensure!(
        refused.code == RefusalCode::NotAdmitted,
        "a stray stays out of a populated roster: {}",
        refused.code
    );

    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn chunked_weight_rides_the_outbox_and_reassembles() -> Result<()> {
    let root = scratch_dir("chunks")?;
    let storage = start_storage(&root, "chunks").await?;
    let key = NodeKey::generate();
    storage.store.set_roster(&[entry(&key, "up")])?;
    let outbox = Outbox::open(
        Path::new(":memory:"),
        OutboxConfig {
            ram_bytes: 1 << 20,
            disk_bytes: 1 << 20,
        },
    )
    .context("open the test outbox")?;
    let data: Vec<u8> = (0..200u32).map(|index| u8::try_from(index % 251).unwrap_or(0)).collect();
    weights::queue_weight_upload(&outbox, "big-model", &data, 64)?;
    let delivered = wire::storage::push_once(&storage.address, &key, &outbox).await?;
    ensure!(delivered, "no weight chunk was delivered");
    ensure!(
        outbox.pending(DEST_STORAGE, KIND_WEIGHTS, 64)?.is_empty(),
        "delivered chunk rows must be acknowledged"
    );
    let got = wire::storage::weight_get(&storage.address, &key, "big-model", Duration::from_secs(5)).await?;
    ensure!(got.as_deref() == Some(data.as_slice()), "the reassembled weight must match the upload");
    let rows = storage.store.weight_list()?;
    ensure!(
        rows.iter().any(|row| row.model == "big-model" && row.size_bytes == 200),
        "the weight registry row is missing: {rows:?}"
    );

    weights::queue_weight_upload(&outbox, "small-model", b"tiny", 64)?;
    let delivered = wire::storage::push_once(&storage.address, &key, &outbox).await?;
    ensure!(delivered, "the single-chunk weight was not delivered");
    let got = wire::storage::weight_get(&storage.address, &key, "small-model", Duration::from_secs(5)).await?;
    ensure!(got.as_deref() == Some(&b"tiny"[..]), "the single-chunk weight must round-trip");

    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn storage_serves_a_weight_larger_than_one_get_chunk() -> Result<()> {
    let root = scratch_dir("get-chunk")?;
    let storage = start_storage(&root, "get-chunk").await?;
    let key = NodeKey::generate();
    storage.store.set_roster(&[entry(&key, "up")])?;
    let outbox = Outbox::open(
        Path::new(":memory:"),
        OutboxConfig {
            ram_bytes: 4 << 20,
            disk_bytes: 64 << 20,
        },
    )
    .context("open the test outbox")?;
    let size = usize::try_from(wire::storage::WEIGHT_CHUNK_BYTES + 1).context("the get chunk constant is out of range")?;
    let data = vec![0xA5u8; size];
    weights::queue_weight_upload(&outbox, "huge-model", &data, 1 << 20)?;
    let delivered = wire::storage::push_once(&storage.address, &key, &outbox).await?;
    ensure!(delivered, "the huge weight chunks were not delivered");
    let got = wire::storage::weight_get(&storage.address, &key, "huge-model", Duration::from_secs(30)).await?;
    ensure!(got.as_deref() == Some(data.as_slice()), "a multi-chunk fetch must reassemble the full weight");
    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn a_shed_chunk_aborts_the_upload_and_drains_its_rows() -> Result<()> {
    let root = scratch_dir("gap")?;
    let storage = start_storage(&root, "gap").await?;
    let key = NodeKey::generate();
    storage.store.set_roster(&[entry(&key, "up")])?;
    let outbox = Outbox::open(
        Path::new(":memory:"),
        OutboxConfig {
            ram_bytes: 1 << 20,
            disk_bytes: 1 << 20,
        },
    )
    .context("open the test outbox")?;
    let data = vec![0x5Au8; 100];
    weights::queue_weight_upload(&outbox, "gap-model", &data, 32)?;
    outbox.acknowledge(DEST_STORAGE, KIND_WEIGHTS, 1)?;
    let delivered = wire::storage::push_once(&storage.address, &key, &outbox).await?;
    ensure!(!delivered, "a gapped upload must not report delivery");
    ensure!(
        outbox.pending(DEST_STORAGE, KIND_WEIGHTS, 64)?.is_empty(),
        "the rows of an aborted upload must drain"
    );
    let rows = storage.store.weight_list()?;
    ensure!(rows.is_empty(), "no partial weight may register: {rows:?}");
    storage.task.abort();
    Ok(())
}
