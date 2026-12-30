use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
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
use sha2::Digest;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use aankh_core::hub_state::HubSnapshot;
use aankh_core::identity::NodeKey;
use aankh_core::wire;
use aankh_core::wire::storage::CasOutcome;
use aankh_core::wire::storage::ReplicateOutcome;
use aankh_core::wire::tls;
use aankh_protocol::Auth;
use aankh_protocol::Challenge;
use aankh_protocol::Envelope;
use aankh_protocol::Hello;
use aankh_protocol::HubCurrentHub;
use aankh_protocol::HubRecord;
use aankh_protocol::HubReplicate;
use aankh_protocol::MAX_EPOCH_JUMP;
use aankh_protocol::Message;
use aankh_protocol::PROTOCOL_VERSION;
use aankh_protocol::RefusalCode;
use aankh_protocol::Role;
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

const CLIENT_TIMEOUT: Duration = Duration::from_secs(2);

fn content_id(data: &[u8]) -> String {
    format!("sha256:{}", aankh_protocol::hex::encode(&sha2::Sha256::digest(data)))
}

async fn weight_get(address: &str, key: &NodeKey, model: &str, timeout: Duration) -> Result<Option<Vec<u8>>> {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "aankh-weight-test-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let result = wire::storage::weight_get_to_file(address, key, model, timeout, &path, 0).await;
    let bytes = if matches!(result, Ok(true)) { Some(std::fs::read(&path)?) } else { None };
    let _ = std::fs::remove_file(&path);
    result.map(|_| bytes)
}

fn hub_address(key: &NodeKey) -> String {
    tls::format_address("127.0.0.1:9", &key.public_hex())
}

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
        role: Role::Node,
        address: None,
    }
}

fn empty_snapshot(registry: Vec<RosterEntry>) -> Result<String> {
    let snapshot = HubSnapshot {
        registry,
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
    serde_json::to_string(&snapshot).context("serialize the snapshot")
}

struct StorageRig {
    address: String,
    key: NodeKey,
    store: Arc<wire::storage::StorageStore>,
    task: JoinHandle<()>,
}

async fn start_storage(root: &Path, name: &str) -> Result<StorageRig> {
    let data_dir = root.join(format!("storage-{name}"));
    std::fs::create_dir_all(&data_dir).with_context(|| format!("create {}", data_dir.display()))?;
    let store = Arc::new(wire::storage::StorageStore::open(&wire::storage::db_path(&data_dir)).context("open the storage store")?);
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.context("bind the storage listener")?;
    let port = listener.local_addr().context("the storage address")?.port();
    let storage_key = NodeKey::generate();
    let address = tls::format_address(&format!("127.0.0.1:{port}"), &storage_key.public_hex());
    let store_task = Arc::clone(&store);
    let rig_key = storage_key.clone();
    let task = tokio::spawn(async move {
        let _ = wire::storage::serve(listener, store_task, &storage_key).await;
    });
    Ok(StorageRig {
        address,
        key: rig_key,
        store,
        task,
    })
}

struct RawClient {
    ws: tls::ClientStream,
    seq: SeqState,
    node_id: String,
}

async fn raw_client(address: &str, key: &NodeKey) -> Result<RawClient> {
    let mut ws = tls::connect(address, None).await.context("dial storage")?;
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
    send_frame_at_epoch(ws, seq, node_id, 0, payload).await
}

async fn send_frame_at_epoch<S>(ws: &mut WebSocketStream<S>, seq: &mut SeqState, node_id: &str, epoch: u64, payload: Message) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let envelope = Envelope {
        epoch,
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

async fn request_at_epoch(client: &mut RawClient, epoch: u64, payload: Message) -> Result<()> {
    send_frame_at_epoch(&mut client.ws, &mut client.seq, &client.node_id, epoch, payload).await
}

async fn respond(client: &mut RawClient) -> Result<Message> {
    Ok(recv_frame(&mut client.ws).await?.payload)
}

fn put(model: &str, data: &[u8], seq: u32, chunks: u32, size_bytes: u64) -> Message {
    Message::WeightPut(WeightPut {
        model: model.to_owned(),
        bytes: aankh_protocol::hex::encode(data),
        size_bytes,
        seq,
        chunks,
    })
}

#[tokio::test]
async fn former_hub_cannot_write_or_replicate_after_authority_changes() -> Result<()> {
    let root = scratch_dir("former-hub")?;
    let storage = start_storage(&root, "former-hub").await?;
    let old = NodeKey::generate();
    let new = NodeKey::generate();
    storage.store.set_hub_ids([old.node_id(), new.node_id()]);
    let snapshot = empty_snapshot(vec![entry(&old, "old"), entry(&new, "new")])?;
    ensure!(wire::storage::replicate(&storage.address, &old, 1, &hub_address(&old), &snapshot, CLIENT_TIMEOUT).await? == ReplicateOutcome::Replicated(1));
    let next = HubRecord {
        node_id: new.node_id(),
        address: hub_address(&new),
        epoch: 2,
    };
    ensure!(wire::storage::cas_record(&storage.address, &new, 1, &next, CLIENT_TIMEOUT).await? == CasOutcome::Swapped(2));
    ensure!(wire::storage::fetch_state(&storage.address, &old, CLIENT_TIMEOUT).await?.record == Some(next.clone()));
    ensure!(
        wire::storage::replicate(&storage.address, &old, 3, &hub_address(&old), &snapshot, CLIENT_TIMEOUT).await?
            == ReplicateOutcome::Refused(RefusalCode::StaleAuthority)
    );
    ensure!(wire::storage::replicate(&storage.address, &new, 2, &hub_address(&new), &snapshot, CLIENT_TIMEOUT).await? == ReplicateOutcome::Replicated(2));
    let mut client = raw_client(&storage.address, &old).await?;
    request_at_epoch(
        &mut client,
        1,
        Message::RunTranscript(RunTranscript {
            run_id: "run".to_owned(),
            step_id: "step".to_owned(),
            attempt: 1,
            content: "forged".to_owned(),
        }),
    )
    .await?;
    ensure!(matches!(respond(&mut client).await?, Message::Refused(refused) if refused.code == RefusalCode::StaleAuthority));
    ensure!(storage.store.list_runs()?.is_empty());
    let back = HubRecord {
        node_id: old.node_id(),
        address: hub_address(&old),
        epoch: 3,
    };
    ensure!(wire::storage::cas_record(&storage.address, &old, 2, &back, CLIENT_TIMEOUT).await? == CasOutcome::Swapped(3));
    let mut client = raw_client(&storage.address, &old).await?;
    request_at_epoch(
        &mut client,
        1,
        Message::RunArtifact(RunArtifact {
            run_id: "run".to_owned(),
            path: "artifact".to_owned(),
            bytes: "00".to_owned(),
        }),
    )
    .await?;
    ensure!(matches!(respond(&mut client).await?, Message::Refused(refused) if refused.code == RefusalCode::StaleAuthority));
    ensure!(storage.store.list_runs()?.is_empty());
    let next = HubRecord {
        node_id: new.node_id(),
        address: hub_address(&new),
        epoch: 4,
    };
    ensure!(wire::storage::cas_record(&storage.address, &new, 3, &next, CLIENT_TIMEOUT).await? == CasOutcome::Swapped(4));
    let revoked = empty_snapshot(vec![entry(&new, "new")])?;
    ensure!(wire::storage::replicate(&storage.address, &new, 4, &hub_address(&new), &revoked, CLIENT_TIMEOUT).await? == ReplicateOutcome::Replicated(4));
    ensure!(wire::storage::fetch_state(&storage.address, &old, CLIENT_TIMEOUT).await.is_err());
    ensure!(wire::storage::discover(&storage.address, &old, CLIENT_TIMEOUT).await.is_err());
    ensure!(
        wire::storage::replicate(&storage.address, &old, 5, &hub_address(&old), &snapshot, CLIENT_TIMEOUT).await?
            == ReplicateOutcome::Refused(RefusalCode::NotAuthorized)
    );
    let forged = HubRecord {
        node_id: old.node_id(),
        address: hub_address(&old),
        epoch: 5,
    };
    ensure!(wire::storage::cas_record(&storage.address, &old, 4, &forged, CLIENT_TIMEOUT).await? == CasOutcome::Refused(RefusalCode::NotAuthorized));
    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn bootstrap_cas_seeds_only_the_authenticated_hub_and_empty_roster_revokes_it() -> Result<()> {
    let root = scratch_dir("bootstrap-cas")?;
    let storage = start_storage(&root, "bootstrap-cas").await?;
    let hub = NodeKey::generate();
    let standby = NodeKey::generate();
    storage.store.set_hub_ids([hub.node_id(), standby.node_id()]);
    let record = HubRecord {
        node_id: hub.node_id(),
        address: hub_address(&hub),
        epoch: 1,
    };
    let mismatched = HubRecord {
        address: hub_address(&standby),
        ..record.clone()
    };
    ensure!(wire::storage::cas_record(&storage.address, &hub, 0, &mismatched, CLIENT_TIMEOUT).await? == CasOutcome::Refused(RefusalCode::Malformed));
    ensure!(storage.store.hub_record()?.is_none());
    ensure!(wire::storage::cas_record(&storage.address, &hub, 0, &record, CLIENT_TIMEOUT).await? == CasOutcome::Swapped(1));
    ensure!(wire::storage::fetch_state(&storage.address, &hub, CLIENT_TIMEOUT).await?.record == Some(record));
    ensure!(wire::storage::fetch_state(&storage.address, &standby, CLIENT_TIMEOUT).await.is_err());
    let snapshot = empty_snapshot(vec![entry(&hub, "hub"), entry(&standby, "standby")])?;
    ensure!(
        wire::storage::replicate(&storage.address, &hub, 1, &hub_address(&standby), &snapshot, CLIENT_TIMEOUT).await?
            == ReplicateOutcome::Refused(RefusalCode::Malformed)
    );
    ensure!(wire::storage::replicate(&storage.address, &hub, 1, &hub_address(&hub), &snapshot, CLIENT_TIMEOUT).await? == ReplicateOutcome::Replicated(1));
    ensure!(wire::storage::fetch_state(&storage.address, &standby, CLIENT_TIMEOUT).await.is_ok());
    storage.store.set_roster(&[])?;
    ensure!(wire::storage::fetch_state(&storage.address, &hub, CLIENT_TIMEOUT).await.is_err());
    ensure!(wire::storage::fetch_state(&storage.address, &standby, CLIENT_TIMEOUT).await.is_err());
    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn uploads_reject_overflow_corruption_and_other_uploaders() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let root = scratch_dir("upload-bounds")?;
    let storage = start_storage(&root, "upload-bounds").await?;
    let owner = NodeKey::generate();
    let other = NodeKey::generate();
    storage.store.set_roster(&[entry(&owner, "owner"), entry(&other, "other")])?;
    let model = content_id(b"abcd");
    let mut client = raw_client(&storage.address, &owner).await?;
    request(&mut client, put(&model, b"abc", 0, 2, 4)).await?;
    ensure!(matches!(respond(&mut client).await?, Message::Stored(_)));
    let staging = root
        .join("storage-upload-bounds")
        .join("weight-staging")
        .join(aankh_protocol::hex::encode(model.as_bytes()));
    ensure!(staging.exists());
    ensure!(std::fs::metadata(&staging)?.permissions().mode() & 0o777 == 0o600);
    let mut intruder = raw_client(&storage.address, &other).await?;
    request(&mut intruder, put(&model, b"d", 1, 2, 4)).await?;
    ensure!(matches!(respond(&mut intruder).await?, Message::Refused(refused) if refused.code == RefusalCode::Malformed));
    ensure!(staging.exists());
    request(&mut client, put(&model, b"de", 1, 2, 4)).await?;
    ensure!(matches!(respond(&mut client).await?, Message::Refused(refused) if refused.code == RefusalCode::Malformed));
    ensure!(!staging.exists());
    ensure!(weight_get(&storage.address, &owner, &model, CLIENT_TIMEOUT).await?.is_none());
    request(&mut client, put(&model, b"a", 0, 2, 4)).await?;
    ensure!(matches!(respond(&mut client).await?, Message::Stored(_)));
    request(
        &mut client,
        Message::WeightPut(WeightPut {
            model: model.clone(),
            bytes: "zz".to_owned(),
            size_bytes: 4,
            seq: 1,
            chunks: 2,
        }),
    )
    .await?;
    ensure!(matches!(respond(&mut client).await?, Message::Refused(refused) if refused.code == RefusalCode::Malformed));
    ensure!(!staging.exists());
    request(&mut client, put(&model, b"xxxx", 0, 1, 4)).await?;
    ensure!(matches!(respond(&mut client).await?, Message::Refused(refused) if refused.code == RefusalCode::Malformed));
    ensure!(!staging.exists());
    ensure!(storage.store.weight_list()?.is_empty());
    request(&mut client, put(&model, b"abcd", 0, 1, 4)).await?;
    ensure!(matches!(respond(&mut client).await?, Message::Stored(_)));
    let path = root
        .join("storage-upload-bounds")
        .join("weights")
        .join(aankh_protocol::hex::encode(model.as_bytes()));
    std::fs::write(path, b"xxxx")?;
    ensure!(weight_get(&storage.address, &owner, &model, CLIENT_TIMEOUT).await.is_err());
    storage.task.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_uploads_have_a_global_reservation_limit_and_expire() -> Result<()> {
    let root = scratch_dir("upload-quota")?;
    let storage = start_storage(&root, "upload-quota").await?;
    let key = NodeKey::generate();
    storage.store.set_roster(&[entry(&key, "up")])?;
    let second_store = Arc::new(wire::storage::StorageStore::open(&wire::storage::db_path(&root.join("storage-upload-quota")))?);
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let second_key = NodeKey::generate();
    let second_address = tls::format_address(&listener.local_addr()?.to_string(), &second_key.public_hex());
    let second_task = tokio::spawn(async move {
        let _ = wire::storage::serve(listener, second_store, &second_key).await;
    });
    let attempts = (0..33u8).map(|index| {
        let address = if index % 2 == 0 { storage.address.clone() } else { second_address.clone() };
        let key = key.clone();
        async move {
            let mut client = raw_client(&address, &key).await?;
            let model = content_id(&[index, 42]);
            request(&mut client, put(&model, &[index], 0, 2, 2)).await?;
            Ok::<_, anyhow::Error>((model, respond(&mut client).await?))
        }
    });
    let results = futures_util::future::join_all(attempts).await.into_iter().collect::<Result<Vec<_>>>()?;
    ensure!(results.iter().filter(|(_, result)| matches!(result, Message::Stored(_))).count() == 32);
    ensure!(
        results
            .iter()
            .filter(|(_, result)| matches!(result, Message::Refused(refused) if refused.code == RefusalCode::Malformed))
            .count()
            == 1
    );
    let staging_dir = root.join("storage-upload-quota").join("weight-staging");
    ensure!(std::fs::read_dir(&staging_dir)?.count() == 32);
    let stale = &results
        .iter()
        .find(|(_, result)| matches!(result, Message::Stored(_)))
        .context("missing staged upload")?
        .0;
    let conn = rusqlite::Connection::open(wire::storage::db_path(&root.join("storage-upload-quota")))?;
    conn.execute("UPDATE weight_uploads SET updated_ms = 0 WHERE model = ?1", [stale])?;
    let mut client = raw_client(&storage.address, &key).await?;
    let model = content_id(&[100, 42]);
    request(&mut client, put(&model, &[100], 0, 2, 2)).await?;
    ensure!(matches!(respond(&mut client).await?, Message::Stored(_)));
    ensure!(!staging_dir.join(aankh_protocol::hex::encode(stale.as_bytes())).exists());
    ensure!(std::fs::read_dir(&staging_dir)?.count() == 32);
    storage.task.abort();
    second_task.abort();
    let reopened = wire::storage::StorageStore::open(&wire::storage::db_path(&root.join("storage-upload-quota")))?;
    ensure!(std::fs::read_dir(&staging_dir)?.count() == 32);
    conn.execute("UPDATE weight_uploads SET updated_ms = 0", [])?;
    drop(conn);
    drop(reopened);
    let reopened = wire::storage::StorageStore::open(&wire::storage::db_path(&root.join("storage-upload-quota")))?;
    ensure!(std::fs::read_dir(&staging_dir)?.count() == 0);
    ensure!(reopened.weight_list()?.is_empty());
    Ok(())
}

#[tokio::test]
async fn simultaneous_reservations_cannot_exceed_available_space() -> Result<()> {
    let root = scratch_dir("upload-reservation")?;
    let storage = start_storage(&root, "upload-reservation").await?;
    let key = NodeKey::generate();
    storage.store.set_roster(&[entry(&key, "up")])?;
    let usable = storage.store.disk_free()?.saturating_sub(1024 * 1024 * 1024).min(128 * 1024 * 1024 * 1024);
    ensure!(usable > 2, "insufficient disk space for reservation test");
    let size = usable / 2 + 1;
    let mut first = raw_client(&storage.address, &key).await?;
    let mut second = raw_client(&storage.address, &key).await?;
    request(&mut first, put(&content_id(b"one"), b"a", 0, 2, size)).await?;
    ensure!(matches!(respond(&mut first).await?, Message::Stored(_)));
    request(&mut second, put(&content_id(b"two"), b"b", 0, 2, size)).await?;
    ensure!(matches!(respond(&mut second).await?, Message::Refused(refused) if refused.code == RefusalCode::Malformed));
    let staging = root.join("storage-upload-reservation").join("weight-staging");
    ensure!(std::fs::read_dir(staging)?.count() == 1);
    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn storage_files_and_directories_are_private() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let root = scratch_dir("permissions")?;
    let storage = start_storage(&root, "permissions").await?;
    let key = NodeKey::generate();
    storage.store.set_roster(&[entry(&key, "up")])?;
    let mut client = raw_client(&storage.address, &key).await?;
    let model = content_id(b"weight");
    request(&mut client, put(&model, b"weight", 0, 1, 6)).await?;
    ensure!(matches!(respond(&mut client).await?, Message::Stored(_)));
    storage.store.write_transcript("run", "step", 1, "secret")?;
    storage.store.write_artifact("run", "nested/file", b"secret")?;
    let base = root.join("storage-permissions");
    let run = base.join("runs").join(weights::safe_key("run"));
    let paths = [
        (base.clone(), 0o700),
        (base.join("storage.sqlite"), 0o600),
        (base.join("weights"), 0o700),
        (base.join("weight-staging"), 0o700),
        (base.join("weights").join(aankh_protocol::hex::encode(model.as_bytes())), 0o600),
        (run.clone(), 0o700),
        (run.join("transcripts"), 0o700),
        (run.join("transcripts").join(format!("{}-a1.txt", weights::safe_key("step"))), 0o600),
        (run.join("files").join(weights::safe_key("nested")), 0o700),
        (run.join("files").join(weights::safe_key("nested")).join(weights::safe_key("file")), 0o600),
    ];
    for (path, mode) in paths {
        ensure!(
            std::fs::metadata(&path)?.permissions().mode() & 0o777 == mode,
            "incorrect permissions on {}",
            path.display()
        );
    }
    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn stray_machine_is_refused_everywhere_until_a_hub_bootstraps_the_roster() -> Result<()> {
    let root = scratch_dir("gating")?;
    let storage = start_storage(&root, "gating").await?;
    let hub_key = NodeKey::generate();
    let peer_key = NodeKey::generate();
    let stray_key = NodeKey::generate();
    storage.store.set_hub_ids([hub_key.node_id()]);

    let requests = [
        (
            Message::WeightGet(WeightGet {
                model: "m".to_owned(),
                offset: 0,
            }),
            RefusalCode::NotAdmitted,
        ),
        (
            Message::WeightPut(WeightPut {
                model: "m".to_owned(),
                bytes: String::new(),
                size_bytes: 0,
                seq: 0,
                chunks: 1,
            }),
            RefusalCode::NotAdmitted,
        ),
        (
            Message::WeightUse(WeightUse {
                model: "m".to_owned(),
                in_use: true,
            }),
            RefusalCode::NotAdmitted,
        ),
        (Message::HubDiscover, RefusalCode::NotAdmitted),
        (Message::HubStateRequest, RefusalCode::NotAuthorized),
        (
            Message::HubReplicate(HubReplicate {
                epoch: 1,
                address: "wss://127.0.0.1:9".to_owned(),
                snapshot_json: empty_snapshot(vec![entry(&stray_key, "stray")])?,
            }),
            RefusalCode::NotAuthorized,
        ),
        (
            Message::RunProvenance(RunProvenance {
                run_id: "r".to_owned(),
                events: Vec::new(),
            }),
            RefusalCode::NotAuthorized,
        ),
        (
            Message::RunTranscript(RunTranscript {
                run_id: "r".to_owned(),
                step_id: "s".to_owned(),
                attempt: 1,
                content: String::new(),
            }),
            RefusalCode::NotAuthorized,
        ),
        (
            Message::RunArtifact(RunArtifact {
                run_id: "r".to_owned(),
                path: "f".to_owned(),
                bytes: String::new(),
            }),
            RefusalCode::NotAuthorized,
        ),
    ];
    for (payload, expected) in requests {
        let mut stray = raw_client(&storage.address, &stray_key).await?;
        let label = format!("{payload:?}");
        request(&mut stray, payload).await?;
        let Message::Refused(refused) = respond(&mut stray).await? else {
            anyhow::bail!("{label} from a stray machine must be refused");
        };
        ensure!(refused.code == expected, "{label} refused with {}", refused.code);
    }

    let swap = wire::storage::cas_record(
        &storage.address,
        &stray_key,
        0,
        &HubRecord {
            node_id: stray_key.node_id(),
            address: "wss://127.0.0.1:9".to_owned(),
            epoch: 1,
        },
        CLIENT_TIMEOUT,
    )
    .await?;
    ensure!(swap == CasOutcome::Refused(RefusalCode::NotAuthorized), "stray CAS: {swap:?}");
    ensure!(storage.store.hub_record()?.is_none(), "a stray must not claim the hub record");
    ensure!(storage.store.roster()?.is_empty(), "a stray must not seed the roster");

    let mut hub = raw_client(&storage.address, &hub_key).await?;
    request(&mut hub, Message::HubDiscover).await?;
    let Message::HubCurrentHub(HubCurrentHub { record }) = respond(&mut hub).await? else {
        anyhow::bail!("discovery must answer a hub-eligible machine");
    };
    ensure!(record.is_none(), "fresh storage must hold no hub record: {record:?}");

    let snapshot_json = empty_snapshot(vec![entry(&hub_key, "hub"), entry(&peer_key, "peer")])?;
    let outcome = wire::storage::replicate(&storage.address, &hub_key, 1, &hub_address(&hub_key), &snapshot_json, CLIENT_TIMEOUT).await?;
    ensure!(outcome == ReplicateOutcome::Replicated(1), "bootstrap replication: {outcome:?}");

    let missing = weight_get(&storage.address, &peer_key, &content_id(b"missing"), CLIENT_TIMEOUT).await?;
    ensure!(missing.is_none(), "an admitted weight fetch must be answered after replication");
    let stray = weight_get(&storage.address, &stray_key, &content_id(b"missing"), CLIENT_TIMEOUT).await;
    ensure!(stray.is_err(), "a stray stays out of a populated roster");

    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn admitted_non_hub_member_cannot_touch_hub_state_or_runs() -> Result<()> {
    let root = scratch_dir("member")?;
    let storage = start_storage(&root, "member").await?;
    let hub_key = NodeKey::generate();
    let member_key = NodeKey::generate();
    storage.store.set_hub_ids([hub_key.node_id()]);
    let snapshot_json = empty_snapshot(vec![entry(&hub_key, "hub"), entry(&member_key, "member")])?;
    let outcome = wire::storage::replicate(&storage.address, &hub_key, 1, &hub_address(&hub_key), &snapshot_json, CLIENT_TIMEOUT).await?;
    ensure!(outcome == ReplicateOutcome::Replicated(1), "bootstrap replication: {outcome:?}");
    let record = storage.store.hub_record()?;

    let replicated = wire::storage::replicate(&storage.address, &member_key, 2, "wss://127.0.0.1:10", &snapshot_json, CLIENT_TIMEOUT).await?;
    ensure!(
        replicated == ReplicateOutcome::Refused(RefusalCode::NotAuthorized),
        "member replication: {replicated:?}"
    );
    let swap = wire::storage::cas_record(
        &storage.address,
        &member_key,
        1,
        &HubRecord {
            node_id: member_key.node_id(),
            address: "wss://127.0.0.1:10".to_owned(),
            epoch: 2,
        },
        CLIENT_TIMEOUT,
    )
    .await?;
    ensure!(swap == CasOutcome::Refused(RefusalCode::NotAuthorized), "member CAS: {swap:?}");
    let fetched = wire::storage::fetch_state(&storage.address, &member_key, CLIENT_TIMEOUT).await;
    ensure!(fetched.is_err(), "a member must not fetch hub state");
    let mut member = raw_client(&storage.address, &member_key).await?;
    request(
        &mut member,
        Message::RunTranscript(RunTranscript {
            run_id: "r".to_owned(),
            step_id: "s".to_owned(),
            attempt: 1,
            content: "forged".to_owned(),
        }),
    )
    .await?;
    let Message::Refused(refused) = respond(&mut member).await? else {
        anyhow::bail!("a member run write must be refused");
    };
    ensure!(refused.code == RefusalCode::NotAuthorized, "member run write: {}", refused.code);
    ensure!(storage.store.list_runs()?.is_empty(), "a refused run write must not land");
    ensure!(storage.store.hub_record()? == record, "a member must not move the hub record");

    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn junk_snapshots_and_implausible_epochs_leave_storage_intact() -> Result<()> {
    let root = scratch_dir("junk")?;
    let storage = start_storage(&root, "junk").await?;
    let hub_key = NodeKey::generate();
    let other_key = NodeKey::generate();
    storage.store.set_hub_ids([hub_key.node_id(), other_key.node_id()]);
    let snapshot_json = empty_snapshot(vec![entry(&hub_key, "hub")])?;
    let outcome = wire::storage::replicate(&storage.address, &hub_key, 1, &hub_address(&hub_key), &snapshot_json, CLIENT_TIMEOUT).await?;
    ensure!(outcome == ReplicateOutcome::Replicated(1), "bootstrap replication: {outcome:?}");
    let record = storage.store.hub_record()?;
    let roster = storage.store.roster()?;

    let junk = wire::storage::replicate(&storage.address, &hub_key, 1, &hub_address(&hub_key), "junk", CLIENT_TIMEOUT).await?;
    ensure!(
        junk == ReplicateOutcome::Refused(RefusalCode::Malformed),
        "a junk snapshot must be refused: {junk:?}"
    );
    let jump = 1 + MAX_EPOCH_JUMP + 1;
    let replicated = wire::storage::replicate(&storage.address, &hub_key, jump, &hub_address(&hub_key), &snapshot_json, CLIENT_TIMEOUT).await?;
    ensure!(
        replicated == ReplicateOutcome::Refused(RefusalCode::StaleAuthority),
        "implausible replication epoch: {replicated:?}"
    );
    let mut next = HubRecord {
        node_id: hub_key.node_id(),
        address: hub_address(&hub_key),
        epoch: jump,
    };
    let swap = wire::storage::cas_record(&storage.address, &hub_key, 1, &next, CLIENT_TIMEOUT).await?;
    ensure!(swap == CasOutcome::Refused(RefusalCode::Malformed), "implausible CAS epoch: {swap:?}");
    next.epoch = 2;
    let swap = wire::storage::cas_record(&storage.address, &other_key, 1, &next, CLIENT_TIMEOUT).await?;
    ensure!(swap == CasOutcome::Refused(RefusalCode::NotAuthorized), "CAS naming another node: {swap:?}");

    ensure!(storage.store.hub_snapshot()? == Some(snapshot_json), "the stored snapshot must be intact");
    ensure!(storage.store.roster()? == roster, "the stored roster must be intact");
    ensure!(storage.store.hub_record()? == record, "the hub record must be intact");

    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn a_node_cannot_release_another_nodes_pin_or_overwrite_a_weight() -> Result<()> {
    let root = scratch_dir("pins")?;
    let storage = start_storage(&root, "pins").await?;
    let owner = NodeKey::generate();
    let other = NodeKey::generate();
    storage.store.set_roster(&[entry(&owner, "owner"), entry(&other, "other")])?;
    let outbox = Outbox::open(
        Path::new(":memory:"),
        OutboxConfig {
            ram_bytes: 1 << 20,
            disk_bytes: 1 << 20,
        },
    )?;
    let model = content_id(b"original");
    weights::queue_weight_upload(&outbox, &model, b"original", 64)?;
    ensure!(wire::storage::push_once(&storage.address, &owner, &outbox).await?, "upload failed");
    wire::storage::weight_use(&storage.address, &owner, &model, true, CLIENT_TIMEOUT).await?;
    wire::storage::weight_use(&storage.address, &other, &model, false, CLIENT_TIMEOUT).await?;
    storage.store.set_eviction_floor(1u64 << 62)?;
    let evicted = storage.store.evict_weights_with(0)?;
    ensure!(evicted.is_empty(), "another node must not release the pin: {evicted:?}");

    storage.store.set_eviction_floor(0)?;
    let mut attacker = raw_client(&storage.address, &other).await?;
    request(&mut attacker, put(&model, b"poisoned", 0, 1, 8)).await?;
    let _ = respond(&mut attacker).await?;
    let got = weight_get(&storage.address, &owner, &model, CLIENT_TIMEOUT).await?;
    ensure!(got.as_deref() == Some(&b"original"[..]), "a non-hub upload must not overwrite: {got:?}");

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
    let model = content_id(&data);
    weights::queue_weight_upload(&outbox, &model, &data, 64)?;
    let delivered = wire::storage::push_once(&storage.address, &key, &outbox).await?;
    ensure!(delivered, "no weight chunk was delivered");
    ensure!(
        outbox.pending(DEST_STORAGE, KIND_WEIGHTS, 64)?.is_empty(),
        "delivered chunk rows must be acknowledged"
    );
    let got = weight_get(&storage.address, &key, &model, Duration::from_secs(5)).await?;
    ensure!(got.as_deref() == Some(data.as_slice()), "the reassembled weight must match the upload");
    let rows = storage.store.weight_list()?;
    ensure!(
        rows.iter().any(|row| row.model == model && row.size_bytes == 200),
        "the weight registry row is missing: {rows:?}"
    );

    let small_model = content_id(b"tiny");
    weights::queue_weight_upload(&outbox, &small_model, b"tiny", 64)?;
    let delivered = wire::storage::push_once(&storage.address, &key, &outbox).await?;
    ensure!(delivered, "the single-chunk weight was not delivered");
    let got = weight_get(&storage.address, &key, &small_model, Duration::from_secs(5)).await?;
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
    let model = content_id(&data);
    weights::queue_weight_upload(&outbox, &model, &data, 1 << 20)?;
    let delivered = wire::storage::push_once(&storage.address, &key, &outbox).await?;
    ensure!(delivered, "the huge weight chunks were not delivered");
    let got = weight_get(&storage.address, &key, &model, Duration::from_secs(30)).await?;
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
    weights::queue_weight_upload(&outbox, &content_id(&data), &data, 32)?;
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

struct ConnectionProxy {
    address: String,
    connections: Arc<AtomicUsize>,
    task: JoinHandle<()>,
}

async fn start_connection_proxy(storage: &StorageRig) -> Result<ConnectionProxy> {
    let target = tls::parse_address(&storage.address)?.authority.to_owned();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.context("bind the proxy listener")?;
    let port = listener.local_addr().context("the proxy address")?.port();
    let address = tls::format_address(&format!("127.0.0.1:{port}"), &storage.key.public_hex());
    let connections = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&connections);
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            counter.fetch_add(1, Ordering::Relaxed);
            let target = target.clone();
            tokio::spawn(async move {
                if let Ok(mut upstream) = TcpStream::connect(&target).await {
                    let _ = tokio::io::copy_bidirectional(&mut stream, &mut upstream).await;
                }
            });
        }
    });
    Ok(ConnectionProxy { address, connections, task })
}

#[tokio::test]
async fn storage_calls_reuse_one_connection() -> Result<()> {
    let root = scratch_dir("pooled-connections")?;
    let storage = start_storage(&root, "pooled").await?;
    let hub_key = NodeKey::generate();
    let node_key = NodeKey::generate();
    storage.store.set_hub_ids([hub_key.node_id()]);
    let snapshot_json = empty_snapshot(vec![entry(&hub_key, "hub"), entry(&node_key, "node")])?;
    let outcome = wire::storage::replicate(&storage.address, &hub_key, 1, &hub_address(&hub_key), &snapshot_json, CLIENT_TIMEOUT).await?;
    ensure!(outcome == ReplicateOutcome::Replicated(1), "bootstrap replication: {outcome:?}");

    let proxy = start_connection_proxy(&storage).await?;
    for call in 0..5 {
        let record = wire::storage::discover(&proxy.address, &node_key, CLIENT_TIMEOUT).await?;
        ensure!(
            record.as_ref().is_some_and(|record| record.node_id == hub_key.node_id()),
            "call {call} must discover the hub record"
        );
    }
    let model = content_id(b"pooled push");
    let outbox = Outbox::open(
        Path::new(":memory:"),
        OutboxConfig {
            ram_bytes: 1 << 20,
            disk_bytes: 1 << 20,
        },
    )
    .context("open the test outbox")?;
    weights::queue_weight_upload(&outbox, &model, b"pooled push", 64)?;
    let delivered = wire::storage::push_once(&proxy.address, &node_key, &outbox).await?;
    ensure!(delivered, "the weight row must be delivered over the pooled session");
    ensure!(
        proxy.connections.load(Ordering::Relaxed) == 1,
        "six storage calls opened {} connections",
        proxy.connections.load(Ordering::Relaxed)
    );
    proxy.task.abort();
    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn a_generically_refused_push_does_not_pool_the_session() -> Result<()> {
    use aankh_core::outbox::KIND_PROVENANCE;
    use aankh_protocol::ProvenanceEvent;

    let root = scratch_dir("refused-push-pool")?;
    let storage = start_storage(&root, "refused").await?;
    let hub_key = NodeKey::generate();
    let node_key = NodeKey::generate();
    storage.store.set_hub_ids([hub_key.node_id()]);
    storage.store.set_roster(&[entry(&node_key, "node")])?;
    storage.store.set_hub_record(&HubRecord {
        node_id: hub_key.node_id(),
        address: hub_address(&hub_key),
        epoch: 1,
    })?;
    let proxy = start_connection_proxy(&storage).await?;

    let outbox = Outbox::open(
        Path::new(":memory:"),
        OutboxConfig {
            ram_bytes: 1 << 20,
            disk_bytes: 1 << 20,
        },
    )
    .context("open the test outbox")?;
    let provenance = Message::RunProvenance(RunProvenance {
        run_id: "run-1".to_owned(),
        events: vec![ProvenanceEvent {
            at_ms: 1,
            kind: "step.dispatched".to_owned(),
            detail: "dispatched".to_owned(),
        }],
    });
    let text = serde_json::to_string(&(1u64, provenance)).context("serialize provenance")?;
    outbox.push(DEST_STORAGE, KIND_PROVENANCE, text).context("queue provenance")?;
    outbox.commit().context("commit provenance")?;
    let delivered = wire::storage::push_once(&proxy.address, &node_key, &outbox).await?;
    ensure!(!delivered, "a non-hub node must not deliver provenance rows");
    ensure!(
        proxy.connections.load(Ordering::Relaxed) == 1,
        "the refused push must connect exactly once, opened {}",
        proxy.connections.load(Ordering::Relaxed)
    );
    let record = wire::storage::discover(&proxy.address, &node_key, CLIENT_TIMEOUT).await?;
    ensure!(
        record.as_ref().is_some_and(|record| record.node_id == hub_key.node_id()),
        "discovery must return the hub record: {record:?}"
    );
    ensure!(
        proxy.connections.load(Ordering::Relaxed) == 2,
        "a generically refused push must not pool the session, connections: {}",
        proxy.connections.load(Ordering::Relaxed)
    );
    proxy.task.abort();
    storage.task.abort();
    Ok(())
}

async fn start_registry(body: Vec<u8>) -> Result<String> {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.context("bind registry")?;
    let port = listener.local_addr().context("registry address")?.port();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _peer)) = listener.accept().await else {
                break;
            };
            let body = body.clone();
            tokio::spawn(async move {
                let mut scratch = [0u8; 8192];
                let _ = stream.read(&mut scratch).await;
                let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(&body).await;
            });
        }
    });
    Ok(format!("http://127.0.0.1:{port}"))
}

#[tokio::test]
async fn run_provenance_flushes_to_the_storage_run_tree() -> Result<()> {
    use aankh_core::outbox::KIND_PROVENANCE;
    use aankh_protocol::ProvenanceEvent;
    let root = scratch_dir("provenance")?;
    let storage = start_storage(&root, "provenance").await?;
    let key = NodeKey::generate();
    storage.store.set_roster(&[entry(&key, "up")])?;
    storage.store.set_hub_ids([key.node_id()]);
    storage.store.set_hub_record(&HubRecord {
        node_id: key.node_id(),
        address: "hub".to_owned(),
        epoch: 1,
    })?;
    let data_dir = root.join("storage-provenance");
    let outbox = Outbox::open(
        Path::new(":memory:"),
        OutboxConfig {
            ram_bytes: 1 << 20,
            disk_bytes: 1 << 20,
        },
    )?;
    let events = vec![
        ProvenanceEvent {
            at_ms: 1,
            kind: "step.dispatched".to_owned(),
            detail: "build dispatched to rig".to_owned(),
        },
        ProvenanceEvent {
            at_ms: 2,
            kind: "step.completed".to_owned(),
            detail: "build completed".to_owned(),
        },
    ];
    let messages: Vec<Message> = vec![
        Message::RunProvenance(RunProvenance {
            run_id: "run-42".to_owned(),
            events,
        }),
        Message::RunTranscript(RunTranscript {
            run_id: "run-42".to_owned(),
            step_id: "build".to_owned(),
            attempt: 1,
            content: "transcript body".to_owned(),
        }),
        Message::RunArtifact(RunArtifact {
            run_id: "run-42".to_owned(),
            path: "out/report.txt".to_owned(),
            bytes: aankh_protocol::hex::encode(b"artifact bytes"),
        }),
    ];
    for message in messages {
        let text = serde_json::to_string(&(1u64, message)).context("serialize provenance")?;
        outbox.push(DEST_STORAGE, KIND_PROVENANCE, text).context("queue provenance")?;
        outbox.commit().context("commit provenance")?;
    }
    let delivered = wire::storage::push_once(&storage.address, &key, &outbox).await.context("flush provenance")?;
    ensure!(delivered, "the outbox must carry provenance to storage");
    ensure!(
        outbox.pending(DEST_STORAGE, KIND_PROVENANCE, 8).context("inspect outbox")?.is_empty(),
        "flushed provenance rows must be acknowledged"
    );
    let runs = storage.store.list_runs().context("list run trees")?;
    ensure!(runs.len() == 1, "exactly one run tree must land: {runs:?}");
    ensure!(
        runs[0].run_id == weights::safe_key("run-42") && runs[0].files == 3,
        "the run tree must hold the full record: {:?}",
        runs[0]
    );
    let run_dir = data_dir.join("runs").join(weights::safe_key("run-42"));
    let events_text = std::fs::read_to_string(run_dir.join("events.jsonl")).context("read events")?;
    ensure!(
        events_text.contains("step.dispatched") && events_text.contains("build completed"),
        "events.jsonl must carry the flushed events: {events_text}"
    );
    let transcript = std::fs::read_to_string(run_dir.join("transcripts").join(format!("{}-a1.txt", weights::safe_key("build")))).context("read transcript")?;
    ensure!(transcript == "transcript body", "the transcript must land verbatim: {transcript}");
    let artifact = std::fs::read(run_dir.join("files").join(weights::safe_key("out")).join(weights::safe_key("report.txt"))).context("read artifact")?;
    ensure!(artifact == b"artifact bytes", "the artifact must land verbatim: {artifact:?}");
    storage.task.abort();
    let reopened = wire::storage::StorageStore::open(&wire::storage::db_path(&data_dir)).context("reopen storage")?;
    let runs = reopened.list_runs().context("list run trees after restart")?;
    ensure!(runs.len() == 1 && runs[0].files == 3, "the run record must survive a storage restart: {runs:?}");
    Ok(())
}

#[tokio::test]
async fn human_decided_purge_reclaims_storage_and_spares_in_use_pins() -> Result<()> {
    use aankh_protocol::ProvenanceEvent;
    let root = scratch_dir("purge")?;
    let storage = start_storage(&root, "purge").await?;
    let data_dir = root.join("storage-purge");
    let key = NodeKey::generate();
    storage.store.set_roster(&[entry(&key, "up")])?;
    storage.store.set_hub_ids([key.node_id()]);
    storage.store.set_hub_record(&HubRecord {
        node_id: key.node_id(),
        address: "hub".to_owned(),
        epoch: 1,
    })?;
    let outbox = Outbox::open(
        Path::new(":memory:"),
        OutboxConfig {
            ram_bytes: 1 << 20,
            disk_bytes: 1 << 20,
        },
    )?;
    let in_use_model = content_id(b"pinned weight bytes");
    let idle_model = content_id(b"idle weight bytes");
    weights::queue_weight_upload(&outbox, &in_use_model, b"pinned weight bytes", 64).context("queue pinned weight")?;
    weights::queue_weight_upload(&outbox, &idle_model, b"idle weight bytes", 64).context("queue idle weight")?;
    let delivered = wire::storage::push_once(&storage.address, &key, &outbox).await.context("upload weights")?;
    ensure!(delivered, "weights must reach the storage cache tier");
    let mut client = raw_client(&storage.address, &key).await?;
    request(
        &mut client,
        Message::WeightUse(WeightUse {
            model: in_use_model.clone(),
            in_use: true,
        }),
    )
    .await?;
    let Message::Stored(stored) = respond(&mut client).await? else {
        anyhow::bail!("the pin must be acknowledged");
    };
    ensure!(stored.kind == "weight_use", "pin ack kind: {}", stored.kind);
    let rows = storage.store.weight_list().context("read weight registry")?;
    ensure!(
        rows.iter().any(|row| row.model == in_use_model && row.in_use),
        "the in-use pin must be recorded: {rows:?}"
    );
    storage.store.set_pressure_threshold(1u64 << 62).context("set pressure threshold")?;
    ensure!(
        storage.store.under_pressure().context("read pressure")?,
        "a nearly full disk must prompt the operator"
    );
    storage.store.set_eviction_floor(1u64 << 62).context("set eviction floor")?;
    let evicted = storage.store.evict_weights_with(0).context("evict under pressure")?;
    ensure!(
        evicted == vec![idle_model.clone()],
        "eviction must spare the in-use pin above the floor: {evicted:?}"
    );
    request_at_epoch(
        &mut client,
        1,
        Message::RunProvenance(RunProvenance {
            run_id: "run-9".to_owned(),
            events: vec![ProvenanceEvent {
                at_ms: 1,
                kind: "run.started".to_owned(),
                detail: "operator run".to_owned(),
            }],
        }),
    )
    .await?;
    let Message::Stored(_) = respond(&mut client).await? else {
        anyhow::bail!("provenance must be acknowledged");
    };
    ensure!(
        storage.store.purge_run("run-9").context("purge run tree")?,
        "purge must report the reclaimed run tree"
    );
    ensure!(
        storage.store.list_runs().context("list run trees")?.is_empty(),
        "the purged run tree must be gone"
    );
    ensure!(
        !storage.store.purge_run("ghost-run").context("purge unknown run")?,
        "purging an unknown run must report nothing"
    );
    for reserved in ["", ".", ".."] {
        ensure!(
            !storage.store.purge_run(reserved).context("purge reserved run id")?,
            "run id {reserved:?} must not name a directory outside one run"
        );
    }
    ensure!(
        storage.store.purge_weight(&in_use_model).context("purge weight")?,
        "an operator purge must override the in-use pin"
    );
    let rows = storage.store.weight_list().context("read weight registry")?;
    ensure!(rows.iter().all(|row| row.model != in_use_model), "the purged weight must be gone: {rows:?}");
    ensure!(
        !storage.store.purge_weight(&in_use_model).context("purge weight again")?,
        "a second purge must report nothing"
    );
    storage.task.abort();
    let reopened = wire::storage::StorageStore::open(&wire::storage::db_path(&data_dir)).context("reopen storage")?;
    ensure!(reopened.list_runs().context("list runs")?.is_empty(), "the purged run tree must not resurrect");
    let weights = reopened.weight_list().context("list weights")?;
    ensure!(
        weights.iter().all(|row| row.model != in_use_model),
        "the purged weight must not resurrect: {weights:?}"
    );
    let weights_dir = data_dir.join("weights");
    ensure!(
        !weights_dir.join(aankh_protocol::hex::encode(in_use_model.as_bytes())).exists(),
        "the purged weight file must be reclaimed"
    );
    ensure!(
        !weights_dir.join(aankh_protocol::hex::encode(idle_model.as_bytes())).exists(),
        "the evicted weight file must be reclaimed"
    );
    Ok(())
}

#[tokio::test]
async fn pending_weight_survives_restart_replays_and_keeps_early_storage_pin() -> Result<()> {
    let root = scratch_dir("durable-weight")?;
    let storage = start_storage(&root, "durable-weight").await?;
    let key = NodeKey::generate();
    storage.store.set_roster(&[entry(&key, "up")])?;
    let data = vec![37u8; usize::try_from(wire::storage::WEIGHT_CHUNK_BYTES)? + 17];
    let model = content_id(&data);
    wire::storage::weight_use(&storage.address, &key, &model, true, CLIENT_TIMEOUT).await?;
    let cache_dir = root.join("cache");
    let cache = weights::WeightCache::open(&cache_dir, 0)?;
    cache.put(&model, &data)?;
    let path = cache.path_for(&model);
    wire::storage::queue_weight_upload_file(&cache, &model, &path)?;
    wire::storage::queue_weight_upload_file(&cache, &model, &path)?;
    ensure!(
        std::fs::read_dir(cache_dir.join(".uploads"))?.count() == 1,
        "queue must deduplicate content IDs"
    );
    let mut client = raw_client(&storage.address, &key).await?;
    let split = usize::try_from(wire::storage::WEIGHT_CHUNK_BYTES)?;
    request(&mut client, put(&model, &data[..split], 0, 2, data.len() as u64)).await?;
    ensure!(matches!(respond(&mut client).await?, Message::Stored(_)));
    drop(client);
    drop(cache);
    let restarted = weights::WeightCache::open(&cache_dir, u64::MAX)?;
    ensure!(restarted.evict_with(0)?.is_empty(), "pending inode must not be counted as reclaimable");
    ensure!(path.exists(), "queued weight must stay pinned across restart");
    ensure!(
        wire::storage::push_pending_weights(&storage.address, &key, &restarted).await?,
        "upload did not resume"
    );
    ensure!(
        std::fs::read_dir(cache_dir.join(".uploads"))?.next().is_none(),
        "acknowledged queue entry remains"
    );
    let rows = storage.store.weight_list()?;
    ensure!(rows.iter().any(|row| row.model == model && row.in_use), "pin issued before upload was lost");
    ensure!(weight_get(&storage.address, &key, &model, Duration::from_secs(30)).await?.as_deref() == Some(data.as_slice()));
    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn registry_digest_mismatch_is_not_published_or_queued() -> Result<()> {
    let root = scratch_dir("weight-digest")?;
    let cache = weights::WeightCache::open(&root.join("cache"), 0)?;
    let body = b"wrong artifact".to_vec();
    let spec = aankh_protocol::SourceSpec {
        registry: start_registry(body).await?,
        repo: "owner/model".to_owned(),
        tag: None,
        quant: None,
        sha256: aankh_protocol::hex::encode(&sha2::Sha256::digest(b"approved artifact")),
    };
    let outbox = Outbox::open(
        Path::new(":memory:"),
        OutboxConfig {
            ram_bytes: 256,
            disk_bytes: 256,
        },
    )?;
    ensure!(
        weights::ensure_weight(&cache, Some(&outbox), None, &NodeKey::generate(), Some(&spec), "model")
            .await
            .is_err()
    );
    ensure!(!cache.path_for(&content_id(b"approved artifact")).exists(), "mismatched bytes were published");
    ensure!(!cache.dir().join(".uploads").exists(), "mismatched bytes were queued");
    Ok(())
}

#[tokio::test]
async fn artifact_larger_than_outbox_quota_uploads_without_chunk_rows() -> Result<()> {
    let root = scratch_dir("weight-outbox-quota")?;
    let storage = start_storage(&root, "quota").await?;
    let key = NodeKey::generate();
    storage.store.set_roster(&[entry(&key, "up")])?;
    let bytes = vec![53u8; 2 * 1024 * 1024];
    let model = content_id(&bytes);
    let spec = aankh_protocol::SourceSpec {
        registry: start_registry(bytes.clone()).await?,
        repo: "owner/model".to_owned(),
        tag: None,
        quant: None,
        sha256: aankh_protocol::hex::encode(&sha2::Sha256::digest(&bytes)),
    };
    let cache = weights::WeightCache::open(&root.join("cache"), 0)?;
    let outbox = Outbox::open(
        Path::new(":memory:"),
        OutboxConfig {
            ram_bytes: 256,
            disk_bytes: 256,
        },
    )?;
    weights::ensure_weight(&cache, Some(&outbox), Some(&storage.address), &key, Some(&spec), "model").await?;
    ensure!(
        outbox.pending(DEST_STORAGE, KIND_WEIGHTS, 32)?.is_empty(),
        "weight bytes must not occupy Outbox rows"
    );
    ensure!(wire::storage::push_pending_weights(&storage.address, &key, &cache).await?);
    ensure!(weight_get(&storage.address, &key, &model, Duration::from_secs(30)).await?.as_deref() == Some(bytes.as_slice()));
    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn download_respects_cache_floor() -> Result<()> {
    let root = scratch_dir("weight-floor")?;
    let cache = weights::WeightCache::open(&root.join("cache"), u64::MAX)?;
    let body = b"bounded weight".to_vec();
    let spec = aankh_protocol::SourceSpec {
        registry: start_registry(body.clone()).await?,
        repo: "owner/model".to_owned(),
        tag: None,
        quant: None,
        sha256: aankh_protocol::hex::encode(&sha2::Sha256::digest(&body)),
    };
    let result = weights::ensure_weight(&cache, None, None, &NodeKey::generate(), Some(&spec), "model").await;
    ensure!(result.is_err(), "download must backpressure when below the free-space floor");
    ensure!(!cache.path_for(&content_id(&body)).exists(), "partial weight was published");
    Ok(())
}

#[tokio::test]
async fn registry_pull_uploads_the_weight_to_the_storage_cache_tier() -> Result<()> {
    use aankh_core::weights::WeightCache;
    use aankh_protocol::SourceSpec;
    let root = scratch_dir("tiering")?;
    let storage = start_storage(&root, "tiering").await?;
    let key = NodeKey::generate();
    storage.store.set_roster(&[entry(&key, "up")])?;
    let weight = b"tiered weight payload".to_vec();
    let registry = start_registry(weight.clone()).await?;
    let cache = WeightCache::open(&root.join("node-cache"), 0).context("open node cache")?;
    let outbox = Outbox::open(
        Path::new(":memory:"),
        OutboxConfig {
            ram_bytes: 1 << 20,
            disk_bytes: 1 << 20,
        },
    )?;
    let spec = SourceSpec {
        registry,
        repo: "org/tier-model".to_owned(),
        tag: None,
        quant: None,
        sha256: aankh_protocol::hex::encode(&sha2::Sha256::digest(&weight)),
    };
    let path = weights::ensure_weight(&cache, Some(&outbox), Some(&storage.address), &key, Some(&spec), "tier-model")
        .await
        .context("ensure weight")?;
    ensure!(path == cache.path_for(&content_id(&weight)), "the pulled weight must land in the node cache");
    ensure!(
        cache.get(&content_id(&weight)).context("read node cache")?.as_deref() == Some(weight.as_slice()),
        "the node cache must hold the pulled bytes"
    );
    ensure!(
        cache.dir().join(".uploads").join(weights::safe_key(&content_id(&weight))).exists(),
        "the upload-on-use weight must be durably queued"
    );
    let delivered = wire::storage::push_pending_weights(&storage.address, &key, &cache)
        .await
        .context("push upload")?;
    ensure!(delivered, "the weight upload must reach storage");
    let rows = storage.store.weight_list().context("read weight registry")?;
    ensure!(
        rows.iter().any(|row| row.model == content_id(&weight) && row.size_bytes == weight.len() as u64),
        "the storage cache tier must hold the weight: {rows:?}"
    );
    weights::ensure_weight(&cache, Some(&outbox), Some(&storage.address), &key, Some(&spec), "tier-model")
        .await
        .context("ensure weight again")?;
    ensure!(
        !cache.dir().join(".uploads").join(weights::safe_key(&content_id(&weight))).exists(),
        "a node cache hit must not re-upload"
    );
    let mut client = raw_client(&storage.address, &key).await?;
    request(
        &mut client,
        Message::WeightUse(WeightUse {
            model: content_id(&weight),
            in_use: true,
        }),
    )
    .await?;
    let Message::Stored(_) = respond(&mut client).await? else {
        anyhow::bail!("the pin must be acknowledged");
    };
    storage.store.set_eviction_floor(1u64 << 62).context("set eviction floor")?;
    let evicted = storage.store.evict_weights_with(0).context("evict under pressure")?;
    ensure!(evicted.is_empty(), "the in-use weight must not be evicted: {evicted:?}");
    storage.task.abort();
    Ok(())
}
