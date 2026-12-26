use std::net::SocketAddr;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;

use anyhow::Context;
use anyhow::Result;
use rusqlite::Connection;
use rusqlite::OptionalExtension;
use rusqlite::params;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::net::TcpListener;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::accept_async;
use tracing::debug;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::hub_state::HubSnapshot;
use crate::identity::NodeKey;
use crate::identity::derive_node_id;
use crate::wire::decode_hex_array;
use crate::wire::envelope_for;
use crate::wire::next_frame;
use crate::wire::random_nonce_hex;
use crate::wire::recv_envelope;
use crate::wire::send_envelope;
use crate::wire::verify_signature;

use aankh_protocol::Auth;
use aankh_protocol::Challenge;
use aankh_protocol::Envelope;
use aankh_protocol::Hello;
use aankh_protocol::HubCurrentHub;
use aankh_protocol::HubRecord;
use aankh_protocol::HubRecordCas;
use aankh_protocol::HubRecordSwapped;
use aankh_protocol::HubReplicate;
use aankh_protocol::HubReplicated;
use aankh_protocol::HubStateSnapshot;
use aankh_protocol::Message;
use aankh_protocol::PROTOCOL_VERSION;
use aankh_protocol::RefusalCode;
use aankh_protocol::Refused;
use aankh_protocol::RosterEntry;
use aankh_protocol::SeqState;
use aankh_protocol::challenge_sign_bytes;
use aankh_protocol::hello_sign_bytes;
use aankh_protocol::version_major;

pub const CLIENT_TIMEOUT: Duration = Duration::from_secs(2);

const STORAGE_ID: &str = "storage";

const SCHEMA: &str = "
PRAGMA journal_mode = WAL;
CREATE TABLE IF NOT EXISTS storage_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
";

const KEY_HUB_RECORD: &str = "hub_record";
const KEY_HUB_SNAPSHOT: &str = "hub_snapshot";
const KEY_ROSTER: &str = "roster";

pub fn db_path(data_dir: &Path) -> PathBuf {
    data_dir.join("storage.sqlite")
}

fn lock(conn: &Mutex<Connection>) -> MutexGuard<'_, Connection> {
    conn.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn read_json<T: serde::de::DeserializeOwned>(conn: &Connection, key: &str) -> Result<Option<T>> {
    let text = conn
        .query_row("SELECT value FROM storage_meta WHERE key = ?1", params![key], |row| row.get::<_, String>(0))
        .optional()
        .with_context(|| format!("read storage key {key}"))?;
    match text {
        Some(text) => Ok(Some(serde_json::from_str(&text).with_context(|| format!("parse storage key {key}"))?)),
        None => Ok(None),
    }
}

fn write_json<T: serde::Serialize + ?Sized>(conn: &Connection, key: &str, value: &T) -> Result<()> {
    let text = serde_json::to_string(value).with_context(|| format!("serialize storage key {key}"))?;
    conn.execute(
        "INSERT INTO storage_meta (key, value) VALUES (?1, ?2) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![key, text],
    )
    .with_context(|| format!("write storage key {key}"))?;
    Ok(())
}

#[derive(Debug)]
pub struct StorageStore {
    conn: Mutex<Connection>,
}

impl StorageStore {
    pub fn open(path: &Path) -> Result<Self> {
        let conn = Connection::open(path).with_context(|| format!("open storage db {}", path.display()))?;
        conn.execute_batch(SCHEMA).context("create storage schema")?;
        Ok(Self { conn: Mutex::new(conn) })
    }

    pub fn hub_record(&self) -> Result<Option<HubRecord>> {
        let conn = lock(&self.conn);
        read_json(&conn, KEY_HUB_RECORD)
    }

    pub fn set_hub_record(&self, record: &HubRecord) -> Result<()> {
        let conn = lock(&self.conn);
        write_json(&conn, KEY_HUB_RECORD, record)
    }

    pub fn cas_hub_record(&self, base_epoch: u64, record: &HubRecord) -> Result<Option<HubRecord>> {
        let conn = lock(&self.conn);
        let current: Option<HubRecord> = read_json(&conn, KEY_HUB_RECORD)?;
        let current_epoch = current.as_ref().map_or(0, |record| record.epoch);
        if current_epoch != base_epoch {
            return Ok(None);
        }
        write_json(&conn, KEY_HUB_RECORD, record)?;
        Ok(Some(record.clone()))
    }

    pub fn hub_snapshot(&self) -> Result<Option<String>> {
        let conn = lock(&self.conn);
        read_json(&conn, KEY_HUB_SNAPSHOT)
    }

    pub fn set_hub_snapshot(&self, snapshot_json: &str) -> Result<()> {
        let conn = lock(&self.conn);
        write_json(&conn, KEY_HUB_SNAPSHOT, snapshot_json)
    }

    pub fn roster(&self) -> Result<Vec<RosterEntry>> {
        let conn = lock(&self.conn);
        let entries: Option<Vec<RosterEntry>> = read_json(&conn, KEY_ROSTER)?;
        Ok(entries.unwrap_or_default())
    }

    pub fn set_roster(&self, entries: &[RosterEntry]) -> Result<()> {
        let conn = lock(&self.conn);
        write_json(&conn, KEY_ROSTER, entries)
    }
}

pub async fn serve(listener: TcpListener, store: Arc<StorageStore>) -> Result<()> {
    let addr = listener.local_addr().context("storage wire local address")?;
    info!(addr = %addr, "storage wire server listening");
    serve_loop(listener, store).await;
    Ok(())
}

async fn serve_loop(listener: TcpListener, store: Arc<StorageStore>) {
    loop {
        match listener.accept().await {
            Ok((stream, peer)) => {
                let store = Arc::clone(&store);
                tokio::spawn(async move {
                    if let Err(err) = session(stream, store, peer).await {
                        warn!(%err, %peer, "storage wire connection ended");
                    }
                });
            }
            Err(err) => error!(%err, "storage wire accept failed"),
        }
    }
}

async fn session<S>(stream: S, store: Arc<StorageStore>, peer: SocketAddr) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + 'static,
{
    let mut ws = accept_async(stream).await.context("websocket accept")?;
    let mut seq = SeqState::default();
    let Some(hello_envelope) = recv_envelope(&mut ws).await.context("read hello")? else {
        refuse_frame(&mut ws, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(());
    };
    if !seq.observe(hello_envelope.seq) {
        refuse_frame(&mut ws, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(());
    }
    let Message::Hello(hello) = hello_envelope.payload else {
        refuse_frame(&mut ws, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(());
    };
    if let Err(code) = authenticate_hello(&hello) {
        refuse_frame(&mut ws, &mut seq, code).await;
        return Ok(());
    }
    let nonce = random_nonce_hex();
    send_envelope(
        &mut ws,
        &envelope_for(0, STORAGE_ID, &mut seq, Message::Challenge(Challenge { nonce: nonce.clone() })),
    )
    .await?;
    let Some(auth_envelope) = recv_envelope(&mut ws).await.context("read auth")? else {
        refuse_frame(&mut ws, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(());
    };
    if !seq.observe(auth_envelope.seq) {
        refuse_frame(&mut ws, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(());
    }
    let Message::Auth(auth) = auth_envelope.payload else {
        refuse_frame(&mut ws, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(());
    };
    let challenge_bytes = challenge_sign_bytes(&hello.node_id, &nonce);
    match verify_signature(&hello.public_key, &challenge_bytes, &auth.signature) {
        Ok(true) => {}
        Ok(false) => {
            refuse_frame(&mut ws, &mut seq, RefusalCode::AuthFailed).await;
            return Ok(());
        }
        Err(code) => {
            refuse_frame(&mut ws, &mut seq, code).await;
            return Ok(());
        }
    }
    info!(node_id = %hello.node_id, %peer, "storage client authenticated");
    let node_id = hello.node_id;
    loop {
        let Some(frame) = recv_envelope(&mut ws).await.context("read storage request")? else {
            break;
        };
        if !seq.observe(frame.seq) {
            continue;
        }
        match dispatch(&store, &node_id, frame.payload) {
            Ok(response) => send_envelope(&mut ws, &envelope_for(0, STORAGE_ID, &mut seq, response)).await?,
            Err(code) => {
                warn!(code = %code, node_id, "storage request refused");
                refuse_frame(&mut ws, &mut seq, code).await;
                break;
            }
        }
    }
    Ok(())
}

fn store_failed<T>(result: Result<T>) -> std::result::Result<T, RefusalCode> {
    result.map_err(|error| {
        warn!(%error, "storage store failure");
        RefusalCode::ProtocolViolation
    })
}

fn snapshot_failed(result: Result<()>) -> std::result::Result<(), RefusalCode> {
    result.map_err(|error| {
        warn!(%error, "replicated hub snapshot rejected");
        RefusalCode::Malformed
    })
}

fn dispatch(store: &StorageStore, node_id: &str, payload: Message) -> std::result::Result<Message, RefusalCode> {
    match payload {
        Message::HubDiscover => {
            let record = store_failed(store.hub_record())?;
            Ok(Message::HubCurrentHub(HubCurrentHub { record }))
        }
        Message::HubStateRequest => {
            require_member(store, node_id)?;
            let record = store_failed(store.hub_record())?;
            let snapshot_json = store_failed(store.hub_snapshot())?;
            Ok(Message::HubStateSnapshot(HubStateSnapshot { record, snapshot_json }))
        }
        Message::HubRecordCas(cas) => {
            require_member(store, node_id)?;
            if let Some(swapped) = store_failed(store.cas_hub_record(cas.base_epoch, &cas.record))? {
                Ok(Message::HubRecordSwapped(HubRecordSwapped { epoch: swapped.epoch }))
            } else {
                warn!(base_epoch = cas.base_epoch, node_id, "record swap refused: epoch conflict");
                Ok(Message::Refused(Refused {
                    code: RefusalCode::StaleAuthority,
                }))
            }
        }
        Message::HubReplicate(replicate) => {
            require_member(store, node_id)?;
            let current = store_failed(store.hub_record())?;
            match current {
                None => {
                    snapshot_failed(ingest_snapshot(store, &replicate.snapshot_json))?;
                    store_failed(store.set_hub_record(&HubRecord {
                        node_id: node_id.to_owned(),
                        address: replicate.address.clone(),
                        epoch: replicate.epoch,
                    }))?;
                    info!(epoch = replicate.epoch, node_id, "hub record claimed by first replication");
                    Ok(Message::HubReplicated(HubReplicated { epoch: replicate.epoch }))
                }
                Some(record) if record.epoch > replicate.epoch => {
                    warn!(
                        record_epoch = record.epoch,
                        push_epoch = replicate.epoch,
                        node_id,
                        "replication refused: stale authority"
                    );
                    Ok(Message::Refused(Refused {
                        code: RefusalCode::StaleAuthority,
                    }))
                }
                Some(record) if record.epoch == replicate.epoch && record.node_id != node_id => {
                    warn!(record_epoch = record.epoch, node_id, "replication refused: epoch held by another hub");
                    Ok(Message::Refused(Refused {
                        code: RefusalCode::StaleAuthority,
                    }))
                }
                Some(record) if record.epoch < replicate.epoch => {
                    snapshot_failed(ingest_snapshot(store, &replicate.snapshot_json))?;
                    store_failed(store.set_hub_record(&HubRecord {
                        node_id: node_id.to_owned(),
                        address: replicate.address.clone(),
                        epoch: replicate.epoch,
                    }))?;
                    info!(record_epoch = record.epoch, node_id, "hub record healed by a newer replication");
                    Ok(Message::HubReplicated(HubReplicated { epoch: replicate.epoch }))
                }
                Some(_) => {
                    snapshot_failed(ingest_snapshot(store, &replicate.snapshot_json))?;
                    Ok(Message::HubReplicated(HubReplicated { epoch: replicate.epoch }))
                }
            }
        }
        other => {
            debug!(?other, "ignoring storage frame");
            Ok(Message::Refused(Refused {
                code: RefusalCode::ProtocolViolation,
            }))
        }
    }
}

fn ingest_snapshot(store: &StorageStore, snapshot_json: &str) -> Result<()> {
    store.set_hub_snapshot(snapshot_json)?;
    let snapshot: HubSnapshot = serde_json::from_str(snapshot_json).context("parse replicated hub snapshot")?;
    store.set_roster(&snapshot.registry)?;
    Ok(())
}

fn require_member(store: &StorageStore, node_id: &str) -> std::result::Result<(), RefusalCode> {
    let roster = store.roster().map_err(|_| RefusalCode::ProtocolViolation)?;
    if roster.is_empty() || roster.iter().any(|entry| entry.node_id == node_id) {
        return Ok(());
    }
    Err(RefusalCode::NotAdmitted)
}

fn authenticate_hello(hello: &Hello) -> std::result::Result<(), RefusalCode> {
    if version_major(hello.protocol_version) != version_major(PROTOCOL_VERSION) {
        return Err(RefusalCode::VersionMismatch);
    }
    let key_bytes = decode_hex_array::<32>(&hello.public_key)?;
    if derive_node_id(&key_bytes) != hello.node_id {
        return Err(RefusalCode::KeyMismatch);
    }
    match verify_signature(&hello.public_key, &hello_sign_bytes(hello), &hello.signature) {
        Ok(true) => Ok(()),
        Ok(false) => Err(RefusalCode::BadSignature),
        Err(code) => Err(code),
    }
}

async fn refuse_frame<S>(ws: &mut WebSocketStream<S>, seq: &mut SeqState, code: RefusalCode)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let envelope = envelope_for(0, STORAGE_ID, seq, Message::Refused(Refused { code }));
    if send_envelope(ws, &envelope).await.is_err() {
        return;
    }
    let _ = ws.close(None).await;
}

async fn round_trip(address: &str, key: &NodeKey, request: Message, timeout: Duration) -> Result<Envelope> {
    match tokio::time::timeout(timeout, round_trip_inner(address, key, request)).await {
        Ok(result) => result,
        Err(_) => anyhow::bail!("storage round trip timed out after {timeout:?}"),
    }
}

async fn round_trip_inner(address: &str, key: &NodeKey, request: Message) -> Result<Envelope> {
    let (mut ws, _response) = tokio_tungstenite::connect_async::<&str>(address).await.context("dial storage")?;
    let node_id = key.node_id();
    let mut seq = SeqState::default();
    let mut hello = Hello {
        protocol_version: PROTOCOL_VERSION,
        node_id: node_id.clone(),
        public_key: key.public_hex(),
        name: None,
        tags: Vec::new(),
        signature: String::new(),
    };
    let hello_signature = key.sign(&hello_sign_bytes(&hello));
    hello.signature = aankh_protocol::hex::encode(&hello_signature.to_bytes());
    send_envelope(&mut ws, &envelope_for(0, &node_id, &mut seq, Message::Hello(hello))).await?;
    let challenge_frame = next_frame(&mut ws, &mut seq, "challenge").await?;
    let nonce = match challenge_frame.payload {
        Message::Challenge(challenge) => challenge.nonce,
        Message::Refused(refused) => anyhow::bail!("storage refused the handshake: {}", refused.code),
        other => anyhow::bail!("storage sent {other:?} instead of a challenge"),
    };
    let challenge_bytes = challenge_sign_bytes(&node_id, &nonce);
    let auth_signature = key.sign(&challenge_bytes);
    let auth = Message::Auth(Auth {
        signature: aankh_protocol::hex::encode(&auth_signature.to_bytes()),
    });
    send_envelope(&mut ws, &envelope_for(0, &node_id, &mut seq, auth)).await?;
    send_envelope(&mut ws, &envelope_for(0, &node_id, &mut seq, request)).await?;
    let response = next_frame(&mut ws, &mut seq, "storage response").await?;
    let _ = ws.close(None).await;
    Ok(response)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplicateOutcome {
    Replicated(u64),
    Refused(RefusalCode),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CasOutcome {
    Swapped(u64),
    Conflict,
    Refused(RefusalCode),
}

pub async fn discover(storage_address: &str, key: &NodeKey, timeout: Duration) -> Result<Option<HubRecord>> {
    let envelope = round_trip(storage_address, key, Message::HubDiscover, timeout).await?;
    match envelope.payload {
        Message::HubCurrentHub(HubCurrentHub { record }) => Ok(record),
        Message::Refused(refused) => anyhow::bail!("storage refused discovery: {}", refused.code),
        other => anyhow::bail!("storage sent {other:?} instead of the current-hub record"),
    }
}

pub async fn fetch_state(storage_address: &str, key: &NodeKey, timeout: Duration) -> Result<HubStateSnapshot> {
    let envelope = round_trip(storage_address, key, Message::HubStateRequest, timeout).await?;
    match envelope.payload {
        Message::HubStateSnapshot(state) => Ok(state),
        Message::Refused(refused) => anyhow::bail!("storage refused the state fetch: {}", refused.code),
        other => anyhow::bail!("storage sent {other:?} instead of a hub state snapshot"),
    }
}

pub async fn replicate(storage_address: &str, key: &NodeKey, epoch: u64, address: &str, snapshot_json: &str, timeout: Duration) -> Result<ReplicateOutcome> {
    let request = Message::HubReplicate(HubReplicate {
        epoch,
        address: address.to_owned(),
        snapshot_json: snapshot_json.to_owned(),
    });
    let envelope = round_trip(storage_address, key, request, timeout).await?;
    match envelope.payload {
        Message::HubReplicated(ack) => Ok(ReplicateOutcome::Replicated(ack.epoch)),
        Message::Refused(refused) => Ok(ReplicateOutcome::Refused(refused.code)),
        other => anyhow::bail!("storage sent {other:?} instead of a replication ack"),
    }
}

pub async fn cas_record(storage_address: &str, key: &NodeKey, base_epoch: u64, record: &HubRecord, timeout: Duration) -> Result<CasOutcome> {
    let request = Message::HubRecordCas(HubRecordCas {
        base_epoch,
        record: record.clone(),
    });
    let envelope = round_trip(storage_address, key, request, timeout).await?;
    match envelope.payload {
        Message::HubRecordSwapped(swapped) => Ok(CasOutcome::Swapped(swapped.epoch)),
        Message::Refused(Refused {
            code: RefusalCode::StaleAuthority,
        }) => Ok(CasOutcome::Conflict),
        Message::Refused(refused) => Ok(CasOutcome::Refused(refused.code)),
        other => anyhow::bail!("storage sent {other:?} instead of a record swap"),
    }
}
