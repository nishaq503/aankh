use std::collections::BTreeSet;
use std::io::Read;
use std::io::Seek;
use std::io::Write;
use std::net::SocketAddr;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use rusqlite::Connection;
use rusqlite::OptionalExtension;
use rusqlite::params;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tracing::debug;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::hub_state::HubSnapshot;
use crate::identity::NodeKey;
use crate::outbox::DEST_STORAGE;
use crate::outbox::KIND_PROVENANCE;
use crate::outbox::KIND_WEIGHTS;
use crate::outbox::Outbox;
use crate::weights::free_space_bytes;
use crate::weights::safe_key;
use crate::wire::decode_hex_array;
use crate::wire::envelope_for;
use crate::wire::next_frame;
use crate::wire::random_nonce_hex;
use crate::wire::recv_envelope;
use crate::wire::send_envelope;
use crate::wire::tls;
use crate::wire::verify_signature;
use aankh_protocol::derive_node_id;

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
use aankh_protocol::MAX_EPOCH_JUMP;
use aankh_protocol::Message;
use aankh_protocol::PROTOCOL_VERSION;
use aankh_protocol::RefusalCode;
use aankh_protocol::Refused;
use aankh_protocol::RosterEntry;
use aankh_protocol::SeqState;
use aankh_protocol::Stored;
use aankh_protocol::WeightData;
use aankh_protocol::WeightGet;
use aankh_protocol::WeightUse;
use aankh_protocol::challenge_sign_bytes;
use aankh_protocol::hello_sign_bytes;
use aankh_protocol::version_major;

pub const CLIENT_TIMEOUT: Duration = Duration::from_secs(2);

pub const WEIGHT_CHUNK_BYTES: u64 = 8 * 1024 * 1024;

const WEIGHT_FRAME_LIMIT: usize = 32 * 1024 * 1024;
const MAX_WEIGHT_UPLOAD_BYTES: u64 = 128 * 1024 * 1024 * 1024;

const STORAGE_ID: &str = "storage";

const SCHEMA: &str = "
PRAGMA journal_mode = WAL;
CREATE TABLE IF NOT EXISTS storage_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS weight_registry (
    model TEXT PRIMARY KEY,
    size_bytes INTEGER NOT NULL,
    in_use INTEGER NOT NULL DEFAULT 0,
    created_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS weight_uploads (
    model TEXT PRIMARY KEY,
    next_seq INTEGER NOT NULL,
    chunks INTEGER NOT NULL,
    size_bytes INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS weight_pins (
    model TEXT NOT NULL,
    node_id TEXT NOT NULL,
    pins INTEGER NOT NULL,
    PRIMARY KEY (model, node_id)
);
";

const KEY_HUB_RECORD: &str = "hub_record";
const KEY_HUB_SNAPSHOT: &str = "hub_snapshot";
const KEY_ROSTER: &str = "roster";
const KEY_WEIGHT_FLOOR: &str = "weight_floor_bytes";
const KEY_PRESSURE_BYTES: &str = "pressure_bytes";
const PUSH_BATCH: usize = 32;
const PUSH_IDLE_POLL: Duration = Duration::from_secs(1);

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
    weights_dir: PathBuf,
    runs_dir: PathBuf,
    floor_bytes: AtomicU64,
    pressure_bytes: AtomicU64,
    hub_ids: Mutex<BTreeSet<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WeightRow {
    pub model: String,
    pub size_bytes: u64,
    pub in_use: bool,
    pub modified_ms: u64,
}

enum WeightUpload {
    Invalid,
    Chunk,
    Complete,
}

type WeightChunk = (Vec<u8>, u64, bool);

struct UploadProgress {
    next_seq: u32,
    chunks: u32,
    size_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunTree {
    pub run_id: String,
    pub files: usize,
    pub bytes: u64,
}

fn now_ms() -> u64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => u64::try_from(duration.as_millis()).unwrap_or(u64::MAX),
        Err(_) => 0,
    }
}

impl StorageStore {
    pub fn open(path: &Path) -> Result<Self> {
        let conn = Connection::open(path).with_context(|| format!("open storage db {}", path.display()))?;
        conn.execute_batch(SCHEMA).context("create storage schema")?;
        let root = path.parent().unwrap_or(path);
        let weights_dir = root.join("weights");
        let runs_dir = root.join("runs");
        std::fs::create_dir_all(&weights_dir).with_context(|| format!("create weights dir {}", weights_dir.display()))?;
        std::fs::create_dir_all(&runs_dir).with_context(|| format!("create runs dir {}", runs_dir.display()))?;
        let floor_bytes = read_json::<u64>(&conn, KEY_WEIGHT_FLOOR)?.unwrap_or(0);
        let pressure_bytes = read_json::<u64>(&conn, KEY_PRESSURE_BYTES)?.unwrap_or(0);
        Ok(Self {
            conn: Mutex::new(conn),
            weights_dir,
            runs_dir,
            floor_bytes: AtomicU64::new(floor_bytes),
            pressure_bytes: AtomicU64::new(pressure_bytes),
            hub_ids: Mutex::new(BTreeSet::new()),
        })
    }

    pub fn set_hub_ids(&self, node_ids: impl IntoIterator<Item = String>) {
        *self.hub_ids.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = node_ids.into_iter().collect();
    }

    fn is_hub(&self, node_id: &str) -> bool {
        self.hub_ids.lock().unwrap_or_else(std::sync::PoisonError::into_inner).contains(node_id)
    }

    fn replicate_state(&self, node_id: &str, request: &HubReplicate, registry: &[RosterEntry]) -> Result<bool> {
        let mut conn = lock(&self.conn);
        let transaction = conn.transaction().context("begin replication")?;
        let current: Option<HubRecord> = read_json(&transaction, KEY_HUB_RECORD)?;
        if let Some(record) = &current
            && (record.epoch > request.epoch
                || (record.epoch == request.epoch && record.node_id != node_id)
                || request.epoch > record.epoch.saturating_add(MAX_EPOCH_JUMP))
        {
            return Ok(false);
        }
        write_json(&transaction, KEY_HUB_SNAPSHOT, &request.snapshot_json)?;
        write_json(&transaction, KEY_ROSTER, registry)?;
        if current.is_none_or(|record| record.epoch < request.epoch) {
            write_json(
                &transaction,
                KEY_HUB_RECORD,
                &HubRecord {
                    node_id: node_id.to_owned(),
                    address: request.address.clone(),
                    epoch: request.epoch,
                },
            )?;
        }
        transaction.commit().context("commit replication")?;
        Ok(true)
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

    pub fn set_eviction_floor(&self, bytes: u64) -> Result<()> {
        self.floor_bytes.store(bytes, Ordering::Relaxed);
        let conn = lock(&self.conn);
        write_json(&conn, KEY_WEIGHT_FLOOR, &bytes)
    }

    pub fn set_pressure_threshold(&self, bytes: u64) -> Result<()> {
        self.pressure_bytes.store(bytes, Ordering::Relaxed);
        let conn = lock(&self.conn);
        write_json(&conn, KEY_PRESSURE_BYTES, &bytes)
    }

    pub fn eviction_floor(&self) -> u64 {
        self.floor_bytes.load(Ordering::Relaxed)
    }

    pub fn pressure_threshold(&self) -> u64 {
        self.pressure_bytes.load(Ordering::Relaxed)
    }

    pub fn disk_free(&self) -> Result<u64> {
        let root = self.weights_dir.parent().unwrap_or(&self.weights_dir);
        free_space_bytes(root)
    }

    pub fn under_pressure(&self) -> Result<bool> {
        let threshold = self.pressure_bytes.load(Ordering::Relaxed);
        if threshold == 0 {
            return Ok(false);
        }
        Ok(self.disk_free()? < threshold)
    }

    fn weight_put_chunk(&self, model: &str, seq: u32, chunks: u32, size_bytes: u64, data: &[u8]) -> Result<WeightUpload> {
        ensure!(!model.trim().is_empty(), "weight model name is empty");
        if chunks == 0 || seq >= chunks || size_bytes == 0 || size_bytes > MAX_WEIGHT_UPLOAD_BYTES {
            self.discard_upload(model)?;
            return Ok(WeightUpload::Invalid);
        }
        if seq == 0 && !self.has_weight(model)? {
            let reserve = self.eviction_floor().max(1024 * 1024 * 1024);
            let free = self.disk_free()?;
            if size_bytes > free.saturating_sub(reserve) {
                warn!(model, free, reserve, size_bytes, "weight upload refused: free-space floor would be breached");
                self.discard_upload(model)?;
                return Ok(WeightUpload::Invalid);
            }
        }
        let key = safe_key(model);
        let path = self.weights_dir.join(&key);
        let staging = self.weights_dir.join(format!("{key}.staging"));
        let progress = match self.upload_state(model)? {
            Some(_) if seq == 0 => {
                self.discard_upload(model)?;
                UploadProgress {
                    next_seq: 0,
                    chunks,
                    size_bytes,
                }
            }
            Some((next_seq, _, _)) if seq < next_seq => {
                debug!(model, seq, "duplicate weight chunk re-delivered; skipping");
                return Ok(WeightUpload::Chunk);
            }
            Some((next_seq, state_chunks, state_size)) if seq > next_seq || state_chunks != chunks || state_size != size_bytes => {
                warn!(model, seq, expected = next_seq, "weight upload aborted: chunk gap or mismatched upload");
                self.discard_upload(model)?;
                return Ok(WeightUpload::Invalid);
            }
            Some((next_seq, state_chunks, state_size)) => UploadProgress {
                next_seq,
                chunks: state_chunks,
                size_bytes: state_size,
            },
            None if seq == 0 => UploadProgress {
                next_seq: 0,
                chunks,
                size_bytes,
            },
            None => {
                warn!(model, seq, "weight upload aborted: the upload state is gone but chunks keep arriving");
                self.discard_upload(model)?;
                return Ok(WeightUpload::Invalid);
            }
        };
        {
            let first = progress.next_seq == 0;
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(first)
                .append(!first)
                .open(&staging)
                .with_context(|| format!("open weight staging {}", staging.display()))?;
            file.write_all(data).with_context(|| format!("write weight chunk {seq} of {model}"))?;
        }
        let next_seq = progress.next_seq + 1;
        if next_seq < progress.chunks {
            self.set_upload_state(model, next_seq, progress.chunks, progress.size_bytes)?;
            debug!(model, seq, chunks = progress.chunks, "weight chunk staged");
            return Ok(WeightUpload::Chunk);
        }
        let staged = std::fs::metadata(&staging)
            .with_context(|| format!("stat weight staging {}", staging.display()))?
            .len();
        if staged != progress.size_bytes {
            warn!(model, staged, expected = progress.size_bytes, "weight upload aborted: staged size mismatch");
            self.discard_upload(model)?;
            return Ok(WeightUpload::Invalid);
        }
        std::fs::rename(&staging, &path).with_context(|| format!("stage weight blob {}", path.display()))?;
        {
            let conn = lock(&self.conn);
            conn.execute(
                "INSERT INTO weight_registry (model, size_bytes, in_use, created_ms) VALUES (?1, ?2, 0, ?3)
                 ON CONFLICT(model) DO UPDATE SET size_bytes = excluded.size_bytes",
                params![
                    model,
                    i64::try_from(progress.size_bytes).context("weight size out of i64 range")?,
                    i64::try_from(now_ms()).context("clock out of i64 range")?
                ],
            )
            .with_context(|| format!("register weight {model}"))?;
        }
        self.clear_upload_state(model)?;
        info!(model, size_bytes = progress.size_bytes, "weight stored in the storage cache");
        self.evict_weights()?;
        Ok(WeightUpload::Complete)
    }

    fn upload_state(&self, model: &str) -> Result<Option<(u32, u32, u64)>> {
        let conn = lock(&self.conn);
        let state: Option<(i64, i64, i64)> = conn
            .query_row(
                "SELECT next_seq, chunks, size_bytes FROM weight_uploads WHERE model = ?1",
                params![model],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?)),
            )
            .optional()
            .context("read the weight upload state")?;
        state
            .map(|(next_seq, chunks, size_bytes)| {
                Ok((
                    u32::try_from(next_seq).context("upload next_seq out of range")?,
                    u32::try_from(chunks).context("upload chunks out of range")?,
                    u64::try_from(size_bytes).context("upload size out of range")?,
                ))
            })
            .transpose()
    }

    fn set_upload_state(&self, model: &str, next_seq: u32, chunks: u32, size_bytes: u64) -> Result<()> {
        let conn = lock(&self.conn);
        conn.execute(
            "INSERT INTO weight_uploads (model, next_seq, chunks, size_bytes) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(model) DO UPDATE SET next_seq = excluded.next_seq, chunks = excluded.chunks, size_bytes = excluded.size_bytes",
            params![
                model,
                i64::from(next_seq),
                i64::from(chunks),
                i64::try_from(size_bytes).context("upload size out of i64 range")?
            ],
        )
        .context("record the weight upload state")?;
        Ok(())
    }

    fn clear_upload_state(&self, model: &str) -> Result<()> {
        let conn = lock(&self.conn);
        conn.execute("DELETE FROM weight_uploads WHERE model = ?1", params![model])
            .context("clear the weight upload state")?;
        Ok(())
    }

    fn discard_upload(&self, model: &str) -> Result<()> {
        let key = safe_key(model);
        let staging = self.weights_dir.join(format!("{key}.staging"));
        if staging.exists() {
            std::fs::remove_file(&staging).with_context(|| format!("discard weight staging {}", staging.display()))?;
        }
        self.clear_upload_state(model)
    }

    fn weight_get_chunk(&self, model: &str, offset: u64) -> Result<Option<WeightChunk>> {
        let path = self.weights_dir.join(safe_key(model));
        if !path.exists() {
            return Ok(None);
        }
        let total = std::fs::metadata(&path).with_context(|| format!("stat weight blob {}", path.display()))?.len();
        let mut file = std::fs::File::open(&path).with_context(|| format!("open weight blob {}", path.display()))?;
        file.seek(std::io::SeekFrom::Start(offset))
            .with_context(|| format!("seek weight blob {}", path.display()))?;
        let mut chunk = Vec::new();
        file.take(WEIGHT_CHUNK_BYTES)
            .read_to_end(&mut chunk)
            .with_context(|| format!("read weight chunk of {model}"))?;
        crate::weights::touch(&path)?;
        let served = offset.saturating_add(u64::try_from(chunk.len()).context("weight chunk size out of range")?);
        Ok(Some((chunk, total, served >= total)))
    }

    pub fn weight_use(&self, node_id: &str, model: &str, in_use: bool) -> Result<()> {
        let mut conn = lock(&self.conn);
        let transaction = conn.transaction().context("begin weight pin update")?;
        let changed = if in_use {
            transaction.execute(
                "INSERT INTO weight_pins (model, node_id, pins)
                 SELECT model, ?2, 1 FROM weight_registry WHERE model = ?1
                 ON CONFLICT(model, node_id) DO UPDATE SET pins = pins + 1",
                params![model, node_id],
            )
        } else {
            transaction.execute(
                "UPDATE weight_pins SET pins = pins - 1 WHERE model = ?1 AND node_id = ?2 AND pins > 0",
                params![model, node_id],
            )
        }
        .with_context(|| format!("update weight pin for {model}"))?;
        if changed > 0 {
            transaction
                .execute(
                    "UPDATE weight_registry SET in_use = (SELECT COALESCE(SUM(pins), 0) FROM weight_pins WHERE model = ?1) WHERE model = ?1",
                    params![model],
                )
                .with_context(|| format!("recount weight pins for {model}"))?;
        }
        transaction.commit().context("commit weight pin update")
    }

    fn has_weight(&self, model: &str) -> Result<bool> {
        let conn = lock(&self.conn);
        conn.prepare("SELECT 1 FROM weight_registry WHERE model = ?1")
            .context("prepare weight lookup")?
            .exists(params![model])
            .with_context(|| format!("look up weight {model}"))
    }

    pub fn weight_list(&self) -> Result<Vec<WeightRow>> {
        let conn = lock(&self.conn);
        let mut statement = conn
            .prepare("SELECT model, size_bytes, in_use FROM weight_registry ORDER BY model")
            .context("prepare weight listing")?;
        let rows = statement
            .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?)))
            .context("query weight listing")?;
        let mut listed = Vec::new();
        for row in rows {
            let (model, size_bytes, in_use) = row.context("read weight listing row")?;
            let modified_ms = std::fs::metadata(self.weights_dir.join(safe_key(&model)))
                .ok()
                .and_then(|meta| meta.modified().ok())
                .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
                .map_or(0, |since| u64::try_from(since.as_millis()).unwrap_or(u64::MAX));
            listed.push(WeightRow {
                model,
                size_bytes: u64::try_from(size_bytes).unwrap_or(0),
                in_use: in_use > 0,
                modified_ms,
            });
        }
        Ok(listed)
    }

    pub fn evict_weights(&self) -> Result<Vec<String>> {
        let free = self.disk_free()?;
        self.evict_weights_with(free)
    }

    pub fn evict_weights_with(&self, free_bytes: u64) -> Result<Vec<String>> {
        let floor = self.floor_bytes.load(Ordering::Relaxed);
        let mut candidates: Vec<(u64, String, u64)> = self
            .weight_list()?
            .into_iter()
            .filter(|row| !row.in_use)
            .map(|row| (row.modified_ms, row.model, row.size_bytes))
            .collect();
        candidates.sort();
        let mut evicted = Vec::new();
        let mut free = free_bytes;
        for (_, model, size_bytes) in candidates {
            if free >= floor {
                break;
            }
            let path = self.weights_dir.join(safe_key(&model));
            match std::fs::remove_file(&path) {
                Ok(()) => {
                    free = free.saturating_add(size_bytes);
                    evicted.push(model);
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    let conn = lock(&self.conn);
                    conn.execute("DELETE FROM weight_registry WHERE model = ?1", params![model])
                        .with_context(|| format!("drop registry row for {model}"))?;
                }
                Err(error) => {
                    return Err(anyhow::Error::new(error).context(format!("evict weight {}", path.display())));
                }
            }
        }
        if !evicted.is_empty() {
            info!(
                count = evicted.len(),
                free_bytes = free,
                floor_bytes = floor,
                "storage weight cache evicted entries above the free-space floor"
            );
        }
        Ok(evicted)
    }

    pub fn append_provenance(&self, run_id: &str, events: &[aankh_protocol::ProvenanceEvent]) -> Result<()> {
        if events.is_empty() {
            return Ok(());
        }
        let dir = self.run_dir(run_id)?;
        let path = dir.join("events.jsonl");
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .with_context(|| format!("open provenance log {}", path.display()))?;
        for event in events {
            let line = serde_json::to_string(event).context("serialize provenance event")?;
            writeln!(file, "{line}").with_context(|| format!("append provenance event for {run_id}"))?;
        }
        Ok(())
    }

    pub fn write_transcript(&self, run_id: &str, step_id: &str, attempt: u32, content: &str) -> Result<()> {
        ensure!(!step_id.trim().is_empty(), "transcript step id is empty");
        let dir = self.run_dir(run_id)?.join("transcripts");
        std::fs::create_dir_all(&dir).with_context(|| format!("create transcripts dir {}", dir.display()))?;
        let path = dir.join(format!("{}-a{attempt}.txt", safe_key(step_id)));
        std::fs::write(&path, content).with_context(|| format!("write transcript {}", path.display()))?;
        Ok(())
    }

    pub fn write_artifact(&self, run_id: &str, path: &str, data: &[u8]) -> Result<()> {
        let base = self.run_dir(run_id)?.join("files");
        let mut target = base.clone();
        for segment in path.split('/') {
            let segment = segment.trim();
            ensure!(
                !segment.is_empty() && segment != "." && segment != "..",
                "artifact path carries an unsafe segment: {path}"
            );
            target = target.join(safe_key(segment));
        }
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent).with_context(|| format!("create artifact dir {}", parent.display()))?;
        }
        std::fs::write(&target, data).with_context(|| format!("write artifact {}", target.display()))?;
        Ok(())
    }

    pub fn purge_run(&self, run_id: &str) -> Result<bool> {
        let dir = self.runs_dir.join(safe_key(run_id));
        if !dir.exists() {
            return Ok(false);
        }
        std::fs::remove_dir_all(&dir).with_context(|| format!("purge run tree {}", dir.display()))?;
        info!(run_id, "run provenance purged by operator decision");
        Ok(true)
    }

    pub fn purge_weight(&self, model: &str) -> Result<bool> {
        let path = self.weights_dir.join(safe_key(model));
        let existed = path.exists();
        if existed {
            std::fs::remove_file(&path).with_context(|| format!("purge weight {}", path.display()))?;
        }
        {
            let conn = lock(&self.conn);
            conn.execute("DELETE FROM weight_registry WHERE model = ?1", params![model])
                .with_context(|| format!("drop registry row for {model}"))?;
            conn.execute("DELETE FROM weight_pins WHERE model = ?1", params![model])
                .with_context(|| format!("drop weight pins for {model}"))?;
        }
        self.discard_upload(model)?;
        if existed {
            info!(model, "weight purged by operator decision");
        }
        Ok(existed)
    }

    pub fn list_runs(&self) -> Result<Vec<RunTree>> {
        let mut trees = Vec::new();
        let read = std::fs::read_dir(&self.runs_dir).with_context(|| format!("read runs dir {}", self.runs_dir.display()))?;
        for entry in read {
            let entry = entry.context("read run tree entry")?;
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let (files, bytes) = walk_tree(&path)?;
            trees.push(RunTree {
                run_id: entry.file_name().to_string_lossy().to_string(),
                files,
                bytes,
            });
        }
        trees.sort_by(|left, right| left.run_id.cmp(&right.run_id));
        Ok(trees)
    }

    fn run_dir(&self, run_id: &str) -> Result<PathBuf> {
        ensure!(!run_id.trim().is_empty(), "run id is empty");
        let dir = self.runs_dir.join(safe_key(run_id));
        std::fs::create_dir_all(&dir).with_context(|| format!("create run tree {}", dir.display()))?;
        Ok(dir)
    }
}

fn walk_tree(path: &Path) -> Result<(usize, u64)> {
    let mut files = 0usize;
    let mut bytes = 0u64;
    let mut stack = vec![path.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let read = std::fs::read_dir(&dir).with_context(|| format!("read {}", dir.display()))?;
        for entry in read {
            let entry = entry.context("read tree entry")?;
            let entry_path = entry.path();
            if entry_path.is_dir() {
                stack.push(entry_path);
            } else {
                files += 1;
                bytes += entry.metadata().map_or(0, |meta| meta.len());
            }
        }
    }
    Ok((files, bytes))
}

pub async fn serve(listener: TcpListener, store: Arc<StorageStore>, key: &NodeKey) -> Result<()> {
    let addr = listener.local_addr().context("storage wire local address")?;
    let acceptor = tls::acceptor(key)?;
    info!(addr = %addr, "storage wire server listening");
    serve_loop(listener, acceptor, store).await;
    Ok(())
}

async fn serve_loop(listener: TcpListener, acceptor: TlsAcceptor, store: Arc<StorageStore>) {
    loop {
        match listener.accept().await {
            Ok((stream, peer)) => {
                let store = Arc::clone(&store);
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    if let Err(err) = session(stream, acceptor, store, peer).await {
                        warn!(%err, %peer, "storage wire connection ended");
                    }
                });
            }
            Err(err) => error!(%err, "storage wire accept failed"),
        }
    }
}

fn storage_ws_config() -> WebSocketConfig {
    WebSocketConfig::default().max_frame_size(Some(WEIGHT_FRAME_LIMIT))
}

async fn handshake(stream: TcpStream, acceptor: &TlsAcceptor) -> Result<Option<(tls::ServerStream, SeqState, String)>> {
    let mut ws = tls::accept(acceptor, stream, Some(storage_ws_config())).await?;
    let mut seq = SeqState::default();
    let Some(hello_envelope) = recv_envelope(&mut ws).await.context("read hello")? else {
        refuse_frame(&mut ws, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(None);
    };
    if !seq.observe(hello_envelope.seq) {
        refuse_frame(&mut ws, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(None);
    }
    let Message::Hello(hello) = hello_envelope.payload else {
        refuse_frame(&mut ws, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(None);
    };
    if let Err(code) = authenticate_hello(&hello) {
        refuse_frame(&mut ws, &mut seq, code).await;
        return Ok(None);
    }
    let nonce = random_nonce_hex();
    send_envelope(
        &mut ws,
        &envelope_for(0, STORAGE_ID, &mut seq, Message::Challenge(Challenge { nonce: nonce.clone() })),
    )
    .await?;
    let Some(auth_envelope) = recv_envelope(&mut ws).await.context("read auth")? else {
        refuse_frame(&mut ws, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(None);
    };
    if !seq.observe(auth_envelope.seq) {
        refuse_frame(&mut ws, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(None);
    }
    let Message::Auth(auth) = auth_envelope.payload else {
        refuse_frame(&mut ws, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(None);
    };
    let challenge_bytes = challenge_sign_bytes(&hello.node_id, &nonce);
    match verify_signature(&hello.public_key, &challenge_bytes, &auth.signature) {
        Ok(true) => Ok(Some((ws, seq, hello.node_id))),
        Ok(false) => {
            refuse_frame(&mut ws, &mut seq, RefusalCode::AuthFailed).await;
            Ok(None)
        }
        Err(code) => {
            refuse_frame(&mut ws, &mut seq, code).await;
            Ok(None)
        }
    }
}

async fn session(stream: TcpStream, acceptor: TlsAcceptor, store: Arc<StorageStore>, peer: SocketAddr) -> Result<()> {
    let authenticated = tokio::time::timeout(tls::HANDSHAKE_TIMEOUT, handshake(stream, &acceptor))
        .await
        .context("handshake timed out")??;
    let Some((mut ws, mut seq, node_id)) = authenticated else {
        return Ok(());
    };
    info!(node_id = %node_id, %peer, "storage client authenticated");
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

fn dispatch(store: &StorageStore, node_id: &str, payload: Message) -> std::result::Result<Message, RefusalCode> {
    match payload {
        Message::HubDiscover => {
            if !store.is_hub(node_id) {
                require_admitted(store, node_id)?;
            }
            let record = store_failed(store.hub_record())?;
            Ok(Message::HubCurrentHub(HubCurrentHub { record }))
        }
        Message::HubStateRequest => {
            require_hub(store, node_id)?;
            let record = store_failed(store.hub_record())?;
            let snapshot_json = store_failed(store.hub_snapshot())?;
            Ok(Message::HubStateSnapshot(HubStateSnapshot { record, snapshot_json }))
        }
        Message::HubRecordCas(cas) => {
            require_hub(store, node_id)?;
            if cas.record.node_id != node_id {
                return Err(RefusalCode::NotAuthorized);
            }
            if cas.record.epoch <= cas.base_epoch || cas.record.epoch > cas.base_epoch.saturating_add(MAX_EPOCH_JUMP) {
                return Err(RefusalCode::Malformed);
            }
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
            require_hub(store, node_id)?;
            let snapshot: HubSnapshot = serde_json::from_str(&replicate.snapshot_json).map_err(|error| {
                warn!(%error, "replicated hub snapshot rejected");
                RefusalCode::Malformed
            })?;
            if store_failed(store.replicate_state(node_id, &replicate, &snapshot.registry))? {
                Ok(Message::HubReplicated(HubReplicated { epoch: replicate.epoch }))
            } else {
                warn!(push_epoch = replicate.epoch, node_id, "replication refused: stale or implausible authority");
                Ok(Message::Refused(Refused {
                    code: RefusalCode::StaleAuthority,
                }))
            }
        }
        Message::WeightGet(get) => {
            require_admitted(store, node_id)?;
            match store_failed(store.weight_get_chunk(&get.model, get.offset))? {
                Some((bytes, size_bytes, done)) => Ok(Message::WeightData(WeightData {
                    model: get.model,
                    bytes: aankh_protocol::hex::encode(&bytes),
                    size_bytes,
                    done,
                })),
                None => Ok(Message::Refused(Refused {
                    code: RefusalCode::WeightNotFound,
                })),
            }
        }
        Message::WeightPut(put) => {
            require_admitted(store, node_id)?;
            let model = put.model;
            let Ok(bytes) = aankh_protocol::hex::decode(&put.bytes) else {
                warn!(model, "weight upload refused: the chunk hex is undecodable");
                return Ok(Message::Refused(Refused { code: RefusalCode::Malformed }));
            };
            if !store.is_hub(node_id) && store_failed(store.has_weight(&model))? {
                return Ok(Message::Stored(Stored {
                    kind: "weight".to_owned(),
                    name: model,
                }));
            }
            match store_failed(store.weight_put_chunk(&model, put.seq, put.chunks, put.size_bytes, &bytes))? {
                WeightUpload::Invalid => {
                    warn!(model, "weight upload refused: the chunks are gapped or corrupt");
                    Ok(Message::Refused(Refused { code: RefusalCode::Malformed }))
                }
                WeightUpload::Chunk | WeightUpload::Complete => Ok(Message::Stored(Stored {
                    kind: "weight".to_owned(),
                    name: model,
                })),
            }
        }
        Message::WeightUse(use_request) => {
            require_admitted(store, node_id)?;
            store_failed(store.weight_use(node_id, &use_request.model, use_request.in_use))?;
            Ok(Message::Stored(Stored {
                kind: "weight_use".to_owned(),
                name: use_request.model,
            }))
        }
        Message::RunProvenance(provenance) => {
            require_hub(store, node_id)?;
            store_failed(store.append_provenance(&provenance.run_id, &provenance.events))?;
            Ok(Message::Stored(Stored {
                kind: "provenance".to_owned(),
                name: provenance.run_id,
            }))
        }
        Message::RunTranscript(transcript) => {
            require_hub(store, node_id)?;
            store_failed(store.write_transcript(&transcript.run_id, &transcript.step_id, transcript.attempt, &transcript.content))?;
            Ok(Message::Stored(Stored {
                kind: "transcript".to_owned(),
                name: transcript.run_id,
            }))
        }
        Message::RunArtifact(artifact) => {
            require_hub(store, node_id)?;
            let bytes: Vec<u8> = aankh_protocol::hex::decode(&artifact.bytes).map_err(|_| RefusalCode::Malformed)?;
            store_failed(store.write_artifact(&artifact.run_id, &artifact.path, &bytes))?;
            Ok(Message::Stored(Stored {
                kind: "artifact".to_owned(),
                name: artifact.run_id,
            }))
        }
        other => {
            debug!(?other, "ignoring storage frame");
            Ok(Message::Refused(Refused {
                code: RefusalCode::ProtocolViolation,
            }))
        }
    }
}

fn require_hub(store: &StorageStore, node_id: &str) -> std::result::Result<(), RefusalCode> {
    if store.is_hub(node_id) {
        return Ok(());
    }
    Err(RefusalCode::NotAuthorized)
}

fn require_admitted(store: &StorageStore, node_id: &str) -> std::result::Result<(), RefusalCode> {
    let roster = store.roster().map_err(|_| RefusalCode::ProtocolViolation)?;
    if roster.iter().any(|entry| entry.node_id == node_id) {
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

async fn authenticated_session(address: &str, key: &NodeKey) -> Result<(tls::ClientStream, SeqState, String)> {
    let mut ws = tokio::time::timeout(tls::HANDSHAKE_TIMEOUT, tls::connect(address, Some(storage_ws_config())))
        .await
        .context("dial storage timed out")?
        .context("dial storage")?;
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
    Ok((ws, seq, node_id))
}

async fn round_trip_inner(address: &str, key: &NodeKey, request: Message) -> Result<Envelope> {
    let (mut ws, mut seq, node_id) = authenticated_session(address, key).await?;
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

pub async fn weight_get(storage_address: &str, key: &NodeKey, model: &str, timeout: Duration) -> Result<Option<Vec<u8>>> {
    let (mut ws, mut seq, node_id) = authenticated_session(storage_address, key).await?;
    let mut data: Vec<u8> = Vec::new();
    let mut offset: u64 = 0;
    loop {
        let request = Message::WeightGet(WeightGet {
            model: model.to_owned(),
            offset,
        });
        send_envelope(&mut ws, &envelope_for(0, &node_id, &mut seq, request)).await?;
        let response = match tokio::time::timeout(timeout, next_frame(&mut ws, &mut seq, "storage weight chunk")).await {
            Ok(result) => result?,
            Err(_) => anyhow::bail!("storage round trip timed out after {timeout:?}"),
        };
        match response.payload {
            Message::WeightData(chunk) => {
                let bytes = aankh_protocol::hex::decode(&chunk.bytes).context("decode the storage weight bytes")?;
                offset = offset.saturating_add(u64::try_from(bytes.len()).context("weight chunk size out of range")?);
                data.extend_from_slice(&bytes);
                if chunk.done {
                    break;
                }
            }
            Message::Refused(refused) if refused.code == RefusalCode::WeightNotFound => {
                let _ = ws.close(None).await;
                return Ok(None);
            }
            Message::Refused(refused) => {
                let _ = ws.close(None).await;
                anyhow::bail!("storage refused the weight fetch: {}", refused.code);
            }
            other => {
                let _ = ws.close(None).await;
                anyhow::bail!("storage sent {other:?} instead of a weight");
            }
        }
    }
    let _ = ws.close(None).await;
    Ok(Some(data))
}

pub async fn weight_use(storage_address: &str, key: &NodeKey, model: &str, in_use: bool, timeout: Duration) -> Result<()> {
    let request = Message::WeightUse(WeightUse {
        model: model.to_owned(),
        in_use,
    });
    let envelope = round_trip(storage_address, key, request, timeout).await?;
    match envelope.payload {
        Message::Stored(_) => Ok(()),
        Message::Refused(refused) => anyhow::bail!("storage refused the weight pin: {}", refused.code),
        other => anyhow::bail!("storage sent {other:?} instead of a weight pin ack"),
    }
}

pub async fn push_loop(storage_address: &str, key: &NodeKey, outbox: Arc<Outbox>) {
    let mut attempt: u32 = 0;
    loop {
        match push_once(storage_address, key, &outbox).await {
            Ok(true) => attempt = 0,
            Ok(false) => tokio::time::sleep(PUSH_IDLE_POLL).await,
            Err(error) => {
                debug!(%error, "storage push session failed");
                let delay = crate::wire::node::backoff_delay(attempt);
                attempt = attempt.saturating_add(1);
                tokio::time::sleep(delay).await;
            }
        }
    }
}

pub async fn push_once(storage_address: &str, key: &NodeKey, outbox: &Outbox) -> Result<bool> {
    let mut queued: Vec<(String, u64, String)> = Vec::new();
    for kind in [KIND_PROVENANCE, KIND_WEIGHTS] {
        for (id, payload) in outbox.pending(DEST_STORAGE, kind, PUSH_BATCH)? {
            queued.push((kind.to_owned(), id, payload));
        }
    }
    if queued.is_empty() {
        return Ok(false);
    }
    let (mut ws, mut seq, node_id) = authenticated_session(storage_address, key).await?;
    let mut delivered = false;
    let mut aborted: BTreeSet<String> = BTreeSet::new();
    for (kind, id, payload) in queued {
        let message: Message = match serde_json::from_str(&payload) {
            Ok(message) => message,
            Err(error) => {
                warn!(%error, id, "storage push row unparseable; dropping the row");
                outbox.acknowledge(DEST_STORAGE, &kind, id)?;
                continue;
            }
        };
        let upload_model = match &message {
            Message::WeightPut(put) => Some(put.model.clone()),
            _ => None,
        };
        let envelope = envelope_for(0, &node_id, &mut seq, message);
        if send_envelope(&mut ws, &envelope).await.is_err() {
            return Ok(delivered);
        }
        let response = next_frame(&mut ws, &mut seq, "storage push response").await?;
        match response.payload {
            Message::Refused(refused) if refused.code == RefusalCode::Malformed => {
                let Some(model) = upload_model else {
                    warn!(code = %refused.code, id, "storage refused a pushed row; keeping it for retry");
                    return Ok(delivered);
                };
                outbox.acknowledge(DEST_STORAGE, &kind, id)?;
                if aborted.insert(model.clone()) {
                    error!(
                        model,
                        "weight upload aborted: storage refused a chunk; the storage cache misses this weight until the next registry pull"
                    );
                } else {
                    debug!(model, id, "dropped a chunk row of an aborted weight upload");
                }
            }
            Message::Refused(refused) => {
                warn!(code = %refused.code, id, "storage refused a pushed row; keeping it for retry");
                return Ok(delivered);
            }
            Message::Stored(stored) => {
                outbox.acknowledge(DEST_STORAGE, &kind, id)?;
                delivered = true;
                debug!(%kind, id, name = %stored.name, "storage push row acknowledged");
            }
            other => {
                outbox.acknowledge(DEST_STORAGE, &kind, id)?;
                delivered = true;
                debug!(?other, %kind, id, "storage push row accepted");
            }
        }
    }
    Ok(delivered)
}
