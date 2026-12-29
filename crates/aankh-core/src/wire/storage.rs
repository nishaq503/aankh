use std::collections::BTreeSet;
use std::io::Read;
use std::io::Seek;
use std::io::Write;
use std::net::SocketAddr;
use std::os::fd::OwnedFd;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::fs::PermissionsExt;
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
use nix::dir::Dir;
use nix::fcntl::OFlag;
use nix::sys::stat::Mode;
use rusqlite::Connection;
use rusqlite::OptionalExtension;
use rusqlite::params;
use sha2::Digest;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;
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
use crate::hub_state::HubState;
use crate::identity::NodeKey;
use crate::outbox::DEST_STORAGE;
use crate::outbox::KIND_PROVENANCE;
use crate::outbox::KIND_WEIGHTS;
use crate::outbox::Outbox;
use crate::weights::WeightCache;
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
use aankh_protocol::Role;
use aankh_protocol::RosterEntry;
use aankh_protocol::RunFile;
use aankh_protocol::RunFileData;
use aankh_protocol::RunFiles;
use aankh_protocol::SchedulerDelivery;
use aankh_protocol::SeqState;
use aankh_protocol::Stored;
use aankh_protocol::WeightData;
use aankh_protocol::WeightGet;
use aankh_protocol::WeightPut;
use aankh_protocol::WeightUse;
use aankh_protocol::challenge_sign_bytes;
use aankh_protocol::hello_sign_bytes;
use aankh_protocol::version_major;

pub const CLIENT_TIMEOUT: Duration = Duration::from_secs(2);

pub const WEIGHT_CHUNK_BYTES: u64 = 8 * 1024 * 1024;

const WEIGHT_FRAME_LIMIT: usize = 32 * 1024 * 1024;
const MAX_WEIGHT_UPLOAD_BYTES: u64 = 128 * 1024 * 1024 * 1024;
const MAX_ACTIVE_UPLOADS: u64 = 32;
const UPLOAD_IDLE_MS: u64 = 60 * 60 * 1000;
const RUN_FILE_LIMIT: u64 = 256 * 1024;
const RUN_TREE_LIMIT: usize = 512;
const RUN_SCAN_LIMIT: usize = 2048;
const RUN_DEPTH_LIMIT: usize = 16;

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
    size_bytes INTEGER NOT NULL,
    owner TEXT NOT NULL,
    updated_ms INTEGER NOT NULL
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

type UploadState = (u32, u32, u64, String);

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
    staging_dir: PathBuf,
    runs_dir: PathBuf,
    uploads: Mutex<()>,
    deliveries: Mutex<()>,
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

fn private_dir(path: &Path) -> Result<()> {
    std::fs::create_dir_all(path).with_context(|| format!("create directory {}", path.display()))?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).with_context(|| format!("protect directory {}", path.display()))
}

fn private_write(path: &Path, data: &[u8]) -> Result<()> {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("open {}", path.display()))?;
    file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    file.write_all(data).with_context(|| format!("write {}", path.display()))
}

fn run_component(value: &str) -> bool {
    !value.is_empty() && value.len() <= 127 && value.trim() == value && value != "." && value != ".." && !value.contains(['/', '\0'])
}

fn decoded_key(name: &str) -> Option<String> {
    let decoded = String::from_utf8(aankh_protocol::hex::decode(name.strip_prefix('k')?).ok()?).ok()?;
    (safe_key(&decoded) == name).then_some(decoded)
}

fn open_run_dir(parent: &impl std::os::fd::AsFd, name: &str) -> Result<OwnedFd> {
    Ok(nix::fcntl::openat(
        parent,
        name,
        OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
        Mode::empty(),
    )?)
}

fn open_run_file(parent: &impl std::os::fd::AsFd, name: &str) -> Result<std::fs::File> {
    let fd = nix::fcntl::openat(
        parent,
        name,
        OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
        Mode::empty(),
    )?;
    let file = std::fs::File::from(fd);
    ensure!(file.metadata()?.is_file(), "run entry is not a regular file");
    Ok(file)
}

fn run_names(dir: &impl std::os::fd::AsFd, scanned: &mut usize) -> Result<Vec<String>> {
    let mut listing = Dir::openat(
        dir,
        ".",
        OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
        Mode::empty(),
    )?;
    let mut names = Vec::new();
    for entry in listing.iter() {
        let entry = entry?;
        let Ok(name) = entry.file_name().to_str() else { continue };
        if name == "." || name == ".." {
            continue;
        }
        *scanned += 1;
        ensure!(*scanned <= RUN_SCAN_LIMIT, "run tree exceeds scan limit");
        names.push(name.to_owned());
    }
    names.sort();
    Ok(names)
}

fn collect_artifacts(dir: &OwnedFd, segments: &mut Vec<String>, files: &mut Vec<RunFile>, scanned: &mut usize) -> Result<()> {
    for name in run_names(dir, scanned)? {
        let Some(segment) = decoded_key(&name).filter(|segment| run_component(segment)) else {
            continue;
        };
        segments.push(segment);
        if let Ok(child) = open_run_dir(dir, &name) {
            ensure!(segments.len() < RUN_DEPTH_LIMIT, "run tree exceeds depth limit");
            collect_artifacts(&child, segments, files, scanned)?;
        } else if open_run_file(dir, &name).is_ok() {
            files.push(RunFile::Artifact { segments: segments.clone() });
            ensure!(files.len() <= RUN_TREE_LIMIT, "run tree exceeds file limit");
        }
        segments.pop();
    }
    Ok(())
}

fn valid_weight_id(model: &str) -> bool {
    model
        .strip_prefix("sha256:")
        .is_some_and(|digest| digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)))
}

fn weight_key(model: &str) -> String {
    aankh_protocol::hex::encode(model.as_bytes())
}

fn verified_weight(path: &Path, model: &str) -> Result<bool> {
    let mut file = std::fs::File::open(path)?;
    let mut digest = sha2::Sha256::new();
    let mut buffer = [0u8; 16 * 1024];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        digest.update(&buffer[..count]);
    }
    Ok(model.strip_prefix("sha256:") == Some(aankh_protocol::hex::encode(&digest.finalize()).as_str()))
}

fn now_ms() -> u64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => u64::try_from(duration.as_millis()).unwrap_or(u64::MAX),
        Err(_) => 0,
    }
}

impl StorageStore {
    pub fn open(path: &Path) -> Result<Self> {
        let root = path.parent().unwrap_or(path);
        private_dir(root)?;
        let db = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .mode(0o600)
            .open(path)
            .with_context(|| format!("open storage db {}", path.display()))?;
        db.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        drop(db);
        let conn = Connection::open(path).with_context(|| format!("open storage db {}", path.display()))?;
        conn.execute_batch(SCHEMA).context("create storage schema")?;
        let weights_dir = root.join("weights");
        let staging_dir = root.join("weight-staging");
        let runs_dir = root.join("runs");
        private_dir(&weights_dir)?;
        private_dir(&staging_dir)?;
        private_dir(&runs_dir)?;
        let floor_bytes = read_json::<u64>(&conn, KEY_WEIGHT_FLOOR)?.unwrap_or(0);
        let pressure_bytes = read_json::<u64>(&conn, KEY_PRESSURE_BYTES)?.unwrap_or(0);
        let store = Self {
            conn: Mutex::new(conn),
            weights_dir,
            staging_dir,
            runs_dir,
            uploads: Mutex::new(()),
            deliveries: Mutex::new(()),
            floor_bytes: AtomicU64::new(floor_bytes),
            pressure_bytes: AtomicU64::new(pressure_bytes),
            hub_ids: Mutex::new(BTreeSet::new()),
        };
        {
            let _guard = store.upload_file_lock()?;
            store.cleanup_expired_uploads()?;
        }
        Ok(store)
    }

    fn upload_file_lock(&self) -> Result<std::fs::File> {
        let path = self.staging_dir.with_file_name("weight-upload.lock");
        let file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .mode(0o600)
            .open(&path)
            .with_context(|| format!("open upload lock {}", path.display()))?;
        file.lock().context("lock weight uploads")?;
        Ok(file)
    }

    pub fn set_hub_ids(&self, node_ids: impl IntoIterator<Item = String>) {
        *self.hub_ids.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = node_ids.into_iter().collect();
    }

    fn is_hub(&self, node_id: &str) -> bool {
        self.hub_ids.lock().unwrap_or_else(std::sync::PoisonError::into_inner).contains(node_id)
    }

    fn admitted_hub(&self, conn: &Connection, node_id: &str) -> Result<bool> {
        if !self.is_hub(node_id) {
            return Ok(false);
        }
        let roster: Option<Vec<RosterEntry>> = read_json(conn, KEY_ROSTER)?;
        match roster {
            Some(entries) => Ok(entries.iter().any(|entry| entry.node_id == node_id)),
            None => Ok(read_json::<HubRecord>(conn, KEY_HUB_RECORD)?.is_none() && read_json::<String>(conn, KEY_HUB_SNAPSHOT)?.is_none()),
        }
    }

    fn replicate_state(&self, node_id: &str, request: &HubReplicate, registry: &[RosterEntry]) -> Result<bool> {
        let mut conn = lock(&self.conn);
        let transaction = conn.transaction().context("begin replication")?;
        if !self.admitted_hub(&transaction, node_id)? {
            return Ok(false);
        }
        let current: Option<HubRecord> = read_json(&transaction, KEY_HUB_RECORD)?;
        if request.epoch == 0
            || current.as_ref().map_or(request.epoch > MAX_EPOCH_JUMP, |record| {
                record.epoch != request.epoch || record.node_id != node_id
            })
        {
            return Ok(false);
        }
        write_json(&transaction, KEY_HUB_SNAPSHOT, &request.snapshot_json)?;
        write_json(&transaction, KEY_ROSTER, registry)?;
        if current.is_none() {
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

    fn cas_authorized(&self, hello: &Hello, base_epoch: u64, record: &HubRecord) -> Result<Option<HubRecord>> {
        let mut conn = lock(&self.conn);
        let transaction = conn.transaction()?;
        if !self.admitted_hub(&transaction, &hello.node_id)? {
            return Ok(None);
        }
        let current: Option<HubRecord> = read_json(&transaction, KEY_HUB_RECORD)?;
        if current.as_ref().map_or(0, |current| current.epoch) != base_epoch {
            return Ok(None);
        }
        if current.is_none() && read_json::<Vec<RosterEntry>>(&transaction, KEY_ROSTER)?.is_none() {
            write_json(
                &transaction,
                KEY_ROSTER,
                &[RosterEntry {
                    node_id: hello.node_id.clone(),
                    public_key: hello.public_key.clone(),
                    name: hello.name.clone(),
                    tags: hello.tags.clone(),
                    role: Role::Node,
                }],
            )?;
        }
        write_json(&transaction, KEY_HUB_RECORD, record)?;
        transaction.commit()?;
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

    fn weight_put_chunk(&self, node_id: &str, model: &str, seq: u32, chunks: u32, size_bytes: u64, data: &[u8]) -> Result<WeightUpload> {
        let _guard = self.uploads.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let _file_guard = self.upload_file_lock()?;
        self.cleanup_expired_uploads()?;
        if !valid_weight_id(model) {
            return Ok(WeightUpload::Invalid);
        }
        if self.has_weight(model)? {
            return Ok(WeightUpload::Complete);
        }
        let state = self.upload_state(model)?;
        if state.as_ref().is_some_and(|(_, _, _, owner)| owner != node_id) {
            return Ok(WeightUpload::Invalid);
        }
        if chunks == 0
            || seq >= chunks
            || size_bytes == 0
            || size_bytes > MAX_WEIGHT_UPLOAD_BYTES
            || u64::from(chunks) > size_bytes
            || data.is_empty()
            || data.len() as u64 > WEIGHT_CHUNK_BYTES
        {
            self.discard_upload(model)?;
            return Ok(WeightUpload::Invalid);
        }
        let key = weight_key(model);
        let path = self.weights_dir.join(&key);
        let staging = self.staging_dir.join(&key);
        let progress = match state {
            Some((next_seq, state_chunks, state_size, _)) if state_chunks != chunks || state_size != size_bytes || seq > next_seq => {
                self.discard_upload(model)?;
                return Ok(WeightUpload::Invalid);
            }
            Some((next_seq, _, _, _)) if seq < next_seq => return Ok(WeightUpload::Chunk),
            Some((next_seq, state_chunks, state_size, _)) => UploadProgress {
                next_seq,
                chunks: state_chunks,
                size_bytes: state_size,
            },
            None if seq == 0 => {
                let (count, reserved): (i64, i64) = {
                    let conn = lock(&self.conn);
                    conn.query_row("SELECT COUNT(*), COALESCE(SUM(size_bytes), 0) FROM weight_uploads", [], |row| {
                        Ok((row.get(0)?, row.get(1)?))
                    })?
                };
                let count = u64::try_from(count).context("invalid upload count")?;
                let reserved = u64::try_from(reserved).context("invalid reserved upload size")?;
                let reserve = self.eviction_floor().max(1024 * 1024 * 1024);
                if count >= MAX_ACTIVE_UPLOADS
                    || size_bytes > MAX_WEIGHT_UPLOAD_BYTES.saturating_sub(reserved)
                    || size_bytes > self.disk_free()?.saturating_sub(reserve).saturating_sub(reserved)
                {
                    return Ok(WeightUpload::Invalid);
                }
                UploadProgress {
                    next_seq: 0,
                    chunks,
                    size_bytes,
                }
            }
            None => return Ok(WeightUpload::Invalid),
        };
        let staged = if progress.next_seq == 0 {
            0
        } else {
            match std::fs::metadata(&staging) {
                Ok(metadata) => metadata.len(),
                Err(error) => {
                    self.discard_upload(model)?;
                    return Err(error).context("read staged weight size");
                }
            }
        };
        if staged.saturating_add(data.len() as u64) > size_bytes {
            self.discard_upload(model)?;
            return Ok(WeightUpload::Invalid);
        }
        if progress.next_seq == 0 {
            self.set_upload_state(model, node_id, 0, progress.chunks, progress.size_bytes)?;
        }
        let result = (|| -> Result<WeightUpload> {
            let first = progress.next_seq == 0;
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(first)
                .append(!first)
                .mode(0o600)
                .open(&staging)
                .with_context(|| format!("open weight staging {}", staging.display()))?;
            file.write_all(data).context("write weight chunk")?;
            let next_seq = progress.next_seq + 1;
            if next_seq < progress.chunks {
                self.set_upload_state(model, node_id, next_seq, progress.chunks, progress.size_bytes)?;
                return Ok(WeightUpload::Chunk);
            }
            if staged + data.len() as u64 != progress.size_bytes || !verified_weight(&staging, model)? {
                return Ok(WeightUpload::Invalid);
            }
            std::fs::rename(&staging, &path).with_context(|| format!("stage weight blob {}", path.display()))?;
            let conn = lock(&self.conn);
            if let Err(error) = conn.execute(
                "INSERT INTO weight_registry (model, size_bytes, in_use, created_ms) VALUES (?1, ?2, (SELECT COALESCE(SUM(pins), 0) FROM weight_pins WHERE model = ?1), ?3)",
                params![model, i64::try_from(progress.size_bytes)?, i64::try_from(now_ms())?],
            ) {
                std::fs::remove_file(&path).context("remove unregistered weight")?;
                return Err(error).with_context(|| format!("register weight {model}"));
            }
            Ok(WeightUpload::Complete)
        })();
        if !matches!(result, Ok(WeightUpload::Chunk)) {
            self.discard_upload(model)?;
        }
        if matches!(result, Ok(WeightUpload::Complete)) {
            self.evict_weights()?;
        }
        result
    }

    fn upload_state(&self, model: &str) -> Result<Option<UploadState>> {
        let conn = lock(&self.conn);
        let state: Option<(i64, i64, i64, String)> = conn
            .query_row(
                "SELECT next_seq, chunks, size_bytes, owner FROM weight_uploads WHERE model = ?1",
                params![model],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()
            .context("read the weight upload state")?;
        state
            .map(|(next_seq, chunks, size_bytes, owner)| {
                Ok((
                    u32::try_from(next_seq).context("upload next_seq out of range")?,
                    u32::try_from(chunks).context("upload chunks out of range")?,
                    u64::try_from(size_bytes).context("upload size out of range")?,
                    owner,
                ))
            })
            .transpose()
    }

    fn set_upload_state(&self, model: &str, owner: &str, next_seq: u32, chunks: u32, size_bytes: u64) -> Result<()> {
        let conn = lock(&self.conn);
        conn.execute(
            "INSERT INTO weight_uploads (model, next_seq, chunks, size_bytes, owner, updated_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(model) DO UPDATE SET next_seq = excluded.next_seq, updated_ms = excluded.updated_ms",
            params![
                model,
                i64::from(next_seq),
                i64::from(chunks),
                i64::try_from(size_bytes)?,
                owner,
                i64::try_from(now_ms())?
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

    fn abort_upload(&self, node_id: &str, model: &str) -> Result<()> {
        let _guard = self.uploads.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let _file_guard = self.upload_file_lock()?;
        if self.upload_state(model)?.is_some_and(|(_, _, _, owner)| owner == node_id) {
            self.discard_upload(model)?;
        }
        Ok(())
    }

    fn cleanup_expired_uploads(&self) -> Result<()> {
        let expired = {
            let conn = lock(&self.conn);
            let mut statement = conn.prepare("SELECT model FROM weight_uploads WHERE updated_ms <= ?1")?;
            let rows = statement.query_map(params![i64::try_from(now_ms().saturating_sub(UPLOAD_IDLE_MS))?], |row| row.get::<_, String>(0))?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        for model in expired {
            self.discard_upload(&model)?;
        }
        Ok(())
    }

    fn discard_upload(&self, model: &str) -> Result<()> {
        let staging = self.staging_dir.join(weight_key(model));
        if staging.exists() {
            std::fs::remove_file(&staging).with_context(|| format!("discard weight staging {}", staging.display()))?;
        }
        self.clear_upload_state(model)
    }

    fn weight_get_chunk(&self, model: &str, offset: u64) -> Result<Option<WeightChunk>> {
        if !valid_weight_id(model) || !self.has_weight(model)? {
            return Ok(None);
        }
        let path = self.weights_dir.join(weight_key(model));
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
                "INSERT INTO weight_pins (model, node_id, pins) VALUES (?1, ?2, 1)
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
            let modified_ms = std::fs::metadata(self.weights_dir.join(weight_key(&model)))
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
            let path = self.weights_dir.join(weight_key(&model));
            match std::fs::remove_file(&path) {
                Ok(()) => {
                    let conn = lock(&self.conn);
                    conn.execute("DELETE FROM weight_registry WHERE model = ?1", params![model])?;
                    conn.execute("DELETE FROM weight_pins WHERE model = ?1", params![model])?;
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
        let _guard = self.deliveries.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let dir = self.run_dir(run_id)?;
        let records = self.delivery_dir(run_id);
        let baseline = records.join("baseline");
        if baseline.exists() {
            let paths = Self::delivery_records(&records, "event")?;
            let last = paths.last().and_then(|path| path.file_name()).and_then(|name| name.to_str()).unwrap_or("");
            let sequence = last.get(..20).and_then(|number| number.parse::<u64>().ok()).unwrap_or(0);
            let counter = last
                .get(28..48)
                .filter(|_| last.as_bytes().get(27) == Some(&b'z'))
                .and_then(|number| number.parse::<u64>().ok())
                .unwrap_or(0)
                .checked_add(1)
                .context("legacy delivery counter exhausted")?;
            let id = format!("z{counter:020}");
            let delivery = SchedulerDelivery {
                id: id.clone(),
                sequence,
                message: Box::new(Message::RunProvenance(aankh_protocol::RunProvenance {
                    run_id: run_id.to_owned(),
                    events: events.to_vec(),
                })),
            };
            let path = records.join(format!("{sequence:020}-event-{id}.json"));
            self.atomic_run_write(&path, &serde_json::to_vec(&delivery)?)?;
            return self.materialize_events(&dir, &records);
        }
        let path = dir.join("events.jsonl");
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(&path)
            .with_context(|| format!("open provenance log {}", path.display()))?;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        for event in events {
            let line = serde_json::to_string(event).context("serialize provenance event")?;
            writeln!(file, "{line}").with_context(|| format!("append provenance event for {run_id}"))?;
        }
        file.sync_all().context("sync provenance events")?;
        self.sync_run_directories(&dir)
    }

    fn delivery_dir(&self, run_id: &str) -> PathBuf {
        self.runs_dir.with_file_name("scheduler-deliveries").join(safe_key(run_id))
    }

    fn atomic_run_write(&self, path: &Path, data: &[u8]) -> Result<()> {
        let parent = path.parent().context("materialized file has no parent")?;
        private_dir(parent)?;
        let temp = parent.join(format!(".{}.tmp", path.file_name().context("materialized file has no name")?.to_string_lossy()));
        private_write(&temp, data)?;
        std::fs::File::open(&temp)?.sync_all()?;
        std::fs::rename(&temp, path)?;
        self.sync_run_directories(parent)
    }

    fn delivery_records(records: &Path, kind: &str) -> Result<Vec<PathBuf>> {
        let mut deliveries = Vec::new();
        let marker = format!("-{kind}-");
        for entry in std::fs::read_dir(records)? {
            let path = entry?.path();
            if path.extension().is_some_and(|extension| extension == "json")
                && path.file_stem().and_then(|stem| stem.to_str()).is_some_and(|stem| stem.contains(&marker))
            {
                deliveries.push(path);
            }
        }
        deliveries.sort();
        Ok(deliveries)
    }

    fn materialize_events(&self, dir: &Path, records: &Path) -> Result<()> {
        let temp = dir.join(".events.jsonl.tmp");
        let mut file = std::fs::OpenOptions::new().create(true).write(true).truncate(true).mode(0o600).open(&temp)?;
        let mut baseline = std::fs::File::open(records.join("baseline"))?;
        std::io::copy(&mut baseline, &mut file)?;
        for path in Self::delivery_records(records, "event")? {
            let delivery: SchedulerDelivery = serde_json::from_reader(std::fs::File::open(path)?)?;
            if let Message::RunProvenance(provenance) = *delivery.message {
                for event in provenance.events {
                    serde_json::to_writer(&mut file, &event)?;
                    file.write_all(b"\n")?;
                }
            }
        }
        file.sync_all()?;
        std::fs::rename(temp, dir.join("events.jsonl"))?;
        self.sync_run_directories(dir)
    }

    fn store_scheduler_delivery(&self, delivery: &SchedulerDelivery) -> Result<()> {
        ensure!(
            delivery.sequence > 0 && delivery.id.len() == 32 && delivery.id.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "invalid delivery identity"
        );
        let (run_id, kind) = match delivery.message.as_ref() {
            Message::RunProvenance(value) => (&value.run_id, "event"),
            Message::RunTranscript(value) => {
                ensure!(!value.step_id.trim().is_empty(), "transcript step id is empty");
                (&value.run_id, "transcript")
            }
            Message::RunArtifact(value) => {
                ensure!(
                    value
                        .path
                        .split('/')
                        .all(|segment| !segment.trim().is_empty() && segment.trim() != "." && segment.trim() != ".."),
                    "unsafe artifact path"
                );
                aankh_protocol::hex::decode(&value.bytes).map_err(|error| anyhow::anyhow!("invalid artifact bytes: {error}"))?;
                (&value.run_id, "artifact")
            }
            _ => anyhow::bail!("invalid scheduler delivery"),
        };
        let _guard = self.deliveries.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let dir = self.run_dir(run_id)?;
        let records = self.delivery_dir(run_id);
        private_dir(&records)?;
        let baseline = records.join("baseline");
        if !baseline.exists() {
            let existing = match std::fs::read(dir.join("events.jsonl")) {
                Ok(bytes) => bytes,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
                Err(error) => return Err(error.into()),
            };
            self.atomic_run_write(&baseline, &existing)?;
        }
        let record = records.join(format!("{:020}-{kind}-{}.json", delivery.sequence, delivery.id));
        let suffix = format!("-{}.json", delivery.id);
        for entry in std::fs::read_dir(&records)? {
            let path = entry?.path();
            if path.file_name().and_then(|name| name.to_str()).is_some_and(|name| name.ends_with(&suffix)) {
                ensure!(path == record, "delivery identity reused with different sequence or kind");
            }
        }
        let encoded = serde_json::to_vec(delivery)?;
        if record.exists() {
            ensure!(std::fs::read(&record)? == encoded, "delivery identity reused with different content");
        } else {
            self.atomic_run_write(&record, &encoded)?;
        }
        match delivery.message.as_ref() {
            Message::RunProvenance(_) => self.materialize_events(&dir, &records)?,
            Message::RunTranscript(current) => {
                for path in Self::delivery_records(&records, "transcript")?.into_iter().rev() {
                    let item: SchedulerDelivery = serde_json::from_reader(std::fs::File::open(path)?)?;
                    if let Message::RunTranscript(value) = *item.message
                        && value.step_id == current.step_id
                        && value.attempt == current.attempt
                    {
                        let path = dir.join("transcripts").join(format!("{}-a{}.txt", safe_key(&value.step_id), value.attempt));
                        self.atomic_run_write(&path, value.content.as_bytes())?;
                        break;
                    }
                }
            }
            Message::RunArtifact(current) => {
                for path in Self::delivery_records(&records, "artifact")?.into_iter().rev() {
                    let item: SchedulerDelivery = serde_json::from_reader(std::fs::File::open(path)?)?;
                    if let Message::RunArtifact(value) = *item.message
                        && value.path == current.path
                    {
                        let mut path = dir.join("files");
                        for segment in value.path.split('/') {
                            path.push(safe_key(segment.trim()));
                        }
                        self.atomic_run_write(
                            &path,
                            &aankh_protocol::hex::decode(&value.bytes).map_err(|error| anyhow::anyhow!("invalid artifact bytes: {error}"))?,
                        )?;
                        break;
                    }
                }
            }
            _ => unreachable!(),
        }
        Ok(())
    }

    pub fn write_transcript(&self, run_id: &str, step_id: &str, attempt: u32, content: &str) -> Result<()> {
        ensure!(!step_id.trim().is_empty(), "transcript step id is empty");
        let dir = self.run_dir(run_id)?.join("transcripts");
        private_dir(&dir)?;
        let path = dir.join(format!("{}-a{attempt}.txt", safe_key(step_id)));
        private_write(&path, content.as_bytes())?;
        std::fs::File::open(&path)?.sync_all().context("sync transcript")?;
        self.sync_run_directories(&dir)
    }

    pub fn write_artifact(&self, run_id: &str, path: &str, data: &[u8]) -> Result<()> {
        let base = self.run_dir(run_id)?.join("files");
        private_dir(&base)?;
        let mut target = base;
        let mut segments = path.split('/').peekable();
        while let Some(segment) = segments.next() {
            let segment = segment.trim();
            ensure!(
                !segment.is_empty() && segment != "." && segment != "..",
                "artifact path carries an unsafe segment: {path}"
            );
            target.push(safe_key(segment));
            if segments.peek().is_some() {
                private_dir(&target)?;
            }
        }
        private_write(&target, data)?;
        std::fs::File::open(&target)?.sync_all().context("sync artifact")?;
        let parent = target.parent().context("artifact has no parent directory")?;
        self.sync_run_directories(parent)
    }

    fn sync_run_directories(&self, directory: &Path) -> Result<()> {
        let root = self.runs_dir.parent().context("run directory has no parent")?;
        for path in directory.ancestors() {
            std::fs::File::open(path)?
                .sync_all()
                .with_context(|| format!("sync run directory {}", path.display()))?;
            if path == root {
                return Ok(());
            }
        }
        anyhow::bail!("run directory is outside storage root")
    }

    fn open_run(&self, run_id: &str) -> Result<OwnedFd> {
        ensure!(!run_id.trim().is_empty() && run_id.len() <= 127, "invalid run id");
        let root = nix::fcntl::open(
            &self.runs_dir,
            OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
            Mode::empty(),
        )?;
        open_run_dir(&root, &safe_key(run_id))
    }

    fn run_files(&self, run_id: &str) -> Result<Vec<RunFile>> {
        let dir = self.open_run(run_id)?;
        let mut files = Vec::new();
        let mut scanned = 0;
        if open_run_file(&dir, "events.jsonl").is_ok() {
            files.push(RunFile::Events);
        }
        if let Ok(transcripts) = open_run_dir(&dir, "transcripts") {
            for name in run_names(&transcripts, &mut scanned)? {
                let Some((step, attempt)) = name.strip_suffix(".txt").and_then(|name| name.rsplit_once("-a")) else {
                    continue;
                };
                let Some(step_id) = decoded_key(step).filter(|step| !step.trim().is_empty() && step.len() <= 127) else {
                    continue;
                };
                let Ok(attempt) = attempt.parse::<u32>() else { continue };
                if name != format!("{}-a{attempt}.txt", safe_key(&step_id)) || open_run_file(&transcripts, &name).is_err() {
                    continue;
                }
                files.push(RunFile::Transcript { step_id, attempt });
                ensure!(files.len() <= RUN_TREE_LIMIT, "run tree exceeds file limit");
            }
        }
        if let Ok(artifacts) = open_run_dir(&dir, "files") {
            collect_artifacts(&artifacts, &mut Vec::new(), &mut files, &mut scanned)?;
        }
        Ok(files)
    }

    fn read_run_file(&self, run_id: &str, file: &RunFile) -> Result<(Vec<u8>, bool)> {
        let mut dir = self.open_run(run_id)?;
        let name = match file {
            RunFile::Events => "events.jsonl".to_owned(),
            RunFile::Transcript { step_id, attempt } => {
                ensure!(!step_id.trim().is_empty() && step_id.len() <= 127, "invalid step id");
                dir = open_run_dir(&dir, "transcripts")?;
                format!("{}-a{attempt}.txt", safe_key(step_id))
            }
            RunFile::Artifact { segments } => {
                ensure!(
                    !segments.is_empty() && segments.len() <= RUN_DEPTH_LIMIT && segments.iter().all(|s| run_component(s)),
                    "invalid artifact identity"
                );
                dir = open_run_dir(&dir, "files")?;
                for segment in &segments[..segments.len() - 1] {
                    dir = open_run_dir(&dir, &safe_key(segment))?;
                }
                safe_key(&segments[segments.len() - 1])
            }
        };
        let file = open_run_file(&dir, &name)?;
        let mut bytes = Vec::new();
        file.take(RUN_FILE_LIMIT + 1).read_to_end(&mut bytes)?;
        let limit = usize::try_from(RUN_FILE_LIMIT)?;
        let truncated = bytes.len() > limit;
        bytes.truncate(limit);
        Ok((bytes, truncated))
    }

    pub fn purge_run(&self, run_id: &str) -> Result<bool> {
        let _guard = self.deliveries.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let dir = self.runs_dir.join(safe_key(run_id));
        let existed = dir.exists();
        let records = self.delivery_dir(run_id);
        if records.exists() {
            std::fs::remove_dir_all(records)?;
        }
        if existed {
            std::fs::remove_dir_all(&dir).with_context(|| format!("purge run tree {}", dir.display()))?;
            info!(run_id, "run provenance purged by operator decision");
        }
        Ok(existed)
    }

    pub fn purge_weight(&self, model: &str) -> Result<bool> {
        let _guard = self.uploads.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let _file_guard = self.upload_file_lock()?;
        let path = self.weights_dir.join(weight_key(model));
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
        private_dir(&dir)?;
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
    let mut cleanup = tokio::time::interval(Duration::from_secs(60));
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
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
            },
            _ = cleanup.tick() => {
                let _guard = store.uploads.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Err(error) = store.upload_file_lock().and_then(|_file_guard| store.cleanup_expired_uploads()) {
                    warn!(%error, "weight upload cleanup failed");
                }
            }
        }
    }
}

fn storage_ws_config() -> WebSocketConfig {
    WebSocketConfig::default().max_frame_size(Some(WEIGHT_FRAME_LIMIT))
}

async fn handshake(stream: TcpStream, acceptor: &TlsAcceptor) -> Result<Option<(tls::ServerStream, SeqState, Hello)>> {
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
        Ok(true) => Ok(Some((ws, seq, hello))),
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
    let Some((mut ws, mut seq, hello)) = authenticated else {
        return Ok(());
    };
    let node_id = &hello.node_id;
    info!(node_id = %node_id, %peer, "storage client authenticated");
    loop {
        let Some(frame) = recv_envelope(&mut ws).await.context("read storage request")? else {
            break;
        };
        if !seq.observe(frame.seq) {
            continue;
        }
        match dispatch(&store, &hello, frame.epoch, frame.payload) {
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

fn dispatch(store: &StorageStore, hello: &Hello, epoch: u64, payload: Message) -> std::result::Result<Message, RefusalCode> {
    let node_id = &hello.node_id;
    match payload {
        Message::HubDiscover => {
            let conn = lock(&store.conn);
            if store.is_hub(node_id) {
                if !store_failed(store.admitted_hub(&conn, node_id))? {
                    return Err(RefusalCode::NotAuthorized);
                }
            } else {
                let roster: Option<Vec<RosterEntry>> = store_failed(read_json(&conn, KEY_ROSTER))?;
                if !roster.is_some_and(|entries| entries.iter().any(|entry| entry.node_id == *node_id)) {
                    return Err(RefusalCode::NotAdmitted);
                }
            }
            let record = store_failed(read_json(&conn, KEY_HUB_RECORD))?;
            Ok(Message::HubCurrentHub(HubCurrentHub { record }))
        }
        Message::HubStateRequest => {
            let conn = lock(&store.conn);
            if !store_failed(store.admitted_hub(&conn, node_id))? {
                return Err(RefusalCode::NotAuthorized);
            }
            let record = store_failed(read_json(&conn, KEY_HUB_RECORD))?;
            let snapshot_json = store_failed(read_json(&conn, KEY_HUB_SNAPSHOT))?;
            Ok(Message::HubStateSnapshot(HubStateSnapshot { record, snapshot_json }))
        }
        Message::HubRecordCas(cas) => {
            require_hub(store, node_id)?;
            if cas.record.node_id != *node_id {
                return Err(RefusalCode::NotAuthorized);
            }
            if !valid_hub_address(&cas.record.address, node_id) {
                return Err(RefusalCode::Malformed);
            }
            if cas.record.epoch <= cas.base_epoch || cas.record.epoch > cas.base_epoch.saturating_add(MAX_EPOCH_JUMP) {
                return Err(RefusalCode::Malformed);
            }
            if let Some(swapped) = store_failed(store.cas_authorized(hello, cas.base_epoch, &cas.record))? {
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
            if !valid_hub_address(&replicate.address, node_id) {
                return Err(RefusalCode::Malformed);
            }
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
            if !valid_weight_id(&get.model) {
                return Err(RefusalCode::Malformed);
            }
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
            if !valid_weight_id(&model) || put.bytes.len() as u64 > WEIGHT_CHUNK_BYTES * 2 {
                store_failed(store.abort_upload(node_id, &model))?;
                return Ok(Message::Refused(Refused { code: RefusalCode::Malformed }));
            }
            let Ok(bytes) = aankh_protocol::hex::decode(&put.bytes) else {
                store_failed(store.abort_upload(node_id, &model))?;
                warn!(model, "weight upload refused: the chunk hex is undecodable");
                return Ok(Message::Refused(Refused { code: RefusalCode::Malformed }));
            };
            if store_failed(store.has_weight(&model))? {
                return Ok(Message::Stored(Stored {
                    kind: "weight".to_owned(),
                    name: model,
                }));
            }
            match store_failed(store.weight_put_chunk(node_id, &model, put.seq, put.chunks, put.size_bytes, &bytes))? {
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
            if !valid_weight_id(&use_request.model) {
                return Err(RefusalCode::Malformed);
            }
            store_failed(store.weight_use(node_id, &use_request.model, use_request.in_use))?;
            Ok(Message::Stored(Stored {
                kind: "weight_use".to_owned(),
                name: use_request.model,
            }))
        }
        Message::RunFilesRequest(request) => {
            let files = with_current_hub(store, node_id, epoch, || store.run_files(&request.run_id))?;
            Ok(Message::RunFiles(RunFiles { run_id: request.run_id, files }))
        }
        Message::RunFileRequest(request) => {
            let (bytes, truncated) = with_current_hub(store, node_id, epoch, || store.read_run_file(&request.run_id, &request.file))?;
            Ok(Message::RunFileData(RunFileData {
                run_id: request.run_id,
                file: request.file,
                bytes: aankh_protocol::hex::encode(&bytes),
                truncated,
            }))
        }
        Message::SchedulerDelivery(delivery) => {
            with_current_hub(store, node_id, epoch, || store.store_scheduler_delivery(&delivery))?;
            Ok(Message::Stored(Stored {
                kind: "scheduler_delivery".to_owned(),
                name: delivery.id,
            }))
        }
        Message::RunProvenance(provenance) => {
            with_current_hub(store, node_id, epoch, || store.append_provenance(&provenance.run_id, &provenance.events))?;
            Ok(Message::Stored(Stored {
                kind: "provenance".to_owned(),
                name: provenance.run_id,
            }))
        }
        Message::RunTranscript(transcript) => {
            with_current_hub(store, node_id, epoch, || {
                store.write_transcript(&transcript.run_id, &transcript.step_id, transcript.attempt, &transcript.content)
            })?;
            Ok(Message::Stored(Stored {
                kind: "transcript".to_owned(),
                name: transcript.run_id,
            }))
        }
        Message::RunArtifact(artifact) => {
            let bytes: Vec<u8> = aankh_protocol::hex::decode(&artifact.bytes).map_err(|_| RefusalCode::Malformed)?;
            with_current_hub(store, node_id, epoch, || store.write_artifact(&artifact.run_id, &artifact.path, &bytes))?;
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

fn valid_hub_address(address: &str, node_id: &str) -> bool {
    tls::parse_address(address).is_ok_and(|target| !target.authority.is_empty() && derive_node_id(&target.public_key) == node_id)
}

fn with_current_hub<T>(store: &StorageStore, node_id: &str, epoch: u64, action: impl FnOnce() -> Result<T>) -> std::result::Result<T, RefusalCode> {
    require_hub(store, node_id)?;
    let conn = lock(&store.conn);
    if !store_failed(store.admitted_hub(&conn, node_id))? {
        return Err(RefusalCode::NotAuthorized);
    }
    let record: Option<HubRecord> = store_failed(read_json(&conn, KEY_HUB_RECORD))?;
    if !record.is_some_and(|record| record.node_id == node_id && record.epoch == epoch) {
        return Err(RefusalCode::StaleAuthority);
    }
    store_failed(action())
}

fn require_hub(store: &StorageStore, node_id: &str) -> std::result::Result<(), RefusalCode> {
    let conn = lock(&store.conn);
    if store_failed(store.admitted_hub(&conn, node_id))? {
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

pub async fn read_run(storage_address: &str, key: &NodeKey, epoch: u64, request: Message, timeout: Duration) -> Result<Message> {
    ensure!(
        matches!(request, Message::RunFilesRequest(_) | Message::RunFileRequest(_)),
        "invalid run read request"
    );
    let exchange = async {
        let (mut ws, mut seq, node_id) = authenticated_session(storage_address, key).await?;
        send_envelope(&mut ws, &envelope_for(epoch, &node_id, &mut seq, request)).await?;
        let response = next_frame(&mut ws, &mut seq, "storage run response").await?;
        let _ = ws.close(None).await;
        Ok::<Message, anyhow::Error>(response.payload)
    };
    tokio::time::timeout(timeout, exchange).await.context("storage run read timed out")?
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

pub async fn weight_get_to_file(storage_address: &str, key: &NodeKey, model: &str, timeout: Duration, path: &Path, floor: u64) -> Result<bool> {
    ensure!(valid_weight_id(model), "invalid weight content identity");
    let (mut ws, mut seq, node_id) = authenticated_session(storage_address, key).await?;
    let mut file = tokio::fs::File::create(path).await.context("create staged storage weight")?;
    let mut budget = 0;
    let mut offset: u64 = 0;
    let mut expected_size = None;
    let mut digest = sha2::Sha256::new();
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
                ensure!(
                    chunk.model == model && chunk.size_bytes > 0 && chunk.size_bytes <= MAX_WEIGHT_UPLOAD_BYTES,
                    "invalid storage weight metadata"
                );
                ensure!(expected_size.is_none_or(|size| size == chunk.size_bytes), "storage weight size changed");
                expected_size = Some(chunk.size_bytes);
                ensure!(chunk.bytes.len() as u64 <= WEIGHT_CHUNK_BYTES * 2, "storage weight chunk is too large");
                let bytes = aankh_protocol::hex::decode(&chunk.bytes).context("decode the storage weight bytes")?;
                ensure!(!bytes.is_empty(), "empty storage weight chunk");
                offset = offset.checked_add(u64::try_from(bytes.len())?).context("storage weight size overflow")?;
                ensure!(
                    offset <= chunk.size_bytes && chunk.done == (offset == chunk.size_bytes),
                    "invalid storage weight length"
                );
                digest.update(&bytes);
                crate::weights::reserve_write_budget(path, floor, &mut budget, bytes.len())?;
                file.write_all(&bytes).await.context("write staged storage weight")?;
                if chunk.done {
                    ensure!(
                        model.strip_prefix("sha256:") == Some(aankh_protocol::hex::encode(&digest.finalize()).as_str()),
                        "storage weight digest mismatch"
                    );
                    break;
                }
            }
            Message::Refused(refused) if refused.code == RefusalCode::WeightNotFound => {
                ensure!(offset == 0, "storage lost weight during transfer");
                let _ = ws.close(None).await;
                return Ok(false);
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
    file.flush().await.context("flush staged storage weight")?;
    let _ = ws.close(None).await;
    Ok(true)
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

pub fn queue_weight_upload_file(cache: &WeightCache, model: &str, path: &Path) -> Result<()> {
    ensure!(valid_weight_id(model), "invalid weight content identity");
    ensure!(path.parent() == Some(cache.dir()), "weight must belong to the node cache");
    let queue = cache.dir().join(".uploads");
    let pending = queue.join(safe_key(model));
    if pending.exists() {
        ensure!(verified_weight(&pending, model)?, "pending weight does not match its content identity");
        std::fs::File::open(&pending)?.sync_all().context("sync pending weight")?;
        std::fs::File::open(&queue)?.sync_all().context("sync weight upload queue")?;
        return Ok(());
    }
    let _ = cache.evict()?;
    ensure!(
        free_space_bytes(cache.dir())? >= cache.free_floor_bytes(),
        "weight upload queue is backpressured by the free-space floor"
    );
    std::fs::create_dir_all(&queue).context("create weight upload queue")?;
    std::fs::File::open(cache.dir())?.sync_all().context("sync weight cache directory")?;
    match std::fs::hard_link(path, &pending) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            ensure!(verified_weight(&pending, model)?, "pending weight does not match its content identity");
        }
        Err(error) => return Err(error).context("pin pending weight upload"),
    }
    std::fs::File::open(&pending)?.sync_all().context("sync pending weight")?;
    std::fs::File::open(&queue)?.sync_all().context("sync weight upload queue")?;
    Ok(())
}

pub async fn push_pending_weights(storage_address: &str, key: &NodeKey, cache: &WeightCache) -> Result<bool> {
    let queue = cache.dir().join(".uploads");
    let mut entries = match std::fs::read_dir(&queue) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error).context("read weight upload queue"),
    };
    let Some(entry) = entries.next() else { return Ok(false) };
    let entry = entry.context("read pending upload")?;
    let filename = entry.file_name().into_string().map_err(|_| anyhow::anyhow!("invalid upload queue entry"))?;
    let model = filename
        .strip_prefix('k')
        .and_then(|encoded| aankh_protocol::hex::decode(encoded).ok())
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .context("invalid upload queue content identity")?;
    ensure!(valid_weight_id(&model) && safe_key(&model) == filename, "invalid upload queue content identity");
    let path = entry.path();
    ensure!(verified_weight(&path, &model)?, "pending weight does not match its content identity");
    let mut file = tokio::fs::File::open(&path).await.context("open pending weight")?;
    let size = file.metadata().await.context("stat pending weight")?.len();
    ensure!(size > 0 && size <= MAX_WEIGHT_UPLOAD_BYTES, "invalid pending weight size");
    let chunks = u32::try_from(size.div_ceil(WEIGHT_CHUNK_BYTES)).context("too many weight chunks")?;
    let (mut ws, mut seq, node_id) = authenticated_session(storage_address, key).await?;
    for number in 0..chunks {
        let remaining = size - u64::from(number) * WEIGHT_CHUNK_BYTES;
        let mut bytes = vec![0u8; usize::try_from(remaining.min(WEIGHT_CHUNK_BYTES))?];
        file.read_exact(&mut bytes).await.context("read pending weight chunk")?;
        let message = Message::WeightPut(WeightPut {
            model: model.clone(),
            bytes: aankh_protocol::hex::encode(&bytes),
            size_bytes: size,
            seq: number,
            chunks,
        });
        send_envelope(&mut ws, &envelope_for(0, &node_id, &mut seq, message)).await?;
        let response = tokio::time::timeout(crate::weights::WEIGHT_GET_TIMEOUT, next_frame(&mut ws, &mut seq, "storage upload response"))
            .await
            .context("storage upload response timed out")??;
        match response.payload {
            Message::Stored(stored) if stored.kind == "weight" && stored.name == model => {}
            Message::Refused(refused) => anyhow::bail!("storage refused weight upload: {}", refused.code),
            other => anyhow::bail!("storage sent {other:?} instead of the matching weight acknowledgment"),
        }
    }
    let _ = ws.close(None).await;
    std::fs::remove_file(&path).context("remove acknowledged pending weight")?;
    std::fs::File::open(&queue)?.sync_all().context("sync acknowledged upload")?;
    Ok(true)
}

pub async fn push_loop(storage_address: &str, key: &NodeKey, outbox: Arc<Outbox>, cache: Option<Arc<WeightCache>>) {
    let mut attempt: u32 = 0;
    loop {
        let (delivered, uploaded) = tokio::join!(push_once(storage_address, key, &outbox), async {
            if let Some(cache) = &cache {
                push_pending_weights(storage_address, key, cache).await
            } else {
                Ok(false)
            }
        },);
        let result = delivered.and_then(|delivered| uploaded.map(|uploaded| delivered || uploaded));
        match result {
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

pub async fn push_scheduler_once(storage_address: &str, key: &NodeKey, epoch: u64, state: &HubState) -> Result<bool> {
    let pending = state.pending_scheduler_deliveries(PUSH_BATCH)?;
    if pending.is_empty() {
        return Ok(false);
    }
    tokio::time::timeout(CLIENT_TIMEOUT, async {
        let (mut ws, mut seq, node_id) = authenticated_session(storage_address, key).await?;
        let mut delivered = false;
        for (sequence, id, message) in pending {
            let delivery = SchedulerDelivery {
                id: id.clone(),
                sequence,
                message: Box::new(message),
            };
            send_envelope(&mut ws, &envelope_for(epoch, &node_id, &mut seq, Message::SchedulerDelivery(delivery))).await?;
            let response = next_frame(&mut ws, &mut seq, "scheduler delivery response").await?;
            match response.payload {
                Message::Stored(stored) if stored.kind == "scheduler_delivery" && stored.name == id => {
                    state.acknowledge_scheduler_provenance(sequence)?;
                    delivered = true;
                }
                Message::Refused(refused) => anyhow::bail!("storage refused scheduler delivery: {}", refused.code),
                other => anyhow::bail!("storage sent {other:?} instead of the scheduler delivery receipt"),
            }
        }
        Ok(delivered)
    })
    .await
    .context("scheduler delivery timed out")?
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
    let mut stale_provenance = false;
    for (kind, id, payload) in queued {
        if stale_provenance && kind == KIND_PROVENANCE {
            continue;
        }
        let parsed = if kind == KIND_PROVENANCE {
            serde_json::from_str::<(u64, Message)>(&payload)
        } else {
            serde_json::from_str::<Message>(&payload).map(|message| (0, message))
        };
        let (epoch, message) = match parsed {
            Ok(message) => message,
            Err(error) => {
                if kind == KIND_PROVENANCE {
                    warn!(%error, id, "pending provenance is invalid; retaining it for recovery");
                    continue;
                }
                warn!(%error, id, "storage push row unparseable; dropping the row");
                outbox.acknowledge_one(DEST_STORAGE, &kind, id)?;
                continue;
            }
        };
        let expected_provenance = match &message {
            Message::RunProvenance(value) if kind == KIND_PROVENANCE => Some(("provenance", value.run_id.clone())),
            Message::RunTranscript(value) if kind == KIND_PROVENANCE => Some(("transcript", value.run_id.clone())),
            Message::RunArtifact(value) if kind == KIND_PROVENANCE => Some(("artifact", value.run_id.clone())),
            _ if kind == KIND_PROVENANCE => anyhow::bail!("unexpected pending provenance message"),
            _ => None,
        };
        let upload_model = match &message {
            Message::WeightPut(put) => Some(put.model.clone()),
            _ => None,
        };
        let envelope = envelope_for(epoch, &node_id, &mut seq, message);
        if send_envelope(&mut ws, &envelope).await.is_err() {
            return Ok(delivered);
        }
        let response = next_frame(&mut ws, &mut seq, "storage push response").await?;
        match response.payload {
            Message::Refused(refused) if kind == KIND_PROVENANCE && matches!(refused.code, RefusalCode::StaleAuthority | RefusalCode::NotAuthorized) => {
                warn!(id, "storage refused stale provenance; keeping it for recovery");
                stale_provenance = true;
                (ws, seq, _) = authenticated_session(storage_address, key).await?;
            }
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
                if let Some((expected_kind, expected_name)) = expected_provenance {
                    anyhow::ensure!(
                        stored.kind == expected_kind && stored.name == expected_name,
                        "storage returned a mismatched provenance acknowledgment"
                    );
                }
                outbox.acknowledge_one(DEST_STORAGE, &kind, id)?;
                delivered = true;
                debug!(%kind, id, name = %stored.name, "storage push row acknowledged");
            }
            other => {
                if kind == KIND_PROVENANCE {
                    anyhow::bail!("storage returned an unexpected provenance response: {other:?}");
                }
                outbox.acknowledge(DEST_STORAGE, &kind, id)?;
                delivered = true;
                debug!(?other, %kind, id, "storage push row accepted");
            }
        }
    }
    Ok(delivered)
}
