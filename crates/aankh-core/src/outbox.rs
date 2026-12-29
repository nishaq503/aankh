use std::path::Path;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use anyhow::Context;
use anyhow::Result;
use rusqlite::Connection;
use rusqlite::OptionalExtension;
use rusqlite::params;
use tokio::sync::watch;
use tracing::error;

pub const DEST_HUB: &str = "hub";
pub const KIND_TELEMETRY: &str = "telemetry";
pub const KIND_STEP: &str = "step";
pub const DEST_STORAGE: &str = "storage";
pub const KIND_PROVENANCE: &str = "provenance";
pub const KIND_WEIGHTS: &str = "weights";

const SCHEMA: &str = "
PRAGMA journal_mode = WAL;
CREATE TABLE IF NOT EXISTS outbox (
    id INTEGER PRIMARY KEY,
    dest TEXT NOT NULL,
    kind TEXT NOT NULL,
    payload TEXT NOT NULL,
    created_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox (dest, kind, id);
CREATE TABLE IF NOT EXISTS outbox_sequence (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 0),
    next_id INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS outbox_stats (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 0),
    shed_total INTEGER NOT NULL
);
";

#[derive(Debug, Clone)]
pub struct OutboxConfig {
    pub ram_bytes: u64,
    pub disk_bytes: u64,
}

impl From<&crate::config::Outbox> for OutboxConfig {
    fn from(config: &crate::config::Outbox) -> Self {
        Self {
            ram_bytes: config.ram_bytes,
            disk_bytes: config.disk_bytes,
        }
    }
}

struct Staged {
    id: u64,
    dest: String,
    kind: String,
    payload: String,
    created_ms: u64,
}

struct Staging {
    rows: Vec<Staged>,
    bytes: u64,
    next_id: u64,
    shed_since_commit: u64,
}

#[derive(Debug, thiserror::Error)]
#[error("outbox is full: need {required} bytes, {available} available")]
pub struct OutboxFull {
    pub required: u64,
    pub available: u64,
    pub payload: String,
}

#[derive(Debug, thiserror::Error)]
#[error("outbox row {id} remains staged after commit failed: {source}")]
pub struct OutboxCommitPending {
    pub id: u64,
    #[source]
    pub source: anyhow::Error,
}

pub struct Outbox {
    conn: Mutex<Connection>,
    staging: Mutex<Staging>,
    config: OutboxConfig,
    shed_total: AtomicU64,
    space: watch::Sender<u64>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn now_ms() -> u64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => u64::try_from(duration.as_millis()).unwrap_or(u64::MAX),
        Err(_) => 0,
    }
}

impl Outbox {
    pub fn open(path: &Path, config: OutboxConfig) -> Result<Self> {
        let conn = Connection::open(path).with_context(|| format!("open outbox db {}", path.display()))?;
        conn.execute_batch(SCHEMA).context("create outbox schema")?;
        conn.execute("INSERT OR IGNORE INTO outbox_sequence (singleton, next_id) VALUES (0, 1)", [])
            .context("seed outbox sequence")?;
        let next_id: i64 = conn
            .query_row(
                "SELECT MAX(next_id, (SELECT COALESCE(MAX(id), 0) + 1 FROM outbox)) FROM outbox_sequence WHERE singleton = 0",
                [],
                |row| row.get(0),
            )
            .context("read outbox next id")?;
        let next_id = u64::try_from(next_id).context("outbox next id out of range")?;
        conn.execute("INSERT OR IGNORE INTO outbox_stats (singleton, shed_total) VALUES (0, 0)", [])
            .context("seed outbox stats")?;
        let shed: i64 = conn
            .query_row("SELECT shed_total FROM outbox_stats WHERE singleton = 0", [], |row| row.get(0))
            .context("load outbox shed count")?;
        let shed = u64::try_from(shed).context("shed count out of range")?;
        let (space, _) = watch::channel(0);
        Ok(Self {
            conn: Mutex::new(conn),
            staging: Mutex::new(Staging {
                rows: Vec::new(),
                bytes: 0,
                next_id,
                shed_since_commit: 0,
            }),
            config,
            shed_total: AtomicU64::new(shed),
            space,
        })
    }

    pub fn push(&self, dest: &str, kind: &str, payload: String) -> Result<u64> {
        let size = u64::try_from(payload.len()).context("payload length out of range")?;
        let mut staging = lock(&self.staging);
        let id = staging.next_id;
        let mut conn = lock(&self.conn);
        let tx = conn.transaction().context("begin outbox reservation")?;
        let stored: i64 = tx
            .query_row("SELECT COALESCE(SUM(LENGTH(CAST(payload AS BLOB))), 0) FROM outbox", [], |row| row.get(0))
            .context("measure outbox")?;
        let mut total = u64::try_from(stored).context("outbox size out of range")?.saturating_add(staging.bytes);
        let mut shed = 0u64;
        while total.saturating_add(size) > self.config.disk_bytes {
            let oldest = tx
                .query_row(
                    "SELECT id, LENGTH(CAST(payload AS BLOB)) FROM outbox WHERE kind = ?1 ORDER BY id LIMIT 1",
                    params![KIND_TELEMETRY],
                    |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
                )
                .optional()
                .context("scan shed telemetry")?;
            let Some((old_id, bytes)) = oldest else { break };
            tx.execute("DELETE FROM outbox WHERE id = ?1", params![old_id]).context("shed telemetry")?;
            total = total.saturating_sub(u64::try_from(bytes).context("telemetry size out of range")?);
            shed += 1;
        }
        let mut staged_shed = Vec::new();
        for row in &staging.rows {
            if total.saturating_add(size) <= self.config.disk_bytes {
                break;
            }
            if row.kind == KIND_TELEMETRY {
                total = total.saturating_sub(u64::try_from(row.payload.len()).context("telemetry size out of range")?);
                staged_shed.push(row.id);
                shed += 1;
            }
        }
        let fits = total.saturating_add(size) <= self.config.disk_bytes;
        if !fits && kind != KIND_TELEMETRY {
            return Err(OutboxFull {
                required: size,
                available: self.config.disk_bytes.saturating_sub(total),
                payload,
            }
            .into());
        }
        if !fits {
            shed += 1;
        }
        if shed > 0 {
            tx.execute(
                "UPDATE outbox_stats SET shed_total = shed_total + ?1 WHERE singleton = 0",
                params![i64::try_from(shed)?],
            )
            .context("persist shed telemetry count")?;
        }
        if !fits {
            tx.execute(
                "UPDATE outbox_sequence SET next_id = MAX(next_id, ?1) WHERE singleton = 0",
                params![i64::try_from(id + 1)?],
            )
            .context("persist shed telemetry sequence")?;
        }
        tx.commit().context("commit outbox reservation")?;
        drop(conn);
        if !staged_shed.is_empty() {
            staging.rows.retain(|row| !staged_shed.contains(&row.id));
            staging.bytes = staging.rows.iter().map(|row| row.payload.len() as u64).sum();
        }
        if shed > 0 {
            staging.shed_since_commit += shed;
            self.shed_total.fetch_add(shed, Ordering::Relaxed);
            error!(shed, "outbox quota exceeded; telemetry samples shed");
        }
        staging.next_id += 1;
        if fits {
            staging.bytes += size;
            staging.rows.push(Staged {
                id,
                dest: dest.to_owned(),
                kind: kind.to_owned(),
                payload,
                created_ms: now_ms(),
            });
        }
        let ram_full = staging.bytes >= self.config.ram_bytes;
        drop(staging);
        if ram_full {
            self.commit().map_err(|source| OutboxCommitPending { id, source })?;
        }
        Ok(id)
    }

    pub fn commit(&self) -> Result<u64> {
        let mut staging = lock(&self.staging);
        if staging.rows.is_empty() {
            return Ok(std::mem::take(&mut staging.shed_since_commit));
        }
        let mut conn = lock(&self.conn);
        let transaction = conn.transaction().context("begin outbox commit")?;
        for row in &staging.rows {
            transaction
                .execute(
                    "INSERT INTO outbox (id, dest, kind, payload, created_ms) VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![i64::try_from(row.id)?, row.dest, row.kind, row.payload, i64::try_from(row.created_ms)?],
                )
                .context("insert outbox row")?;
        }
        transaction
            .execute(
                "UPDATE outbox_sequence SET next_id = MAX(next_id, ?1) WHERE singleton = 0",
                params![i64::try_from(staging.next_id)?],
            )
            .context("persist outbox sequence")?;
        transaction.commit().context("commit outbox group")?;
        staging.rows.clear();
        staging.bytes = 0;
        Ok(std::mem::take(&mut staging.shed_since_commit))
    }

    pub(crate) async fn push_reliable(&self, dest: &str, kind: &str, mut payload: String) -> Result<u64> {
        anyhow::ensure!(payload.len() as u64 <= self.disk_bytes(), "{kind} payload exceeds the outbox quota");
        let mut space = self.subscribe_space();
        let id = loop {
            match self.push(dest, kind, payload) {
                Ok(id) => break id,
                Err(error) => match error.downcast::<OutboxFull>() {
                    Ok(full) => {
                        payload = full.payload;
                        space.changed().await.context("wait for outbox space")?;
                    }
                    Err(error) => break error.downcast::<OutboxCommitPending>()?.id,
                },
            }
        };
        while let Err(error) = self.commit() {
            tracing::warn!(%error, id, "outbox commit failed; retrying staged row");
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
        Ok(id)
    }

    pub fn pending(&self, dest: &str, kind: &str, limit: usize) -> Result<Vec<(u64, String)>> {
        self.pending_after(dest, kind, 0, limit)
    }

    pub fn pending_after(&self, dest: &str, kind: &str, after: u64, limit: usize) -> Result<Vec<(u64, String)>> {
        let conn = lock(&self.conn);
        let limit = i64::try_from(limit).context("limit out of i64 range")?;
        let after = i64::try_from(after).context("cursor out of i64 range")?;
        let mut statement = conn
            .prepare("SELECT id, payload FROM outbox WHERE dest = ?1 AND kind = ?2 AND id > ?3 ORDER BY id LIMIT ?4")
            .context("prepare pending scan")?;
        let rows = statement
            .query_map(params![dest, kind, after, limit], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)))
            .context("scan pending")?;
        let mut pending = Vec::new();
        for row in rows {
            let (id, payload) = row.context("read pending row")?;
            let id = u64::try_from(id).context("pending id out of range")?;
            pending.push((id, payload));
        }
        Ok(pending)
    }

    pub fn acknowledge(&self, dest: &str, kind: &str, up_to: u64) -> Result<u64> {
        let conn = lock(&self.conn);
        let removed = conn
            .execute(
                "DELETE FROM outbox WHERE dest = ?1 AND kind = ?2 AND id <= ?3",
                params![dest, kind, i64::try_from(up_to).context("ack out of i64 range")?],
            )
            .context("delete acked rows")?;
        if removed > 0 {
            self.space.send_modify(|generation| *generation = generation.wrapping_add(1));
        }
        u64::try_from(removed).context("removed count out of range")
    }

    pub fn acknowledge_one(&self, dest: &str, kind: &str, id: u64) -> Result<bool> {
        let conn = lock(&self.conn);
        let removed = conn
            .execute(
                "DELETE FROM outbox WHERE dest = ?1 AND kind = ?2 AND id = ?3",
                params![dest, kind, i64::try_from(id).context("ack id out of range")?],
            )
            .context("delete acknowledged row")?;
        if removed > 0 {
            self.space.send_modify(|generation| *generation = generation.wrapping_add(1));
        }
        Ok(removed > 0)
    }

    pub fn subscribe_space(&self) -> watch::Receiver<u64> {
        self.space.subscribe()
    }

    pub fn shed_total(&self) -> u64 {
        self.shed_total.load(Ordering::Relaxed)
    }

    pub fn disk_bytes(&self) -> u64 {
        self.config.disk_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(ram_bytes: u64, disk_bytes: u64) -> OutboxConfig {
        OutboxConfig { ram_bytes, disk_bytes }
    }

    fn scratch(name: &str) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!("aankh-outbox-{name}-{}.sqlite", std::process::id()));
        let _ = std::fs::remove_file(&path);
        path
    }

    fn sample(bytes: usize) -> String {
        "x".repeat(bytes)
    }

    #[test]
    fn committed_entries_survive_reopen() {
        let path = scratch("durability");
        let first = Outbox::open(&path, config(1_000_000, 1_000_000)).ok();
        let Some(first) = first else { return };
        assert_eq!(first.push(DEST_HUB, KIND_TELEMETRY, sample(4)).ok(), Some(1));
        assert_eq!(first.push(DEST_HUB, KIND_TELEMETRY, sample(5)).ok(), Some(2));
        assert_eq!(first.commit().ok(), Some(0));
        drop(first);

        let second = Outbox::open(&path, config(1_000_000, 1_000_000)).ok();
        let Some(second) = second else { return };
        let pending = second.pending(DEST_HUB, KIND_TELEMETRY, 10);
        assert_eq!(pending.ok().map(|rows| rows.iter().map(|(id, _)| *id).collect::<Vec<_>>()), Some(vec![1, 2]));
        assert_eq!(second.push(DEST_HUB, KIND_TELEMETRY, sample(6)).ok(), Some(3), "ids continue past restart");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn ids_stay_monotonic_after_reopening_a_drained_outbox() {
        let path = scratch("drained");
        let Ok(first) = Outbox::open(&path, config(1_000_000, 1_000_000)) else {
            return;
        };
        for _ in 0..3 {
            assert!(first.push(DEST_HUB, KIND_TELEMETRY, sample(4)).is_ok());
        }
        assert!(first.commit().is_ok());
        assert_eq!(first.acknowledge(DEST_HUB, KIND_TELEMETRY, 3).ok(), Some(3));
        drop(first);

        let Ok(second) = Outbox::open(&path, config(1_000_000, 1_000_000)) else {
            return;
        };
        assert_eq!(second.push(DEST_HUB, KIND_TELEMETRY, sample(4)).ok(), Some(4));
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn staged_entries_wait_for_group_commit() {
        let opened = Outbox::open(Path::new(":memory:"), config(1_000_000, 1_000_000));
        let Some(outbox) = opened.ok() else { return };
        outbox.push(DEST_HUB, KIND_TELEMETRY, sample(4)).ok();
        outbox.push(DEST_HUB, KIND_TELEMETRY, sample(4)).ok();
        assert_eq!(
            outbox.pending(DEST_HUB, KIND_TELEMETRY, 10).ok().map(|rows| rows.len()),
            Some(0),
            "uncommitted rows are not durable"
        );
        assert_eq!(outbox.commit().ok(), Some(0));
        assert_eq!(outbox.pending(DEST_HUB, KIND_TELEMETRY, 10).ok().map(|rows| rows.len()), Some(2));
    }

    #[test]
    fn ram_quota_triggers_commit() {
        let opened = Outbox::open(Path::new(":memory:"), config(10, 1_000_000));
        let Some(outbox) = opened.ok() else { return };
        outbox.push(DEST_HUB, KIND_TELEMETRY, sample(4)).ok();
        assert_eq!(outbox.pending(DEST_HUB, KIND_TELEMETRY, 10).ok().map(|rows| rows.len()), Some(0));
        outbox.push(DEST_HUB, KIND_TELEMETRY, sample(8)).ok();
        assert_eq!(
            outbox.pending(DEST_HUB, KIND_TELEMETRY, 10).ok().map(|rows| rows.len()),
            Some(2),
            "ram quota forces the group commit"
        );
    }

    #[test]
    fn disk_quota_sheds_oldest_and_alerts() {
        let opened = Outbox::open(Path::new(":memory:"), config(1_000_000, 6));
        let Some(outbox) = opened.ok() else { return };
        outbox.push(DEST_HUB, KIND_TELEMETRY, sample(5)).ok();
        outbox.push(DEST_HUB, KIND_TELEMETRY, sample(5)).ok();
        outbox.push(DEST_HUB, KIND_TELEMETRY, sample(5)).ok();
        let shed = outbox.commit();
        assert!(shed.is_ok(), "{:?}", shed.err());
        assert_eq!(shed.ok(), Some(2), "oldest entries shed past the disk quota");
        assert_eq!(outbox.shed_total(), 2, "shed counter is observable");
        let pending = outbox.pending(DEST_HUB, KIND_TELEMETRY, 10).ok();
        let pending = pending.unwrap_or_default();
        assert_eq!(pending.len(), 1, "newest entry survives: {pending:?}");
        assert_eq!(pending.first().map(|(id, _)| *id), Some(3));
    }

    #[test]
    fn exact_acknowledgement_retains_other_results() -> Result<()> {
        let outbox = Outbox::open(Path::new(":memory:"), config(1_000, 1_000))?;
        outbox.push(DEST_HUB, KIND_STEP, "first".to_owned())?;
        outbox.push(DEST_HUB, KIND_STEP, "second".to_owned())?;
        outbox.commit()?;
        anyhow::ensure!(outbox.acknowledge_one(DEST_HUB, KIND_STEP, 2)?);
        anyhow::ensure!(outbox.pending(DEST_HUB, KIND_STEP, 10)? == vec![(1, "first".to_owned())]);
        anyhow::ensure!(!outbox.acknowledge_one(DEST_HUB, KIND_STEP, 2)?);
        Ok(())
    }

    #[test]
    fn failed_commit_keeps_staged_rows_for_retry() -> Result<()> {
        let outbox = Outbox::open(Path::new(":memory:"), config(1_000, 1_000))?;
        outbox.push(DEST_HUB, KIND_STEP, "result".to_owned())?;
        lock(&outbox.conn).execute_batch("CREATE TRIGGER fail_insert BEFORE INSERT ON outbox BEGIN SELECT RAISE(FAIL, 'injected'); END;")?;
        anyhow::ensure!(outbox.commit().is_err());
        lock(&outbox.conn).execute_batch("DROP TRIGGER fail_insert;")?;
        outbox.commit()?;
        anyhow::ensure!(outbox.pending(DEST_HUB, KIND_STEP, 10)? == vec![(1, "result".to_owned())]);
        Ok(())
    }

    #[tokio::test]
    async fn reliable_enqueue_retries_after_ack_and_rejects_oversized_payload() -> Result<()> {
        let outbox = Outbox::open(Path::new(":memory:"), config(1_000, 4))?;
        let first = outbox.push_reliable(DEST_HUB, KIND_STEP, "full".to_owned()).await?;
        let enqueue = outbox.push_reliable(DEST_STORAGE, KIND_PROVENANCE, "next".to_owned());
        tokio::pin!(enqueue);
        anyhow::ensure!(futures_util::poll!(enqueue.as_mut()).is_pending());
        anyhow::ensure!(outbox.acknowledge_one(DEST_HUB, KIND_STEP, first)?);
        let id = enqueue.await?;
        anyhow::ensure!(outbox.pending(DEST_STORAGE, KIND_PROVENANCE, 10)? == vec![(id, "next".to_owned())]);
        let oversized = outbox.push_reliable(DEST_HUB, KIND_STEP, "large".to_owned());
        tokio::pin!(oversized);
        anyhow::ensure!(matches!(futures_util::poll!(oversized.as_mut()), std::task::Poll::Ready(Err(_))));
        Ok(())
    }

    #[test]
    fn reliable_rows_backpressure_and_ack_wakes_waiters() -> Result<()> {
        let path = scratch("backpressure");
        let outbox = Outbox::open(&path, config(1_000, 8))?;
        outbox.push(DEST_HUB, KIND_TELEMETRY, "1234".to_owned())?;
        outbox.push(DEST_HUB, KIND_STEP, "step".to_owned())?;
        outbox.commit()?;
        outbox.push(DEST_STORAGE, KIND_PROVENANCE, "prov".to_owned())?;
        outbox.commit()?;
        anyhow::ensure!(outbox.shed_total() == 1);
        let mut space = outbox.subscribe_space();
        let error = outbox
            .push(DEST_STORAGE, KIND_WEIGHTS, "weight".to_owned())
            .err()
            .context("reliable rows must not be shed")?;
        let full = error.downcast_ref::<OutboxFull>().context("outbox full error")?;
        anyhow::ensure!(full.payload == "weight");
        anyhow::ensure!(outbox.pending(DEST_HUB, KIND_STEP, 10)?.len() == 1);
        anyhow::ensure!(outbox.pending(DEST_STORAGE, KIND_PROVENANCE, 10)?.len() == 1);
        outbox.acknowledge(DEST_HUB, KIND_STEP, 2)?;
        anyhow::ensure!(space.has_changed()?);
        space.borrow_and_update();
        drop(outbox);
        let reopened = Outbox::open(&path, config(1_000, 8))?;
        anyhow::ensure!(reopened.shed_total() == 1);
        anyhow::ensure!(reopened.pending(DEST_STORAGE, KIND_PROVENANCE, 10)?.len() == 1);
        let _ = std::fs::remove_file(path);
        Ok(())
    }

    #[test]
    fn acknowledge_removes_high_water_and_keeps_later() {
        let opened = Outbox::open(Path::new(":memory:"), config(1_000_000, 1_000_000));
        let Some(outbox) = opened.ok() else { return };
        for _ in 0..3 {
            outbox.push(DEST_HUB, KIND_TELEMETRY, sample(4)).ok();
        }
        for _ in 0..3 {
            outbox.push("hub", "other", sample(4)).ok();
        }
        outbox.commit().ok();
        assert_eq!(outbox.pending(DEST_HUB, KIND_TELEMETRY, 10).ok().map(|rows| rows.len()), Some(3));
        assert_eq!(outbox.acknowledge(DEST_HUB, KIND_TELEMETRY, 2).ok(), Some(2));
        let pending = outbox.pending(DEST_HUB, KIND_TELEMETRY, 10).ok().unwrap_or_default();
        assert_eq!(pending.iter().map(|(id, _)| *id).collect::<Vec<_>>(), vec![3]);
        assert_eq!(
            outbox.pending("hub", "other", 10).ok().map(|rows| rows.len()),
            Some(3),
            "other kinds are untouched"
        );
    }
}
