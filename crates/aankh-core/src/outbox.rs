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
}

pub struct Outbox {
    conn: Mutex<Connection>,
    staging: Mutex<Staging>,
    config: OutboxConfig,
    shed_total: AtomicU64,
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
        Ok(Self {
            conn: Mutex::new(conn),
            staging: Mutex::new(Staging {
                rows: Vec::new(),
                bytes: 0,
                next_id,
            }),
            config,
            shed_total: AtomicU64::new(0),
        })
    }

    pub fn push(&self, dest: &str, kind: &str, payload: String) -> Result<u64> {
        let id = {
            let mut staging = lock(&self.staging);
            let id = staging.next_id;
            staging.next_id += 1;
            staging.bytes += u64::try_from(payload.len()).context("payload length out of range")?;
            staging.rows.push(Staged {
                id,
                dest: dest.to_owned(),
                kind: kind.to_owned(),
                payload,
                created_ms: now_ms(),
            });
            id
        };
        let ram_full = lock(&self.staging).bytes >= self.config.ram_bytes;
        if ram_full {
            self.commit()?;
        }
        Ok(id)
    }

    pub fn commit(&self) -> Result<u64> {
        let rows = {
            let mut staging = lock(&self.staging);
            if staging.rows.is_empty() {
                return Ok(0);
            }
            staging.bytes = 0;
            std::mem::take(&mut staging.rows)
        };
        {
            let mut conn = lock(&self.conn);
            let transaction = conn.transaction().context("begin outbox commit")?;
            for row in &rows {
                transaction
                    .execute(
                        "INSERT INTO outbox (id, dest, kind, payload, created_ms) VALUES (?1, ?2, ?3, ?4, ?5)",
                        params![
                            i64::try_from(row.id).context("outbox id out of i64 range")?,
                            row.dest,
                            row.kind,
                            row.payload,
                            i64::try_from(row.created_ms).context("created_ms out of i64 range")?
                        ],
                    )
                    .context("insert outbox row")?;
            }
            if let Some(last) = rows.iter().map(|row| row.id).max() {
                transaction
                    .execute(
                        "UPDATE outbox_sequence SET next_id = MAX(next_id, ?1) WHERE singleton = 0",
                        params![i64::try_from(last + 1).context("outbox next id out of i64 range")?],
                    )
                    .context("persist outbox sequence")?;
            }
            transaction.commit().context("commit outbox group")?;
        }
        self.enforce_disk_quota()
    }

    pub fn pending(&self, dest: &str, kind: &str, limit: usize) -> Result<Vec<(u64, String)>> {
        let conn = lock(&self.conn);
        let limit = i64::try_from(limit).context("limit out of i64 range")?;
        let mut statement = conn
            .prepare("SELECT id, payload FROM outbox WHERE dest = ?1 AND kind = ?2 ORDER BY id LIMIT ?3")
            .context("prepare pending scan")?;
        let rows = statement
            .query_map(params![dest, kind, limit], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)))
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
        u64::try_from(removed).context("removed count out of range")
    }

    pub fn shed_total(&self) -> u64 {
        self.shed_total.load(Ordering::Relaxed)
    }

    pub fn disk_bytes(&self) -> u64 {
        self.config.disk_bytes
    }

    fn enforce_disk_quota(&self) -> Result<u64> {
        let conn = lock(&self.conn);
        let mut total: i64 = conn
            .query_row("SELECT COALESCE(SUM(LENGTH(payload)), 0) FROM outbox", [], |row| row.get(0))
            .context("measure outbox size")?;
        let limit = i64::try_from(self.config.disk_bytes).context("disk quota out of i64 range")?;
        let mut shed = 0u64;
        let mut shed_weights = 0u64;
        while total > limit {
            let oldest = conn
                .query_row("SELECT id, kind, LENGTH(payload) FROM outbox ORDER BY id LIMIT 1", [], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?, row.get::<_, i64>(2)?))
                })
                .optional()?;
            let Some((id, kind, size)) = oldest else {
                break;
            };
            conn.execute("DELETE FROM outbox WHERE id = ?1", params![id]).context("delete shed row")?;
            total -= size;
            shed += 1;
            if kind == KIND_WEIGHTS {
                shed_weights += 1;
            }
        }
        if shed > 0 {
            self.shed_total.fetch_add(shed, Ordering::Relaxed);
            error!(
                shed,
                disk_bytes = self.config.disk_bytes,
                "shed-telemetry gap: outbox disk quota exceeded; oldest entries dropped"
            );
        }
        if shed_weights > 0 {
            error!(
                shed_weights,
                "weight upload shed: outbox disk quota exceeded; the storage cache misses these weights until the next registry pull"
            );
        }
        Ok(shed)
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
