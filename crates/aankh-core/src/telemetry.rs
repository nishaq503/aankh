use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;

use aankh_protocol::telemetry::EngineRecord;
use anyhow::Context;
use anyhow::Result;
use rusqlite::Connection;
use rusqlite::OptionalExtension;
use rusqlite::params;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use tokio::time::MissedTickBehavior;

use crate::outbox::DEST_HUB;
use crate::outbox::KIND_TELEMETRY;
use crate::outbox::Outbox;
use aankh_protocol::TelemetryBatch;
use aankh_protocol::TelemetrySample;
use aankh_protocol::telemetry::HighWaterMark;
use aankh_protocol::telemetry::OsSnapshot;
use aankh_protocol::telemetry::SamplePayload;

pub const RAW_RETENTION_MS: u64 = 6 * 60 * 60 * 1_000;
pub const ROLLUP_RETENTION_MS: u64 = 30 * 24 * 60 * 60 * 1_000;
pub const ROLLUP_BUCKET_MS: u64 = 60_000;
pub const MAX_BATCH_SAMPLES: usize = 512;
pub(crate) const MAX_BATCH_BYTES: usize = 1024 * 1024;
const MAX_SAMPLE_BYTES: usize = 32 * 1024;
const MAX_NODE_SAMPLES: i64 = 32_768;
const MAX_FUTURE_SKEW_MS: u64 = 5 * 60 * 1_000;
const MAINTENANCE_BATCH_SAMPLES: i64 = 512;

const SCHEMA: &str = "
PRAGMA journal_mode = WAL;
CREATE TABLE IF NOT EXISTS samples (
    id INTEGER PRIMARY KEY,
    node_id TEXT NOT NULL DEFAULT '',
    ts_ms INTEGER NOT NULL,
    os_json TEXT NOT NULL,
    engines_json TEXT NOT NULL,
    rolled INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS samples_ts ON samples (ts_ms);
CREATE INDEX IF NOT EXISTS samples_node_id ON samples (node_id);
CREATE TABLE IF NOT EXISTS rollups (
    node_id TEXT NOT NULL DEFAULT '',
    bucket_ms INTEGER NOT NULL,
    scope TEXT NOT NULL,
    metric TEXT NOT NULL,
    avg REAL NOT NULL,
    max REAL NOT NULL,
    samples INTEGER NOT NULL,
    PRIMARY KEY (node_id, bucket_ms, scope, metric)
);
CREATE TABLE IF NOT EXISTS high_water (
    node_id TEXT NOT NULL DEFAULT '',
    scope TEXT NOT NULL,
    metric TEXT NOT NULL,
    value REAL NOT NULL,
    ts_ms INTEGER NOT NULL,
    PRIMARY KEY (node_id, scope, metric)
);
CREATE TABLE IF NOT EXISTS telemetry_durable (
    node_id TEXT PRIMARY KEY,
    up_to INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS telemetry_shed (
    node_id TEXT PRIMARY KEY,
    total INTEGER NOT NULL
);
";

fn lock(conn: &Mutex<Connection>) -> MutexGuard<'_, Connection> {
    conn.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn to_f64(value: u64) -> f64 {
    serde_json::Number::from(value).as_f64().unwrap_or_default()
}

fn latest_timestamp() -> u64 {
    adapter::contract::now_ms()
        .saturating_add(MAX_FUTURE_SKEW_MS)
        .min(i64::MAX as u64 - ROLLUP_BUCKET_MS)
}

pub struct Store {
    conn: Mutex<Connection>,
    node_id: String,
}

pub type SampleRow = (String, u64, OsSnapshot, Vec<EngineRecord>);
pub type RollupRow = (u64, f64, f64, u64);
pub type SeriesRow = (String, String, String, u64, f64, f64);
type MetricSample = (String, String, f64);
type BucketPending = (Vec<i64>, Vec<MetricSample>);
impl Store {
    pub fn open(path: &Path, node_id: &str) -> Result<Self> {
        let conn = Connection::open(path).with_context(|| format!("open telemetry db {}", path.display()))?;
        apply_schema(&conn)?;
        Ok(Self {
            conn: Mutex::new(conn),
            node_id: node_id.to_owned(),
        })
    }

    pub fn record_sample(&self, snapshot: &OsSnapshot, engines: &[EngineRecord]) -> Result<()> {
        let latest = latest_timestamp();
        anyhow::ensure!(
            snapshot.taken_at_ms <= latest && engines.iter().all(|engine| engine.captured_at_ms <= latest),
            "telemetry timestamp too far in the future"
        );
        let os_json = serde_json::to_string(snapshot).context("serialize os snapshot")?;
        let engines_json = serde_json::to_string(engines).context("serialize engine records")?;
        let ts_ms = i64::try_from(snapshot.taken_at_ms).context("sample timestamp out of i64 range")?;
        let conn = lock(&self.conn);
        conn.execute(
            "INSERT INTO samples (node_id, ts_ms, os_json, engines_json) VALUES (?1, ?2, ?3, ?4)",
            params![self.node_id, ts_ms, os_json, engines_json],
        )
        .context("insert sample")?;
        Ok(())
    }

    pub fn record_batch(&self, node_id: &str, samples: &[(u64, SamplePayload)]) -> Result<u64> {
        let mut conn = lock(&self.conn);
        record_batch(&mut conn, node_id, samples)
    }

    pub fn maintain(&self, now_ms: u64) -> Result<()> {
        let conn = lock(&self.conn);
        maintain(&conn, now_ms)
    }

    pub fn high_water_marks(&self) -> Result<Vec<HighWaterMark>> {
        let conn = lock(&self.conn);
        high_water_marks(&conn)
    }

    pub fn rollups_for(&self, scope: &str, metric: &str, since_ms: u64) -> Result<Vec<RollupRow>> {
        let conn = lock(&self.conn);
        rollups_for(&conn, &self.node_id, scope, metric, since_ms)
    }

    pub fn sample_count(&self) -> Result<u64> {
        let conn = lock(&self.conn);
        sample_count(&conn)
    }

    pub fn recent_samples(&self, limit: usize) -> Result<Vec<SampleRow>> {
        let conn = lock(&self.conn);
        recent_samples(&conn, limit)
    }
}

pub(crate) fn apply_schema(conn: &Connection) -> Result<()> {
    conn.execute_batch(SCHEMA).context("create telemetry schema")?;
    Ok(())
}

pub(crate) fn record_batch(conn: &mut Connection, node_id: &str, samples: &[(u64, SamplePayload)]) -> Result<u64> {
    anyhow::ensure!(samples.len() <= MAX_BATCH_SAMPLES, "telemetry batch too large");
    anyhow::ensure!(
        samples.windows(2).all(|pair| pair[0].0 < pair[1].0),
        "telemetry sequences not strictly increasing"
    );
    anyhow::ensure!(samples.first().is_none_or(|(seq, _)| *seq > 0), "invalid telemetry sequence");
    let latest = latest_timestamp();
    for (_, payload) in samples {
        anyhow::ensure!(
            payload.taken_at_ms <= latest && payload.os.taken_at_ms <= latest && payload.engines.iter().all(|engine| engine.captured_at_ms <= latest),
            "telemetry timestamp too far in the future"
        );
    }
    let transaction = conn.transaction().context("begin telemetry batch")?;
    let watermark = transaction
        .query_row("SELECT up_to FROM telemetry_durable WHERE node_id = ?1", params![node_id], |row| {
            Ok(u64::try_from(row.get::<_, i64>(0)?).unwrap_or_default())
        })
        .optional()?
        .unwrap_or(0);
    let existing: i64 = transaction.query_row("SELECT COUNT(*) FROM samples WHERE node_id = ?1", params![node_id], |row| row.get(0))?;
    let new_samples = i64::try_from(samples.iter().filter(|(seq, _)| *seq > watermark).count()).context("telemetry count out of range")?;
    anyhow::ensure!(existing.saturating_add(new_samples) <= MAX_NODE_SAMPLES, "telemetry capacity reached");
    let mut durable = watermark;
    for (seq, payload) in samples {
        if *seq <= watermark {
            continue;
        }
        let os_json = serde_json::to_string(&payload.os).context("serialize os snapshot")?;
        let engines_json = serde_json::to_string(&payload.engines).context("serialize engine records")?;
        anyhow::ensure!(
            os_json.len().saturating_add(engines_json.len()) <= MAX_SAMPLE_BYTES,
            "telemetry sample too large"
        );
        let ts_ms = i64::try_from(payload.taken_at_ms).context("sample timestamp out of i64 range")?;
        transaction
            .execute(
                "INSERT INTO samples (node_id, ts_ms, os_json, engines_json) VALUES (?1, ?2, ?3, ?4)",
                params![node_id, ts_ms, os_json, engines_json],
            )
            .context("insert batched sample")?;
        durable = durable.max(*seq);
    }
    if durable > watermark {
        let durable_seq = i64::try_from(durable).context("durable seq out of i64 range")?;
        transaction
            .execute(
                "INSERT INTO telemetry_durable (node_id, up_to) VALUES (?1, ?2) ON CONFLICT (node_id) DO UPDATE SET up_to = excluded.up_to",
                params![node_id, durable_seq],
            )
            .context("upsert telemetry watermark")?;
    }
    transaction.commit().context("commit telemetry batch")?;
    Ok(durable)
}

pub(crate) fn maintain(conn: &Connection, now_ms: u64) -> Result<()> {
    let now = i64::try_from(now_ms).context("now out of i64 range")?;
    let bucket_width = i64::try_from(ROLLUP_BUCKET_MS).context("bucket width out of i64 range")?;

    let mut stmt = conn
        .prepare("SELECT id, node_id, ts_ms, os_json, engines_json FROM samples WHERE rolled = 0 AND ts_ms < ?1 ORDER BY ts_ms LIMIT ?2")
        .context("prepare sample scan")?;
    let rows = stmt
        .query_map(params![now.div_euclid(bucket_width) * bucket_width, MAINTENANCE_BATCH_SAMPLES], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
            ))
        })
        .context("scan samples")?;

    let mut buckets: BTreeMap<(String, i64), BucketPending> = BTreeMap::new();
    for row in rows {
        let (id, node_id, ts_ms, os_json, engines_json) = row.context("read sample row")?;
        let bucket = ts_ms.div_euclid(bucket_width) * bucket_width;
        let snapshot: OsSnapshot = serde_json::from_str(&os_json).context("parse stored os snapshot")?;
        let engines: Vec<EngineRecord> = serde_json::from_str(&engines_json).context("parse stored engine records")?;
        let entry = buckets.entry((node_id, bucket)).or_default();
        entry.0.push(id);
        entry.1.extend(snapshot_metrics(&snapshot));
        for record in &engines {
            entry.1.extend(engine_metrics(record));
        }
    }

    for ((node_id, bucket), (ids, metrics)) in &buckets {
        fold_bucket(conn, node_id, *bucket, bucket_width, metrics)?;
        for id in ids {
            conn.execute("UPDATE samples SET rolled = 1 WHERE id = ?1", params![id])
                .context("flag sample rolled")?;
        }
    }

    let raw_cutoff = i64::try_from(now_ms.saturating_sub(RAW_RETENTION_MS)).context("raw cutoff out of i64 range")?;
    conn.execute("DELETE FROM samples WHERE rolled = 1 AND ts_ms < ?1", params![raw_cutoff])
        .context("prune raw samples")?;
    let rollup_cutoff = i64::try_from(now_ms.saturating_sub(ROLLUP_RETENTION_MS)).context("rollup cutoff out of i64 range")?;
    conn.execute("DELETE FROM rollups WHERE bucket_ms < ?1", params![rollup_cutoff])
        .context("prune rollups")?;
    Ok(())
}

pub(crate) fn high_water_marks(conn: &Connection) -> Result<Vec<HighWaterMark>> {
    let mut stmt = conn
        .prepare("SELECT node_id, scope, metric, value, ts_ms FROM high_water ORDER BY node_id, scope, metric")
        .context("prepare high-water scan")?;
    let marks = stmt
        .query_map([], |row| {
            Ok(HighWaterMark {
                node_id: row.get(0)?,
                scope: row.get(1)?,
                metric: row.get(2)?,
                value: row.get(3)?,
                ts_ms: u64::try_from(row.get::<_, i64>(4)?).unwrap_or_default(),
            })
        })
        .context("scan high-water")?
        .filter_map(Result::ok)
        .collect();
    Ok(marks)
}

pub(crate) fn rollups_for(conn: &Connection, node_id: &str, scope: &str, metric: &str, since_ms: u64) -> Result<Vec<RollupRow>> {
    let since = i64::try_from(since_ms).context("since out of i64 range")?;
    let mut stmt = conn
        .prepare("SELECT bucket_ms, avg, max, samples FROM rollups WHERE node_id = ?1 AND scope = ?2 AND metric = ?3 AND bucket_ms >= ?4 ORDER BY bucket_ms")
        .context("prepare rollup scan")?;
    let rows = stmt
        .query_map(params![node_id, scope, metric, since], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, f64>(1)?, row.get::<_, f64>(2)?, row.get::<_, i64>(3)?))
        })
        .context("scan rollups")?
        .filter_map(Result::ok)
        .map(|(bucket, avg, max, samples)| (u64::try_from(bucket).unwrap_or_default(), avg, max, u64::try_from(samples).unwrap_or_default()))
        .collect();
    Ok(rows)
}

pub(crate) fn rollup_series(conn: &Connection, since_ms: u64) -> Result<Vec<SeriesRow>> {
    let since = i64::try_from(since_ms).context("since out of i64 range")?;
    let mut stmt = conn
        .prepare("SELECT node_id, scope, metric, bucket_ms, avg, max FROM rollups WHERE bucket_ms >= ?1 ORDER BY node_id, scope, metric, bucket_ms")
        .context("prepare series scan")?;
    let rows = stmt
        .query_map(params![since], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, f64>(4)?,
                row.get::<_, f64>(5)?,
            ))
        })
        .context("scan series")?
        .filter_map(Result::ok)
        .map(|(node_id, scope, metric, bucket, avg, max)| (node_id, scope, metric, u64::try_from(bucket).unwrap_or_default(), avg, max))
        .collect();
    Ok(rows)
}

pub(crate) fn sample_count(conn: &Connection) -> Result<u64> {
    let count: i64 = conn.query_row("SELECT COUNT(*) FROM samples", [], |row| row.get(0)).context("count samples")?;
    u64::try_from(count).context("sample count out of range")
}

pub(crate) fn recent_samples(conn: &Connection, limit: usize) -> Result<Vec<SampleRow>> {
    let limit = i64::try_from(limit).context("limit out of i64 range")?;
    let mut stmt = conn
        .prepare("SELECT node_id, ts_ms, os_json, engines_json FROM samples ORDER BY ts_ms DESC LIMIT ?1")
        .context("prepare recent sample scan")?;
    let rows = stmt
        .query_map(params![limit], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        })
        .context("scan recent samples")?
        .filter_map(Result::ok)
        .filter_map(|(node_id, ts_ms, os_json, engines_json)| {
            let snapshot: OsSnapshot = serde_json::from_str(&os_json).ok()?;
            let engines: Vec<EngineRecord> = serde_json::from_str(&engines_json).ok()?;
            Some((node_id, u64::try_from(ts_ms).unwrap_or_default(), snapshot, engines))
        })
        .collect();
    Ok(rows)
}

pub(crate) fn latest_samples(conn: &Connection) -> Result<Vec<SampleRow>> {
    let mut stmt = conn
        .prepare(
            "SELECT s.node_id, s.ts_ms, s.os_json, s.engines_json
             FROM samples s
             JOIN (SELECT node_id, MAX(ts_ms) AS ts_ms FROM samples WHERE rolled = 0 GROUP BY node_id) latest
               ON latest.node_id = s.node_id AND latest.ts_ms = s.ts_ms
             ORDER BY s.node_id",
        )
        .context("prepare latest sample scan")?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        })
        .context("scan latest samples")?;
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut samples = Vec::new();
    for row in rows {
        let (node_id, ts_ms, os_json, engines_json) = row.context("read latest sample row")?;
        if !seen.insert(node_id.clone()) {
            continue;
        }
        let snapshot: OsSnapshot = serde_json::from_str(&os_json).context("parse latest os snapshot")?;
        let engines: Vec<EngineRecord> = serde_json::from_str(&engines_json).context("parse latest engine records")?;
        samples.push((node_id, u64::try_from(ts_ms).context("latest sample ts out of u64 range")?, snapshot, engines));
    }
    Ok(samples)
}

pub(crate) fn last_samples(conn: &Connection) -> Result<Vec<SampleRow>> {
    let mut stmt = conn
        .prepare(
            "SELECT node_id, ts_ms, os_json, engines_json FROM (
                 SELECT node_id, ts_ms, os_json, engines_json, ROW_NUMBER() OVER (PARTITION BY node_id ORDER BY ts_ms DESC) AS row_num
                 FROM samples
             ) WHERE row_num = 1 ORDER BY node_id",
        )
        .context("prepare last-sample scan")?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        })
        .context("scan last samples")?;
    let mut samples = Vec::new();
    for row in rows {
        let (node_id, ts_ms, os_json, engines_json) = row.context("read last sample row")?;
        let snapshot: OsSnapshot = serde_json::from_str(&os_json).context("parse last os snapshot")?;
        let engines: Vec<EngineRecord> = serde_json::from_str(&engines_json).context("parse last engine records")?;
        samples.push((node_id, u64::try_from(ts_ms).context("last sample ts out of u64 range")?, snapshot, engines));
    }
    Ok(samples)
}

fn fold_bucket(conn: &Connection, node_id: &str, bucket: i64, bucket_width: i64, metrics: &[(String, String, f64)]) -> Result<()> {
    let mut grouped: BTreeMap<(String, String), (f64, f64, u64)> = BTreeMap::new();
    for (scope, metric, value) in metrics {
        let entry = grouped.entry((scope.clone(), metric.clone())).or_insert((0.0, f64::NEG_INFINITY, 0));
        entry.0 += *value;
        entry.1 = entry.1.max(*value);
        entry.2 += 1;
    }
    let bucket_end = bucket + bucket_width;
    for ((scope, metric), (sum, max, count)) in &grouped {
        let avg = if *count > 0 { sum / to_f64(*count) } else { 0.0 };
        let samples = i64::try_from(*count).context("count out of i64 range")?;
        conn.execute(
            "INSERT INTO rollups (node_id, bucket_ms, scope, metric, avg, max, samples) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT (node_id, bucket_ms, scope, metric) DO UPDATE SET
                 avg = (rollups.avg * rollups.samples + excluded.avg * excluded.samples) / (rollups.samples + excluded.samples),
                 max = MAX(rollups.max, excluded.max),
                 samples = rollups.samples + excluded.samples",
            params![node_id, bucket, scope, metric, avg, max, samples],
        )
        .context("upsert rollup")?;
        conn.execute(
            "INSERT INTO high_water (node_id, scope, metric, value, ts_ms) VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT (node_id, scope, metric) DO UPDATE SET
                 value = MAX(high_water.value, excluded.value),
                 ts_ms = CASE WHEN excluded.value > high_water.value THEN excluded.ts_ms ELSE high_water.ts_ms END",
            params![node_id, scope, metric, max, bucket_end],
        )
        .context("upsert high-water")?;
    }
    Ok(())
}

fn snapshot_metrics(snapshot: &OsSnapshot) -> Vec<(String, String, f64)> {
    let mut metrics: Vec<(String, String, f64)> = Vec::new();
    let percent = |used: u64, total: u64| -> Option<f64> {
        if total == 0 {
            return None;
        }
        let used = serde_json::Number::from(used).as_f64()?;
        let total = serde_json::Number::from(total).as_f64()?;
        Some(used / total * 100.0)
    };
    let push = |metrics: &mut Vec<(String, String, f64)>, scope: &str, metric: &str, value: Option<f64>| {
        if let Some(value) = value {
            metrics.push((scope.to_owned(), metric.to_owned(), value));
        }
    };
    push(&mut metrics, "os", "cpu_pct", snapshot.cpu_pct);
    if let (Some(used), Some(total)) = (snapshot.mem_used_bytes, snapshot.mem_total_bytes) {
        push(&mut metrics, "os", "mem_used_pct", percent(used, total));
    }
    if let (Some(used), Some(total)) = (snapshot.swap_used_bytes, snapshot.swap_total_bytes) {
        push(&mut metrics, "os", "swap_used_pct", percent(used, total));
    }
    for gpu in &snapshot.gpus {
        let scope = format!("gpu:{}", gpu.index);
        push(&mut metrics, &scope, "util_pct", gpu.util_pct);
        if let (Some(used), Some(total)) = (gpu.mem_used_bytes, gpu.mem_total_bytes) {
            push(&mut metrics, &scope, "mem_used_pct", percent(used, total));
        }
        push(&mut metrics, &scope, "power_watts", gpu.power_watts);
        push(&mut metrics, &scope, "temp_c", gpu.temp_c);
    }
    metrics
}

fn engine_metrics(record: &EngineRecord) -> Vec<(String, String, f64)> {
    let mut metrics: Vec<(String, String, f64)> = Vec::new();
    let scope = record.engine.clone();
    let push = |metrics: &mut Vec<(String, String, f64)>, metric: &str, value: Option<f64>| {
        if let Some(value) = value {
            metrics.push((scope.clone(), metric.to_owned(), value));
        }
    };
    push(&mut metrics, "decode_tok_per_sec", record.decode_tok_per_sec);
    push(&mut metrics, "prompt_tok_per_sec", record.prompt_tok_per_sec);
    push(&mut metrics, "kv_util_pct", record.kv.as_ref().and_then(|kv| kv.util_pct));
    push(
        &mut metrics,
        "requests_running",
        record.requests_running.and_then(|count| serde_json::Number::from(count).as_f64()),
    );
    metrics
}

pub async fn push_loop(outbox: Arc<Outbox>, outgoing: mpsc::Sender<TelemetryBatch>, group_commit: Duration, push_interval: Duration) {
    let group_commit = group_commit.max(Duration::from_millis(1));
    let push_interval = push_interval.max(Duration::from_millis(1));
    let mut commit_tick = tokio::time::interval(group_commit);
    let mut push_tick = tokio::time::interval(push_interval);
    commit_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    push_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = commit_tick.tick() => {
                if let Err(error) = outbox.commit() {
                    tracing::error!(%error, "outbox group commit failed");
                }
            }
            _ = push_tick.tick() => {
                match outbox.commit().and_then(|_| outbox.pending(DEST_HUB, KIND_TELEMETRY, MAX_BATCH_SAMPLES)) {
                    Ok(rows) => {
                        let mut samples = Vec::new();
                        let mut bytes = 0usize;
                        for (seq, payload) in rows {
                            if payload.len() > MAX_BATCH_BYTES.saturating_sub(bytes) {
                                if samples.is_empty() {
                                    tracing::error!(seq, "telemetry sample exceeds batch byte limit");
                                }
                                break;
                            }
                            bytes += payload.len();
                            samples.push(TelemetrySample { seq, payload });
                        }
                        let batch = TelemetryBatch { samples, shed_total: Some(outbox.shed_total()) };
                        match outgoing.try_send(batch) {
                            Ok(()) | Err(TrySendError::Full(_)) => {}
                            Err(TrySendError::Closed(_)) => break,
                        }
                    }
                    Err(error) => tracing::error!(%error, "outbox push stage failed"),
                }
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use aankh_protocol::telemetry::GpuSnapshot;
    use aankh_protocol::telemetry::HealthRecord;
    use aankh_protocol::telemetry::KvUsage;
    use aankh_protocol::telemetry::Liveness;
    use aankh_protocol::telemetry::Readiness;

    #[tokio::test]
    async fn push_reports_shedding_without_a_surviving_sample() -> Result<()> {
        let outbox = Arc::new(Outbox::open(
            Path::new(":memory:"),
            crate::outbox::OutboxConfig { ram_bytes: 100, disk_bytes: 1 },
        )?);
        outbox.push(DEST_HUB, KIND_TELEMETRY, "too large".to_owned())?;
        let (tx, mut rx) = mpsc::channel(1);
        let task = tokio::spawn(push_loop(outbox, tx, Duration::from_secs(60), Duration::from_secs(60)));
        let batch = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await?.context("no telemetry report")?;
        anyhow::ensure!(batch.samples.is_empty() && batch.shed_total == Some(1));
        task.abort();
        Ok(())
    }

    const BASE_MS: u64 = 1_700_000_000_000;
    const BUCKET_MS: u64 = BASE_MS / ROLLUP_BUCKET_MS * ROLLUP_BUCKET_MS;

    fn snapshot(ts_ms: u64, cpu_pct: Option<f64>, gpu_util: Option<f64>) -> OsSnapshot {
        OsSnapshot {
            taken_at_ms: ts_ms,
            cpu_pct,
            mem_total_bytes: Some(1_000),
            mem_used_bytes: Some(500),
            swap_total_bytes: Some(0),
            swap_used_bytes: Some(0),
            memory_pressure: None,
            gpus: vec![GpuSnapshot {
                index: 0,
                name: "test-gpu".to_owned(),
                util_pct: gpu_util,
                mem_used_bytes: Some(8 * 1_048_576),
                mem_total_bytes: Some(16 * 1_048_576),
                power_watts: Some(120.0),
                temp_c: Some(55.0),
                pcie_gen: Some(5),
                pcie_width: Some(16),
            }],
        }
    }

    fn record(engine: &str, decode: Option<f64>, kv_util: Option<f64>) -> EngineRecord {
        EngineRecord {
            engine: engine.to_owned(),
            profile: "basalt".to_owned(),
            captured_at_ms: 1,
            health: HealthRecord {
                liveness: Liveness::Up,
                readiness: Readiness::Ready,
                reason: None,
                detail: None,
            },
            requests_running: Some(1),
            requests_waiting: None,
            kv: kv_util.map(|util| KvUsage {
                used_tokens: Some(40),
                capacity_tokens: Some(80),
                util_pct: Some(util),
            }),
            decode_tok_per_sec: decode,
            prompt_tok_per_sec: None,
            models: Vec::new(),
        }
    }

    fn open_store() -> Option<Store> {
        Store::open(Path::new(":memory:"), "test-node").ok()
    }

    #[test]
    fn samples_roll_up_into_buckets_and_high_water() {
        let opened = open_store();
        assert!(opened.is_some(), "open in-memory store");
        let Some(store) = opened else { return };
        let recorded = store.record_sample(&snapshot(BASE_MS, Some(50.0), Some(80.0)), &[record("e1", Some(128.0), Some(50.0))]);
        assert!(recorded.is_ok(), "{:?}", recorded.err());
        let counted = store.sample_count();
        assert_eq!(counted.ok(), Some(1), "sample stored");

        let maintained = store.maintain(BUCKET_MS + ROLLUP_BUCKET_MS);
        assert!(maintained.is_ok(), "{:?}", maintained.err());

        let rollups = store.rollups_for("os", "cpu_pct", 0);
        assert_eq!(
            rollups.ok().and_then(|rows| rows.first().copied()),
            Some((BUCKET_MS, 50.0, 50.0, 1)),
            "cpu rollup"
        );
        let engine_rollup = store.rollups_for("e1", "decode_tok_per_sec", 0);
        assert_eq!(
            engine_rollup.ok().and_then(|rows| rows.first().copied()),
            Some((BUCKET_MS, 128.0, 128.0, 1)),
            "tok/s rollup"
        );

        let marks = store.high_water_marks();
        assert!(marks.is_ok(), "{:?}", marks.err());
        let marks = marks.unwrap_or_default();
        let gpu_peak = marks.iter().find(|mark| mark.scope == "gpu:0" && mark.metric == "util_pct");
        assert_eq!(gpu_peak.map(|mark| mark.value), Some(80.0), "GPU util high-water");
        let kv_peak = marks.iter().find(|mark| mark.scope == "e1" && mark.metric == "kv_util_pct");
        assert_eq!(kv_peak.map(|mark| mark.value), Some(50.0), "KV high-water");

        let maintained = store.maintain(BUCKET_MS + ROLLUP_BUCKET_MS + 1);
        assert!(maintained.is_ok());
        let rollups = store.rollups_for("os", "cpu_pct", 0);
        assert_eq!(
            rollups.ok().and_then(|rows| rows.first().copied()),
            Some((BUCKET_MS, 50.0, 50.0, 1)),
            "no double fold"
        );
    }

    #[test]
    fn high_water_survives_lower_later_samples() {
        let opened = open_store();
        assert!(opened.is_some(), "open in-memory store");
        let Some(store) = opened else { return };
        let first = store.record_sample(&snapshot(BASE_MS, Some(90.0), None), &[]);
        assert!(first.is_ok());
        let second = store.record_sample(&snapshot(BASE_MS + 1_000, Some(10.0), None), &[]);
        assert!(second.is_ok());
        let maintained = store.maintain(BUCKET_MS + ROLLUP_BUCKET_MS);
        assert!(maintained.is_ok());
        let marks = store.high_water_marks().unwrap_or_default();
        let cpu = marks.iter().find(|mark| mark.scope == "os" && mark.metric == "cpu_pct");
        assert_eq!(cpu.map(|mark| mark.value), Some(90.0), "peak survives the lower sample");
        let rollups = store.rollups_for("os", "cpu_pct", 0).unwrap_or_default();
        assert_eq!(rollups.first().map(|row| (row.1, row.2, row.3)), Some((50.0, 90.0, 2)), "bucket avg/max/count");
    }

    #[test]
    fn retention_prunes_raw_but_keeps_rollups() {
        let opened = open_store();
        assert!(opened.is_some(), "open in-memory store");
        let Some(store) = opened else { return };
        let recorded = store.record_sample(&snapshot(BASE_MS, Some(50.0), None), &[]);
        assert!(recorded.is_ok());
        let maintained = store.maintain(BASE_MS + RAW_RETENTION_MS + 1);
        assert!(maintained.is_ok());
        let counted = store.sample_count();
        assert_eq!(counted.ok(), Some(0), "raw pruned past 6h");
        let rollups = store.rollups_for("os", "cpu_pct", 0);
        assert_eq!(rollups.ok().map(|rows| rows.len()), Some(1), "rollup kept");

        let maintained = store.maintain(BASE_MS + ROLLUP_RETENTION_MS + ROLLUP_BUCKET_MS + 1);
        assert!(maintained.is_ok());
        let rollups = store.rollups_for("os", "cpu_pct", 0);
        assert_eq!(rollups.ok().map(|rows| rows.len()), Some(0), "rollup pruned past 30d");
    }

    #[test]
    fn incomplete_bucket_waits_for_maintenance() {
        let opened = open_store();
        assert!(opened.is_some(), "open in-memory store");
        let Some(store) = opened else { return };
        let recorded = store.record_sample(&snapshot(BASE_MS, Some(50.0), None), &[]);
        assert!(recorded.is_ok());
        let maintained = store.maintain(BASE_MS + 1_000);
        assert!(maintained.is_ok());
        let counted = store.sample_count();
        assert_eq!(counted.ok(), Some(1), "incomplete bucket not folded");
        let rollups = store.rollups_for("os", "cpu_pct", 0);
        assert_eq!(rollups.ok().map(|rows| rows.len()), Some(0), "nothing rolled up yet");
    }

    #[tokio::test]
    async fn push_batches_respect_byte_limit_without_removing_unsent_samples() -> Result<()> {
        let outbox = Arc::new(Outbox::open(
            Path::new(":memory:"),
            crate::outbox::OutboxConfig {
                ram_bytes: 8 * 1024 * 1024,
                disk_bytes: 8 * 1024 * 1024,
            },
        )?);
        for _ in 0..40 {
            outbox.push(DEST_HUB, KIND_TELEMETRY, "x".repeat(30_000))?;
        }
        let (tx, mut rx) = mpsc::channel(1);
        let task = tokio::spawn(push_loop(Arc::clone(&outbox), tx, Duration::from_secs(60), Duration::from_secs(60)));
        let batch = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await?.context("missing batch")?;
        task.abort();
        anyhow::ensure!(
            batch.samples.len() == MAX_BATCH_BYTES / 30_000,
            "unexpected batch size: {}",
            batch.samples.len()
        );
        let pending = outbox.pending(DEST_HUB, KIND_TELEMETRY, MAX_BATCH_SAMPLES)?.len();
        anyhow::ensure!(pending == 40, "expected 40 pending samples, got {pending}");
        Ok(())
    }

    #[test]
    fn rejects_invalid_batches_without_advancing_watermark() -> Result<()> {
        let store = open_store().context("open store")?;
        let payload = |ts| SamplePayload {
            taken_at_ms: ts,
            os: snapshot(ts, None, None),
            engines: vec![],
        };
        let future = adapter::contract::now_ms().saturating_add(MAX_FUTURE_SKEW_MS + 60_000);
        anyhow::ensure!(store.record_sample(&snapshot(future, None, None), &[]).is_err(), "accepted a future sample");
        let mut future_engine = record("e1", None, None);
        future_engine.captured_at_ms = future;
        anyhow::ensure!(
            store.record_sample(&snapshot(BASE_MS, None, None), &[future_engine.clone()]).is_err(),
            "accepted a future engine sample"
        );
        let mut nested_future = payload(BASE_MS);
        nested_future.engines.push(future_engine);
        anyhow::ensure!(
            store.record_batch("node", &[(1, nested_future)]).is_err(),
            "accepted a future engine in a batch"
        );
        anyhow::ensure!(
            store.record_batch("node", &[(1, payload(i64::MAX as u64))]).is_err(),
            "accepted an out-of-range timestamp"
        );
        anyhow::ensure!(
            store.record_batch("node", &[(1, payload(BASE_MS)), (2, payload(future))]).is_err(),
            "accepted a batch containing a future sample"
        );
        let count = store.sample_count()?;
        anyhow::ensure!(count == 0, "invalid batches stored {count} samples");
        anyhow::ensure!(
            store.record_batch("node", &[(2, payload(BASE_MS)), (1, payload(BASE_MS))]).is_err(),
            "accepted an out-of-order batch"
        );
        anyhow::ensure!(
            store.record_batch("node", &vec![(1, payload(BASE_MS)); MAX_BATCH_SAMPLES + 1]).is_err(),
            "accepted an oversized batch"
        );
        let watermark = store.record_batch("node", &[(1, payload(BASE_MS))])?;
        anyhow::ensure!(watermark == 1, "expected watermark 1, got {watermark}");
        let count = store.sample_count()?;
        anyhow::ensure!(count == 1, "expected one sample, got {count}");
        Ok(())
    }

    #[test]
    fn maintenance_batches_old_samples_without_losing_rollups() -> Result<()> {
        let store = open_store().context("open store")?;
        let sample = snapshot(BASE_MS, Some(50.0), None);
        for _ in 0..=MAINTENANCE_BATCH_SAMPLES {
            store.record_sample(&sample, &[])?;
        }
        let now = BASE_MS + RAW_RETENTION_MS + 1;
        store.maintain(now)?;
        let count = store.sample_count()?;
        anyhow::ensure!(count == 1, "expected one remaining sample, got {count}");
        let rollups = store.rollups_for("os", "cpu_pct", 0)?;
        let rolled = rollups.first().context("missing first rollup")?.3;
        anyhow::ensure!(rolled == MAINTENANCE_BATCH_SAMPLES as u64, "unexpected first rollup count: {rolled}");
        store.maintain(now)?;
        let count = store.sample_count()?;
        anyhow::ensure!(count == 0, "expected no remaining samples, got {count}");
        let rollups = store.rollups_for("os", "cpu_pct", 0)?;
        let rolled = rollups.first().context("missing second rollup")?.3;
        anyhow::ensure!(rolled == MAINTENANCE_BATCH_SAMPLES as u64 + 1, "unexpected second rollup count: {rolled}");
        Ok(())
    }

    #[test]
    fn full_node_store_rejects_new_samples_without_losing_watermark() -> Result<()> {
        let store = open_store().context("open store")?;
        let payload = SamplePayload {
            taken_at_ms: BASE_MS,
            os: snapshot(BASE_MS, None, None),
            engines: vec![],
        };
        let watermark = store.record_batch("node", &[(1, payload.clone())])?;
        anyhow::ensure!(watermark == 1, "expected initial watermark 1, got {watermark}");
        {
            let conn = lock(&store.conn);
            conn.execute(
                "INSERT INTO samples (node_id, ts_ms, os_json, engines_json) SELECT node_id, ts_ms, os_json, engines_json FROM samples WHERE node_id = 'node'",
                [],
            )?;
            conn.execute(
                "WITH RECURSIVE n(i) AS (SELECT 2 UNION ALL SELECT i + 1 FROM n WHERE i < ?1) INSERT INTO samples (node_id, ts_ms, os_json, engines_json) SELECT 'node', 0, '{}', '[]' FROM n",
                params![MAX_NODE_SAMPLES - 1],
            )?;
        }
        anyhow::ensure!(store.record_batch("node", &[(2, payload.clone())]).is_err(), "full store accepted a new sample");
        let watermark = store.record_batch("node", &[(1, payload)])?;
        anyhow::ensure!(watermark == 1, "expected unchanged watermark 1, got {watermark}");
        Ok(())
    }

    #[test]
    fn rejects_oversized_sample_without_partial_commit() -> Result<()> {
        let store = open_store().context("open store")?;
        let good = SamplePayload {
            taken_at_ms: BASE_MS,
            os: snapshot(BASE_MS, None, None),
            engines: vec![],
        };
        let mut bad = good.clone();
        bad.os.gpus[0].name = "x".repeat(MAX_SAMPLE_BYTES);
        anyhow::ensure!(
            store.record_batch("node", &[(1, good.clone()), (2, bad)]).is_err(),
            "accepted an oversized sample"
        );
        let count = store.sample_count()?;
        anyhow::ensure!(count == 0, "oversized batch stored {count} samples");
        let watermark = store.record_batch("node", &[(1, good)])?;
        anyhow::ensure!(watermark == 1, "expected watermark 1 after rejection, got {watermark}");
        Ok(())
    }

    #[test]
    fn batch_dedups_by_watermark_per_node() {
        let opened = open_store();
        assert!(opened.is_some(), "open in-memory store");
        let Some(store) = opened else { return };
        let payload = |ts: u64| SamplePayload {
            taken_at_ms: ts,
            os: snapshot(ts, Some(10.0), None),
            engines: vec![],
        };
        let first = store.record_batch("rig-1", &[(1, payload(BASE_MS)), (2, payload(BASE_MS + 1_000))]);
        assert_eq!(first.ok(), Some(2), "watermark after first batch");
        let second = store.record_batch("rig-1", &[(2, payload(BASE_MS + 1_000)), (3, payload(BASE_MS + 2_000))]);
        assert_eq!(second.ok(), Some(3), "watermark advances past duplicates");
        let counted = store.sample_count();
        assert_eq!(counted.ok(), Some(3), "duplicate seq 2 was not re-inserted");
        let third = store.record_batch("rig-2", &[(1, payload(BASE_MS))]);
        assert_eq!(third.ok(), Some(1), "watermarks are per node");
        let counted = store.sample_count();
        assert_eq!(counted.ok(), Some(4), "rig-2 sample stored");
        let recent = store.recent_samples(10);
        let nodes: Vec<String> = match recent {
            Ok(rows) => rows.into_iter().map(|(node_id, ..)| node_id).collect(),
            Err(_) => Vec::new(),
        };
        assert_eq!(nodes.iter().filter(|id| *id == "rig-1").count(), 3, "attribution survives");
    }
}
