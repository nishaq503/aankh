use std::path::Path;
use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use rusqlite::Connection;
use rusqlite::OptionalExtension;
use rusqlite::params;

use crate::telemetry::HighWaterMark;
use crate::telemetry::RollupRow;
use crate::telemetry::SamplePayload;
use crate::telemetry::SampleRow;
use aankh_protocol::RosterEntry;

pub fn db_path(data_dir: &Path) -> PathBuf {
    data_dir.join("hub-state.sqlite")
}

const SCHEMA: &str = "
PRAGMA journal_mode = WAL;
PRAGMA busy_timeout = 5000;
CREATE TABLE IF NOT EXISTS registry (
    node_id TEXT PRIMARY KEY,
    public_key TEXT NOT NULL,
    name TEXT,
    tags TEXT NOT NULL,
    admitted_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS lab_tiers (
    tier TEXT PRIMARY KEY
);
CREATE TABLE IF NOT EXISTS lab_role_mappings (
    role TEXT NOT NULL,
    position INTEGER NOT NULL,
    model TEXT NOT NULL,
    footprint_bytes INTEGER,
    PRIMARY KEY (role, position)
);
";

fn lock(conn: &Mutex<Connection>) -> MutexGuard<'_, Connection> {
    conn.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn now_ms() -> u64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => u64::try_from(duration.as_millis()).unwrap_or(u64::MAX),
        Err(_) => 0,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoleMappingEntry {
    pub model: String,
    pub footprint_bytes: Option<u64>,
}

#[derive(Debug)]
pub struct HubState {
    conn: Mutex<Connection>,
}

impl HubState {
    pub fn open(path: &Path) -> Result<Self> {
        let conn = Connection::open(path).with_context(|| format!("open hub state db {}", path.display()))?;
        conn.execute_batch(SCHEMA).context("create hub state schema")?;
        crate::telemetry::apply_schema(&conn)?;
        Ok(Self { conn: Mutex::new(conn) })
    }

    pub fn record_admission(&self, entry: &RosterEntry) -> Result<()> {
        let conn = lock(&self.conn);
        let tags_json = serde_json::to_string(&entry.tags).context("serialize registry tags")?;
        let admitted_ms = i64::try_from(now_ms()).context("now out of i64 range")?;
        conn.execute(
            "INSERT INTO registry (node_id, public_key, name, tags, admitted_ms) VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(node_id) DO UPDATE SET
                public_key = excluded.public_key,
                name = excluded.name,
                tags = excluded.tags,
                admitted_ms = excluded.admitted_ms",
            params![entry.node_id, entry.public_key, entry.name, tags_json, admitted_ms],
        )
        .with_context(|| format!("record admission for {}", entry.node_id))?;
        Ok(())
    }

    pub fn record_revocation(&self, node_id: &str) -> Result<()> {
        let conn = lock(&self.conn);
        conn.execute("DELETE FROM registry WHERE node_id = ?1", params![node_id])
            .with_context(|| format!("record revocation for {node_id}"))?;
        Ok(())
    }

    pub fn registry_entries(&self) -> Result<Vec<RosterEntry>> {
        let conn = lock(&self.conn);
        let mut stmt = conn
            .prepare("SELECT node_id, public_key, name, tags FROM registry ORDER BY node_id")
            .context("prepare registry scan")?;
        let rows = stmt
            .query_map([], |row| {
                let tags_json: String = row.get(3)?;
                let tags: Vec<String> = serde_json::from_str(&tags_json).unwrap_or_default();
                Ok(RosterEntry {
                    node_id: row.get(0)?,
                    public_key: row.get(1)?,
                    name: row.get(2)?,
                    tags,
                })
            })
            .context("scan registry")?;
        let mut entries = Vec::new();
        for entry in rows {
            entries.push(entry.context("read registry entry")?);
        }
        Ok(entries)
    }

    pub fn record_telemetry_batch(&self, node_id: &str, samples: &[(u64, SamplePayload)]) -> Result<u64> {
        let mut conn = lock(&self.conn);
        crate::telemetry::record_batch(&mut conn, node_id, samples)
    }

    pub fn maintain_telemetry(&self, now_ms: u64) -> Result<()> {
        let conn = lock(&self.conn);
        crate::telemetry::maintain(&conn, now_ms)
    }

    pub fn telemetry_rollups(&self, scope: &str, metric: &str, since_ms: u64) -> Result<Vec<RollupRow>> {
        let conn = lock(&self.conn);
        crate::telemetry::rollups_for(&conn, scope, metric, since_ms)
    }

    pub fn high_water_marks(&self) -> Result<Vec<HighWaterMark>> {
        let conn = lock(&self.conn);
        crate::telemetry::high_water_marks(&conn)
    }

    pub fn recent_samples(&self, limit: usize) -> Result<Vec<SampleRow>> {
        let conn = lock(&self.conn);
        crate::telemetry::recent_samples(&conn, limit)
    }

    pub fn sample_count(&self) -> Result<u64> {
        let conn = lock(&self.conn);
        crate::telemetry::sample_count(&conn)
    }

    pub fn tiers(&self) -> Result<Vec<String>> {
        let conn = lock(&self.conn);
        let mut stmt = conn.prepare("SELECT tier FROM lab_tiers ORDER BY rowid").context("prepare tier scan")?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0)).context("scan tiers")?;
        let mut tiers = Vec::new();
        for tier in rows {
            tiers.push(tier.context("read tier")?);
        }
        Ok(tiers)
    }

    pub fn add_tier(&self, tier: &str) -> Result<()> {
        let tier = tier.trim();
        ensure!(!tier.is_empty(), "tier name is empty");
        let conn = lock(&self.conn);
        conn.execute("INSERT OR IGNORE INTO lab_tiers (tier) VALUES (?1)", params![tier])
            .context("add tier")?;
        Ok(())
    }

    pub fn remove_tier(&self, tier: &str) -> Result<bool> {
        let tier = tier.trim();
        let mut conn = lock(&self.conn);
        let transaction = conn.transaction().context("begin tier removal")?;
        let removed = transaction
            .execute("DELETE FROM lab_tiers WHERE tier = ?1", params![tier])
            .context("remove tier")?;
        if removed > 0 {
            transaction
                .execute("DELETE FROM lab_role_mappings WHERE role = ?1", params![tier])
                .context("remove tier mappings")?;
        }
        transaction.commit().context("commit tier removal")?;
        Ok(removed > 0)
    }

    pub fn set_role_mapping(&self, role: &str, entries: &[RoleMappingEntry]) -> Result<()> {
        let role = role.trim();
        ensure!(!role.is_empty(), "role name is empty");
        let mut conn = lock(&self.conn);
        let known = conn
            .query_row("SELECT 1 FROM lab_tiers WHERE tier = ?1", params![role], |_| Ok(true))
            .optional()
            .context("check tier membership")?
            .is_some();
        ensure!(known, "role {role} is not in the tier set");
        let transaction = conn.transaction().context("begin role mapping write")?;
        transaction
            .execute("DELETE FROM lab_role_mappings WHERE role = ?1", params![role])
            .context("clear role mapping")?;
        for (position, entry) in entries.iter().enumerate() {
            let model = entry.model.trim();
            ensure!(!model.is_empty(), "model name is empty in role {role}");
            let footprint = entry
                .footprint_bytes
                .map(i64::try_from)
                .transpose()
                .context("footprint bytes out of i64 range")?;
            transaction
                .execute(
                    "INSERT INTO lab_role_mappings (role, position, model, footprint_bytes) VALUES (?1, ?2, ?3, ?4)",
                    params![role, i64::try_from(position).context("mapping position out of range")?, model, footprint],
                )
                .with_context(|| format!("store mapping for {model} in role {role}"))?;
        }
        transaction.commit().context("commit role mapping write")?;
        Ok(())
    }

    pub fn role_mapping(&self, role: &str) -> Result<Vec<RoleMappingEntry>> {
        let conn = lock(&self.conn);
        read_mapping(&conn, role.trim())
    }

    pub fn all_role_mappings(&self) -> Result<Vec<(String, Vec<RoleMappingEntry>)>> {
        let conn = lock(&self.conn);
        let mut stmt = conn
            .prepare("SELECT DISTINCT role FROM lab_role_mappings ORDER BY role")
            .context("prepare mapping role scan")?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0)).context("scan mapping roles")?;
        let mut roles = Vec::new();
        for role in rows {
            roles.push(role.context("read mapping role")?);
        }
        let mut mappings = Vec::with_capacity(roles.len());
        for role in roles {
            mappings.push((role.clone(), read_mapping(&conn, &role)?));
        }
        Ok(mappings)
    }
}

fn read_mapping(conn: &Connection, role: &str) -> Result<Vec<RoleMappingEntry>> {
    let mut stmt = conn
        .prepare("SELECT model, footprint_bytes FROM lab_role_mappings WHERE role = ?1 ORDER BY position")
        .with_context(|| format!("prepare mapping scan for {role}"))?;
    let rows = stmt
        .query_map(params![role], |row| {
            let footprint: Option<i64> = row.get(1)?;
            Ok(RoleMappingEntry {
                model: row.get(0)?,
                footprint_bytes: footprint.map(|bytes| u64::try_from(bytes).unwrap_or_default()),
            })
        })
        .with_context(|| format!("scan mapping for {role}"))?;
    let mut entries = Vec::new();
    for entry in rows {
        entries.push(entry.with_context(|| format!("read mapping entry for {role}"))?);
    }
    Ok(entries)
}
