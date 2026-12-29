use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashSet;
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
use rusqlite::Row;
use rusqlite::params;
use serde::Deserialize;
use serde::Serialize;

use crate::run::DecisionKind;
use crate::run::DecisionState;
use crate::run::ExchangeAuthor;
use crate::run::HitlDecision;
use crate::run::HitlExchange;
use crate::run::LoadedRun;
use crate::run::Resolution;
use crate::run::RunRecord;
use crate::run::RunState;
use crate::run::StepOrigin;
use crate::run::StepRecord;
use crate::run::StepState;
use crate::telemetry::RollupRow;
use crate::telemetry::SampleRow;
use crate::telemetry::SeriesRow;
use aankh_protocol::Role;
use aankh_protocol::RosterEntry;
use aankh_protocol::SourceSpec;
use aankh_protocol::StepDispatch;
use aankh_protocol::telemetry::HighWaterMark;
use aankh_protocol::telemetry::SamplePayload;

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
    admitted_ms INTEGER NOT NULL,
    role TEXT NOT NULL DEFAULT 'node'
);
CREATE TABLE IF NOT EXISTS lab_tiers (
    tier TEXT PRIMARY KEY
);
CREATE TABLE IF NOT EXISTS lab_role_mappings (
    role TEXT NOT NULL,
    position INTEGER NOT NULL,
    model TEXT NOT NULL,
    footprint_bytes INTEGER,
    source_json TEXT,
    PRIMARY KEY (role, position)
);
CREATE TABLE IF NOT EXISTS lab_role_migrations (
    old_role TEXT PRIMARY KEY,
    new_role TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    definition_json TEXT NOT NULL,
    state TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS run_steps (
    run_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    origin TEXT NOT NULL,
    pool_id TEXT,
    state TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    iterations INTEGER NOT NULL,
    node_id TEXT,
    port TEXT,
    output TEXT,
    injected TEXT,
    queued_reason TEXT,
    dispatch_id TEXT,
    awaiting_refire INTEGER NOT NULL DEFAULT 0,
    pending_refire TEXT,
    PRIMARY KEY (run_id, step_id)
);
CREATE TABLE IF NOT EXISTS run_loop_budgets (
    run_id TEXT NOT NULL,
    edge_index INTEGER NOT NULL,
    remaining INTEGER NOT NULL,
    PRIMARY KEY (run_id, edge_index)
);
CREATE TABLE IF NOT EXISTS hitl_decisions (
    decision_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    step_id TEXT,
    kind TEXT NOT NULL,
    state TEXT NOT NULL,
    prompt TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    resolved_ms INTEGER,
    resolution TEXT,
    note TEXT,
    model TEXT,
    edit_definition TEXT,
    role TEXT
);
CREATE TABLE IF NOT EXISTS hitl_exchanges (
    decision_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    author TEXT NOT NULL,
    text TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    PRIMARY KEY (decision_id, seq)
);
CREATE TABLE IF NOT EXISTS workflow_defs (
    name TEXT PRIMARY KEY,
    definition TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS buffered_dispatch (
    seq INTEGER PRIMARY KEY,
    node_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    frame TEXT NOT NULL
);
";

const DECISION_COLS: &str =
    "SELECT decision_id, run_id, step_id, kind, state, prompt, created_ms, resolved_ms, resolution, note, model, edit_definition, role FROM hitl_decisions";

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
    pub source: Option<SourceSpec>,
}

#[derive(Debug, Clone, Default)]
pub struct LabConfig {
    pub tiers: BTreeSet<String>,
    pub mappings: BTreeMap<String, Vec<RoleMappingEntry>>,
    pub migrations: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecisionResolution {
    pub resolution: Resolution,
    pub note: Option<String>,
    pub model: Option<String>,
    pub role: Option<String>,
    pub edit_definition: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HubSnapshot {
    pub registry: Vec<RosterEntry>,
    pub tiers: Vec<String>,
    pub role_mappings: Vec<(String, Vec<SnapshotMapping>)>,
    pub role_migrations: Vec<(String, String)>,
    pub runs: Vec<SnapshotRun>,
    pub decisions: Vec<SnapshotDecision>,
    pub exchanges: Vec<SnapshotExchange>,
    pub high_water: Vec<HighWaterMark>,
    pub rollups: Vec<RollupSnapshotRow>,
    pub telemetry_durable: Vec<(String, u64)>,
    #[serde(default)]
    pub workflow_defs: Vec<WorkflowDefRecord>,
}

pub type RollupSnapshotRow = (String, String, String, u64, f64, f64, u64);
pub type WorkflowDefRecord = (String, String, u64, u64);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotMapping {
    pub model: String,
    pub footprint_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<SourceSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotRun {
    pub run_id: String,
    pub definition_json: String,
    pub state: String,
    pub created_ms: u64,
    pub updated_ms: u64,
    pub steps: Vec<StepRecord>,
    pub budgets: Vec<(usize, u32)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotDecision {
    pub decision_id: String,
    pub run_id: String,
    pub step_id: Option<String>,
    pub kind: String,
    pub state: String,
    pub prompt: String,
    pub created_ms: u64,
    pub resolved_ms: Option<u64>,
    pub resolution: Option<String>,
    pub note: Option<String>,
    pub model: Option<String>,
    pub role: Option<String>,
    pub edit_definition: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotExchange {
    pub decision_id: String,
    pub seq: u32,
    pub author: String,
    pub text: String,
    pub created_ms: u64,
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
        add_address_column(&conn, "registry")?;
        Ok(Self { conn: Mutex::new(conn) })
    }

    pub fn record_admission(&self, entry: &RosterEntry) -> Result<()> {
        let conn = lock(&self.conn);
        let tags_json = serde_json::to_string(&entry.tags).context("serialize registry tags")?;
        let admitted_ms = i64::try_from(now_ms()).context("now out of i64 range")?;
        conn.execute(
            "INSERT INTO registry (node_id, public_key, name, tags, admitted_ms, role, address) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(node_id) DO UPDATE SET
                public_key = excluded.public_key,
                name = excluded.name,
                tags = excluded.tags,
                admitted_ms = excluded.admitted_ms,
                role = excluded.role,
                address = excluded.address",
            params![
                entry.node_id,
                entry.public_key,
                entry.name,
                tags_json,
                admitted_ms,
                entry.role.as_str(),
                entry.address
            ],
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
        read_registry(&lock(&self.conn))
    }

    pub fn record_telemetry_batch(&self, node_id: &str, samples: &[(u64, SamplePayload)]) -> Result<u64> {
        let mut conn = lock(&self.conn);
        crate::telemetry::record_batch(&mut conn, node_id, samples)
    }

    pub fn maintain_telemetry(&self, now_ms: u64) -> Result<()> {
        let conn = lock(&self.conn);
        crate::telemetry::maintain(&conn, now_ms)
    }

    pub fn telemetry_rollups(&self, node_id: &str, scope: &str, metric: &str, since_ms: u64) -> Result<Vec<RollupRow>> {
        let conn = lock(&self.conn);
        crate::telemetry::rollups_for(&conn, node_id, scope, metric, since_ms)
    }

    pub fn telemetry_series(&self, since_ms: u64) -> Result<Vec<SeriesRow>> {
        let conn = lock(&self.conn);
        crate::telemetry::rollup_series(&conn, since_ms)
    }

    pub fn high_water_marks(&self) -> Result<Vec<HighWaterMark>> {
        let conn = lock(&self.conn);
        crate::telemetry::high_water_marks(&conn)
    }

    pub fn recent_samples(&self, limit: usize) -> Result<Vec<SampleRow>> {
        let conn = lock(&self.conn);
        crate::telemetry::recent_samples(&conn, limit)
    }

    pub fn last_samples(&self) -> Result<Vec<SampleRow>> {
        let conn = lock(&self.conn);
        crate::telemetry::last_samples(&conn)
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
            let source_json = entry
                .source
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .context("serialize role mapping source")?;
            transaction
                .execute(
                    "INSERT INTO lab_role_mappings (role, position, model, footprint_bytes, source_json) VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![
                        role,
                        i64::try_from(position).context("mapping position out of range")?,
                        model,
                        footprint,
                        source_json
                    ],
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

    pub fn add_role_migration(&self, from: &str, to: &str) -> Result<()> {
        let from = from.trim();
        let to = to.trim();
        ensure!(!from.is_empty(), "migration source role is empty");
        ensure!(!to.is_empty(), "migration target role is empty");
        ensure!(from != to, "role migration must change the role");
        let conn = lock(&self.conn);
        conn.execute(
            "INSERT INTO lab_role_migrations (old_role, new_role) VALUES (?1, ?2)
             ON CONFLICT(old_role) DO UPDATE SET new_role = excluded.new_role",
            params![from, to],
        )
        .with_context(|| format!("add role migration {from} -> {to}"))?;
        Ok(())
    }

    pub fn remove_role_migration(&self, from: &str) -> Result<bool> {
        let from = from.trim();
        let conn = lock(&self.conn);
        let removed = conn
            .execute("DELETE FROM lab_role_migrations WHERE old_role = ?1", params![from])
            .with_context(|| format!("remove role migration {from}"))?;
        Ok(removed > 0)
    }

    pub fn role_migrations(&self) -> Result<Vec<(String, String)>> {
        let conn = lock(&self.conn);
        let mut stmt = conn
            .prepare("SELECT old_role, new_role FROM lab_role_migrations ORDER BY old_role")
            .context("prepare migration scan")?;
        let rows = stmt
            .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
            .context("scan migrations")?;
        let mut migrations = Vec::new();
        for row in rows {
            migrations.push(row.context("read migration row")?);
        }
        Ok(migrations)
    }

    pub fn lab_snapshot(&self) -> Result<LabConfig> {
        Ok(LabConfig {
            tiers: self.tiers()?.into_iter().collect(),
            mappings: self.all_role_mappings()?.into_iter().collect(),
            migrations: self.role_migrations()?.into_iter().collect(),
        })
    }

    pub fn latest_samples(&self) -> Result<Vec<SampleRow>> {
        let conn = lock(&self.conn);
        crate::telemetry::latest_samples(&conn)
    }

    pub fn insert_run(&self, run_id: &str, definition_json: &str, state: RunState) -> Result<()> {
        let conn = lock(&self.conn);
        let now = i64::try_from(now_ms()).context("now out of i64 range")?;
        conn.execute(
            "INSERT INTO runs (run_id, definition_json, state, created_ms, updated_ms) VALUES (?1, ?2, ?3, ?4, ?4)",
            params![run_id, definition_json, state.as_str(), now],
        )
        .with_context(|| format!("insert run {run_id}"))?;
        Ok(())
    }

    pub fn insert_steps(&self, run_id: &str, records: &[StepRecord]) -> Result<()> {
        let conn = lock(&self.conn);
        for record in records {
            write_step(&conn, run_id, record)?;
        }
        Ok(())
    }

    pub fn insert_step(&self, run_id: &str, record: &StepRecord) -> Result<()> {
        let conn = lock(&self.conn);
        write_step(&conn, run_id, record)
    }

    pub fn upsert_step(&self, run_id: &str, record: &StepRecord) -> Result<()> {
        let conn = lock(&self.conn);
        write_step(&conn, run_id, record)
    }

    pub fn update_run_state(&self, run_id: &str, state: RunState) -> Result<()> {
        let conn = lock(&self.conn);
        let now = i64::try_from(now_ms()).context("now out of i64 range")?;
        conn.execute(
            "UPDATE runs SET state = ?2, updated_ms = ?3 WHERE run_id = ?1",
            params![run_id, state.as_str(), now],
        )
        .with_context(|| format!("update run state for {run_id}"))?;
        Ok(())
    }

    pub fn open_runs(&self) -> Result<Vec<LoadedRun>> {
        let conn = lock(&self.conn);
        let mut stmt = conn
            .prepare("SELECT run_id, definition_json, state, created_ms, updated_ms FROM runs WHERE state IN ('queued', 'running', 'paused', 'awaiting_decision') ORDER BY created_ms")
            .context("prepare open run scan")?;
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            })
            .context("scan open runs")?;
        let mut runs = Vec::new();
        for row in rows {
            let (run_id, definition, state_text, created_ms, updated_ms) = row.context("read open run row")?;
            let state = RunState::parse(&state_text).with_context(|| format!("unknown run state {state_text} for {run_id}"))?;
            let record = RunRecord {
                run_id,
                definition,
                state,
                created_ms: u64::try_from(created_ms).context("created_ms out of u64 range")?,
                updated_ms: u64::try_from(updated_ms).context("updated_ms out of u64 range")?,
            };
            let steps = read_steps(&conn, &record.run_id)?;
            let budgets = read_budgets(&conn, &record.run_id)?;
            runs.push(LoadedRun { record, steps, budgets });
        }
        Ok(runs)
    }

    pub fn recent_runs(&self, limit: usize) -> Result<Vec<LoadedRun>> {
        let conn = lock(&self.conn);
        let limit = i64::try_from(limit).context("run limit out of i64 range")?;
        let mut stmt = conn
            .prepare("SELECT run_id, definition_json, state, created_ms, updated_ms FROM runs ORDER BY created_ms DESC, rowid DESC LIMIT ?1")
            .context("prepare recent run scan")?;
        let rows = stmt
            .query_map(params![limit], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            })
            .context("scan recent runs")?;
        let mut runs = Vec::new();
        for row in rows {
            let (run_id, definition, state_text, created_ms, updated_ms) = row.context("read recent run row")?;
            let state = RunState::parse(&state_text).with_context(|| format!("unknown run state {state_text} for {run_id}"))?;
            let record = RunRecord {
                run_id,
                definition,
                state,
                created_ms: u64::try_from(created_ms).context("created_ms out of u64 range")?,
                updated_ms: u64::try_from(updated_ms).context("updated_ms out of u64 range")?,
            };
            let steps = read_steps(&conn, &record.run_id)?;
            let budgets = read_budgets(&conn, &record.run_id)?;
            runs.push(LoadedRun { record, steps, budgets });
        }
        Ok(runs)
    }

    pub fn load_run(&self, run_id: &str) -> Result<Option<LoadedRun>> {
        let conn = lock(&self.conn);
        let mut stmt = conn
            .prepare("SELECT run_id, definition_json, state, created_ms, updated_ms FROM runs WHERE run_id = ?1")
            .with_context(|| format!("prepare run load for {run_id}"))?;
        let mut rows = stmt
            .query_map(params![run_id], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            })
            .with_context(|| format!("load run {run_id}"))?;
        let Some(row) = rows.next() else { return Ok(None) };
        let (stored_id, definition, state_text, created_ms, updated_ms) = row.with_context(|| format!("read run row {run_id}"))?;
        let state = RunState::parse(&state_text).with_context(|| format!("unknown run state {state_text} for {stored_id}"))?;
        let record = RunRecord {
            run_id: stored_id,
            definition,
            state,
            created_ms: u64::try_from(created_ms).context("created_ms out of u64 range")?,
            updated_ms: u64::try_from(updated_ms).context("updated_ms out of u64 range")?,
        };
        let steps = read_steps(&conn, &record.run_id)?;
        let budgets = read_budgets(&conn, &record.run_id)?;
        Ok(Some(LoadedRun { record, steps, budgets }))
    }

    pub fn queued_run_ids(&self) -> Result<Vec<String>> {
        let conn = lock(&self.conn);
        let mut stmt = conn
            .prepare("SELECT run_id FROM runs WHERE state = 'queued' ORDER BY created_ms")
            .context("prepare queued run scan")?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0)).context("scan queued runs")?;
        let mut ids = Vec::new();
        for row in rows {
            ids.push(row.context("read queued run id")?);
        }
        Ok(ids)
    }

    pub fn latest_run_id(&self) -> Result<Option<String>> {
        let conn = lock(&self.conn);
        let mut stmt = conn
            .prepare("SELECT run_id FROM runs ORDER BY created_ms DESC, rowid DESC LIMIT 1")
            .context("prepare latest run scan")?;
        let mut rows = stmt.query_map([], |row| row.get::<_, String>(0)).context("scan latest run")?;
        match rows.next() {
            Some(row) => Ok(Some(row.context("read latest run id")?)),
            None => Ok(None),
        }
    }

    pub fn save_budgets(&self, run_id: &str, budgets: &[(usize, u32)]) -> Result<()> {
        let conn = lock(&self.conn);
        conn.execute("DELETE FROM run_loop_budgets WHERE run_id = ?1", params![run_id])
            .with_context(|| format!("clear budgets for {run_id}"))?;
        for (edge_index, remaining) in budgets {
            let edge_index = i64::try_from(*edge_index).context("edge index out of i64 range")?;
            let remaining = i64::from(*remaining);
            conn.execute(
                "INSERT INTO run_loop_budgets (run_id, edge_index, remaining) VALUES (?1, ?2, ?3)",
                params![run_id, edge_index, remaining],
            )
            .with_context(|| format!("write budget for {run_id}"))?;
        }
        Ok(())
    }

    pub fn open_decision(&self, run_id: &str, step_id: Option<&str>, kind: DecisionKind, prompt: &str) -> Result<String> {
        let decision_id = crate::run::new_decision_id();
        let conn = lock(&self.conn);
        let now = i64::try_from(now_ms()).context("now out of i64 range")?;
        conn.execute(
            "INSERT INTO hitl_decisions (decision_id, run_id, step_id, kind, state, prompt, created_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![decision_id, run_id, step_id, kind.as_str(), DecisionState::Open.as_str(), prompt, now],
        )
        .with_context(|| format!("open decision for run {run_id}"))?;
        Ok(decision_id)
    }

    pub fn decision(&self, decision_id: &str) -> Result<Option<HitlDecision>> {
        let conn = lock(&self.conn);
        let mut stmt = conn
            .prepare(&format!("{DECISION_COLS} WHERE decision_id = ?1"))
            .with_context(|| format!("prepare decision load for {decision_id}"))?;
        let mut rows = stmt.query_map(params![decision_id], read_decision_row).context("scan decision")?;
        match rows.next() {
            Some(row) => Ok(Some(build_decision(row.with_context(|| format!("read decision row {decision_id}"))?)?)),
            None => Ok(None),
        }
    }

    pub fn pending_decisions(&self, run_id: &str) -> Result<Vec<HitlDecision>> {
        let conn = lock(&self.conn);
        let mut stmt = conn
            .prepare(&format!(
                "{DECISION_COLS} WHERE run_id = ?1 AND state IN ('open', 'resolved') ORDER BY created_ms"
            ))
            .with_context(|| format!("prepare pending decision scan for {run_id}"))?;
        let rows = stmt.query_map(params![run_id], read_decision_row).context("scan pending decisions")?;
        let mut decisions = Vec::new();
        for row in rows {
            decisions.push(build_decision(row.with_context(|| format!("read pending decision for {run_id}"))?)?);
        }
        Ok(decisions)
    }

    pub fn replace_run_definition(&self, run_id: &str, definition: &str, records: &[StepRecord], budgets: &[(usize, u32)], decision_id: &str) -> Result<()> {
        let mut conn = lock(&self.conn);
        let tx = conn.transaction().context("begin recovery edit")?;
        let updated = tx
            .execute(
                "UPDATE runs SET definition_json = ?2, state = 'running', updated_ms = ?3 WHERE run_id = ?1",
                params![run_id, definition, i64::try_from(now_ms()).context("now out of range")?],
            )
            .context("update recovery definition")?;
        ensure!(updated == 1, "recovery run not found: {run_id}");
        tx.execute("DELETE FROM run_steps WHERE run_id = ?1", params![run_id])
            .context("clear recovery steps")?;
        for record in records {
            write_step(&tx, run_id, record)?;
        }
        tx.execute("DELETE FROM run_loop_budgets WHERE run_id = ?1", params![run_id])
            .context("clear recovery budgets")?;
        for (index, remaining) in budgets {
            tx.execute(
                "INSERT INTO run_loop_budgets (run_id, edge_index, remaining) VALUES (?1, ?2, ?3)",
                params![run_id, i64::try_from(*index).context("edge index out of range")?, i64::from(*remaining)],
            )
            .context("write recovery budget")?;
        }
        let applied = tx
            .execute(
                "UPDATE hitl_decisions SET state = 'applied' WHERE decision_id = ?1 AND run_id = ?2 AND state = 'resolved'",
                params![decision_id, run_id],
            )
            .context("mark recovery edit applied")?;
        ensure!(applied == 1, "resolved recovery decision not found: {decision_id}");
        tx.commit().context("commit recovery edit")?;
        Ok(())
    }

    pub fn open_decisions(&self, run_id: &str) -> Result<Vec<HitlDecision>> {
        let conn = lock(&self.conn);
        let mut stmt = conn
            .prepare(&format!("{DECISION_COLS} WHERE run_id = ?1 AND state = 'open' ORDER BY created_ms"))
            .with_context(|| format!("prepare open decision scan for {run_id}"))?;
        let rows = stmt.query_map(params![run_id], read_decision_row).context("scan open decisions")?;
        let mut decisions = Vec::new();
        for row in rows {
            decisions.push(build_decision(row.with_context(|| format!("read decision row for {run_id}"))?)?);
        }
        Ok(decisions)
    }

    pub fn all_open_decisions(&self) -> Result<Vec<HitlDecision>> {
        let conn = lock(&self.conn);
        let mut stmt = conn
            .prepare(&format!("{DECISION_COLS} WHERE state = 'open' ORDER BY created_ms"))
            .context("prepare open decision scan")?;
        let rows = stmt.query_map([], read_decision_row).context("scan open decisions")?;
        let mut decisions = Vec::new();
        for row in rows {
            decisions.push(build_decision(row.with_context(|| "read open decision row")?)?);
        }
        Ok(decisions)
    }

    pub fn resolve_decision(&self, decision_id: &str, resolution: &DecisionResolution) -> Result<bool> {
        let mut conn = lock(&self.conn);
        let note = resolution.note.as_deref().map(str::trim).filter(|note| !note.is_empty());
        let now = i64::try_from(now_ms()).context("now out of i64 range")?;
        let transaction = conn.transaction().context("begin decision resolve")?;
        let updated = transaction
            .execute(
                "UPDATE hitl_decisions SET state = 'resolved', resolved_ms = ?2, resolution = ?3, note = ?4, model = ?5, edit_definition = ?6, role = ?7 WHERE decision_id = ?1 AND state = 'open'",
                params![decision_id, now, resolution.resolution.as_str(), note, resolution.model, resolution.edit_definition, resolution.role],
            )
            .with_context(|| format!("resolve decision {decision_id}"))?;
        if updated == 0 {
            return Ok(false);
        }
        if let Some(note) = note {
            append_exchange(&transaction, decision_id, ExchangeAuthor::Operator, note)?;
        }
        transaction.commit().context("commit decision resolve")?;
        Ok(true)
    }

    pub fn mark_applied(&self, decision_id: &str) -> Result<()> {
        let conn = lock(&self.conn);
        conn.execute("UPDATE hitl_decisions SET state = 'applied' WHERE decision_id = ?1", params![decision_id])
            .with_context(|| format!("mark decision {decision_id} applied"))?;
        Ok(())
    }

    pub fn close_decision(&self, decision_id: &str, resolution: Resolution) -> Result<()> {
        let conn = lock(&self.conn);
        let now = i64::try_from(now_ms()).context("now out of i64 range")?;
        conn.execute(
            "UPDATE hitl_decisions SET state = 'applied', resolved_ms = ?2, resolution = ?3 WHERE decision_id = ?1 AND state = 'open'",
            params![decision_id, now, resolution.as_str()],
        )
        .with_context(|| format!("close decision {decision_id}"))?;
        Ok(())
    }

    pub fn add_exchange(&self, decision_id: &str, author: ExchangeAuthor, text: &str) -> Result<()> {
        let mut conn = lock(&self.conn);
        let transaction = conn.transaction().context("begin exchange append")?;
        append_exchange(&transaction, decision_id, author, text)?;
        transaction.commit().context("commit exchange append")?;
        Ok(())
    }

    pub fn exchanges(&self, decision_id: &str) -> Result<Vec<HitlExchange>> {
        let conn = lock(&self.conn);
        let mut stmt = conn
            .prepare("SELECT seq, author, text, created_ms FROM hitl_exchanges WHERE decision_id = ?1 ORDER BY seq")
            .with_context(|| format!("prepare exchange scan for {decision_id}"))?;
        let rows = stmt
            .query_map(params![decision_id], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?, row.get::<_, i64>(3)?))
            })
            .with_context(|| format!("scan exchanges for {decision_id}"))?;
        let mut turns = Vec::new();
        for row in rows {
            let (seq, author_text, text, created_ms) = row.with_context(|| format!("read exchange row for {decision_id}"))?;
            let author = ExchangeAuthor::parse(&author_text).with_context(|| format!("unknown exchange author {author_text}"))?;
            turns.push(HitlExchange {
                seq: u32::try_from(seq).with_context(|| format!("exchange seq out of u32 range for {decision_id}"))?,
                author,
                text,
                created_ms: u64::try_from(created_ms).with_context(|| format!("exchange created_ms out of u64 range for {decision_id}"))?,
            });
        }
        Ok(turns)
    }

    pub fn update_decision_prompt(&self, decision_id: &str, prompt: &str) -> Result<()> {
        let conn = lock(&self.conn);
        conn.execute("UPDATE hitl_decisions SET prompt = ?2 WHERE decision_id = ?1", params![decision_id, prompt])
            .with_context(|| format!("update decision prompt for {decision_id}"))?;
        Ok(())
    }

    pub fn delete_step(&self, run_id: &str, step_id: &str) -> Result<()> {
        let conn = lock(&self.conn);
        conn.execute("DELETE FROM run_steps WHERE run_id = ?1 AND step_id = ?2", params![run_id, step_id])
            .with_context(|| format!("delete step {step_id} of run {run_id}"))?;
        Ok(())
    }

    pub fn buffer_dispatch(&self, node_id: &str, dispatch: &StepDispatch) -> Result<()> {
        let frame = serde_json::to_string(dispatch).context("serialize buffered dispatch")?;
        let conn = lock(&self.conn);
        conn.execute(
            "INSERT INTO buffered_dispatch (node_id, run_id, step_id, frame) VALUES (?1, ?2, ?3, ?4)",
            params![node_id, dispatch.run_id, dispatch.step_id, frame],
        )
        .with_context(|| format!("buffer dispatch for {node_id}"))?;
        Ok(())
    }

    pub fn take_buffered_dispatches(&self, node_id: &str) -> Result<Vec<StepDispatch>> {
        let mut conn = lock(&self.conn);
        let tx = conn.transaction().with_context(|| format!("begin buffered dispatch flush for {node_id}"))?;
        let frames: Vec<String> = {
            let mut stmt = tx
                .prepare("SELECT frame FROM buffered_dispatch WHERE node_id = ?1 ORDER BY seq")
                .with_context(|| format!("prepare buffered dispatch flush for {node_id}"))?;
            stmt.query_map(params![node_id], |row| row.get(0))
                .with_context(|| format!("scan buffered dispatches for {node_id}"))?
                .collect::<rusqlite::Result<Vec<_>>>()
                .with_context(|| format!("read buffered dispatches for {node_id}"))?
        };
        tx.execute("DELETE FROM buffered_dispatch WHERE node_id = ?1", params![node_id])
            .with_context(|| format!("clear buffered dispatches for {node_id}"))?;
        tx.commit().with_context(|| format!("commit buffered dispatch flush for {node_id}"))?;
        frames
            .iter()
            .map(|frame| serde_json::from_str(frame).context("deserialize buffered dispatch"))
            .collect()
    }

    pub fn purge_buffered_dispatches(&self, node_id: &str) -> Result<()> {
        let conn = lock(&self.conn);
        conn.execute("DELETE FROM buffered_dispatch WHERE node_id = ?1", params![node_id])
            .with_context(|| format!("purge buffered dispatches for {node_id}"))?;
        Ok(())
    }

    pub fn buffered_dispatch_keys(&self) -> Result<HashSet<(String, String)>> {
        let conn = lock(&self.conn);
        let mut stmt = conn
            .prepare("SELECT run_id, step_id FROM buffered_dispatch")
            .context("prepare buffered dispatch scan")?;
        let rows = stmt
            .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
            .context("scan buffered dispatches")?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .context("read buffered dispatch keys")
            .map(|keys| keys.into_iter().collect())
    }

    pub fn save_workflow_def(&self, name: &str, definition: &str) -> Result<()> {
        let conn = lock(&self.conn);
        let now = i64::try_from(now_ms()).context("now out of i64 range")?;
        conn.execute(
            "INSERT INTO workflow_defs (name, definition, created_ms, updated_ms) VALUES (?1, ?2, ?3, ?3)
             ON CONFLICT(name) DO UPDATE SET definition = ?2, updated_ms = ?3",
            params![name, definition, now],
        )
        .with_context(|| format!("save workflow definition {name}"))?;
        Ok(())
    }

    pub fn load_workflow_def(&self, name: &str) -> Result<Option<String>> {
        let conn = lock(&self.conn);
        let definition = conn
            .query_row("SELECT definition FROM workflow_defs WHERE name = ?1", params![name], |row| {
                row.get::<_, String>(0)
            })
            .optional()
            .with_context(|| format!("load workflow definition {name}"))?;
        Ok(definition)
    }

    pub fn list_workflow_defs(&self) -> Result<Vec<(String, u64)>> {
        let conn = lock(&self.conn);
        let mut stmt = conn
            .prepare("SELECT name, updated_ms FROM workflow_defs ORDER BY name")
            .context("prepare workflow definition scan")?;
        let rows = stmt
            .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)))
            .context("scan workflow definitions")?;
        let mut listed = Vec::new();
        for row in rows {
            let (name, updated_ms) = row.context("read workflow definition row")?;
            listed.push((name, u64::try_from(updated_ms).context("updated_ms out of u64 range")?));
        }
        Ok(listed)
    }

    pub fn snapshot(&self) -> Result<HubSnapshot> {
        let conn = lock(&self.conn);
        Ok(HubSnapshot {
            registry: read_registry(&conn)?,
            tiers: snapshot_tiers(&conn)?,
            role_mappings: snapshot_role_mappings(&conn)?,
            role_migrations: snapshot_role_migrations(&conn)?,
            runs: snapshot_runs(&conn)?,
            decisions: snapshot_decisions(&conn)?,
            exchanges: snapshot_exchanges(&conn)?,
            high_water: crate::telemetry::high_water_marks(&conn)?,
            rollups: snapshot_rollups(&conn)?,
            telemetry_durable: snapshot_telemetry_durable(&conn)?,
            workflow_defs: snapshot_workflow_defs(&conn)?,
        })
    }

    pub fn restore(&self, snapshot: &HubSnapshot) -> Result<()> {
        let mut conn = lock(&self.conn);
        let transaction = conn.transaction().context("begin snapshot restore")?;
        for table in [
            "registry",
            "lab_tiers",
            "lab_role_mappings",
            "lab_role_migrations",
            "runs",
            "run_steps",
            "run_loop_budgets",
            "hitl_decisions",
            "hitl_exchanges",
            "high_water",
            "rollups",
            "telemetry_durable",
            "workflow_defs",
        ] {
            transaction
                .execute(&format!("DELETE FROM {table}"), [])
                .with_context(|| format!("clear {table} for restore"))?;
        }
        let now = i64::try_from(now_ms()).context("now out of i64 range")?;
        for entry in &snapshot.registry {
            let tags_json = serde_json::to_string(&entry.tags).context("serialize registry tags")?;
            transaction
                .execute(
                    "INSERT INTO registry (node_id, public_key, name, tags, admitted_ms, role, address) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    params![entry.node_id, entry.public_key, entry.name, tags_json, now, entry.role.as_str(), entry.address],
                )
                .with_context(|| format!("restore registry entry {}", entry.node_id))?;
        }
        for tier in &snapshot.tiers {
            transaction
                .execute("INSERT INTO lab_tiers (tier) VALUES (?1)", params![tier])
                .with_context(|| format!("restore tier {tier}"))?;
        }
        for (role, entries) in &snapshot.role_mappings {
            for (position, entry) in entries.iter().enumerate() {
                let footprint = entry
                    .footprint_bytes
                    .map(i64::try_from)
                    .transpose()
                    .context("footprint bytes out of i64 range")?;
                let source_json = entry
                    .source
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()
                    .context("serialize role mapping source")?;
                transaction
                    .execute(
                        "INSERT INTO lab_role_mappings (role, position, model, footprint_bytes, source_json) VALUES (?1, ?2, ?3, ?4, ?5)",
                        params![
                            role,
                            i64::try_from(position).context("mapping position out of range")?,
                            entry.model,
                            footprint,
                            source_json
                        ],
                    )
                    .with_context(|| format!("restore mapping for {} in role {role}", entry.model))?;
            }
        }
        for (old_role, new_role) in &snapshot.role_migrations {
            transaction
                .execute(
                    "INSERT INTO lab_role_migrations (old_role, new_role) VALUES (?1, ?2)",
                    params![old_role, new_role],
                )
                .with_context(|| format!("restore role migration {old_role} -> {new_role}"))?;
        }
        for run in &snapshot.runs {
            let state = RunState::parse(&run.state).with_context(|| format!("unknown run state {} for {}", run.state, run.run_id))?;
            transaction
                .execute(
                    "INSERT INTO runs (run_id, definition_json, state, created_ms, updated_ms) VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![
                        run.run_id,
                        run.definition_json,
                        state.as_str(),
                        i64::try_from(run.created_ms).context("created_ms out of i64 range")?,
                        i64::try_from(run.updated_ms).context("updated_ms out of i64 range")?,
                    ],
                )
                .with_context(|| format!("restore run {}", run.run_id))?;
            for record in &run.steps {
                write_step(&transaction, &run.run_id, record)?;
            }
            for (edge_index, remaining) in &run.budgets {
                transaction
                    .execute(
                        "INSERT INTO run_loop_budgets (run_id, edge_index, remaining) VALUES (?1, ?2, ?3)",
                        params![
                            run.run_id,
                            i64::try_from(*edge_index).context("edge index out of i64 range")?,
                            i64::from(*remaining),
                        ],
                    )
                    .with_context(|| format!("restore budget for run {}", run.run_id))?;
            }
        }
        for decision in &snapshot.decisions {
            let kind = DecisionKind::parse(&decision.kind).with_context(|| format!("unknown decision kind {}", decision.kind))?;
            let state = DecisionState::parse(&decision.state).with_context(|| format!("unknown decision state {}", decision.state))?;
            let resolution = match decision.resolution.as_deref() {
                Some(text) => Some(Resolution::parse(text).with_context(|| format!("unknown decision resolution {text}"))?),
                None => None,
            };
            let resolved_ms = decision.resolved_ms.map(i64::try_from).transpose().context("resolved_ms out of i64 range")?;
            transaction
                .execute(
                    "INSERT INTO hitl_decisions (decision_id, run_id, step_id, kind, state, prompt, created_ms, resolved_ms, resolution, note, model, edit_definition, role) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
                    params![
                        decision.decision_id,
                        decision.run_id,
                        decision.step_id,
                        kind.as_str(),
                        state.as_str(),
                        decision.prompt,
                        i64::try_from(decision.created_ms).context("created_ms out of i64 range")?,
                        resolved_ms,
                        resolution.map(Resolution::as_str),
                        decision.note,
                        decision.model,
                        decision.edit_definition,
                        decision.role,
                    ],
                )
                .with_context(|| format!("restore decision {}", decision.decision_id))?;
        }
        for exchange in &snapshot.exchanges {
            let author = ExchangeAuthor::parse(&exchange.author).with_context(|| format!("unknown exchange author {}", exchange.author))?;
            transaction
                .execute(
                    "INSERT INTO hitl_exchanges (decision_id, seq, author, text, created_ms) VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![
                        exchange.decision_id,
                        i64::from(exchange.seq),
                        author.as_str(),
                        exchange.text,
                        i64::try_from(exchange.created_ms).context("exchange created_ms out of i64 range")?,
                    ],
                )
                .with_context(|| format!("restore exchange for decision {}", exchange.decision_id))?;
        }
        for mark in &snapshot.high_water {
            transaction
                .execute(
                    "INSERT INTO high_water (node_id, scope, metric, value, ts_ms) VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![
                        mark.node_id,
                        mark.scope,
                        mark.metric,
                        mark.value,
                        i64::try_from(mark.ts_ms).context("ts_ms out of i64 range")?,
                    ],
                )
                .with_context(|| format!("restore high-water mark {} {} {}", mark.node_id, mark.scope, mark.metric))?;
        }
        for (node_id, scope, metric, bucket_ms, avg, max, samples) in &snapshot.rollups {
            transaction
                .execute(
                    "INSERT INTO rollups (node_id, bucket_ms, scope, metric, avg, max, samples) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    params![
                        node_id,
                        i64::try_from(*bucket_ms).context("bucket_ms out of i64 range")?,
                        scope,
                        metric,
                        avg,
                        max,
                        i64::try_from(*samples).context("samples out of i64 range")?,
                    ],
                )
                .with_context(|| format!("restore rollup {node_id} {scope} {metric}"))?;
        }
        for (node_id, up_to) in &snapshot.telemetry_durable {
            transaction
                .execute(
                    "INSERT INTO telemetry_durable (node_id, up_to) VALUES (?1, ?2)",
                    params![node_id, i64::try_from(*up_to).context("up_to out of i64 range")?],
                )
                .with_context(|| format!("restore telemetry watermark for {node_id}"))?;
        }
        for (name, definition, created_ms, updated_ms) in &snapshot.workflow_defs {
            transaction
                .execute(
                    "INSERT INTO workflow_defs (name, definition, created_ms, updated_ms) VALUES (?1, ?2, ?3, ?4)",
                    params![
                        name,
                        definition,
                        i64::try_from(*created_ms).context("created_ms out of i64 range")?,
                        i64::try_from(*updated_ms).context("updated_ms out of i64 range")?,
                    ],
                )
                .with_context(|| format!("restore workflow definition {name}"))?;
        }
        transaction.commit().context("commit snapshot restore")?;
        Ok(())
    }
}

fn read_mapping(conn: &Connection, role: &str) -> Result<Vec<RoleMappingEntry>> {
    let mut stmt = conn
        .prepare("SELECT model, footprint_bytes, source_json FROM lab_role_mappings WHERE role = ?1 ORDER BY position")
        .with_context(|| format!("prepare mapping scan for {role}"))?;
    let rows = stmt
        .query_map(params![role], |row| {
            let footprint: Option<i64> = row.get(1)?;
            let source_json: Option<String> = row.get(2)?;
            Ok((row.get::<_, String>(0)?, footprint, source_json))
        })
        .with_context(|| format!("scan mapping for {role}"))?;
    let mut entries = Vec::new();
    for entry in rows {
        let (model, footprint, source_json) = entry.with_context(|| format!("read mapping entry for {role}"))?;
        let source = match source_json {
            Some(text) => Some(serde_json::from_str::<SourceSpec>(&text).with_context(|| format!("parse role mapping source for {model}"))?),
            None => None,
        };
        entries.push(RoleMappingEntry {
            model,
            footprint_bytes: footprint.map(|bytes| u64::try_from(bytes).unwrap_or_default()),
            source,
        });
    }
    Ok(entries)
}

fn write_step(conn: &Connection, run_id: &str, record: &StepRecord) -> Result<()> {
    let attempts = i64::from(record.attempts);
    let iterations = i64::from(record.iterations);
    conn.execute(
        "INSERT INTO run_steps (run_id, step_id, origin, pool_id, state, attempts, iterations, node_id, port, output, injected, queued_reason, dispatch_id, awaiting_refire, pending_refire)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
         ON CONFLICT(run_id, step_id) DO UPDATE SET
            origin = excluded.origin,
            pool_id = excluded.pool_id,
            state = excluded.state,
            attempts = excluded.attempts,
            iterations = excluded.iterations,
            node_id = excluded.node_id,
            port = excluded.port,
            output = excluded.output,
            injected = excluded.injected,
            queued_reason = excluded.queued_reason,
            dispatch_id = excluded.dispatch_id,
            awaiting_refire = excluded.awaiting_refire,
            pending_refire = excluded.pending_refire",
        params![
            run_id,
            record.step_id,
            record.origin.as_str(),
            record.pool_id,
            record.state.as_str(),
            attempts,
            iterations,
            record.node_id,
            record.port,
            record.output,
            record.injected,
            record.queued_reason,
            record.dispatch_id,
            record.awaiting_refire,
            record.pending_refire,
        ],
    )
    .with_context(|| format!("write step {} of run {run_id}", record.step_id))?;
    Ok(())
}

fn read_steps(conn: &Connection, run_id: &str) -> Result<Vec<StepRecord>> {
    let mut stmt = conn
        .prepare(
            "SELECT step_id, origin, pool_id, state, attempts, iterations, node_id, port, output, injected, queued_reason, dispatch_id, awaiting_refire, pending_refire FROM run_steps WHERE run_id = ?1",
        )
        .with_context(|| format!("prepare step scan for {run_id}"))?;
    let rows = stmt
        .query_map(params![run_id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, i64>(5)?,
                row.get::<_, Option<String>>(6)?,
                row.get::<_, Option<String>>(7)?,
                row.get::<_, Option<String>>(8)?,
                row.get::<_, Option<String>>(9)?,
                row.get::<_, Option<String>>(10)?,
                row.get::<_, Option<String>>(11)?,
                row.get::<_, bool>(12)?,
                row.get::<_, Option<String>>(13)?,
            ))
        })
        .with_context(|| format!("scan steps for {run_id}"))?;
    let mut records = Vec::new();
    for row in rows {
        let (
            step_id,
            origin_text,
            pool_id,
            state_text,
            attempts,
            iterations,
            node_id,
            port,
            output,
            injected,
            queued_reason,
            dispatch_id,
            awaiting_refire,
            pending_refire,
        ) = row.with_context(|| format!("read step row for {run_id}"))?;
        let origin = StepOrigin::parse(&origin_text).with_context(|| format!("unknown step origin {origin_text} for {step_id}"))?;
        let state = StepState::parse(&state_text).with_context(|| format!("unknown step state {state_text} for {step_id}"))?;
        let attempts = u32::try_from(attempts).with_context(|| format!("attempts out of u32 range for {step_id}"))?;
        let iterations = u32::try_from(iterations).with_context(|| format!("iterations out of u32 range for {step_id}"))?;
        records.push(StepRecord {
            step_id,
            origin,
            pool_id,
            state,
            attempts,
            iterations,
            node_id,
            port,
            output,
            injected,
            queued_reason,
            dispatch_id,
            awaiting_refire,
            pending_refire,
        });
    }
    Ok(records)
}

fn read_budgets(conn: &Connection, run_id: &str) -> Result<Vec<(usize, u32)>> {
    let mut stmt = conn
        .prepare("SELECT edge_index, remaining FROM run_loop_budgets WHERE run_id = ?1 ORDER BY edge_index")
        .with_context(|| format!("prepare budget scan for {run_id}"))?;
    let rows = stmt
        .query_map(params![run_id], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)))
        .with_context(|| format!("scan budgets for {run_id}"))?;
    let mut budgets = Vec::new();
    for row in rows {
        let (edge_index, remaining) = row.with_context(|| format!("read budget row for {run_id}"))?;
        budgets.push((
            usize::try_from(edge_index).with_context(|| format!("edge index out of usize range for {run_id}"))?,
            u32::try_from(remaining).with_context(|| format!("budget out of u32 range for {run_id}"))?,
        ));
    }
    Ok(budgets)
}

struct DecisionRow {
    decision_id: String,
    run_id: String,
    step_id: Option<String>,
    kind: String,
    state: String,
    prompt: String,
    created_ms: i64,
    resolved_ms: Option<i64>,
    resolution: Option<String>,
    note: Option<String>,
    model: Option<String>,
    edit_definition: Option<String>,
    role: Option<String>,
}

fn read_decision_row(row: &Row) -> rusqlite::Result<DecisionRow> {
    Ok(DecisionRow {
        decision_id: row.get(0)?,
        run_id: row.get(1)?,
        step_id: row.get(2)?,
        kind: row.get(3)?,
        state: row.get(4)?,
        prompt: row.get(5)?,
        created_ms: row.get(6)?,
        resolved_ms: row.get(7)?,
        resolution: row.get(8)?,
        note: row.get(9)?,
        model: row.get(10)?,
        edit_definition: row.get(11)?,
        role: row.get(12)?,
    })
}

fn build_decision(row: DecisionRow) -> Result<HitlDecision> {
    let kind = DecisionKind::parse(&row.kind).with_context(|| format!("unknown decision kind {}", row.kind))?;
    let state = DecisionState::parse(&row.state).with_context(|| format!("unknown decision state {}", row.state))?;
    let resolution = match &row.resolution {
        Some(text) => Some(Resolution::parse(text).with_context(|| format!("unknown decision resolution {text}"))?),
        None => None,
    };
    let resolved_ms = match row.resolved_ms {
        Some(value) => Some(u64::try_from(value).context("decision resolved_ms out of u64 range")?),
        None => None,
    };
    Ok(HitlDecision {
        decision_id: row.decision_id,
        run_id: row.run_id,
        step_id: row.step_id,
        kind,
        state,
        prompt: row.prompt,
        created_ms: u64::try_from(row.created_ms).context("decision created_ms out of u64 range")?,
        resolved_ms,
        resolution,
        note: row.note,
        model: row.model,
        edit_definition: row.edit_definition,
        role: row.role,
    })
}

fn append_exchange(conn: &Connection, decision_id: &str, author: ExchangeAuthor, text: &str) -> Result<()> {
    let seq: i64 = conn
        .query_row(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM hitl_exchanges WHERE decision_id = ?1",
            params![decision_id],
            |row| row.get(0),
        )
        .with_context(|| format!("next exchange seq for {decision_id}"))?;
    let now = i64::try_from(now_ms()).context("now out of i64 range")?;
    conn.execute(
        "INSERT INTO hitl_exchanges (decision_id, seq, author, text, created_ms) VALUES (?1, ?2, ?3, ?4, ?5)",
        params![decision_id, seq, author.as_str(), text, now],
    )
    .with_context(|| format!("append exchange to {decision_id}"))?;
    Ok(())
}

fn read_registry(conn: &Connection) -> Result<Vec<RosterEntry>> {
    let mut stmt = conn
        .prepare("SELECT node_id, public_key, name, tags, role, address FROM registry ORDER BY node_id")
        .context("prepare registry scan")?;
    let rows = stmt
        .query_map([], |row| {
            let tags_json: String = row.get(3)?;
            let tags: Vec<String> = serde_json::from_str(&tags_json).unwrap_or_default();
            let role: String = row.get(4)?;
            Ok(RosterEntry {
                node_id: row.get(0)?,
                public_key: row.get(1)?,
                name: row.get(2)?,
                tags,
                role: Role::parse(&role),
                address: row.get(5)?,
            })
        })
        .context("scan registry")?;
    let mut entries = Vec::new();
    for entry in rows {
        entries.push(entry.context("read registry entry")?);
    }
    Ok(entries)
}

fn add_address_column(conn: &Connection, table: &str) -> Result<()> {
    let present: bool = conn
        .query_row(
            &format!("SELECT COUNT(*) > 0 FROM pragma_table_info('{table}') WHERE name = 'address'"),
            params![],
            |row| row.get(0),
        )
        .with_context(|| format!("inspect {table} columns"))?;
    if present {
        return Ok(());
    }
    conn.execute(&format!("ALTER TABLE {table} ADD COLUMN address TEXT"), params![])
        .with_context(|| format!("add {table} address column"))?;
    Ok(())
}

fn snapshot_tiers(conn: &Connection) -> Result<Vec<String>> {
    let mut stmt = conn
        .prepare("SELECT tier FROM lab_tiers ORDER BY rowid")
        .context("prepare tier snapshot scan")?;
    let rows = stmt.query_map([], |row| row.get::<_, String>(0)).context("scan tiers for snapshot")?;
    let mut tiers = Vec::new();
    for tier in rows {
        tiers.push(tier.context("read tier")?);
    }
    Ok(tiers)
}

fn snapshot_role_mappings(conn: &Connection) -> Result<Vec<(String, Vec<SnapshotMapping>)>> {
    let mut stmt = conn
        .prepare("SELECT DISTINCT role FROM lab_role_mappings ORDER BY role")
        .context("prepare mapping role snapshot scan")?;
    let rows = stmt.query_map([], |row| row.get::<_, String>(0)).context("scan mapping roles")?;
    let mut roles = Vec::new();
    for role in rows {
        roles.push(role.context("read mapping role")?);
    }
    let mut mappings = Vec::with_capacity(roles.len());
    for role in roles {
        let entries = read_mapping(conn, &role)?
            .into_iter()
            .map(|entry| SnapshotMapping {
                model: entry.model,
                footprint_bytes: entry.footprint_bytes,
                source: entry.source,
            })
            .collect();
        mappings.push((role, entries));
    }
    Ok(mappings)
}

fn snapshot_role_migrations(conn: &Connection) -> Result<Vec<(String, String)>> {
    let mut stmt = conn
        .prepare("SELECT old_role, new_role FROM lab_role_migrations ORDER BY old_role")
        .context("prepare migration snapshot scan")?;
    let rows = stmt
        .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
        .context("scan migrations for snapshot")?;
    let mut migrations = Vec::new();
    for row in rows {
        migrations.push(row.context("read migration row")?);
    }
    Ok(migrations)
}

fn snapshot_runs(conn: &Connection) -> Result<Vec<SnapshotRun>> {
    let mut stmt = conn
        .prepare("SELECT run_id, definition_json, state, created_ms, updated_ms FROM runs ORDER BY created_ms, rowid")
        .context("prepare run snapshot scan")?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })
        .context("scan runs for snapshot")?;
    let mut runs = Vec::new();
    for row in rows {
        let (run_id, definition_json, state, created_ms, updated_ms) = row.context("read run row")?;
        let steps = read_steps(conn, &run_id)?;
        let budgets = read_budgets(conn, &run_id)?;
        runs.push(SnapshotRun {
            run_id,
            definition_json,
            state,
            created_ms: u64::try_from(created_ms).context("created_ms out of u64 range")?,
            updated_ms: u64::try_from(updated_ms).context("updated_ms out of u64 range")?,
            steps,
            budgets,
        });
    }
    Ok(runs)
}

fn snapshot_decisions(conn: &Connection) -> Result<Vec<SnapshotDecision>> {
    let mut stmt = conn
        .prepare(&format!("{DECISION_COLS} ORDER BY created_ms, rowid"))
        .context("prepare decision snapshot scan")?;
    let rows = stmt.query_map([], read_decision_row).context("scan decisions for snapshot")?;
    let mut decisions = Vec::new();
    for row in rows {
        let decision = build_decision(row.context("read decision row")?)?;
        decisions.push(SnapshotDecision {
            decision_id: decision.decision_id,
            run_id: decision.run_id,
            step_id: decision.step_id,
            kind: decision.kind.as_str().to_owned(),
            state: decision.state.as_str().to_owned(),
            prompt: decision.prompt,
            created_ms: decision.created_ms,
            resolved_ms: decision.resolved_ms,
            resolution: decision.resolution.map(|resolution| resolution.as_str().to_owned()),
            note: decision.note,
            model: decision.model,
            role: decision.role,
            edit_definition: decision.edit_definition,
        });
    }
    Ok(decisions)
}

fn snapshot_exchanges(conn: &Connection) -> Result<Vec<SnapshotExchange>> {
    let mut stmt = conn
        .prepare("SELECT decision_id, seq, author, text, created_ms FROM hitl_exchanges ORDER BY decision_id, seq")
        .context("prepare exchange snapshot scan")?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })
        .context("scan exchanges for snapshot")?;
    let mut exchanges = Vec::new();
    for row in rows {
        let (decision_id, seq, author, text, created_ms) = row.context("read exchange row")?;
        exchanges.push(SnapshotExchange {
            decision_id,
            seq: u32::try_from(seq).context("exchange seq out of u32 range")?,
            author,
            text,
            created_ms: u64::try_from(created_ms).context("exchange created_ms out of u64 range")?,
        });
    }
    Ok(exchanges)
}

fn snapshot_rollups(conn: &Connection) -> Result<Vec<RollupSnapshotRow>> {
    let mut stmt = conn
        .prepare("SELECT node_id, bucket_ms, scope, metric, avg, max, samples FROM rollups ORDER BY node_id, bucket_ms, scope, metric")
        .context("prepare rollup snapshot scan")?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, f64>(4)?,
                row.get::<_, f64>(5)?,
                row.get::<_, i64>(6)?,
            ))
        })
        .context("scan rollups for snapshot")?;
    let mut rollups = Vec::new();
    for row in rows {
        let (node_id, bucket_ms, scope, metric, avg, max, samples) = row.context("read rollup row")?;
        rollups.push((
            node_id,
            scope,
            metric,
            u64::try_from(bucket_ms).context("bucket_ms out of u64 range")?,
            avg,
            max,
            u64::try_from(samples).context("samples out of u64 range")?,
        ));
    }
    Ok(rollups)
}

fn snapshot_telemetry_durable(conn: &Connection) -> Result<Vec<(String, u64)>> {
    let mut stmt = conn
        .prepare("SELECT node_id, up_to FROM telemetry_durable ORDER BY node_id")
        .context("prepare telemetry watermark snapshot scan")?;
    let rows = stmt
        .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)))
        .context("scan telemetry watermarks for snapshot")?;
    let mut watermarks = Vec::new();
    for row in rows {
        let (node_id, up_to) = row.context("read telemetry watermark row")?;
        watermarks.push((node_id, u64::try_from(up_to).context("up_to out of u64 range")?));
    }
    Ok(watermarks)
}

fn snapshot_workflow_defs(conn: &Connection) -> Result<Vec<WorkflowDefRecord>> {
    let mut stmt = conn
        .prepare("SELECT name, definition, created_ms, updated_ms FROM workflow_defs ORDER BY name")
        .context("prepare workflow definition snapshot scan")?;
    let rows = stmt
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, i64>(2)?, row.get::<_, i64>(3)?))
        })
        .context("scan workflow definitions for snapshot")?;
    let mut defs = Vec::new();
    for row in rows {
        let (name, definition, created_ms, updated_ms) = row.context("read workflow definition row")?;
        defs.push((
            name,
            definition,
            u64::try_from(created_ms).context("created_ms out of u64 range")?,
            u64::try_from(updated_ms).context("updated_ms out of u64 range")?,
        ));
    }
    Ok(defs)
}
