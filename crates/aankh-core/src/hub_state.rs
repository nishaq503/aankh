use std::collections::BTreeMap;
use std::collections::BTreeSet;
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

#[derive(Debug)]
pub struct HubState {
    conn: Mutex<Connection>,
}

impl HubState {
    pub fn open(path: &Path) -> Result<Self> {
        let conn = Connection::open(path).with_context(|| format!("open hub state db {}", path.display()))?;
        conn.execute_batch(SCHEMA).context("create hub state schema")?;
        crate::telemetry::apply_schema(&conn)?;
        migrate_columns(&conn)?;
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

fn migrate_columns(conn: &Connection) -> Result<()> {
    let has_queued_reason = conn.prepare("SELECT queued_reason FROM run_steps LIMIT 0").is_ok();
    if !has_queued_reason {
        conn.execute("ALTER TABLE run_steps ADD COLUMN queued_reason TEXT", [])
            .context("migrate run_steps queued_reason")?;
    }
    let has_role = conn.prepare("SELECT role FROM hitl_decisions LIMIT 0").is_ok();
    if !has_role {
        conn.execute("ALTER TABLE hitl_decisions ADD COLUMN role TEXT", [])
            .context("migrate hitl_decisions role")?;
    }
    Ok(())
}

fn write_step(conn: &Connection, run_id: &str, record: &StepRecord) -> Result<()> {
    let attempts = i64::from(record.attempts);
    let iterations = i64::from(record.iterations);
    conn.execute(
        "INSERT INTO run_steps (run_id, step_id, origin, pool_id, state, attempts, iterations, node_id, port, output, injected, queued_reason)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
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
            queued_reason = excluded.queued_reason",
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
        ],
    )
    .with_context(|| format!("write step {} of run {run_id}", record.step_id))?;
    Ok(())
}

fn read_steps(conn: &Connection, run_id: &str) -> Result<Vec<StepRecord>> {
    let mut stmt = conn
        .prepare(
            "SELECT step_id, origin, pool_id, state, attempts, iterations, node_id, port, output, injected, queued_reason FROM run_steps WHERE run_id = ?1",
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
            ))
        })
        .with_context(|| format!("scan steps for {run_id}"))?;
    let mut records = Vec::new();
    for row in rows {
        let (step_id, origin_text, pool_id, state_text, attempts, iterations, node_id, port, output, injected, queued_reason) =
            row.with_context(|| format!("read step row for {run_id}"))?;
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
