use std::path::Path;
use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use anyhow::Context;
use anyhow::Result;
use rusqlite::Connection;
use rusqlite::OptionalExtension;
use rusqlite::params;

use aankh_protocol::Role;
use aankh_protocol::RosterEntry;

const SCHEMA: &str = "
PRAGMA journal_mode = WAL;
CREATE TABLE IF NOT EXISTS roster (
    node_id TEXT PRIMARY KEY,
    public_key TEXT NOT NULL,
    name TEXT,
    tags TEXT NOT NULL,
    admitted_ms INTEGER NOT NULL,
    role TEXT NOT NULL DEFAULT 'node'
);
CREATE TABLE IF NOT EXISTS roster_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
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

pub fn db_path(data_dir: &Path) -> PathBuf {
    data_dir.join("roster.sqlite")
}

#[derive(Debug)]
pub struct RosterStore {
    conn: Mutex<Connection>,
}

impl RosterStore {
    pub fn open(path: &Path) -> Result<Self> {
        let conn = Connection::open(path).with_context(|| format!("open roster db {}", path.display()))?;
        conn.execute_batch(SCHEMA).context("create roster schema")?;
        add_address_column(&conn, "roster")?;
        Ok(Self { conn: Mutex::new(conn) })
    }

    pub fn entries(&self) -> Result<Vec<RosterEntry>> {
        let conn = lock(&self.conn);
        let mut stmt = conn
            .prepare("SELECT node_id, public_key, name, tags, role, address FROM roster ORDER BY node_id")
            .context("prepare roster scan")?;
        let rows = stmt
            .query_map([], |row| {
                let tags_json: String = row.get(3)?;
                let tags: Vec<String> = serde_json::from_str(&tags_json).unwrap_or_default();
                Ok(RosterEntry {
                    node_id: row.get(0)?,
                    public_key: row.get(1)?,
                    name: row.get(2)?,
                    tags,
                    role: Role::parse(&row.get::<_, String>(4)?),
                    address: row.get(5)?,
                })
            })
            .context("scan roster")?;
        let mut entries = Vec::new();
        for entry in rows {
            entries.push(entry.context("read roster entry")?);
        }
        Ok(entries)
    }

    pub fn version(&self) -> Result<u64> {
        let conn = lock(&self.conn);
        let mut stmt = conn
            .prepare("SELECT value FROM roster_meta WHERE key = 'version'")
            .context("prepare version read")?;
        let mut rows = stmt.query([]).context("read roster version")?;
        match rows.next().context("fetch version row")? {
            Some(row) => row
                .get::<_, String>(0)
                .context("read version value")?
                .parse::<u64>()
                .context("parse roster version"),
            None => Ok(0),
        }
    }

    pub fn role(&self, node_id: &str) -> Result<Option<Role>> {
        let conn = lock(&self.conn);
        conn.query_row("SELECT role FROM roster WHERE node_id = ?1", params![node_id], |row| row.get::<_, String>(0))
            .optional()
            .map(|role| role.map(|role| Role::parse(&role)))
            .context("read roster role")
    }

    pub fn admit(&self, entry: &RosterEntry) -> Result<bool> {
        let conn = lock(&self.conn);
        let tags_json = serde_json::to_string(&entry.tags).context("serialize roster tags")?;
        let existing = conn
            .query_row(
                "SELECT public_key, name, tags, role, address FROM roster WHERE node_id = ?1",
                params![entry.node_id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, Option<String>>(4)?,
                    ))
                },
            )
            .optional()
            .context("read existing roster entry")?;
        if let Some((public_key, name, tags, role, address)) = existing
            && public_key == entry.public_key
            && name == entry.name
            && tags == tags_json
            && role == entry.role.as_str()
            && address == entry.address
        {
            return Ok(false);
        }
        let admitted_ms = i64::try_from(now_ms()).context("now out of i64 range")?;
        conn.execute(
            "INSERT INTO roster (node_id, public_key, name, tags, admitted_ms, role, address) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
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
        .context("upsert roster entry")?;
        bump_version(&conn)?;
        Ok(true)
    }

    pub fn replace(&self, entries: &[RosterEntry]) -> Result<()> {
        let mut conn = lock(&self.conn);
        let transaction = conn.transaction().context("begin roster replacement")?;
        transaction.execute("DELETE FROM roster", []).context("clear the roster")?;
        let admitted_ms = i64::try_from(now_ms()).context("now out of i64 range")?;
        for entry in entries {
            let tags_json = serde_json::to_string(&entry.tags).context("serialize roster tags")?;
            transaction
                .execute(
                    "INSERT INTO roster (node_id, public_key, name, tags, admitted_ms, role, address) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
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
                .with_context(|| format!("insert roster entry {}", entry.node_id))?;
        }
        bump_version(&transaction)?;
        transaction.commit().context("commit roster replacement")
    }

    pub fn revoke(&self, node_id: &str) -> Result<bool> {
        let conn = lock(&self.conn);
        let removed = conn
            .execute("DELETE FROM roster WHERE node_id = ?1", params![node_id])
            .context("delete roster entry")?;
        if removed == 0 {
            return Ok(false);
        }
        bump_version(&conn)?;
        Ok(true)
    }
}

fn bump_version(conn: &Connection) -> Result<()> {
    conn.execute(
        "INSERT INTO roster_meta (key, value) VALUES ('version', '1')
         ON CONFLICT(key) DO UPDATE SET value = CAST(value AS INTEGER) + 1",
        params![],
    )
    .context("bump roster version")?;
    Ok(())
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

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("aankh-core-roster-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let created = std::fs::create_dir_all(&dir);
        assert!(created.is_ok(), "create {}: {created:?}", dir.display());
        dir
    }

    fn entry(node_id: &str, public_key: &str, name: Option<&str>, tags: &[&str]) -> RosterEntry {
        RosterEntry {
            node_id: node_id.to_owned(),
            public_key: public_key.to_owned(),
            name: name.map(str::to_owned),
            tags: tags.iter().map(|tag| (*tag).to_owned()).collect(),
            role: Role::Node,
            address: None,
        }
    }

    fn open_store(name: &str) -> Result<RosterStore> {
        let dir = scratch_dir(name);
        RosterStore::open(&dir.join("roster.sqlite"))
    }

    #[test]
    fn admit_lists_entries_and_bumps_version() {
        let loaded = open_store("admit");
        assert!(loaded.is_ok(), "{loaded:?}");
        let Ok(store) = loaded else { return };
        assert_eq!(store.version().ok(), Some(0));
        let first = store.admit(&entry("n1", "aa", Some("rig-1"), &["gpu"]));
        assert_eq!(first.ok(), Some(true));
        assert_eq!(store.version().ok(), Some(1));
        let again = store.admit(&entry("n1", "aa", Some("rig-1"), &["gpu"]));
        assert_eq!(again.ok(), Some(false), "identical re-admit is a no-op");
        assert_eq!(store.version().ok(), Some(1));
        let second = store.admit(&entry("n2", "bb", None, &[]));
        assert_eq!(second.ok(), Some(true));
        let entries = store.entries();
        assert!(entries.is_ok(), "{entries:?}");
        assert_eq!(
            entries.ok(),
            Some(vec![entry("n1", "aa", Some("rig-1"), &["gpu"]), entry("n2", "bb", None, &[])])
        );
    }

    #[test]
    fn changed_re_admit_bumps_version() {
        let loaded = open_store("changed");
        assert!(loaded.is_ok(), "{loaded:?}");
        let Ok(store) = loaded else { return };
        let first = store.admit(&entry("n1", "aa", Some("old"), &[]));
        assert_eq!(first.ok(), Some(true));
        let renamed = store.admit(&entry("n1", "aa", Some("new"), &[]));
        assert_eq!(renamed.ok(), Some(true));
        assert_eq!(store.version().ok(), Some(2));
        let entries = store.entries().ok();
        assert_eq!(entries, Some(vec![entry("n1", "aa", Some("new"), &[])]));
    }

    #[test]
    fn revoke_removes_entry_and_bumps_version() {
        let loaded = open_store("revoke");
        assert!(loaded.is_ok(), "{loaded:?}");
        let Ok(store) = loaded else { return };
        let first = store.admit(&entry("n1", "aa", None, &[]));
        assert_eq!(first.ok(), Some(true));
        let second = store.admit(&entry("n2", "bb", None, &[]));
        assert_eq!(second.ok(), Some(true));
        let removed = store.revoke("n1");
        assert_eq!(removed.ok(), Some(true));
        assert_eq!(store.version().ok(), Some(3));
        let entries = store.entries().ok();
        assert_eq!(entries, Some(vec![entry("n2", "bb", None, &[])]));
        let missing = store.revoke("n1");
        assert_eq!(missing.ok(), Some(false));
        assert_eq!(store.version().ok(), Some(3));
    }
}
