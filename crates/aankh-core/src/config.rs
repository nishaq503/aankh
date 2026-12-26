use std::path::{Path, PathBuf};

use serde::Deserialize;
use thiserror::Error;

pub const DEFAULT_TELEMETRY_INTERVAL_SECS: u64 = 5;
pub const DEFAULT_OUTBOX_RAM_BYTES: u64 = 64 * 1024 * 1024;
pub const DEFAULT_OUTBOX_GROUP_COMMIT_MS: u64 = 1_000;
pub const DEFAULT_OUTBOX_DISK_BYTES: u64 = 1024 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("read config {path}: {source}")]
    Read { path: PathBuf, source: std::io::Error },
    #[error("parse config {path}: {source}")]
    Parse { path: PathBuf, source: toml::de::Error },
}

pub type Result<T, E = ConfigError> = std::result::Result<T, E>;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub hub: Hub,
    pub node: Node,
    #[serde(default)]
    pub storage: Storage,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Hub {
    #[serde(default)]
    pub bind: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Node {
    pub storage: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default = "default_telemetry_interval_secs")]
    pub telemetry_interval_secs: u64,
    #[serde(default)]
    pub outbox: Outbox,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Outbox {
    #[serde(default = "default_outbox_ram_bytes")]
    pub ram_bytes: u64,
    #[serde(default = "default_outbox_group_commit_ms")]
    pub group_commit_ms: u64,
    #[serde(default = "default_outbox_disk_bytes")]
    pub disk_bytes: u64,
}

impl Default for Outbox {
    fn default() -> Self {
        Self {
            ram_bytes: DEFAULT_OUTBOX_RAM_BYTES,
            group_commit_ms: DEFAULT_OUTBOX_GROUP_COMMIT_MS,
            disk_bytes: DEFAULT_OUTBOX_DISK_BYTES,
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Storage {
    #[serde(default)]
    pub bind: Option<String>,
    #[serde(default)]
    pub data_dir: Option<String>,
}

fn default_telemetry_interval_secs() -> u64 {
    DEFAULT_TELEMETRY_INTERVAL_SECS
}

fn default_outbox_ram_bytes() -> u64 {
    DEFAULT_OUTBOX_RAM_BYTES
}

fn default_outbox_group_commit_ms() -> u64 {
    DEFAULT_OUTBOX_GROUP_COMMIT_MS
}

fn default_outbox_disk_bytes() -> u64 {
    DEFAULT_OUTBOX_DISK_BYTES
}

pub fn load(path: &Path) -> Result<Config> {
    let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
        path: path.to_path_buf(),
        source,
    })?;
    toml::from_str(&text).map_err(|source| ConfigError::Parse {
        path: path.to_path_buf(),
        source,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("aankh-core-config-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let created = std::fs::create_dir_all(&dir);
        assert!(created.is_ok(), "create {}: {created:?}", dir.display());
        dir
    }

    fn write_config(dir: &Path, contents: &str) -> PathBuf {
        let path = dir.join("aankh.toml");
        let written = std::fs::write(&path, contents);
        assert!(written.is_ok(), "write {}: {written:?}", path.display());
        path
    }

    #[test]
    fn parses_full_config() {
        let dir = scratch_dir("full");
        let path = write_config(
            &dir,
            r#"
[hub]
bind = "0.0.0.0:8420"

[node]
storage = "ws://storage.internal:8420"
name = "rig-1"
tags = ["gpu", "cuda"]
telemetry_interval_secs = 10

[node.outbox]
ram_bytes = 1024
group_commit_ms = 250
disk_bytes = 4096

[storage]
bind = "0.0.0.0:8421"
data_dir = "/var/lib/aankh/storage"
"#,
        );
        let loaded = load(&path);
        assert!(loaded.is_ok(), "{loaded:?}");
        let Ok(config) = loaded else { return };
        assert_eq!(config.hub.bind.as_deref(), Some("0.0.0.0:8420"));
        assert_eq!(config.node.storage, "ws://storage.internal:8420");
        assert_eq!(config.node.name.as_deref(), Some("rig-1"));
        assert_eq!(config.node.tags, ["gpu", "cuda"]);
        assert_eq!(config.node.telemetry_interval_secs, 10);
        assert_eq!(config.node.outbox.ram_bytes, 1024);
        assert_eq!(config.node.outbox.group_commit_ms, 250);
        assert_eq!(config.node.outbox.disk_bytes, 4096);
        assert_eq!(config.storage.bind.as_deref(), Some("0.0.0.0:8421"));
        assert_eq!(config.storage.data_dir.as_deref(), Some("/var/lib/aankh/storage"));
    }

    #[test]
    fn defaults_apply_to_minimal_config() {
        let dir = scratch_dir("defaults");
        let path = write_config(&dir, "[node]\nstorage = \"ws://storage.internal:8420\"\n");
        let loaded = load(&path);
        assert!(loaded.is_ok(), "{loaded:?}");
        let Ok(config) = loaded else { return };
        assert_eq!(config.hub.bind, None);
        assert_eq!(config.node.name, None);
        assert_eq!(config.node.tags, Vec::<String>::new());
        assert_eq!(config.node.telemetry_interval_secs, DEFAULT_TELEMETRY_INTERVAL_SECS);
        assert_eq!(config.node.outbox.ram_bytes, DEFAULT_OUTBOX_RAM_BYTES);
        assert_eq!(config.node.outbox.group_commit_ms, DEFAULT_OUTBOX_GROUP_COMMIT_MS);
        assert_eq!(config.node.outbox.disk_bytes, DEFAULT_OUTBOX_DISK_BYTES);
        assert_eq!(config.storage.bind, None);
        assert_eq!(config.storage.data_dir, None);
    }

    #[test]
    fn partial_outbox_table_falls_back_per_field() {
        let dir = scratch_dir("partial-outbox");
        let path = write_config(&dir, "[node]\nstorage = \"ws://s:8420\"\n\n[node.outbox]\nram_bytes = 2048\n");
        let loaded = load(&path);
        assert!(loaded.is_ok(), "{loaded:?}");
        let Ok(config) = loaded else { return };
        assert_eq!(config.node.outbox.ram_bytes, 2048);
        assert_eq!(config.node.outbox.group_commit_ms, DEFAULT_OUTBOX_GROUP_COMMIT_MS);
        assert_eq!(config.node.outbox.disk_bytes, DEFAULT_OUTBOX_DISK_BYTES);
    }

    #[test]
    fn unknown_field_is_rejected() {
        let dir = scratch_dir("unknown");
        let path = write_config(&dir, "[node]\nstorage = \"ws://s:8420\"\nstrage = \"ws://typo:8420\"\n");
        let loaded = load(&path);
        assert!(loaded.is_err());
        let Err(error) = loaded else { return };
        assert!(matches!(error, ConfigError::Parse { .. }));
    }

    #[test]
    fn missing_storage_is_rejected() {
        let dir = scratch_dir("missing-storage");
        let path = write_config(&dir, "[node]\nname = \"rig-1\"\n");
        let loaded = load(&path);
        assert!(loaded.is_err());
        let Err(error) = loaded else { return };
        assert!(matches!(error, ConfigError::Parse { .. }));
    }

    #[test]
    fn malformed_toml_is_rejected() {
        let dir = scratch_dir("malformed");
        let path = write_config(&dir, "[node\nstorage = \"ws://s:8420\"\n");
        let loaded = load(&path);
        assert!(loaded.is_err());
        let Err(error) = loaded else { return };
        assert!(matches!(error, ConfigError::Parse { .. }));
    }

    #[test]
    fn missing_file_is_read_error() {
        let dir = scratch_dir("missing-file");
        let loaded = load(&dir.join("absent.toml"));
        assert!(loaded.is_err());
        let Err(error) = loaded else { return };
        assert!(matches!(error, ConfigError::Read { .. }));
    }
}
