use std::path::{Path, PathBuf};

use adapter::contract::EngineMode;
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
    #[error("engine name is empty")]
    EmptyEngineName,
    #[error("duplicate engine name {name}")]
    DuplicateEngine { name: String },
    #[error("engine {engine} is attach mode without an address")]
    AttachWithoutAddress { engine: String },
}

pub type Result<T, E = ConfigError> = std::result::Result<T, E>;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub hub: Hub,
    #[serde(default)]
    pub peer: Peer,
    pub node: Node,
    #[serde(default)]
    pub storage: Storage,
    #[serde(default)]
    pub engines: Vec<EngineConfig>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Hub {
    #[serde(default)]
    pub bind: Option<String>,
    #[serde(default)]
    pub advertise: Option<String>,
    #[serde(default)]
    pub step_cap: Option<usize>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Peer {
    #[serde(default)]
    pub bind: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Node {
    pub storage: String,
    #[serde(default)]
    pub hub: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default = "default_telemetry_interval_secs")]
    pub telemetry_interval_secs: u64,
    #[serde(default)]
    pub outbox: Outbox,
    #[serde(default)]
    pub weights: Weights,
    #[serde(default)]
    pub adapter_bin: Option<PathBuf>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EngineConfig {
    pub name: String,
    #[serde(default = "default_profile")]
    pub profile: String,
    #[serde(default = "default_engine_mode")]
    pub mode: EngineMode,
    #[serde(default)]
    pub executable: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub address: Option<String>,
    #[serde(default)]
    pub ready_timeout_secs: Option<u64>,
    #[serde(default)]
    pub models: Vec<ModelConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelConfig {
    pub path: String,
    #[serde(default)]
    pub alias: Option<String>,
    #[serde(default)]
    pub gpu: Option<u32>,
    #[serde(default)]
    pub kv: Option<u64>,
    #[serde(default)]
    pub max_context: Option<u64>,
}

fn default_profile() -> String {
    "basalt".to_owned()
}

fn default_engine_mode() -> EngineMode {
    EngineMode::Spawn
}

impl EngineConfig {
    pub fn to_spec(&self, api_key: Option<String>) -> adapter::contract::EngineSpec {
        adapter::contract::EngineSpec {
            contract: adapter::contract::CONTRACT_VERSION,
            profile: self.profile.clone(),
            mode: self.mode,
            engine: self.name.clone(),
            executable: self.executable.clone(),
            args: self.args.clone(),
            models: self.models.iter().map(ModelConfig::to_spec).collect(),
            address: self.address.clone(),
            api_key,
            ready_timeout_secs: self.ready_timeout_secs,
        }
    }
}

impl ModelConfig {
    fn to_spec(&self) -> adapter::contract::ModelSpec {
        adapter::contract::ModelSpec {
            path: self.path.clone(),
            alias: self.alias.clone(),
            gpu: self.gpu,
            kv: self.kv,
            max_context: self.max_context,
        }
    }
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
pub struct Weights {
    #[serde(default)]
    pub free_floor_bytes: u64,
    #[serde(default)]
    pub cache_dir: Option<PathBuf>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Storage {
    #[serde(default)]
    pub bind: Option<String>,
    #[serde(default)]
    pub data_dir: Option<String>,
    #[serde(default)]
    pub weight_floor_bytes: Option<u64>,
    #[serde(default)]
    pub pressure_bytes: Option<u64>,
    #[serde(default)]
    pub hub_keys: Vec<String>,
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
    let config: Config = toml::from_str(&text).map_err(|source| ConfigError::Parse {
        path: path.to_path_buf(),
        source,
    })?;
    config.validate()?;
    Ok(config)
}

impl Config {
    pub fn validate(&self) -> Result<()> {
        let mut names: Vec<&str> = Vec::new();
        for engine in &self.engines {
            if engine.name.trim().is_empty() {
                return Err(ConfigError::EmptyEngineName);
            }
            if names.contains(&engine.name.as_str()) {
                return Err(ConfigError::DuplicateEngine { name: engine.name.clone() });
            }
            names.push(&engine.name);
            if engine.mode == EngineMode::Attach && engine.address.as_deref().unwrap_or("").trim().is_empty() {
                return Err(ConfigError::AttachWithoutAddress { engine: engine.name.clone() });
            }
        }
        Ok(())
    }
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
storage = "wss://storage.internal:8420#aa"
hub = "wss://hub.internal:8420#bb"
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

[peer]
bind = "0.0.0.0:8422"
"#,
        );
        let loaded = load(&path);
        assert!(loaded.is_ok(), "{loaded:?}");
        let Ok(config) = loaded else { return };
        assert_eq!(config.hub.bind.as_deref(), Some("0.0.0.0:8420"));
        assert_eq!(config.node.storage, "wss://storage.internal:8420#aa");
        assert_eq!(config.node.hub.as_deref(), Some("wss://hub.internal:8420#bb"));
        assert_eq!(config.node.name.as_deref(), Some("rig-1"));
        assert_eq!(config.node.tags, ["gpu", "cuda"]);
        assert_eq!(config.node.telemetry_interval_secs, 10);
        assert_eq!(config.node.outbox.ram_bytes, 1024);
        assert_eq!(config.node.outbox.group_commit_ms, 250);
        assert_eq!(config.node.outbox.disk_bytes, 4096);
        assert_eq!(config.storage.bind.as_deref(), Some("0.0.0.0:8421"));
        assert_eq!(config.storage.data_dir.as_deref(), Some("/var/lib/aankh/storage"));
        assert_eq!(config.peer.bind.as_deref(), Some("0.0.0.0:8422"));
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
        assert_eq!(config.node.hub, None);
        assert_eq!(config.node.tags, Vec::<String>::new());
        assert_eq!(config.node.telemetry_interval_secs, DEFAULT_TELEMETRY_INTERVAL_SECS);
        assert_eq!(config.node.outbox.ram_bytes, DEFAULT_OUTBOX_RAM_BYTES);
        assert_eq!(config.node.outbox.group_commit_ms, DEFAULT_OUTBOX_GROUP_COMMIT_MS);
        assert_eq!(config.node.outbox.disk_bytes, DEFAULT_OUTBOX_DISK_BYTES);
        assert_eq!(config.storage.bind, None);
        assert_eq!(config.storage.data_dir, None);
        assert_eq!(config.peer.bind, None);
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

    #[test]
    fn engines_section_parses_with_defaults() {
        let text = r#"
            [node]
            storage = "sqlite"

            [[engines]]
            name = "basalt-0"

            [[engines]]
            name = "llama-attach"
            profile = "llama.cpp"
            mode = "attach"
            address = "http://127.0.0.1:8080"
            models = [{ path = "/models/qwen.gguf", alias = "qwen", gpu = 0 }]
            "#;
        let parsed = toml::from_str::<Config>(text);
        assert!(parsed.is_ok(), "parse engines section: {:?}", parsed.as_ref().err());
        let Ok(config) = parsed else { return };
        assert_eq!(config.engines.len(), 2);
        assert_eq!(config.engines[0].profile, "basalt");
        assert!(matches!(config.engines[0].mode, EngineMode::Spawn));
        assert_eq!(config.engines[1].models.len(), 1);
        assert_eq!(config.engines[1].models[0].alias.as_deref(), Some("qwen"));
        assert!(config.validate().is_ok(), "{:?}", config.validate());
    }

    #[test]
    fn validation_rejects_duplicate_and_addressless_engines() {
        let dup = r#"
            [node]
            storage = "sqlite"

            [[engines]]
            name = "same"

            [[engines]]
            name = "same"
            "#;
        let parsed = toml::from_str::<Config>(dup);
        assert!(parsed.is_ok(), "parse duplicate engines: {:?}", parsed.as_ref().err());
        let Ok(config) = parsed else { return };
        let validated = config.validate();
        assert!(matches!(validated, Err(ConfigError::DuplicateEngine { .. })), "{validated:?}");

        let noaddr = r#"
            [node]
            storage = "sqlite"

            [[engines]]
            name = "orphan"
            mode = "attach"
            "#;
        let parsed = toml::from_str::<Config>(noaddr);
        assert!(parsed.is_ok(), "parse addressless engine: {:?}", parsed.as_ref().err());
        let Ok(config) = parsed else { return };
        assert!(matches!(config.validate(), Err(ConfigError::AttachWithoutAddress { .. })));
    }

    #[test]
    fn to_spec_carries_api_key_and_models() {
        let engine = EngineConfig {
            name: "e1".to_owned(),
            profile: "basalt".to_owned(),
            mode: EngineMode::Spawn,
            executable: None,
            args: Vec::new(),
            address: None,
            ready_timeout_secs: Some(60),
            models: vec![ModelConfig {
                path: "/m.gguf".to_owned(),
                alias: None,
                gpu: Some(0),
                kv: None,
                max_context: Some(4096),
            }],
        };
        let spec = engine.to_spec(Some("sekret".to_owned()));
        assert_eq!(spec.api_key.as_deref(), Some("sekret"));
        assert_eq!(spec.ready_timeout_secs, Some(60));
        assert_eq!(spec.models[0].max_context, Some(4096));
        assert_eq!(spec.engine, "e1");
    }
}
