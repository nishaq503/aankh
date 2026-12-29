use serde::Deserialize;
use serde::Serialize;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OsSnapshot {
    pub taken_at_ms: u64,
    pub cpu_pct: Option<f64>,
    pub mem_total_bytes: Option<u64>,
    pub mem_used_bytes: Option<u64>,
    pub swap_total_bytes: Option<u64>,
    pub swap_used_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_pressure: Option<MemoryPressure>,
    pub gpus: Vec<GpuSnapshot>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryPressure {
    Normal,
    Warning,
    Critical,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GpuSnapshot {
    pub index: u32,
    pub name: String,
    pub util_pct: Option<f64>,
    pub mem_used_bytes: Option<u64>,
    pub mem_total_bytes: Option<u64>,
    pub power_watts: Option<f64>,
    pub temp_c: Option<f64>,
    pub pcie_gen: Option<u32>,
    pub pcie_width: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelState {
    Loaded,
    NotLoaded,
    Loading,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelInfo {
    pub name: String,
    pub state: ModelState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Liveness {
    Up,
    Down,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Readiness {
    Ready,
    Loading,
    Down,
}

pub const REASON_ENGINE_UNREACHABLE: &str = "engine_unreachable";
pub const REASON_ENGINE_DEAD: &str = "engine_dead";
pub const REASON_SPAWN_FAILED_PERMANENT: &str = "spawn_failed_permanent";
pub const REASON_READY_TIMEOUT: &str = "ready_timeout";
pub const REASON_LOADING: &str = "loading";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthRecord {
    pub liveness: Liveness,
    pub readiness: Readiness,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<serde_json::Value>,
}

impl HealthRecord {
    pub fn ready() -> Self {
        Self {
            liveness: Liveness::Up,
            readiness: Readiness::Ready,
            reason: None,
            detail: None,
        }
    }

    pub fn down(reason: &str) -> Self {
        Self {
            liveness: Liveness::Up,
            readiness: Readiness::Down,
            reason: Some(reason.to_owned()),
            detail: None,
        }
    }

    pub fn loading(percent: Option<f64>) -> Self {
        Self {
            liveness: Liveness::Up,
            readiness: Readiness::Loading,
            reason: Some(REASON_LOADING.to_owned()),
            detail: percent.map(|p| serde_json::json!({ "load_percent": p })),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct KvUsage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capacity_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub util_pct: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EngineRecord {
    pub engine: String,
    pub profile: String,
    pub captured_at_ms: u64,
    pub health: HealthRecord,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requests_running: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requests_waiting: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kv: Option<KvUsage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decode_tok_per_sec: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_tok_per_sec: Option<f64>,
    pub models: Vec<ModelInfo>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SamplePayload {
    pub taken_at_ms: u64,
    pub os: OsSnapshot,
    pub engines: Vec<EngineRecord>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HighWaterMark {
    pub node_id: String,
    pub scope: String,
    pub metric: String,
    pub value: f64,
    pub ts_ms: u64,
}
