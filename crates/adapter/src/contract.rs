use serde::Deserialize;
use serde::Serialize;

pub const CONTRACT_VERSION: u32 = 1;

pub const TOKEN_ENV: &str = "AANKH_ADAPTER_TOKEN";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EngineMode {
    Spawn,
    Attach,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelSpec {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kv: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_context: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineSpec {
    pub contract: u32,
    pub profile: String,
    pub mode: EngineMode,
    pub engine: String,
    #[serde(default)]
    pub executable: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub models: Vec<ModelSpec>,
    #[serde(default)]
    pub address: Option<String>,
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub ready_timeout_secs: Option<u64>,
}

impl EngineSpec {
    pub fn validate(&self) -> Result<(), SpecError> {
        if self.contract != CONTRACT_VERSION {
            return Err(SpecError::ContractMismatch {
                expected: CONTRACT_VERSION,
                found: self.contract,
            });
        }
        if self.engine.trim().is_empty() {
            return Err(SpecError::MissingEngineName);
        }
        match self.mode {
            EngineMode::Spawn => {}
            EngineMode::Attach => {
                if self.address.as_deref().unwrap_or("").trim().is_empty() {
                    return Err(SpecError::AttachWithoutAddress);
                }
            }
        }
        Ok(())
    }

    pub fn ready_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.ready_timeout_secs.unwrap_or(300))
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum SpecError {
    #[error("spec contract version {found}, adapter speaks {expected}")]
    ContractMismatch { expected: u32, found: u32 },
    #[error("spec is missing the engine name")]
    MissingEngineName,
    #[error("attach-mode spec is missing the engine address")]
    AttachWithoutAddress,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Handshake {
    pub contract: u32,
    pub profile: String,
    pub mode: EngineMode,
    pub engine: String,
    pub pid: u32,
    pub engine_pid: Option<u32>,
    pub port: u16,
    pub engine_port: Option<u16>,
    pub models: Vec<ModelInfo>,
    pub capabilities: Vec<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum HandshakeError {
    #[error("handshake line is not valid JSON: {0}")]
    BadJson(#[source] serde_json::Error),
    #[error("adapter contract version {found}, supervisor speaks {expected}")]
    ContractMismatch { expected: u32, found: u32 },
}

impl Handshake {
    pub fn parse(line: &str) -> Result<Self, HandshakeError> {
        let handshake: Self = serde_json::from_str(line).map_err(HandshakeError::BadJson)?;
        if handshake.contract != CONTRACT_VERSION {
            return Err(HandshakeError::ContractMismatch {
                expected: CONTRACT_VERSION,
                found: handshake.contract,
            });
        }
        Ok(handshake)
    }

    pub fn to_line(&self) -> serde_json::Result<String> {
        let mut json = serde_json::to_string(self)?;
        json.push('\n');
        Ok(json)
    }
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
pub struct DiagnosticsReport {
    pub tail: Vec<String>,
    pub last_exit: Option<ExitInfo>,
    pub fault_class: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExitInfo {
    pub code: Option<i32>,
    pub signal: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OperationAccepted {
    pub operation_id: String,
    pub model: String,
    pub resolved: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum AdapterEvent {
    StatusChange {
        model: String,
        state: ModelState,
        detail: Option<String>,
    },
    Progress {
        model: String,
        percent: Option<f64>,
        stage: Option<String>,
    },
    Fault {
        model: Option<String>,
        class: String,
        detail: String,
    },
}

pub const REQUEST_ID_HEADER: &str = "x-aankh-request-id";

pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handshake_parse_gates_on_contract_version() {
        let mut line = serde_json::json!({
            "contract": CONTRACT_VERSION,
            "profile": "basalt",
            "mode": "attach",
            "engine": "e1",
            "pid": 4242,
            "engine_pid": null,
            "port": 39481,
            "engine_port": null,
            "models": [],
            "capabilities": ["passthrough"],
        });
        let parsed = Handshake::parse(&line.to_string());
        assert!(parsed.is_ok(), "{parsed:?}");
        let Ok(handshake) = parsed else { return };
        assert_eq!(handshake.port, 39481);
        assert_eq!(handshake.engine_pid, None);

        line["contract"] = serde_json::json!(999);
        let rejected = Handshake::parse(&line.to_string());
        assert!(rejected.is_err());
        let Err(error) = rejected else { return };
        assert!(matches!(error, HandshakeError::ContractMismatch { expected: 1, found: 999 }));
    }

    #[test]
    fn spec_validation_requires_address_for_attach() {
        let base = serde_json::json!({
            "contract": CONTRACT_VERSION,
            "profile": "basalt",
            "mode": "attach",
            "engine": "e1",
        });
        let mut value = base.clone();
        value["mode"] = serde_json::json!("attach");
        let deserialized = serde_json::from_value::<EngineSpec>(value);
        assert!(
            deserialized.is_ok(),
            "deserialize attach spec without address: {:?}",
            deserialized.as_ref().err()
        );
        let Ok(spec) = deserialized else { return };
        assert!(matches!(spec.validate(), Err(SpecError::AttachWithoutAddress)));

        let mut value = base;
        value["address"] = serde_json::json!("http://127.0.0.1:8080");
        let deserialized = serde_json::from_value::<EngineSpec>(value);
        assert!(deserialized.is_ok(), "deserialize attach spec with address: {:?}", deserialized.as_ref().err());
        let Ok(spec) = deserialized else { return };
        assert!(spec.validate().is_ok(), "{:?}", spec.validate());
    }
}
