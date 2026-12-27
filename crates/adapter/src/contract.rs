use std::net::IpAddr;
use std::path::Path;

use aankh_protocol::telemetry::ModelInfo;
use aankh_protocol::telemetry::ModelState;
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EngineProfile {
    Basalt,
    Ollama,
    LlamaCpp,
    Vllm,
    Sglang,
    LmStudio,
    Mlx,
    Generic,
}

impl EngineProfile {
    pub const ALL: [EngineProfile; 8] = [
        EngineProfile::Basalt,
        EngineProfile::Ollama,
        EngineProfile::LlamaCpp,
        EngineProfile::Vllm,
        EngineProfile::Sglang,
        EngineProfile::LmStudio,
        EngineProfile::Mlx,
        EngineProfile::Generic,
    ];

    pub fn name(self) -> &'static str {
        match self {
            EngineProfile::Basalt => "basalt",
            EngineProfile::Ollama => "ollama",
            EngineProfile::LlamaCpp => "llama.cpp",
            EngineProfile::Vllm => "vllm",
            EngineProfile::Sglang => "sglang",
            EngineProfile::LmStudio => "lmstudio",
            EngineProfile::Mlx => "mlx",
            EngineProfile::Generic => "generic",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        EngineProfile::ALL.into_iter().find(|profile| profile.name() == name)
    }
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
                let address = self.address.as_deref().unwrap_or("").trim();
                if address.is_empty() {
                    return Err(SpecError::AttachWithoutAddress);
                }
                validate_attach_address(address)?;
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
    #[error("attach-mode engine address is not a valid URL")]
    AttachAddressInvalid,
    #[error("attach-mode engine address must use http://, https://, or unix://")]
    AttachAddressScheme,
    #[error("attach-mode engine address must target localhost or a loopback IP")]
    AttachAddressNotLoopback,
}

fn validate_attach_address(address: &str) -> Result<(), SpecError> {
    if let Some(path) = address.strip_prefix("unix://") {
        if !Path::new(path).is_absolute() || path.contains(['?', '#', '\0']) || path == "/" {
            return Err(SpecError::AttachAddressInvalid);
        }
        return Ok(());
    }
    let url = reqwest::Url::parse(address).map_err(|_| SpecError::AttachAddressInvalid)?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(SpecError::AttachAddressScheme);
    }
    let host = url.host_str().ok_or(SpecError::AttachAddressInvalid)?;
    if host.eq_ignore_ascii_case("localhost") || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback()) {
        return Ok(());
    }
    Err(SpecError::AttachAddressNotLoopback)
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
        value["address"] = serde_json::json!("unix:///tmp/private/engine.sock");
        let deserialized = serde_json::from_value::<EngineSpec>(value);
        assert!(deserialized.is_ok(), "deserialize attach spec with address: {:?}", deserialized.as_ref().err());
        let Ok(spec) = deserialized else { return };
        assert!(spec.validate().is_ok(), "{:?}", spec.validate());
    }

    #[test]
    fn spec_validation_rejects_non_loopback_attach_targets() {
        let value = serde_json::json!({
            "contract": CONTRACT_VERSION,
            "profile": "basalt",
            "mode": "attach",
            "engine": "e1",
            "address": "http://10.0.0.5:8080"
        });
        let deserialized = serde_json::from_value::<EngineSpec>(value);
        assert!(deserialized.is_ok(), "deserialize attach spec: {:?}", deserialized.as_ref().err());
        let Ok(spec) = deserialized else { return };
        assert!(matches!(spec.validate(), Err(SpecError::AttachAddressNotLoopback)));
    }

    #[test]
    fn spec_validation_rejects_non_http_attach_schemes() {
        let value = serde_json::json!({
            "contract": CONTRACT_VERSION,
            "profile": "basalt",
            "mode": "attach",
            "engine": "e1",
            "address": "file:///tmp/engine.sock"
        });
        let deserialized = serde_json::from_value::<EngineSpec>(value);
        assert!(deserialized.is_ok(), "deserialize attach spec: {:?}", deserialized.as_ref().err());
        let Ok(spec) = deserialized else { return };
        assert!(matches!(spec.validate(), Err(SpecError::AttachAddressScheme)));
    }
}
