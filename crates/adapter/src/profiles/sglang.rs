use std::collections::HashMap;

use crate::contract::EngineSpec;
use aankh_protocol::telemetry::KvUsage;
use aankh_protocol::telemetry::ModelInfo;
use aankh_protocol::telemetry::ModelState;
use anyhow::Context;
use anyhow::Result;

use crate::shared;
use crate::shared::EngineHealth;
use crate::shared::Shared;

pub(crate) const PINNED: &str = "sglang fixes the model at startup; a swap is a supervised restart in spawn mode or an operator action in attach mode";

pub(crate) fn spawn_command(spec: &EngineSpec, engine_port: u16) -> Result<tokio::process::Child> {
    let executable = spec
        .executable
        .as_deref()
        .context("sglang spawn requires an executable (for example python3 with -m sglang.launch_server in args)")?;
    shared::spawn_engine(build_command(spec, executable, engine_port), &spec.engine)
}

fn build_command(spec: &EngineSpec, executable: &str, engine_port: u16) -> std::process::Command {
    let mut command = shared::engine_command(executable);
    command.args(&spec.args);
    if let Some(path) = shared::first_model_path(spec) {
        command.arg("--model-path").arg(path);
    }
    command.arg("--host").arg(shared::LOOPBACK).arg("--port").arg(engine_port.to_string());
    if let Some(key) = &spec.api_key {
        command.arg("--api-key").arg(key);
    }
    command
}

pub(crate) async fn health_probe(shared: &Shared) -> EngineHealth {
    let response = shared.engine_request(reqwest::Method::GET, "/health_generate").send().await;
    let Ok(response) = response else {
        return EngineHealth::Unreachable;
    };
    match response.status().as_u16() {
        200 => EngineHealth::Ready,
        503 => EngineHealth::Loading(None),
        _ => EngineHealth::Unreachable,
    }
}

pub(crate) async fn engine_models(shared: &Shared) -> Result<Vec<ModelInfo>> {
    let response = shared
        .engine_request(reqwest::Method::GET, "/v1/models")
        .send()
        .await
        .context("engine /v1/models")?;
    let status = response.status();
    let value: serde_json::Value = shared::response_json(response).await.context("engine /v1/models body")?;
    if !status.is_success() {
        anyhow::bail!("engine /v1/models returned {status}");
    }
    Ok(value
        .get("data")
        .and_then(serde_json::Value::as_array)
        .cloned()
        .unwrap_or_default()
        .iter()
        .filter_map(|entry| {
            let name = entry.get("id")?.as_str()?.to_owned();
            Some(ModelInfo {
                name,
                state: ModelState::Loaded,
            })
        })
        .collect())
}

pub(crate) fn parse_kv(metrics: &HashMap<String, f64>) -> Option<KvUsage> {
    let usage = metrics.get("sglang:token_usage")?;
    if !usage.is_finite() || *usage < 0.0 {
        return None;
    }
    Some(KvUsage {
        used_tokens: None,
        capacity_tokens: None,
        util_pct: Some(*usage * 100.0),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_spec(executable: Option<&str>) -> EngineSpec {
        EngineSpec {
            contract: crate::contract::CONTRACT_VERSION,
            profile: "sglang".to_owned(),
            mode: crate::contract::EngineMode::Spawn,
            engine: "sglang-test".to_owned(),
            executable: executable.map(str::to_owned),
            args: vec!["-m".to_owned(), "sglang.launch_server".to_owned()],
            models: vec![crate::contract::ModelSpec {
                path: "/models/qwen.gguf".to_owned(),
                alias: None,
                gpu: None,
                kv: None,
                max_context: None,
            }],
            address: None,
            api_key: None,
            ready_timeout_secs: None,
        }
    }

    #[test]
    fn spawn_requires_an_executable() {
        let spawned = spawn_command(&test_spec(None), 8000);
        assert!(spawned.is_err(), "missing executable is refused");
    }

    #[test]
    fn spawn_injects_model_path_port_and_operator_args() {
        let command = build_command(&test_spec(Some("python3")), "python3", 30000);
        let args: Vec<String> = command.get_args().map(|arg| arg.to_string_lossy().into_owned()).collect();
        assert!(args.windows(2).any(|window| window == ["--host", "127.0.0.1"]), "loopback host: {args:?}");
        assert_eq!(command.get_program(), std::path::Path::new("python3"));
        assert!(
            args.windows(2).any(|window| window == ["-m", "sglang.launch_server"]),
            "operator args preserved: {args:?}"
        );
        assert!(
            args.windows(2).any(|window| window == ["--model-path", "/models/qwen.gguf"]),
            "model path flag: {args:?}"
        );
        assert!(args.windows(2).any(|window| window == ["--port", "30000"]), "port flag: {args:?}");
    }

    #[test]
    fn token_usage_ratio_becomes_utilization_percent() {
        let metrics = HashMap::from([("sglang:token_usage".to_owned(), 0.25)]);
        let kv = parse_kv(&metrics);
        assert!(kv.is_some(), "ratio parsed");
        let Some(kv) = kv else { return };
        assert!(kv.used_tokens.is_none(), "bytes are never fabricated");
        let util = kv.util_pct.unwrap_or(-1.0);
        assert!((util - 25.0).abs() < 1e-9, "util was {util}");
        assert!(parse_kv(&HashMap::new()).is_none(), "missing gauge is refused");
    }
}
