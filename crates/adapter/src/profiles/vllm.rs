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

const DEFAULT_EXECUTABLE: &str = "vllm";

pub(crate) const PINNED: &str = "vllm fixes the model at startup; a swap is a supervised restart in spawn mode or an operator action in attach mode";

pub(crate) fn spawn_command(spec: &EngineSpec, engine_port: u16, socket: Option<&std::path::Path>) -> Result<tokio::process::Child> {
    shared::spawn_engine(build_command(spec, engine_port, socket), &spec.engine)
}

fn build_command(spec: &EngineSpec, engine_port: u16, socket: Option<&std::path::Path>) -> std::process::Command {
    let mut command = shared::engine_command(spec.executable.as_deref().unwrap_or(DEFAULT_EXECUTABLE));
    command.args(&spec.args).arg("serve");
    if let Some(path) = shared::first_model_path(spec) {
        command.arg("--model").arg(path);
    }
    if let Some(socket) = socket {
        command.arg("--uds").arg(socket);
    } else {
        command.arg("--host").arg(shared::LOOPBACK).arg("--port").arg(engine_port.to_string());
    }
    if let Some(key) = &spec.api_key {
        command.env("VLLM_API_KEY", key);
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
        503 => {
            let body = shared::response_bytes(response).await.unwrap_or_default();
            let body = String::from_utf8_lossy(&body);
            if body.contains("engine_dead") {
                EngineHealth::Unreachable
            } else {
                EngineHealth::Loading(None)
            }
        }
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

pub(crate) fn request_counts(metrics: &HashMap<String, f64>) -> (Option<u64>, Option<u64>) {
    let running = metrics.get("vllm:num_requests_running").and_then(|value| shared::u64_from_f64(*value));
    let waiting = metrics.get("vllm:num_requests_waiting").and_then(|value| shared::u64_from_f64(*value));
    (running, waiting)
}

pub(crate) fn parse_kv(metrics: &HashMap<String, f64>) -> Option<KvUsage> {
    let usage = metrics.get("vllm:kv_cache_usage_perc")?;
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

    fn test_spec() -> EngineSpec {
        EngineSpec {
            contract: crate::contract::CONTRACT_VERSION,
            profile: "vllm".to_owned(),
            mode: crate::contract::EngineMode::Spawn,
            engine: "vllm-test".to_owned(),
            executable: None,
            args: vec!["--tensor-parallel-size".to_owned(), "2".to_owned()],
            models: vec![crate::contract::ModelSpec {
                path: "/models/qwen.gguf".to_owned(),
                alias: None,
                gpu: None,
                kv: None,
                max_context: None,
            }],
            address: None,
            api_key: Some("sekret".to_owned()),
            ready_timeout_secs: None,
        }
    }

    #[test]
    fn spawn_uses_the_serve_subcommand_with_model_and_port() {
        let command = build_command(&test_spec(), 8000, Some(std::path::Path::new("/tmp/private/engine.sock")));
        let args: Vec<String> = command.get_args().map(|arg| arg.to_string_lossy().into_owned()).collect();
        assert!(args.windows(2).any(|window| window == ["--uds", "/tmp/private/engine.sock"]));
        assert_eq!(command.get_program(), std::path::Path::new("vllm"));
        let serve = args.iter().position(|arg| arg == "serve");
        assert!(serve.is_some(), "serve subcommand injected: {args:?}");
        let Some(serve) = serve else { return };
        let operator = args.iter().position(|arg| arg == "--tensor-parallel-size");
        assert!(operator.is_some_and(|pos| pos < serve), "operator args precede serve: {args:?}");
        assert!(
            args.windows(2).any(|window| window == ["serve", "--model"]),
            "serve subcommand injected: {args:?}"
        );
        assert!(args.windows(2).any(|window| window == ["--model", "/models/qwen.gguf"]), "model flag: {args:?}");
        assert!(!args.iter().any(|arg| arg.contains("sekret")));
        assert!(
            command
                .get_envs()
                .any(|(name, value)| name == "VLLM_API_KEY" && value.is_some_and(|value| value == "sekret"))
        );
    }

    #[test]
    fn kv_ratio_becomes_utilization_percent() {
        let metrics = HashMap::from([("vllm:kv_cache_usage_perc".to_owned(), 0.42)]);
        let kv = parse_kv(&metrics);
        assert!(kv.is_some(), "ratio parsed");
        let Some(kv) = kv else { return };
        assert!(kv.used_tokens.is_none(), "bytes are never fabricated");
        let util = kv.util_pct.unwrap_or(-1.0);
        assert!((util - 42.0).abs() < 1e-9, "util was {util}");

        let negative = HashMap::from([("vllm:kv_cache_usage_perc".to_owned(), -1.0)]);
        assert!(parse_kv(&negative).is_none(), "negative ratios are refused");
        assert!(parse_kv(&HashMap::new()).is_none(), "missing gauge is refused");
    }

    #[test]
    fn request_counts_come_from_prometheus_gauges() {
        let metrics = HashMap::from([("vllm:num_requests_running".to_owned(), 3.0), ("vllm:num_requests_waiting".to_owned(), 7.0)]);
        let (running, waiting) = request_counts(&metrics);
        assert_eq!(running, Some(3));
        assert_eq!(waiting, Some(7));
        let (running, waiting) = request_counts(&HashMap::new());
        assert!(running.is_none() && waiting.is_none());
    }
}
