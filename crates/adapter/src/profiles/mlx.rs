use crate::contract::EngineSpec;
use aankh_protocol::telemetry::ModelInfo;
use aankh_protocol::telemetry::ModelState;
use anyhow::Context;
use anyhow::Result;

use crate::shared;
use crate::shared::EngineHealth;
use crate::shared::Shared;

const DEFAULT_EXECUTABLE: &str = "mlx_lm.server";

pub(crate) const PINNED: &str =
    "mlx serves a startup model plus per-request model fields; a swap is a supervised restart in spawn mode or an operator action in attach mode";

pub(crate) fn spawn_command(spec: &EngineSpec, engine_port: u16) -> Result<tokio::process::Child> {
    shared::spawn_engine(build_command(spec, engine_port), &spec.engine)
}

fn build_command(spec: &EngineSpec, engine_port: u16) -> std::process::Command {
    let mut command = shared::engine_command(spec.executable.as_deref().unwrap_or(DEFAULT_EXECUTABLE));
    command.args(&spec.args);
    if let Some(path) = shared::first_model_path(spec) {
        command.arg("--model").arg(path);
    }
    command.arg("--host").arg(shared::LOOPBACK).arg("--port").arg(engine_port.to_string());
    command
}

pub(crate) async fn health_probe(shared: &Shared) -> EngineHealth {
    let response = shared.engine_request(reqwest::Method::GET, "/health").send().await;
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
                state: ModelState::Unknown,
            })
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_spec() -> EngineSpec {
        EngineSpec {
            contract: crate::contract::CONTRACT_VERSION,
            profile: "mlx".to_owned(),
            mode: crate::contract::EngineMode::Spawn,
            engine: "mlx-test".to_owned(),
            executable: None,
            args: vec!["--decode-concurrency".to_owned(), "2".to_owned()],
            models: vec![crate::contract::ModelSpec {
                path: "mlx-community/Qwen2.5-7B-4bit".to_owned(),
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
    fn spawn_uses_mlx_lm_server_with_model_and_port() {
        let command = build_command(&test_spec(), 8080);
        let args: Vec<String> = command.get_args().map(|arg| arg.to_string_lossy().into_owned()).collect();
        assert!(args.windows(2).any(|window| window == ["--host", "127.0.0.1"]), "loopback host: {args:?}");
        assert_eq!(command.get_program(), std::path::Path::new("mlx_lm.server"));
        assert!(
            args.windows(2).any(|window| window == ["--model", "mlx-community/Qwen2.5-7B-4bit"]),
            "model flag: {args:?}"
        );
        assert!(args.windows(2).any(|window| window == ["--port", "8080"]), "port flag: {args:?}");
        assert!(
            args.windows(2).any(|window| window == ["--decode-concurrency", "2"]),
            "operator args preserved: {args:?}"
        );
    }
}
