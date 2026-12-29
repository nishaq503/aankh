use crate::contract::EngineSpec;
use aankh_protocol::telemetry::ModelInfo;
use aankh_protocol::telemetry::ModelState;
use anyhow::Context;
use anyhow::Result;

use crate::shared;
use crate::shared::EngineHealth;
use crate::shared::RequestTiming;
use crate::shared::Shared;

const DEFAULT_EXECUTABLE: &str = "llama-server";

const SINGLE_MODEL: &str = "llama.cpp single-model mode has no HTTP model lifecycle; run the server in router mode or manage the process";

pub(crate) fn spawn_command(spec: &EngineSpec, engine_port: u16, socket: Option<&std::path::Path>) -> Result<tokio::process::Child> {
    shared::spawn_engine(build_command(spec, engine_port, socket), &spec.engine)
}

fn build_command(spec: &EngineSpec, engine_port: u16, socket: Option<&std::path::Path>) -> std::process::Command {
    let mut command = shared::engine_command(spec.executable.as_deref().unwrap_or(DEFAULT_EXECUTABLE));
    command.args(&spec.args);
    if let Some(path) = shared::first_model_path(spec) {
        command.arg("-m").arg(path);
    }
    if let Some(socket) = socket {
        command.arg("--host").arg(socket);
    } else {
        command.arg("--host").arg(shared::LOOPBACK).arg("--port").arg(engine_port.to_string());
    }
    if let Some(key) = &spec.api_key {
        command.env("LLAMA_API_KEY", key);
    }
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

pub(crate) async fn router_mode(shared: &Shared) -> bool {
    let Ok(response) = shared.engine_request(reqwest::Method::GET, "/models").send().await else {
        return false;
    };
    if !response.status().is_success() {
        return false;
    }
    let Ok(value) = shared::response_json::<serde_json::Value>(response).await else {
        return false;
    };
    value.get("data").and_then(serde_json::Value::as_array).is_some_and(|models| {
        models.is_empty()
            || models.iter().any(|model| {
                model
                    .get("status")
                    .and_then(|status| status.get("value"))
                    .and_then(serde_json::Value::as_str)
                    .is_some()
            })
    })
}

pub(crate) async fn engine_models(shared: &Shared) -> Result<Vec<ModelInfo>> {
    if router_mode(shared).await {
        return router_catalog(shared).await;
    }
    let served = served_ids(shared).await?;
    Ok(served
        .into_iter()
        .map(|name| ModelInfo {
            state: ModelState::Loaded,
            name,
        })
        .collect())
}

async fn router_catalog(shared: &Shared) -> Result<Vec<ModelInfo>> {
    let response = shared.engine_request(reqwest::Method::GET, "/models").send().await.context("engine /models")?;
    let status = response.status();
    let value: serde_json::Value = shared::response_json(response).await.context("engine /models body")?;
    if !status.is_success() {
        anyhow::bail!("engine /models returned {status}");
    }
    let data = value
        .get("data")
        .and_then(serde_json::Value::as_array)
        .context("engine /models carries no data catalog")?;
    Ok(data
        .iter()
        .filter_map(|entry| {
            let name = entry.get("id")?.as_str()?.to_owned();
            let state = match entry.get("status").and_then(|status| status.get("value")).and_then(serde_json::Value::as_str) {
                Some("loaded" | "sleeping") => ModelState::Loaded,
                Some("loading" | "downloading") => ModelState::Loading,
                _ => ModelState::NotLoaded,
            };
            Some(ModelInfo { name, state })
        })
        .collect())
}

async fn served_ids(shared: &Shared) -> Result<Vec<String>> {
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
        .filter_map(|entry| entry.get("id").and_then(serde_json::Value::as_str).map(str::to_owned))
        .collect())
}

pub(crate) async fn load_supported(shared: &Shared) -> Result<(), String> {
    if router_mode(shared).await { Ok(()) } else { Err(SINGLE_MODEL.to_owned()) }
}

pub(crate) async fn engine_load(shared: &Shared, model: &str) -> Result<()> {
    router_control(shared, "/models/load", model).await
}

pub(crate) async fn engine_unload(shared: &Shared, model: &str) -> Result<()> {
    router_control(shared, "/models/unload", model).await
}

async fn router_control(shared: &Shared, path: &str, model: &str) -> Result<()> {
    let response = shared
        .engine_request(reqwest::Method::POST, path)
        .json(&serde_json::json!({ "model": model }))
        .send()
        .await
        .with_context(|| format!("engine {path}"))?;
    let status = response.status();
    if status.is_success() {
        Ok(())
    } else {
        anyhow::bail!("engine {path} returned {status}");
    }
}

pub(crate) async fn request_counts(shared: &Shared) -> (Option<u64>, Option<u64>) {
    let Ok(response) = shared.engine_request(reqwest::Method::GET, "/slots").send().await else {
        return (None, None);
    };
    let status = response.status();
    let Ok(value) = shared::response_json(response).await else {
        return (None, None);
    };
    if !status.is_success() {
        return (None, None);
    }
    let slots = match value {
        serde_json::Value::Array(slots) => slots,
        serde_json::Value::Object(_) => value.get("slots").and_then(serde_json::Value::as_array).cloned().unwrap_or_default(),
        _ => Vec::new(),
    };
    let processing = slots
        .iter()
        .filter(|slot| slot.get("is_processing").and_then(serde_json::Value::as_bool) == Some(true))
        .count();
    match u64::try_from(processing) {
        Ok(count) => (Some(count), None),
        Err(_) => (None, None),
    }
}

pub(crate) fn extract_timing(value: &serde_json::Value, now_ms: u64) -> Option<RequestTiming> {
    let timings = value.get("timings")?;
    Some(RequestTiming {
        at_ms: now_ms,
        prompt_tokens: timings.get("prompt_n")?.as_u64()?,
        prompt_ms: timings.get("prompt_ms")?.as_u64()?,
        completion_tokens: timings.get("predicted_n")?.as_u64()?,
        decode_ms: timings.get("predicted_ms")?.as_u64()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_spec(models: Vec<crate::contract::ModelSpec>, api_key: Option<&str>) -> EngineSpec {
        EngineSpec {
            contract: crate::contract::CONTRACT_VERSION,
            profile: "llama.cpp".to_owned(),
            mode: crate::contract::EngineMode::Spawn,
            engine: "llama-test".to_owned(),
            executable: None,
            args: vec!["--ctx-size".to_owned(), "4096".to_owned()],
            models,
            address: None,
            api_key: api_key.map(str::to_owned),
            ready_timeout_secs: None,
        }
    }

    fn model(path: &str) -> crate::contract::ModelSpec {
        crate::contract::ModelSpec {
            path: path.to_owned(),
            alias: None,
            gpu: None,
            kv: None,
            max_context: None,
        }
    }

    #[test]
    fn spawn_injects_model_port_and_api_key_flags() {
        let command = build_command(
            &test_spec(vec![model("/models/qwen.gguf")], Some("sekret")),
            8080,
            Some(std::path::Path::new("/tmp/private/engine.sock")),
        );
        let args: Vec<String> = command.get_args().map(|arg| arg.to_string_lossy().into_owned()).collect();
        assert!(args.windows(2).any(|window| window == ["--host", "/tmp/private/engine.sock"]));
        assert_eq!(command.get_program(), std::path::Path::new("llama-server"));
        assert!(args.windows(2).any(|window| window == ["-m", "/models/qwen.gguf"]), "model flag: {args:?}");
        assert!(!args.iter().any(|arg| arg.contains("sekret")));
        assert!(
            command
                .get_envs()
                .any(|(name, value)| name == "LLAMA_API_KEY" && value.is_some_and(|value| value == "sekret"))
        );
        assert!(
            args.windows(2).any(|window| window == ["--ctx-size", "4096"]),
            "operator args preserved: {args:?}"
        );
    }

    #[test]
    fn spawn_without_models_omits_model_flag() {
        let command = build_command(&test_spec(Vec::new(), None), 8080, Some(std::path::Path::new("/tmp/private/engine.sock")));
        let args: Vec<String> = command.get_args().map(|arg| arg.to_string_lossy().into_owned()).collect();
        assert!(!args.contains(&"-m".to_owned()), "no model flag without models: {args:?}");
        assert!(!args.contains(&"--api-key".to_owned()), "no key flag without a key: {args:?}");
    }

    #[test]
    fn native_timings_shape_extracts_decode_rate() {
        let now = 5_000;
        assert!(extract_timing(&serde_json::json!({"timings": {"prompt_ms": 10}}), now).is_none());
        let value = serde_json::json!({
            "timings": {"prompt_n": 64, "prompt_ms": 500, "predicted_n": 128, "predicted_ms": 1000},
        });
        let timing = extract_timing(&value, now);
        assert!(timing.is_some(), "native timings extracted");
        let Some(timing) = timing else { return };
        assert_eq!(timing.prompt_tokens, 64);
        assert_eq!(timing.completion_tokens, 128);
        assert_eq!(timing.decode_ms, 1000);
    }
}
