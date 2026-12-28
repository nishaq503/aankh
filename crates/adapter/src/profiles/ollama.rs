use crate::contract::EngineSpec;
use aankh_protocol::telemetry::ModelInfo;
use aankh_protocol::telemetry::ModelState;
use anyhow::Context;
use anyhow::Result;

use crate::shared;
use crate::shared::EngineHealth;
use crate::shared::Shared;

const DEFAULT_EXECUTABLE: &str = "ollama";

const KEEP_ALIVE: &str = "5m";

pub(crate) fn spawn_command(spec: &EngineSpec, engine_port: u16) -> Result<tokio::process::Child> {
    shared::spawn_engine(build_command(spec, engine_port), &spec.engine)
}

fn build_command(spec: &EngineSpec, engine_port: u16) -> std::process::Command {
    let mut command = shared::engine_command(spec.executable.as_deref().unwrap_or(DEFAULT_EXECUTABLE));
    command.arg("serve").args(&spec.args).env("OLLAMA_HOST", format!("127.0.0.1:{engine_port}"));
    command
}

pub(crate) async fn health_probe(shared: &Shared) -> EngineHealth {
    let response = shared.engine_request(reqwest::Method::GET, "/api/version").send().await;
    match response {
        Ok(response) if response.status().is_success() => EngineHealth::Ready,
        _ => EngineHealth::Unreachable,
    }
}

pub(crate) async fn engine_models(shared: &Shared) -> Result<Vec<ModelInfo>> {
    let response = shared
        .engine_request(reqwest::Method::GET, "/api/tags")
        .send()
        .await
        .context("engine /api/tags")?;
    let status = response.status();
    let value: serde_json::Value = shared::response_json(response).await.context("engine /api/tags body")?;
    if !status.is_success() {
        anyhow::bail!("engine /api/tags returned {status}");
    }
    let mut rows: Vec<ModelInfo> = value
        .get("models")
        .and_then(serde_json::Value::as_array)
        .cloned()
        .unwrap_or_default()
        .iter()
        .filter_map(|entry| {
            let name = entry.get("name")?.as_str()?.to_owned();
            Some(ModelInfo {
                name,
                state: ModelState::NotLoaded,
            })
        })
        .collect();

    if let Ok(running) = running_models(shared).await {
        for row in &mut rows {
            if running.iter().any(|name| name == &row.name) {
                row.state = ModelState::Loaded;
            }
        }
    }
    Ok(rows)
}

async fn running_models(shared: &Shared) -> Result<Vec<String>> {
    let response = shared.engine_request(reqwest::Method::GET, "/api/ps").send().await.context("engine /api/ps")?;
    let status = response.status();
    let value: serde_json::Value = shared::response_json(response).await.context("engine /api/ps body")?;
    if !status.is_success() {
        anyhow::bail!("engine /api/ps returned {status}");
    }
    Ok(value
        .get("models")
        .and_then(serde_json::Value::as_array)
        .cloned()
        .unwrap_or_default()
        .iter()
        .filter_map(|entry| entry.get("name").and_then(serde_json::Value::as_str).map(str::to_owned))
        .collect())
}

pub(crate) async fn engine_load(shared: &Shared, model: &str) -> Result<()> {
    generate(shared, model, serde_json::json!(KEEP_ALIVE)).await
}

pub(crate) async fn engine_unload(shared: &Shared, model: &str) -> Result<()> {
    generate(shared, model, serde_json::json!(0)).await
}

async fn generate(shared: &Shared, model: &str, keep_alive: serde_json::Value) -> Result<()> {
    let body = serde_json::json!({
        "model": model,
        "prompt": "",
        "stream": false,
        "keep_alive": keep_alive,
    });
    let response = shared
        .engine_work_request(reqwest::Method::POST, "/api/generate")
        .json(&body)
        .send()
        .await
        .context("engine /api/generate")?;
    let status = response.status();
    if status.is_success() {
        Ok(())
    } else {
        anyhow::bail!("engine /api/generate returned {status}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_spec(executable: Option<&str>) -> EngineSpec {
        EngineSpec {
            contract: crate::contract::CONTRACT_VERSION,
            profile: "ollama".to_owned(),
            mode: crate::contract::EngineMode::Spawn,
            engine: "ollama-test".to_owned(),
            executable: executable.map(str::to_owned),
            args: vec!["--extra".to_owned()],
            models: Vec::new(),
            address: None,
            api_key: None,
            ready_timeout_secs: None,
        }
    }

    #[test]
    fn spawn_uses_default_executable_and_host_env() {
        let command = build_command(&test_spec(None), 8423);
        assert_eq!(command.get_program(), std::path::Path::new("ollama"));
        assert_eq!(command.get_args().next(), Some(std::ffi::OsStr::new("serve")));
        let host = command
            .get_envs()
            .find(|(key, _)| *key == std::ffi::OsStr::new("OLLAMA_HOST"))
            .and_then(|(_, value)| value);
        assert_eq!(host, Some(std::ffi::OsStr::new("127.0.0.1:8423")), "OLLAMA_HOST env carries the allocated port");
    }

    #[test]
    fn spawn_honours_explicit_executable_and_args() {
        let command = build_command(&test_spec(Some("/usr/local/bin/ollama")), 1);
        assert_eq!(command.get_program(), std::path::Path::new("/usr/local/bin/ollama"));
        assert!(command.get_args().any(|arg| arg == "--extra"));
    }
}
