use std::collections::HashMap;
use std::io::ErrorKind;
use std::path::Path;
use std::path::PathBuf;

use crate::contract::EngineSpec;
use crate::contract::ModelSpec;
use aankh_protocol::telemetry::KvUsage;
use aankh_protocol::telemetry::ModelInfo;
use aankh_protocol::telemetry::ModelState;
use anyhow::Context;
use anyhow::Result;
use anyhow::bail;

use crate::shared;
use crate::shared::EngineHealth;
use crate::shared::RequestTiming;
use crate::shared::Shared;

const DEFAULT_EXECUTABLE: &str = "basalt";

pub(crate) fn generated_config(models: &[ModelSpec], port: u16) -> serde_json::Value {
    let models: Vec<serde_json::Value> = models
        .iter()
        .map(|model| {
            let mut entry = serde_json::json!({ "path": model.path });
            if let Some(alias) = &model.alias {
                entry["alias"] = serde_json::json!(alias);
            }
            if let Some(gpu) = model.gpu {
                entry["gpu"] = serde_json::json!(gpu);
            }
            if let Some(kv) = model.kv {
                entry["kv"] = serde_json::json!(kv);
            }
            if let Some(max_context) = model.max_context {
                entry["max-context"] = serde_json::json!(max_context);
            }
            entry
        })
        .collect();
    serde_json::json!({
        "version": 2,
        "models": models,
        "server": { "port": port },
    })
}

pub(crate) fn write_spawn_config(spec: &EngineSpec, engine_port: u16, private_dir: &Path) -> Result<Option<PathBuf>> {
    let config = generated_config(&spec.models, engine_port);
    let safe_engine = safe_engine_name(&spec.engine);
    for attempt in 0..16_u8 {
        let stamp = crate::contract::now_ms();
        let suffix = if attempt == 0 { String::new() } else { format!("-{attempt}") };
        let config_path = private_dir.join(format!("aankh-{safe_engine}-{}-{stamp}{suffix}.json", std::process::id()));
        match write_private_json(&config_path, &config) {
            Ok(()) => {
                if let Some(key) = &spec.api_key {
                    if key.contains(['\n', '\r']) {
                        let _ = std::fs::remove_file(&config_path);
                        bail!("basalt API key must fit on one line");
                    }
                    if let Err(error) = write_private_key(&config_path.with_extension("key"), key) {
                        let _ = std::fs::remove_file(&config_path);
                        return Err(error).context("write private engine key");
                    }
                }
                return Ok(Some(config_path));
            }
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            Err(error) => {
                return Err(error).with_context(|| format!("write generated config {}", config_path.display()));
            }
        }
    }
    bail!("could not allocate a unique generated config path for {}", spec.engine)
}

fn safe_engine_name(engine: &str) -> String {
    let cleaned: String = engine
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
                ch
            } else {
                '_'
            }
        })
        .collect();
    if cleaned.is_empty() { "engine".to_owned() } else { cleaned }
}

fn write_private_key(path: &Path, key: &str) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut file = std::fs::OpenOptions::new().create_new(true).write(true).mode(0o600).open(path)?;
    if let Err(error) = file.write_all(key.as_bytes()) {
        let _ = std::fs::remove_file(path);
        return Err(error);
    }
    Ok(())
}

fn write_private_json(path: &Path, value: &serde_json::Value) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut file = std::fs::OpenOptions::new().create_new(true).write(true).mode(0o600).open(path)?;
    file.write_all(serde_json::to_string_pretty(value)?.as_bytes())?;
    file.write_all(b"\n")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

pub(crate) fn spawn_command(spec: &EngineSpec, config_path: Option<&Path>) -> Result<tokio::process::Child> {
    let config_path = config_path.context("basalt spawn requires the generated config")?;
    shared::spawn_engine(build_command(spec, config_path), &spec.engine)
}

fn build_command(spec: &EngineSpec, config_path: &Path) -> std::process::Command {
    let mut command = shared::engine_command(spec.executable.as_deref().unwrap_or(DEFAULT_EXECUTABLE));
    command.args(&spec.args).arg("--config").arg(config_path).arg("--host").arg(shared::LOOPBACK);
    if spec.api_key.is_some() {
        command.arg("--api-key-file").arg(config_path.with_extension("key"));
    }
    command
}

pub(crate) async fn health_probe(shared: &Shared) -> EngineHealth {
    let response = shared.engine_request(reqwest::Method::GET, "/health").send().await;
    let Ok(response) = response else {
        return EngineHealth::Unreachable;
    };
    let status = response.status().as_u16();
    if status == 200 {
        return EngineHealth::Ready;
    }
    if status == 503 {
        let percent = shared::response_json::<serde_json::Value>(response)
            .await
            .ok()
            .and_then(|value| value.get("load").and_then(|load| load.get("percent")).and_then(serde_json::Value::as_f64));
        return EngineHealth::Loading(percent);
    }
    EngineHealth::Unreachable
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
    let data = value.get("data").and_then(serde_json::Value::as_array).cloned().unwrap_or_default();
    Ok(data
        .iter()
        .filter_map(|entry| {
            let name = entry.get("id")?.as_str()?.to_owned();
            let state = match entry.get("loaded").and_then(serde_json::Value::as_bool) {
                Some(true) => ModelState::Loaded,
                Some(false) => ModelState::NotLoaded,
                None => ModelState::Unknown,
            };
            Some(ModelInfo { name, state })
        })
        .collect())
}

pub(crate) async fn engine_load(shared: &Shared, model: &str) -> Result<()> {
    let response = shared
        .engine_request(reqwest::Method::POST, "/v1/load")
        .json(&serde_json::json!({ "model": model }))
        .send()
        .await
        .context("engine /v1/load")?;
    let status = response.status();
    if status.is_success() {
        Ok(())
    } else {
        anyhow::bail!("engine /v1/load returned {status}");
    }
}

pub(crate) async fn engine_unload(shared: &Shared, model: &str) -> Result<()> {
    let response = shared
        .engine_request(reqwest::Method::POST, "/v1/unload")
        .json(&serde_json::json!({ "model": model }))
        .send()
        .await
        .context("engine /v1/unload")?;
    let status = response.status();
    if status.is_success() {
        Ok(())
    } else {
        anyhow::bail!("engine /v1/unload returned {status}");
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
    match u64::try_from(slots.len()) {
        Ok(count) => (Some(count), None),
        Err(_) => (None, None),
    }
}

pub(crate) fn parse_kv(metrics: &HashMap<String, f64>) -> Option<KvUsage> {
    let used = shared::u64_from_f64(*metrics.get("basalt_kv_cache_used_tokens")?)?;
    let capacity = shared::u64_from_f64(*metrics.get("basalt_kv_cache_capacity_tokens")?)?;
    let util_pct = if capacity > 0 {
        Some(shared::rate_f64(used.min(capacity)) / shared::rate_f64(capacity) * 100.0)
    } else {
        None
    };
    Some(KvUsage {
        used_tokens: Some(used),
        capacity_tokens: Some(capacity),
        util_pct,
    })
}

pub(crate) fn extract_timing(value: &serde_json::Value, now_ms: u64) -> Option<RequestTiming> {
    let usage = value.get("usage")?;
    let timings = value.get("timings")?;
    Some(RequestTiming {
        at_ms: now_ms,
        prompt_tokens: usage.get("prompt_tokens")?.as_u64()?,
        completion_tokens: usage.get("completion_tokens")?.as_u64()?,
        prompt_ms: timings.get("prompt_ms")?.as_u64()?,
        decode_ms: timings.get("decode_ms")?.as_u64()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spawn_binds_loopback_after_operator_args() {
        let spec = EngineSpec {
            contract: crate::contract::CONTRACT_VERSION,
            profile: "basalt".to_owned(),
            mode: crate::contract::EngineMode::Spawn,
            engine: "basalt-test".to_owned(),
            executable: None,
            args: vec!["--lazy".to_owned()],
            models: Vec::new(),
            address: None,
            api_key: None,
            ready_timeout_secs: None,
        };
        let command = build_command(&spec, Path::new("/tmp/basalt.json"));
        let args: Vec<String> = command.get_args().map(|arg| arg.to_string_lossy().into_owned()).collect();
        assert_eq!(args, ["--lazy", "--config", "/tmp/basalt.json", "--host", "127.0.0.1"]);
    }

    #[test]
    fn api_key_is_in_a_private_file_not_process_arguments() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;
        let spec = EngineSpec {
            contract: crate::contract::CONTRACT_VERSION,
            profile: "basalt".to_owned(),
            mode: crate::contract::EngineMode::Spawn,
            engine: "key-test".to_owned(),
            executable: None,
            args: Vec::new(),
            models: Vec::new(),
            address: None,
            api_key: Some("secret-value".to_owned()),
            ready_timeout_secs: None,
        };
        let config = write_spawn_config(&spec, 1234, &std::env::temp_dir())?.context("missing config")?;
        let key_path = config.with_extension("key");
        let command = build_command(&spec, &config);
        let args: Vec<_> = command.get_args().collect();
        anyhow::ensure!(
            !args.iter().any(|arg| arg.to_string_lossy().contains("secret-value")),
            "API key appeared in process arguments"
        );
        anyhow::ensure!(
            args.windows(2).any(|args| args[0] == "--api-key-file" && args[1] == key_path.as_os_str()),
            "missing API key file argument"
        );
        anyhow::ensure!(std::fs::read_to_string(&key_path)? == "secret-value", "API key file content differs");
        anyhow::ensure!(
            std::fs::metadata(&key_path)?.permissions().mode().trailing_zeros() >= 6,
            "API key file is accessible to other users"
        );
        std::fs::remove_file(key_path)?;
        std::fs::remove_file(config)?;
        Ok(())
    }

    #[test]
    fn generated_config_is_version_2_with_hyphenated_max_context() {
        let models = vec![ModelSpec {
            path: "/models/qwen.gguf".to_owned(),
            alias: Some("qwen".to_owned()),
            gpu: Some(0),
            kv: Some(2048),
            max_context: Some(8192),
        }];
        let config = generated_config(&models, 39481);
        assert_eq!(config["version"], serde_json::json!(2));
        assert_eq!(config["models"][0]["path"], serde_json::json!("/models/qwen.gguf"));
        assert_eq!(config["models"][0]["alias"], serde_json::json!("qwen"));
        assert_eq!(config["models"][0]["max-context"], serde_json::json!(8192));
        assert_eq!(config["server"]["port"], serde_json::json!(39481));

        let sparse = generated_config(
            &[ModelSpec {
                path: "/m.gguf".to_owned(),
                alias: None,
                gpu: None,
                kv: None,
                max_context: None,
            }],
            1,
        );
        assert!(sparse["models"][0].get("alias").is_none());
        assert!(sparse["models"][0].get("max-context").is_none());
    }

    #[test]
    fn safe_engine_name_replaces_path_separators() {
        assert_eq!(safe_engine_name("basalt"), "basalt");
        assert_eq!(safe_engine_name("../../etc/passwd"), ".._.._etc_passwd");
        assert_eq!(safe_engine_name(""), "engine");
    }

    #[test]
    fn kv_usage_never_fabricates_from_missing_metrics() {
        assert!(parse_kv(&shared::parse_prometheus("basalt_kv_cache_used_tokens 10\n")).is_none());
        let kv = parse_kv(&shared::parse_prometheus(
            "basalt_kv_cache_used_tokens 40\nbasalt_kv_cache_capacity_tokens 80\n",
        ));
        assert!(kv.is_some(), "kv parsed from both metrics");
        let Some(kv) = kv else { return };
        assert_eq!(kv.used_tokens, Some(40));
        assert_eq!(kv.capacity_tokens, Some(80));
        let util = kv.util_pct.unwrap_or(-1.0);
        assert!((util - 50.0).abs() < 1e-9, "util was {util}");
    }

    #[test]
    fn timing_extraction_requires_usage_and_timings() {
        let now = 1_000_000;
        assert!(extract_timing(&serde_json::json!({"usage": {"prompt_tokens": 4}}), now).is_none());
        let value = serde_json::json!({
            "usage": {"prompt_tokens": 64, "completion_tokens": 128},
            "timings": {"prompt_ms": 500, "decode_ms": 1000},
        });
        let timing = extract_timing(&value, now);
        assert!(timing.is_some(), "timing extracted");
        let Some(timing) = timing else { return };
        assert_eq!(timing.at_ms, now);
        assert_eq!(timing.completion_tokens, 128);
        assert_eq!(timing.decode_ms, 1000);
    }
}
