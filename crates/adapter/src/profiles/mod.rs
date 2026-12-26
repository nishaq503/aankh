use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;

use aankh_protocol::telemetry::KvUsage;
use aankh_protocol::telemetry::ModelInfo;
use adapter::contract::EngineMode;
use adapter::contract::EngineProfile;
use adapter::contract::EngineSpec;
use anyhow::Result;

use crate::shared::EngineHealth;
use crate::shared::RequestTiming;
use crate::shared::Shared;

pub mod basalt;
pub mod generic;
pub mod llama_cpp;
pub mod lm_studio;
pub mod mlx;
pub mod ollama;
pub mod sglang;
pub mod vllm;

pub(crate) fn capabilities(profile: EngineProfile, mode: EngineMode, router: bool) -> Vec<String> {
    let mut caps = vec!["passthrough".to_owned(), "abort".to_owned(), "diagnostics".to_owned()];
    match profile {
        EngineProfile::Basalt | EngineProfile::Ollama | EngineProfile::LmStudio => {
            caps.push("async_load".to_owned());
            caps.push("unload".to_owned());
        }
        EngineProfile::LlamaCpp if mode == EngineMode::Attach && router => {
            caps.push("async_load".to_owned());
            caps.push("unload".to_owned());
        }
        _ => caps.push("pinned".to_owned()),
    }
    if mode == EngineMode::Spawn {
        caps.push("restart_spawned".to_owned());
    }
    caps
}

pub(crate) async fn router_mode(profile: EngineProfile, shared: &Shared) -> bool {
    match profile {
        EngineProfile::LlamaCpp => llama_cpp::router_mode(shared).await,
        _ => false,
    }
}

pub(crate) async fn health_probe(profile: EngineProfile, shared: &Shared) -> EngineHealth {
    match profile {
        EngineProfile::Basalt => basalt::health_probe(shared).await,
        EngineProfile::Ollama => ollama::health_probe(shared).await,
        EngineProfile::LlamaCpp => llama_cpp::health_probe(shared).await,
        EngineProfile::Vllm => vllm::health_probe(shared).await,
        EngineProfile::Sglang => sglang::health_probe(shared).await,
        EngineProfile::LmStudio => lm_studio::health_probe(shared).await,
        EngineProfile::Mlx => mlx::health_probe(shared).await,
        EngineProfile::Generic => generic::health_probe(shared).await,
    }
}

pub(crate) async fn engine_models(profile: EngineProfile, shared: &Shared) -> Result<Vec<ModelInfo>> {
    match profile {
        EngineProfile::Basalt => basalt::engine_models(shared).await,
        EngineProfile::Ollama => ollama::engine_models(shared).await,
        EngineProfile::LlamaCpp => llama_cpp::engine_models(shared).await,
        EngineProfile::Vllm => vllm::engine_models(shared).await,
        EngineProfile::Sglang => sglang::engine_models(shared).await,
        EngineProfile::LmStudio => lm_studio::engine_models(shared).await,
        EngineProfile::Mlx => mlx::engine_models(shared).await,
        EngineProfile::Generic => generic::engine_models(shared).await,
    }
}

pub(crate) async fn load_supported(profile: EngineProfile, shared: &Shared) -> Result<(), String> {
    match profile {
        EngineProfile::Basalt | EngineProfile::Ollama | EngineProfile::LmStudio => Ok(()),
        EngineProfile::LlamaCpp => llama_cpp::load_supported(shared).await,
        EngineProfile::Vllm => Err(vllm::PINNED.to_owned()),
        EngineProfile::Sglang => Err(sglang::PINNED.to_owned()),
        EngineProfile::Mlx => Err(mlx::PINNED.to_owned()),
        EngineProfile::Generic => Err(generic::PINNED.to_owned()),
    }
}

pub(crate) async fn engine_load(profile: EngineProfile, shared: &Shared, model: &str) -> Result<()> {
    match profile {
        EngineProfile::Basalt => basalt::engine_load(shared, model).await,
        EngineProfile::Ollama => ollama::engine_load(shared, model).await,
        EngineProfile::LlamaCpp => llama_cpp::engine_load(shared, model).await,
        EngineProfile::LmStudio => lm_studio::engine_load(shared, model).await,
        _ => Err(anyhow::anyhow!("profile declares no model lifecycle")),
    }
}

pub(crate) async fn engine_unload(profile: EngineProfile, shared: &Shared, model: &str) -> Result<()> {
    match profile {
        EngineProfile::Basalt => basalt::engine_unload(shared, model).await,
        EngineProfile::Ollama => ollama::engine_unload(shared, model).await,
        EngineProfile::LlamaCpp => llama_cpp::engine_unload(shared, model).await,
        EngineProfile::LmStudio => lm_studio::engine_unload(shared, model).await,
        _ => Err(anyhow::anyhow!("profile declares no model lifecycle")),
    }
}

pub(crate) async fn request_counts(profile: EngineProfile, shared: &Shared, metrics: &HashMap<String, f64>) -> (Option<u64>, Option<u64>) {
    match profile {
        EngineProfile::Basalt => basalt::request_counts(shared).await,
        EngineProfile::LlamaCpp => llama_cpp::request_counts(shared).await,
        EngineProfile::Vllm => vllm::request_counts(metrics),
        _ => (None, None),
    }
}

pub(crate) fn parse_kv(profile: EngineProfile, metrics: &HashMap<String, f64>) -> Option<KvUsage> {
    match profile {
        EngineProfile::Basalt => basalt::parse_kv(metrics),
        EngineProfile::Vllm => vllm::parse_kv(metrics),
        EngineProfile::Sglang => sglang::parse_kv(metrics),
        _ => None,
    }
}

pub(crate) fn extract_timing(profile: EngineProfile, value: &serde_json::Value, now_ms: u64) -> Option<RequestTiming> {
    match profile {
        EngineProfile::Basalt => basalt::extract_timing(value, now_ms),
        EngineProfile::LlamaCpp => llama_cpp::extract_timing(value, now_ms),
        _ => None,
    }
}

pub(crate) fn write_spawn_config(profile: EngineProfile, spec: &EngineSpec, engine_port: u16) -> Result<Option<PathBuf>> {
    match profile {
        EngineProfile::Basalt => basalt::write_spawn_config(spec, engine_port),
        _ => Ok(None),
    }
}

pub(crate) fn spawn_command(profile: EngineProfile, spec: &EngineSpec, engine_port: u16, config_path: Option<&Path>) -> Result<tokio::process::Child> {
    match profile {
        EngineProfile::Basalt => basalt::spawn_command(spec, config_path),
        EngineProfile::Ollama => ollama::spawn_command(spec, engine_port),
        EngineProfile::LlamaCpp => llama_cpp::spawn_command(spec, engine_port),
        EngineProfile::Vllm => vllm::spawn_command(spec, engine_port),
        EngineProfile::Sglang => sglang::spawn_command(spec, engine_port),
        EngineProfile::LmStudio => lm_studio::spawn_command(),
        EngineProfile::Mlx => mlx::spawn_command(spec, engine_port),
        EngineProfile::Generic => generic::spawn_command(),
    }
}
