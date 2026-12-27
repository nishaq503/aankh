use aankh_protocol::telemetry::ModelInfo;
use aankh_protocol::telemetry::ModelState;
use anyhow::Context;
use anyhow::Result;

use crate::shared;
use crate::shared::EngineHealth;
use crate::shared::Shared;

const SPAWN_REFUSED: &str = "LM Studio is a desktop application; attach to a running server instead of spawning";

pub(crate) fn spawn_command() -> Result<tokio::process::Child> {
    Err(anyhow::anyhow!(SPAWN_REFUSED))
}

pub(crate) async fn health_probe(shared: &Shared) -> EngineHealth {
    let response = shared.engine_request(reqwest::Method::GET, "/v1/models").send().await;
    match response {
        Ok(response) if response.status().is_success() => EngineHealth::Ready,
        _ => EngineHealth::Unreachable,
    }
}

pub(crate) async fn engine_models(shared: &Shared) -> Result<Vec<ModelInfo>> {
    let response = shared
        .engine_request(reqwest::Method::GET, "/api/v1/models")
        .send()
        .await
        .context("engine /api/v1/models")?;
    let status = response.status();
    let value: serde_json::Value = shared::response_json(response).await.context("engine /api/v1/models body")?;
    if !status.is_success() {
        anyhow::bail!("engine /api/v1/models returned {status}");
    }
    parse_catalog(&value)
}

fn parse_catalog(value: &serde_json::Value) -> Result<Vec<ModelInfo>> {
    let Some(catalog) = value.get("models").and_then(serde_json::Value::as_array) else {
        anyhow::bail!("engine /api/v1/models carries no models catalog");
    };
    let loaded: Vec<String> = match value.get("loaded_instances") {
        Some(serde_json::Value::Array(instances)) => instances
            .iter()
            .filter_map(|instance| {
                ["identifier", "model", "id", "model_key", "key"]
                    .iter()
                    .find_map(|key| instance.get(*key).and_then(serde_json::Value::as_str).map(str::to_owned))
            })
            .collect(),
        Some(serde_json::Value::Object(instances)) => instances.keys().cloned().collect(),
        _ => Vec::new(),
    };
    Ok(catalog
        .iter()
        .filter_map(|entry| {
            let name = ["identifier", "id", "name", "key"]
                .iter()
                .find_map(|key| entry.get(*key).and_then(serde_json::Value::as_str))?
                .to_owned();
            Some(ModelInfo {
                state: if loaded.iter().any(|loaded| loaded == &name) {
                    ModelState::Loaded
                } else {
                    ModelState::NotLoaded
                },
                name,
            })
        })
        .collect())
}

pub(crate) async fn engine_load(shared: &Shared, model: &str) -> Result<()> {
    let response = shared
        .engine_work_request(reqwest::Method::POST, "/api/v1/models/load")
        .json(&serde_json::json!({ "model": model }))
        .send()
        .await
        .context("engine /api/v1/models/load")?;
    let status = response.status();
    let value: serde_json::Value = shared::response_json(response).await.context("engine load body")?;
    if !status.is_success() {
        anyhow::bail!("engine /api/v1/models/load returned {status}");
    }
    if let Some(instance_id) = value.get("instance_id").and_then(serde_json::Value::as_str) {
        shared::lock(&shared.instance_refs).insert(model.to_owned(), instance_id.to_owned());
    }
    Ok(())
}

pub(crate) async fn engine_unload(shared: &Shared, model: &str) -> Result<()> {
    let tracked = shared::lock(&shared.instance_refs).remove(model);
    let body = match tracked {
        Some(instance_id) => serde_json::json!({ "instance_id": instance_id }),
        None => serde_json::json!({ "model": model }),
    };
    let response = shared
        .engine_request(reqwest::Method::POST, "/api/v1/models/unload")
        .json(&body)
        .send()
        .await
        .context("engine /api/v1/models/unload")?;
    let status = response.status();
    if status.is_success() {
        Ok(())
    } else {
        anyhow::bail!("engine /api/v1/models/unload returned {status}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spawn_is_refused_for_the_desktop_application() {
        let spawned = spawn_command();
        assert!(spawned.is_err(), "spawn is refused");
        if let Err(error) = spawned {
            assert!(error.to_string().contains("desktop application"), "refusal explains why: {error}");
        }
    }

    #[test]
    fn catalog_and_loaded_instances_drive_model_state() {
        let value = serde_json::json!({
            "models": [
                { "identifier": "alpha", "type": "llm" },
                { "identifier": "beta", "type": "llm" },
            ],
            "loaded_instances": [
                { "identifier": "alpha", "config": { "context_length": 4096 } },
            ],
        });
        let rows = parse_catalog(&value);
        assert!(rows.is_ok(), "catalog parsed: {:?}", rows.as_ref().err());
        let Ok(rows) = rows else { return };
        assert_eq!(rows.len(), 2);
        let alpha = rows.iter().find(|row| row.name == "alpha");
        assert!(alpha.is_some(), "alpha listed");
        let Some(alpha) = alpha else { return };
        assert_eq!(alpha.state, ModelState::Loaded);
        let beta = rows.iter().find(|row| row.name == "beta");
        let Some(beta) = beta else { return };
        assert_eq!(beta.state, ModelState::NotLoaded);
    }

    #[test]
    fn loaded_instances_as_object_keys_also_mark_state() {
        let value = serde_json::json!({
            "models": [{ "id": "gamma" }],
            "loaded_instances": { "gamma": { "config": {} } },
        });
        let rows = parse_catalog(&value);
        let Ok(rows) = rows else { return };
        let gamma = rows.iter().find(|row| row.name == "gamma");
        let Some(gamma) = gamma else { return };
        assert_eq!(gamma.state, ModelState::Loaded);
    }

    #[test]
    fn catalog_without_models_is_an_error() {
        let rows = parse_catalog(&serde_json::json!({ "loaded_instances": [] }));
        assert!(rows.is_err(), "missing catalog is refused");
    }
}
