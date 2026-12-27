use aankh_protocol::telemetry::ModelInfo;
use aankh_protocol::telemetry::ModelState;
use anyhow::Context;
use anyhow::Result;

use crate::shared;
use crate::shared::EngineHealth;
use crate::shared::Shared;

pub(crate) const PINNED: &str = "the generic profile declares no model lifecycle; it collects metrics and passes OpenAI-compatible traffic through";

pub(crate) fn spawn_command() -> Result<tokio::process::Child> {
    Err(anyhow::anyhow!("the generic profile supports attach mode only"))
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
            let state = match entry.get("loaded").and_then(serde_json::Value::as_bool) {
                Some(true) => ModelState::Loaded,
                Some(false) => ModelState::NotLoaded,
                None => ModelState::Unknown,
            };
            Some(ModelInfo { name, state })
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spawn_is_refused_for_attach_only_profile() {
        let spawned = spawn_command();
        assert!(spawned.is_err(), "spawn is refused");
        if let Err(error) = spawned {
            assert!(error.to_string().contains("attach mode only"), "refusal explains why: {error}");
        }
    }

    #[test]
    fn pinned_message_names_the_profile() {
        assert!(PINNED.contains("generic"), "pinned message names the profile: {PINNED}");
    }
}
