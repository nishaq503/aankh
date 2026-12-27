use anyhow::Context;
use anyhow::Result;

use crate::contract::DiagnosticsReport;
use crate::contract::OperationAccepted;
use crate::shared;
use aankh_protocol::telemetry::EngineRecord;
use aankh_protocol::telemetry::HealthRecord;
use aankh_protocol::telemetry::ModelInfo;

pub struct AdapterClient {
    http: reqwest::Client,
    chat_http: reqwest::Client,
    base: String,
    token: String,
}

impl AdapterClient {
    pub fn new(port: u16, token: &str) -> Result<Self> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(2))
            .build()
            .context("build loopback adapter client")?;
        let chat_http = reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(shared::CONNECT_TIMEOUT)
            .read_timeout(shared::IDLE_TIMEOUT)
            .build()
            .context("build loopback adapter chat client")?;
        Ok(Self {
            http,
            chat_http,
            base: format!("http://127.0.0.1:{port}"),
            token: token.to_owned(),
        })
    }

    pub async fn metrics(&self) -> Result<EngineRecord> {
        self.get("/metrics").await
    }

    pub async fn health(&self) -> Result<HealthRecord> {
        self.get("/health").await
    }

    pub async fn models(&self) -> Result<Vec<ModelInfo>> {
        #[derive(serde::Deserialize)]
        struct ModelsResponse {
            models: Vec<ModelInfo>,
        }
        let response: ModelsResponse = self.get("/models").await?;
        Ok(response.models)
    }

    pub async fn diagnostics(&self) -> Result<DiagnosticsReport> {
        self.get("/diagnostics").await
    }

    pub async fn load_model(&self, model: &str) -> Result<OperationAccepted> {
        self.post_json("/models/load", &serde_json::json!({ "model": model })).await
    }

    pub async fn unload_model(&self, model: &str) -> Result<OperationAccepted> {
        self.post_json("/models/unload", &serde_json::json!({ "model": model })).await
    }

    pub async fn chat(&self, model: Option<&str>, prompt: &str) -> Result<String> {
        let mut body = serde_json::json!({
            "messages": [{ "role": "user", "content": prompt }],
            "stream": false,
        });
        if let Some(model) = model {
            body["model"] = serde_json::json!(model);
        }
        let url = format!("{}/v1/chat/completions", self.base);
        let response = self
            .chat_http
            .post(&url)
            .bearer_auth(&self.token)
            .json(&body)
            .send()
            .await
            .context("adapter POST /v1/chat/completions")?;
        let value: serde_json::Value = decode(response, "/v1/chat/completions").await?;
        let content = value
            .get("choices")
            .and_then(|choices| choices.get(0))
            .and_then(|choice| choice.get("message"))
            .and_then(|message| message.get("content"))
            .and_then(serde_json::Value::as_str)
            .context("chat completion missing choices[0].message.content")?;
        Ok(content.to_owned())
    }

    pub async fn abort(&self, request_id: &str) -> Result<serde_json::Value> {
        let url = format!("{}/abort/{request_id}", self.base);
        let response = self
            .http
            .post(&url)
            .bearer_auth(&self.token)
            .send()
            .await
            .with_context(|| format!("adapter abort {request_id}"))?;
        let status = response.status();
        let body: serde_json::Value = shared::response_json(response).await.context("adapter abort body")?;
        if !status.is_success() {
            anyhow::bail!("adapter abort {request_id} returned {status}: {body}");
        }
        Ok(body)
    }

    async fn get<T: serde::de::DeserializeOwned>(&self, path: &str) -> Result<T> {
        let url = format!("{}{path}", self.base);
        let response = self
            .http
            .get(&url)
            .bearer_auth(&self.token)
            .send()
            .await
            .with_context(|| format!("adapter GET {path}"))?;
        decode(response, path).await
    }

    async fn post_json<T: serde::de::DeserializeOwned>(&self, path: &str, body: &serde_json::Value) -> Result<T> {
        let url = format!("{}{path}", self.base);
        let response = self
            .http
            .post(&url)
            .bearer_auth(&self.token)
            .json(body)
            .send()
            .await
            .with_context(|| format!("adapter POST {path}"))?;
        decode(response, path).await
    }
}

async fn decode<T: serde::de::DeserializeOwned>(response: reqwest::Response, path: &str) -> Result<T> {
    let status = response.status();
    let body: serde_json::Value = shared::response_json(response).await.with_context(|| format!("adapter {path} body"))?;
    if !status.is_success() {
        anyhow::bail!("adapter {path} returned {status}: {body}");
    }
    serde_json::from_value(body).with_context(|| format!("adapter {path} shape"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_targets_loopback_only() {
        let client = AdapterClient::new(39481, "token");
        assert!(client.is_ok(), "{:?}", client.err());
        let Ok(client) = client else { return };
        assert_eq!(client.base, "http://127.0.0.1:39481");
    }
}
