use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;
use std::time::Instant;

use aankh_protocol::telemetry::ModelState;
use adapter::client::AdapterClient;
use tracing::warn;

use crate::run::StepExecution;
use crate::run::StepFuture;
use crate::run::StepRequest;
use crate::run::StepRunner;
use crate::supervisor::EngineView;

const LOAD_POLL_INTERVAL: Duration = Duration::from_millis(500);
const LOAD_TIMEOUT: Duration = Duration::from_secs(300);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub fn engine_runner(views: Arc<Mutex<Vec<EngineView>>>) -> StepRunner {
    Arc::new(move |request: StepRequest| -> StepFuture {
        let views = Arc::clone(&views);
        Box::pin(async move {
            let view = lock(&views)
                .iter()
                .filter(|view| view.ready && view.port.is_some() && view.token.is_some())
                .find(|view| request.engine.as_ref().is_none_or(|engine| view.name == *engine))
                .cloned();
            let Some(view) = view else {
                return match request.engine.as_deref() {
                    Some(engine) => StepExecution::failure(format!("engine '{engine}' is not ready")),
                    None => StepExecution::failure("no ready engine to run the step"),
                };
            };
            let Some(port) = view.port else {
                return StepExecution::failure("engine view lacks a port");
            };
            let Some(token) = view.token else {
                return StepExecution::failure("engine view lacks a token");
            };
            let client = match AdapterClient::new(port, &token) {
                Ok(client) => client,
                Err(error) => return StepExecution::failure(format!("adapter client build failed: {error}")),
            };
            if let Some(model) = request.model.as_deref()
                && let Err(error) = ensure_loaded(&client, model).await
            {
                warn!(%error, engine = %view.name, model = %model, "model load failed");
                return StepExecution::failure(error);
            }
            let prompt = match &request.context {
                Some(context) => format!("{}\n\n{context}", request.prompt),
                None => request.prompt,
            };
            match client.chat(request.model.as_deref(), &prompt).await {
                Ok(output) => classify_output(output),
                Err(error) => {
                    warn!(%error, engine = %view.name, "step chat failed");
                    StepExecution::failure(error.to_string())
                }
            }
        })
    })
}

async fn ensure_loaded(client: &AdapterClient, model: &str) -> Result<(), String> {
    let deadline = Instant::now() + LOAD_TIMEOUT;
    loop {
        let models = client.models().await.map_err(|error| format!("{error:#}"))?;
        let listed = models.iter().find(|info| info.name == model);
        match listed {
            Some(info) if info.state == ModelState::Loaded => return Ok(()),
            None => return Err(format!("engine does not list model '{model}'")),
            _ => {}
        }
        if Instant::now() >= deadline {
            return Err(format!("model '{model}' did not finish loading in time"));
        }
        let loading = listed.is_some_and(|info| info.state == ModelState::Loading);
        if !loading && let Err(error) = client.load_model(model).await {
            let refreshed = client.models().await.map_err(|error| format!("{error:#}"))?;
            match refreshed.iter().find(|info| info.name == model) {
                Some(info) if info.state == ModelState::Loaded => return Ok(()),
                Some(info) if info.state == ModelState::Loading => {}
                _ => return Err(error.to_string()),
            }
        }
        tokio::time::sleep(LOAD_POLL_INTERVAL).await;
    }
}

fn classify_output(output: String) -> StepExecution {
    let mut lines: Vec<&str> = output.lines().map(str::trim).filter(|line| !line.is_empty()).collect();
    if let Some(last) = lines.last()
        && let Some(port) = last.strip_prefix("port:")
    {
        let port = port.trim();
        if !port.is_empty() {
            lines.pop();
            let remainder = lines.join("\n");
            return StepExecution::fail_port(port, remainder);
        }
    }
    if let Some(last) = lines.last()
        && let Some(request) = last.strip_prefix("request:")
    {
        let request = request.trim();
        if !request.is_empty() {
            return StepExecution::request(request);
        }
    }
    StepExecution::success(output)
}
