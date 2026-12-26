use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;

use adapter::client::AdapterClient;
use tracing::warn;

use crate::run::StepExecution;
use crate::run::StepFuture;
use crate::run::StepRequest;
use crate::run::StepRunner;
use crate::supervisor::EngineView;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub fn engine_runner(views: Arc<Mutex<Vec<EngineView>>>) -> StepRunner {
    Arc::new(move |request: StepRequest| -> StepFuture {
        let views = Arc::clone(&views);
        Box::pin(async move {
            let view = lock(&views)
                .iter()
                .find(|view| view.ready && view.port.is_some() && view.token.is_some())
                .cloned();
            let Some(view) = view else {
                return StepExecution::failure("no ready engine to run the step");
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
