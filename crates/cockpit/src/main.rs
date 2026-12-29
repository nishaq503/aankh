use serde::Serialize;
use tauri::Emitter;
use tauri::Manager;
use tokio::sync::Mutex;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use aankh_core::identity::NodeKey;
use aankh_protocol::Message;
use aankh_protocol::RunFile;
use aankh_protocol::RunFileData;
use aankh_protocol::RunFileRequest;
use aankh_protocol::RunFiles;
use aankh_protocol::RunFilesRequest;
use aankh_protocol::cockpit::RunsSnapshot;
use cockpit::editor;
use cockpit::key;
use cockpit::runs;
use cockpit::view;
use cockpit::wire;
use cockpit::wire::WireCommand;
use cockpit::wire::WireEvent;

const EVENT_QUEUE_CAPACITY: usize = 1024;

#[derive(Default)]
struct Connection {
    task: Mutex<Option<JoinHandle<()>>>,
    shutdown: Mutex<Option<watch::Sender<bool>>>,
    commands: Mutex<Option<mpsc::UnboundedSender<WireCommand>>>,
}

#[derive(Default)]
struct Editor(Mutex<editor::EditorState>);

#[derive(Default)]
struct Runs(Mutex<Option<RunsSnapshot>>);

#[derive(Serialize)]
struct IdentityView {
    node_id: String,
    public_key: String,
}

fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    if let Err(error) = tauri::Builder::default()
        .manage(Connection::default())
        .manage(Editor::default())
        .manage(Runs::default())
        .invoke_handler(tauri::generate_handler![
            connect_hub,
            disconnect_hub,
            identity,
            editor_view,
            editor_apply,
            editor_save,
            runs_refresh,
            run_detail,
            run_definition,
            run_files,
            run_file,
            hitl_resolve,
            hitl_reframe,
            lab_refresh,
            lab_apply,
            admit_node,
            revoke_node,
        ])
        .run(tauri::generate_context!())
    {
        tracing::error!(%error, "cockpit application error");
    }
}

#[tauri::command]
async fn connect_hub(app: tauri::AppHandle, state: tauri::State<'_, Connection>, url: String) -> Result<(), String> {
    stop_connection(&state).await;
    let path = key::key_path().map_err(|error| error.to_string())?;
    let node_key: NodeKey = key::load_or_generate(&path).map_err(|error| error.to_string())?;
    let (events_tx, events_rx) = mpsc::channel::<WireEvent>(EVENT_QUEUE_CAPACITY);
    let (commands_tx, commands_rx) = mpsc::unbounded_channel::<WireCommand>();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(wire::run(url.clone(), node_key, events_tx, commands_rx, shutdown_rx));
    tokio::spawn(forward_events(app.clone(), url.clone(), events_rx));
    *state.shutdown.lock().await = Some(shutdown_tx);
    *state.commands.lock().await = Some(commands_tx);
    *state.task.lock().await = Some(task);
    Ok(())
}

#[tauri::command]
async fn disconnect_hub(app: tauri::AppHandle, state: tauri::State<'_, Connection>) -> Result<(), String> {
    stop_connection(&state).await;
    let _ = app.emit("cockpit://connection", &serde_json::json!({ "state": "disconnected" }));
    Ok(())
}

#[tauri::command]
async fn identity() -> Result<IdentityView, String> {
    let path = key::key_path().map_err(|error| error.to_string())?;
    let node_key = key::load_or_generate(&path).map_err(|error| error.to_string())?;
    Ok(IdentityView {
        node_id: node_key.node_id(),
        public_key: node_key.public_hex(),
    })
}

async fn stop_connection(state: &Connection) {
    if let Some(sender) = state.shutdown.lock().await.take() {
        let _ = sender.send(true);
    }
    *state.commands.lock().await = None;
    if let Some(task) = state.task.lock().await.take() {
        task.abort();
    }
}

async fn forward_events(app: tauri::AppHandle, url: String, mut events: mpsc::Receiver<WireEvent>) {
    let runs = app.state::<Runs>();
    while let Some(event) = events.recv().await {
        let name = event_name(&event);
        let payload = match event {
            WireEvent::Connected { epoch, nodes } => serde_json::json!({
                "state": "connected",
                "epoch": epoch,
                "nodes": nodes,
                "url": url,
            }),
            WireEvent::Snapshot(snapshot) => serde_json::to_value(view::snapshot_view(&snapshot)).unwrap_or_default(),
            WireEvent::Telemetry(batch) => match view::live_update(&batch) {
                Some(live) => serde_json::to_value(live).unwrap_or_default(),
                None => serde_json::json!({ "node_id": batch.node_id, "shed_total": batch.shed_total }),
            },
            WireEvent::NodeStatus(status) => serde_json::to_value(&status).unwrap_or_default(),
            WireEvent::Lost { reason } => serde_json::json!({
                "state": "reconnecting",
                "reason": reason,
                "url": url,
            }),
            WireEvent::WorkflowStored { name } => serde_json::json!({ "name": name }),
            WireEvent::WorkflowRejected { name, reason } => serde_json::json!({ "name": name, "reason": reason }),
            WireEvent::Runs(snapshot) => {
                let view = runs::runs_view(&snapshot);
                *runs.0.lock().await = Some(snapshot);
                serde_json::to_value(view).unwrap_or_default()
            }
            WireEvent::HitlResolved { decision_id } => serde_json::json!({ "outcome": "resolved", "decision_id": decision_id }),
            WireEvent::HitlReframed { decision_id } => serde_json::json!({ "outcome": "reframed", "decision_id": decision_id }),
            WireEvent::HitlRejected { decision_id, reason } => {
                serde_json::json!({ "outcome": "rejected", "decision_id": decision_id, "reason": reason })
            }
            WireEvent::Lab(snapshot) => serde_json::to_value(&snapshot).unwrap_or_default(),
            WireEvent::LabOutcome { applied, reason } => serde_json::json!({ "applied": applied, "reason": reason }),
            WireEvent::Roster(outcome) => serde_json::to_value(&outcome).unwrap_or_default(),
        };
        let _ = app.emit(name, &payload);
    }
}

fn event_name(event: &WireEvent) -> &'static str {
    match event {
        WireEvent::Connected { .. } | WireEvent::Lost { .. } => "cockpit://connection",
        WireEvent::Snapshot(_) => "cockpit://view",
        WireEvent::Telemetry(_) => "cockpit://live",
        WireEvent::NodeStatus(_) => "cockpit://node-status",
        WireEvent::WorkflowStored { .. } | WireEvent::WorkflowRejected { .. } => "cockpit://workflow",
        WireEvent::Runs(_) => "cockpit://runs",
        WireEvent::HitlResolved { .. } | WireEvent::HitlReframed { .. } | WireEvent::HitlRejected { .. } => "cockpit://hitl-outcome",
        WireEvent::Lab(_) => "cockpit://lab",
        WireEvent::LabOutcome { .. } => "cockpit://lab-outcome",
        WireEvent::Roster(_) => "cockpit://roster-outcome",
    }
}

#[tauri::command]
async fn editor_view(editor: tauri::State<'_, Editor>) -> Result<editor::EditorView, String> {
    let state = editor.0.lock().await;
    Ok(state.view())
}

#[tauri::command]
async fn editor_apply(editor: tauri::State<'_, Editor>, action: String) -> Result<editor::EditorView, String> {
    let action: editor::EditorAction = serde_json::from_str(&action).map_err(|error| error.to_string())?;
    let mut state = editor.0.lock().await;
    state.apply(action)?;
    Ok(state.view())
}

#[tauri::command]
async fn editor_save(connection: tauri::State<'_, Connection>, editor: tauri::State<'_, Editor>, name: String) -> Result<(), String> {
    let name = name.trim();
    if name.is_empty() {
        return Err("workflow name is empty".to_owned());
    }
    let definition = {
        let mut state = editor.0.lock().await;
        name.clone_into(&mut state.doc.name);
        state.definition()?
    };
    let commands = connection.commands.lock().await;
    let sender = commands.as_ref().ok_or("not connected to a hub")?;
    sender
        .send(wire::WireCommand::SubmitWorkflow {
            name: name.to_owned(),
            definition,
        })
        .map_err(|_| "hub link is closed".to_owned())
}

#[tauri::command]
async fn runs_refresh(connection: tauri::State<'_, Connection>) -> Result<(), String> {
    let commands = connection.commands.lock().await;
    let sender = commands.as_ref().ok_or("not connected to a hub")?;
    sender.send(wire::WireCommand::RequestRuns).map_err(|_| "hub link is closed".to_owned())
}

#[tauri::command]
async fn run_detail(runs: tauri::State<'_, Runs>, run_id: String) -> Result<runs::RunDetailView, String> {
    let cache = runs.0.lock().await;
    let snapshot = cache.as_ref().ok_or("no runs snapshot yet")?;
    let run = snapshot
        .runs
        .iter()
        .find(|run| run.run_id == run_id)
        .ok_or_else(|| format!("run {run_id} is not in the snapshot"))?;
    Ok(runs::run_detail_view(run))
}

#[tauri::command]
async fn run_definition(runs: tauri::State<'_, Runs>, run_id: String) -> Result<String, String> {
    let cache = runs.0.lock().await;
    let snapshot = cache.as_ref().ok_or("no runs snapshot yet")?;
    let run = snapshot
        .runs
        .iter()
        .find(|run| run.run_id == run_id)
        .ok_or_else(|| format!("run {run_id} is not in the snapshot"))?;
    Ok(run.definition.clone())
}

async fn read_run(connection: &Connection, request: Message) -> Result<Message, String> {
    let (reply, response) = oneshot::channel();
    connection
        .commands
        .lock()
        .await
        .as_ref()
        .ok_or("Not connected to a Hub")?
        .send(WireCommand::ReadRun { request, reply })
        .map_err(|_| "The Hub link is closed".to_owned())?;
    tokio::time::timeout(std::time::Duration::from_secs(10), response)
        .await
        .map_err(|_| "The Hub did not answer the Run provenance request".to_owned())?
        .map_err(|_| "The Hub link closed before returning Run provenance".to_owned())?
}

#[tauri::command]
async fn run_files(connection: tauri::State<'_, Connection>, run_id: String) -> Result<RunFiles, String> {
    match read_run(&connection, Message::RunFilesRequest(RunFilesRequest { run_id: run_id.clone() })).await? {
        Message::RunFiles(result) if result.run_id == run_id => Ok(result),
        _ => Err("The Hub returned an unexpected Run file list".to_owned()),
    }
}

#[tauri::command]
async fn run_file(connection: tauri::State<'_, Connection>, run_id: String, file: RunFile) -> Result<RunFileData, String> {
    let request = Message::RunFileRequest(RunFileRequest {
        run_id: run_id.clone(),
        file: file.clone(),
    });
    match read_run(&connection, request).await? {
        Message::RunFileData(result) if result.run_id == run_id && result.file == file => Ok(result),
        _ => Err("The Hub returned an unexpected Run file".to_owned()),
    }
}

#[tauri::command]
async fn hitl_resolve(
    connection: tauri::State<'_, Connection>,
    decision_id: String,
    choice: String,
    note: Option<String>,
    model: Option<String>,
    role: Option<String>,
    definition: Option<String>,
) -> Result<(), String> {
    let commands = connection.commands.lock().await;
    let sender = commands.as_ref().ok_or("not connected to a hub")?;
    sender
        .send(wire::WireCommand::ResolveHitl {
            decision_id,
            choice,
            note,
            model,
            role,
            definition,
        })
        .map_err(|_| "hub link is closed".to_owned())
}

#[tauri::command]
async fn hitl_reframe(connection: tauri::State<'_, Connection>, decision_id: String, note: String) -> Result<(), String> {
    let commands = connection.commands.lock().await;
    let sender = commands.as_ref().ok_or("not connected to a hub")?;
    sender
        .send(wire::WireCommand::ReframeHitl { decision_id, note })
        .map_err(|_| "hub link is closed".to_owned())
}

#[tauri::command]
async fn lab_refresh(connection: tauri::State<'_, Connection>) -> Result<(), String> {
    let commands = connection.commands.lock().await;
    let sender = commands.as_ref().ok_or("not connected to a hub")?;
    sender.send(wire::WireCommand::RequestLab).map_err(|_| "hub link is closed".to_owned())
}

#[tauri::command]
async fn lab_apply(connection: tauri::State<'_, Connection>, update: String) -> Result<(), String> {
    let update: aankh_protocol::cockpit::LabUpdate = serde_json::from_str(&update).map_err(|error| error.to_string())?;
    let commands = connection.commands.lock().await;
    let sender = commands.as_ref().ok_or("not connected to a hub")?;
    sender.send(wire::WireCommand::UpdateLab(update)).map_err(|_| "hub link is closed".to_owned())
}

#[tauri::command]
async fn admit_node(connection: tauri::State<'_, Connection>, public_key: String, name: Option<String>, tags: Vec<String>) -> Result<(), String> {
    let public_key = public_key.trim().to_owned();
    if public_key.is_empty() {
        return Err("public key is empty".to_owned());
    }
    let commands = connection.commands.lock().await;
    let sender = commands.as_ref().ok_or("not connected to a hub")?;
    sender
        .send(wire::WireCommand::AdmitNode { public_key, name, tags })
        .map_err(|_| "hub link is closed".to_owned())
}

#[tauri::command]
async fn revoke_node(connection: tauri::State<'_, Connection>, node_id: String) -> Result<(), String> {
    let commands = connection.commands.lock().await;
    let sender = commands.as_ref().ok_or("not connected to a hub")?;
    sender
        .send(wire::WireCommand::RevokeNode { node_id })
        .map_err(|_| "hub link is closed".to_owned())
}
