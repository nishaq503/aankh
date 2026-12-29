use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;
use std::time::SystemTime;

use anyhow::Context;
use anyhow::Result;
use serde::Deserialize;
use serde::Serialize;
use tokio::sync::mpsc;
use tracing::debug;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::hub_state::HubState;
use crate::routing::NodeTelemetry;
use crate::routing::Placement;
use crate::routing::Requirement;
use crate::routing::RouteInput;
use crate::routing::RouteOutcome;
use crate::routing::resolve_model;
use crate::routing::route;
use crate::workflow::ClassifiedEdge;
use crate::workflow::ClassifiedWorkflow;
use crate::workflow::EdgeKind;
use crate::workflow::StepDef;
use crate::workflow::StepKind;
use crate::workflow::Workflow;

use aankh_protocol::Message;
use aankh_protocol::ProvenanceEvent;
use aankh_protocol::RunArtifact;
use aankh_protocol::RunProvenance;
use aankh_protocol::RunTranscript;
use aankh_protocol::SourceSpec;
use aankh_protocol::StepDispatch;
use aankh_protocol::StepResult;
use aankh_protocol::WeightFetch;
use aankh_protocol::WeightUse;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    Queued,
    Running,
    Paused,
    AwaitingDecision,
    Completed,
    CompletedWithFailures,
    Failed,
    Cancelled,
}

impl RunState {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::CompletedWithFailures | Self::Failed | Self::Cancelled)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Paused => "paused",
            Self::AwaitingDecision => "awaiting_decision",
            Self::Completed => "completed",
            Self::CompletedWithFailures => "completed_with_failures",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "queued" => Some(Self::Queued),
            "running" => Some(Self::Running),
            "paused" => Some(Self::Paused),
            "awaiting_decision" => Some(Self::AwaitingDecision),
            "completed" => Some(Self::Completed),
            "completed_with_failures" => Some(Self::CompletedWithFailures),
            "failed" => Some(Self::Failed),
            "cancelled" => Some(Self::Cancelled),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepState {
    Queued,
    Running,
    AwaitingDecision,
    Completed,
    Failed,
    Cancelled,
    Skipped,
    Inactive,
}

impl StepState {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled | Self::Skipped | Self::Inactive)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::AwaitingDecision => "awaiting_decision",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Skipped => "skipped",
            Self::Inactive => "inactive",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "queued" => Some(Self::Queued),
            "running" => Some(Self::Running),
            "awaiting_decision" => Some(Self::AwaitingDecision),
            "completed" => Some(Self::Completed),
            "failed" => Some(Self::Failed),
            "cancelled" => Some(Self::Cancelled),
            "skipped" => Some(Self::Skipped),
            "inactive" => Some(Self::Inactive),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepOrigin {
    Authored,
    Worker,
}

impl StepOrigin {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Authored => "authored",
            Self::Worker => "worker",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "authored" => Some(Self::Authored),
            "worker" => Some(Self::Worker),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecisionKind {
    Gate,
    Recovery,
    Request,
}

impl DecisionKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Gate => "gate",
            Self::Recovery => "recovery",
            Self::Request => "request",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "gate" => Some(Self::Gate),
            "recovery" => Some(Self::Recovery),
            "request" => Some(Self::Request),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecisionState {
    Open,
    Resolved,
    Applied,
}

impl DecisionState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Resolved => "resolved",
            Self::Applied => "applied",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "open" => Some(Self::Open),
            "resolved" => Some(Self::Resolved),
            "applied" => Some(Self::Applied),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resolution {
    Cancel,
    Rerun,
    ForceProceed,
    Edit,
    Approve,
    Reject,
    Answer,
    Superseded,
}

impl Resolution {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cancel => "cancel",
            Self::Rerun => "rerun",
            Self::ForceProceed => "force_proceed",
            Self::Edit => "edit",
            Self::Approve => "approve",
            Self::Reject => "reject",
            Self::Answer => "answer",
            Self::Superseded => "superseded",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "cancel" => Some(Self::Cancel),
            "rerun" => Some(Self::Rerun),
            "force_proceed" => Some(Self::ForceProceed),
            "edit" => Some(Self::Edit),
            "approve" => Some(Self::Approve),
            "reject" => Some(Self::Reject),
            "answer" => Some(Self::Answer),
            "superseded" => Some(Self::Superseded),
            _ => None,
        }
    }
}

pub fn choice_allowed(kind: DecisionKind, resolution: Resolution) -> bool {
    matches!(
        (kind, resolution),
        (
            DecisionKind::Recovery,
            Resolution::Cancel | Resolution::Rerun | Resolution::ForceProceed | Resolution::Edit
        ) | (DecisionKind::Gate, Resolution::Approve | Resolution::Reject)
            | (DecisionKind::Request, Resolution::Answer)
    )
}

pub fn validate_resolution(
    kind: DecisionKind,
    resolution: Resolution,
    note: Option<&str>,
    model: Option<&str>,
    role: Option<&str>,
    edit_definition: Option<&str>,
) -> Result<(), String> {
    if !choice_allowed(kind, resolution) {
        return Err(format!("a {} decision does not accept choice {}", kind.as_str(), resolution.as_str()));
    }
    if model.is_some() && resolution != Resolution::Rerun {
        return Err("model applies only to re-run".to_owned());
    }
    if role.is_some() && resolution != Resolution::Rerun {
        return Err("role applies only to re-run".to_owned());
    }
    if role.is_some() && model.is_some() {
        return Err("role and model cannot combine".to_owned());
    }
    if resolution == Resolution::Edit && edit_definition.is_none() {
        return Err("edit requires a definition".to_owned());
    }
    if resolution == Resolution::Answer && note.is_none_or(|note| note.trim().is_empty()) {
        return Err("answer requires a note".to_owned());
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HitlDecision {
    pub decision_id: String,
    pub run_id: String,
    pub step_id: Option<String>,
    pub kind: DecisionKind,
    pub state: DecisionState,
    pub prompt: String,
    pub created_ms: u64,
    pub resolved_ms: Option<u64>,
    pub resolution: Option<Resolution>,
    pub note: Option<String>,
    pub model: Option<String>,
    pub role: Option<String>,
    pub edit_definition: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExchangeAuthor {
    Agent,
    Operator,
}

impl ExchangeAuthor {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::Operator => "operator",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "agent" => Some(Self::Agent),
            "operator" => Some(Self::Operator),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HitlExchange {
    pub seq: u32,
    pub author: ExchangeAuthor,
    pub text: String,
    pub created_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepRecord {
    pub step_id: String,
    pub origin: StepOrigin,
    pub pool_id: Option<String>,
    pub state: StepState,
    pub attempts: u32,
    pub iterations: u32,
    pub node_id: Option<String>,
    pub port: Option<String>,
    pub output: Option<String>,
    pub injected: Option<String>,
    pub queued_reason: Option<String>,
    pub dispatch_id: Option<String>,
    pub awaiting_refire: bool,
    pub pending_refire: Option<String>,
}

impl StepRecord {
    pub fn new(step_id: &str, origin: StepOrigin) -> Self {
        Self {
            step_id: step_id.to_owned(),
            origin,
            pool_id: None,
            state: StepState::Queued,
            attempts: 0,
            iterations: 0,
            node_id: None,
            port: None,
            output: None,
            injected: None,
            queued_reason: None,
            dispatch_id: None,
            awaiting_refire: false,
            pending_refire: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunRecord {
    pub run_id: String,
    pub definition: String,
    pub state: RunState,
    pub created_ms: u64,
    pub updated_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadedRun {
    pub record: RunRecord,
    pub steps: Vec<StepRecord>,
    pub budgets: Vec<(usize, u32)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunEngineConfig {
    pub tick: Duration,
    pub retry_delay: Duration,
    pub orphan_grace: Duration,
    pub node_step_cap: usize,
}

impl Default for RunEngineConfig {
    fn default() -> Self {
        Self {
            tick: Duration::from_secs(1),
            retry_delay: Duration::from_millis(500),
            orphan_grace: Duration::from_secs(35),
            node_step_cap: 2,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepRequest {
    pub prompt: String,
    pub context: Option<String>,
    pub model: Option<String>,
    pub engine: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetryOverride {
    Role(String),
    Model(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepExecution {
    pub output: Option<String>,
    pub port: Option<String>,
    pub error: Option<String>,
    pub request: Option<String>,
}

impl StepExecution {
    pub fn success(output: impl Into<String>) -> Self {
        Self {
            output: Some(output.into()),
            port: None,
            error: None,
            request: None,
        }
    }

    pub fn fail_port(port: impl Into<String>, output: impl Into<String>) -> Self {
        Self {
            output: Some(output.into()),
            port: Some(port.into()),
            error: None,
            request: None,
        }
    }

    pub fn failure(error: impl Into<String>) -> Self {
        Self {
            output: None,
            port: None,
            error: Some(error.into()),
            request: None,
        }
    }

    pub fn request(question: impl Into<String>) -> Self {
        Self {
            output: None,
            port: None,
            error: None,
            request: Some(question.into()),
        }
    }
}

pub type StepFuture = Pin<Box<dyn Future<Output = StepExecution> + Send>>;
pub type StepRunner = Arc<dyn Fn(StepRequest) -> StepFuture + Send + Sync>;

fn random_hex() -> String {
    use rand_core::RngCore;
    let mut bytes = [0u8; 16];
    rand_core::OsRng.fill_bytes(&mut bytes);
    aankh_protocol::hex::encode(&bytes)
}

pub fn new_run_id() -> String {
    random_hex()
}

pub fn new_decision_id() -> String {
    random_hex()
}

#[derive(Clone)]
struct StepRuntime {
    record: StepRecord,
    retry_at: Option<SystemTime>,
    orphan_deadline: Option<SystemTime>,
    in_flight: bool,
    last_prompt: Option<String>,
}

impl StepRuntime {
    fn from_record(record: StepRecord) -> Self {
        let in_flight = record.state == StepState::Running && record.node_id.is_some();
        Self {
            record,
            retry_at: None,
            orphan_deadline: None,
            in_flight,
            last_prompt: None,
        }
    }

    fn requeue(&mut self, injected: Option<String>) {
        self.record.state = StepState::Queued;
        self.record.attempts = 0;
        self.record.iterations += 1;
        self.record.node_id = None;
        self.record.port = None;
        self.record.output = None;
        self.record.injected = injected;
        self.record.awaiting_refire = false;
        self.record.pending_refire = None;
        self.retry_at = None;
        self.orphan_deadline = None;
        self.in_flight = false;
    }
}

struct OpenDecision {
    kind: DecisionKind,
    step_id: Option<String>,
    seen_turns: usize,
}

struct RunRuntime {
    workflow: ClassifiedWorkflow,
    state: RunState,
    steps: HashMap<String, StepRuntime>,
    budgets: HashMap<usize, u32>,
    decisions: HashMap<String, OpenDecision>,
    retry_overrides: HashMap<String, RetryOverride>,
    pinned: BTreeSet<(String, String)>,
}

struct EngineInner {
    runs: HashMap<String, RunRuntime>,
    connected: BTreeSet<String>,
    in_flight_by_node: HashMap<String, Vec<(String, String)>>,
    prefetched: BTreeSet<(String, String)>,
    needs_reconcile: bool,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn deadline_after(delay: Duration) -> SystemTime {
    SystemTime::now() + delay
}

fn passed(deadline: Option<SystemTime>) -> bool {
    deadline.is_some_and(|deadline| SystemTime::now() >= deadline)
}

pub struct RunEngine {
    hub_state: Arc<HubState>,
    config: RunEngineConfig,
    dispatch_tx: mpsc::Sender<(String, Message)>,
    provenance_tx: Option<mpsc::UnboundedSender<Message>>,
    inner: Mutex<EngineInner>,
}

impl RunEngine {
    pub fn new(hub_state: Arc<HubState>, config: RunEngineConfig, dispatch_tx: mpsc::Sender<(String, Message)>) -> Result<Self> {
        let mut inner = EngineInner {
            runs: HashMap::new(),
            connected: BTreeSet::new(),
            in_flight_by_node: HashMap::new(),
            prefetched: BTreeSet::new(),
            needs_reconcile: true,
        };
        for loaded in hub_state.open_runs().context("load open runs for reconcile")? {
            match load_runtime(&loaded) {
                Ok(mut runtime) => {
                    for step in runtime.steps.values_mut() {
                        if !step.record.state.is_terminal() && step.record.node_id.is_some() {
                            step.orphan_deadline = Some(deadline_after(config.orphan_grace));
                        }
                    }
                    for decision in hub_state.pending_decisions(&loaded.record.run_id).context("load pending decisions")? {
                        let seen_turns = hub_state.exchanges(&decision.decision_id).context("load decision exchanges")?.len();
                        runtime.decisions.insert(
                            decision.decision_id.clone(),
                            OpenDecision {
                                kind: decision.kind,
                                step_id: decision.step_id.clone(),
                                seen_turns,
                            },
                        );
                    }
                    inner.runs.insert(loaded.record.run_id.clone(), runtime);
                }
                Err(error) => {
                    warn!(run_id = %loaded.record.run_id, %error, "open run definition unparseable; marking failed");
                    if let Err(error) = hub_state.update_run_state(&loaded.record.run_id, RunState::Failed) {
                        warn!(run_id = %loaded.record.run_id, %error, "marking unparseable run failed");
                    }
                }
            }
        }
        Ok(Self {
            hub_state,
            config,
            dispatch_tx,
            provenance_tx: None,
            inner: Mutex::new(inner),
        })
    }

    #[must_use]
    pub fn with_provenance(mut self, provenance_tx: mpsc::UnboundedSender<Message>) -> Self {
        self.provenance_tx = Some(provenance_tx);
        self
    }

    pub fn submit(&self, workflow: &Workflow) -> Result<String> {
        let classified = workflow.validate().context("validate workflow definition")?;
        let run_id = new_run_id();
        let definition = serde_json::to_string(workflow).context("serialize workflow definition")?;
        let records: Vec<StepRecord> = classified.steps.iter().map(|step| StepRecord::new(&step.id, StepOrigin::Authored)).collect();
        let budgets = initial_budgets(&classified);
        self.hub_state.insert_run(&run_id, &definition, RunState::Queued)?;
        self.hub_state.insert_steps(&run_id, &records)?;
        self.hub_state.save_budgets(&run_id, &budgets)?;
        let step_count = classified.steps.len();
        let runtime = RunRuntime {
            workflow: classified,
            state: RunState::Queued,
            steps: records
                .into_iter()
                .map(|record| (record.step_id.clone(), StepRuntime::from_record(record)))
                .collect(),
            budgets: budgets.into_iter().collect(),
            decisions: HashMap::new(),
            retry_overrides: HashMap::new(),
            pinned: BTreeSet::new(),
        };
        lock(&self.inner).runs.insert(run_id.clone(), runtime);
        info!(run_id = %run_id, "run submitted");
        self.emit(&run_id, "run.submitted", format!("run submitted with {step_count} steps"));
        Ok(run_id)
    }

    pub async fn run(self: Arc<Self>, mut events: mpsc::Receiver<crate::wire::hub::HubEvent>) {
        let mut tick = tokio::time::interval(self.config.tick);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                event = events.recv() => {
                    let Some(event) = event else { break };
                    let engine = Arc::clone(&self);
                    if let Err(error) = tokio::task::spawn_blocking(move || match event {
                        crate::wire::hub::HubEvent::StepResult(sender, result) => engine.apply_result(&sender, &result),
                        crate::wire::hub::HubEvent::NodeConnected(node_id) => engine.node_connected(&node_id),
                        crate::wire::hub::HubEvent::NodeDisconnected(node_id) => engine.node_disconnected(&node_id),
                        crate::wire::hub::HubEvent::WeightFetchResult(result) => {
                            if let Some(error) = &result.error {
                                warn!(model = %result.model, %error, "hub-instructed weight fetch failed");
                            } else {
                                debug!(model = %result.model, "hub-instructed weight fetch completed");
                            }
                        }
                    }).await {
                        error!(%error, "engine event task failed");
                        break;
                    }
                }
                _ = tick.tick() => {
                    let engine = Arc::clone(&self);
                    if let Err(error) = tokio::task::spawn_blocking(move || engine.tick()).await {
                        error!(%error, "engine tick task failed");
                        break;
                    }
                },
            }
        }
    }

    fn tick(&self) {
        let mut inner = lock(&self.inner);
        self.pickup_queued_runs(&mut inner);
        self.poll_decisions(&mut inner);
        if std::mem::take(&mut inner.needs_reconcile) {
            let runs: Vec<_> = inner.runs.keys().cloned().collect();
            for run_id in runs {
                let terminal: Vec<_> = inner
                    .runs
                    .get(&run_id)
                    .into_iter()
                    .flat_map(|run| run.steps.iter())
                    .filter(|(_, step)| step.record.state.is_terminal())
                    .map(|(id, _)| id.clone())
                    .collect();
                for step_id in terminal {
                    self.evaluate_outgoing(&mut inner, &run_id, &step_id);
                }
                self.settle_check(&mut inner, &run_id);
            }
        }
        let due: Vec<(String, String)> = {
            let mut due = Vec::new();
            for (run_id, run) in &inner.runs {
                if run.state.is_terminal() {
                    continue;
                }
                for (step_id, step) in &run.steps {
                    if step.retry_at.is_some() && passed(step.retry_at) && !step.in_flight && step.record.state == StepState::Queued {
                        due.push((run_id.clone(), step_id.clone()));
                    }
                }
            }
            due
        };
        for (run_id, step_id) in due {
            self.dispatch_due(&mut inner, &run_id, &step_id);
        }
        let mut orphans: Vec<(String, String, String)> = {
            let mut orphans = Vec::new();
            for (run_id, run) in &inner.runs {
                if run.state.is_terminal() {
                    continue;
                }
                for (step_id, step) in &run.steps {
                    if step.record.state.is_terminal() || step.record.node_id.is_none() || !passed(step.orphan_deadline) {
                        continue;
                    }
                    if let Some(node_id) = step.record.node_id.clone() {
                        orphans.push((node_id, run_id.clone(), step_id.clone()));
                    }
                }
            }
            orphans
        };
        if !orphans.is_empty() {
            let buffered = match self.hub_state.buffered_dispatch_keys() {
                Ok(keys) => keys,
                Err(error) => {
                    warn!(%error, "buffered dispatch scan failed");
                    HashSet::new()
                }
            };
            orphans.retain(|(_, run_id, step_id)| !buffered.contains(&(run_id.clone(), step_id.clone())));
        }
        for (node_id, run_id, step_id) in orphans {
            self.orphan_step(&mut inner, &node_id, &run_id, &step_id);
        }
        let queued: Vec<(String, String)> = {
            let mut queued = Vec::new();
            for (run_id, run) in &inner.runs {
                if run.state.is_terminal() {
                    continue;
                }
                for (step_id, step) in &run.steps {
                    let runnable = step.record.state == StepState::Queued && !step.in_flight && step.retry_at.is_none();
                    if runnable || step.record.awaiting_refire {
                        queued.push((run_id.clone(), step_id.clone()));
                    }
                }
            }
            queued
        };
        for (run_id, step_id) in queued {
            self.run_step(&mut inner, &run_id, &step_id);
        }
    }

    fn pickup_queued_runs(&self, inner: &mut EngineInner) {
        let queued_ids = match self.hub_state.queued_run_ids() {
            Ok(ids) => ids,
            Err(error) => {
                warn!(%error, "queued run scan failed");
                return;
            }
        };
        for run_id in queued_ids {
            if inner.runs.contains_key(&run_id) {
                continue;
            }
            match self.hub_state.load_run(&run_id) {
                Ok(Some(loaded)) => match load_runtime(&loaded) {
                    Ok(runtime) => {
                        info!(run_id = %run_id, "run picked up");
                        inner.runs.insert(run_id, runtime);
                    }
                    Err(error) => {
                        warn!(run_id = %run_id, %error, "queued run definition unparseable; marking failed");
                        let _ = self.hub_state.update_run_state(&run_id, RunState::Failed);
                    }
                },
                Ok(None) => {}
                Err(error) => warn!(run_id = %run_id, %error, "queued run load failed"),
            }
        }
    }

    fn node_connected(&self, node_id: &str) {
        let mut inner = lock(&self.inner);
        inner.connected.insert(node_id.to_owned());
        let awaiting: Vec<(String, String)> = {
            let mut awaiting = Vec::new();
            for (run_id, run) in &inner.runs {
                for (step_id, step) in &run.steps {
                    if !step.record.state.is_terminal() && step.record.node_id.as_deref() == Some(node_id) {
                        awaiting.push((run_id.clone(), step_id.clone()));
                    }
                }
            }
            awaiting
        };
        for (run_id, step_id) in awaiting {
            let Some(run) = inner.runs.get_mut(&run_id) else { continue };
            let Some(step) = run.steps.get_mut(&step_id) else { continue };
            step.orphan_deadline = Some(deadline_after(self.config.orphan_grace));
        }
    }

    fn node_disconnected(&self, node_id: &str) {
        let mut inner = lock(&self.inner);
        inner.connected.remove(node_id);
        let assignments: Vec<(String, String)> = inner.in_flight_by_node.get(node_id).cloned().unwrap_or_default();
        for (run_id, step_id) in assignments {
            let Some(run) = inner.runs.get_mut(&run_id) else { continue };
            let Some(step) = run.steps.get_mut(&step_id) else { continue };
            if step.record.state.is_terminal() {
                continue;
            }
            warn!(run_id = %run_id, step_id = %step_id, node_id = %node_id, "node lost with a step in flight; orphan grace started");
            step.orphan_deadline = Some(deadline_after(self.config.orphan_grace));
        }
    }

    fn orphan_step(&self, inner: &mut EngineInner, node_id: &str, run_id: &str, step_id: &str) {
        {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(step_id) else { return };
            if step.record.state.is_terminal() {
                return;
            }
            if step.in_flight {
                step.in_flight = false;
                if let Some(assignments) = inner.in_flight_by_node.get_mut(node_id) {
                    assignments.retain(|(rid, sid)| !(rid == run_id && sid == step_id));
                }
            }
            step.orphan_deadline = None;
        }
        warn!(run_id = %run_id, step_id = %step_id, node_id = %node_id, "orphaned step failed per retry policy");
        self.record_retryable_failure(inner, run_id, step_id);
    }

    fn apply_result(&self, sender: &str, result: &StepResult) {
        let mut inner = lock(&self.inner);
        let known = {
            let Some(run) = inner.runs.get(&result.run_id) else {
                warn!(run_id = %result.run_id, "step result for unknown run; swallowed");
                return;
            };
            if run.state.is_terminal() {
                return;
            }
            let Some(step) = run.steps.get(&result.step_id) else {
                warn!(run_id = %result.run_id, step_id = %result.step_id, "step result for unknown step; swallowed");
                return;
            };
            step.in_flight
                && step.record.node_id.as_deref() == Some(sender)
                && step.record.dispatch_id.as_deref() == Some(result.dispatch_id.as_str())
                && step.record.attempts == result.attempt
        };
        if !known {
            warn!(run_id = %result.run_id, step_id = %result.step_id, node_id = %sender, "step result does not match the current dispatch; swallowed");
            return;
        }
        let step_id = result.step_id.clone();
        let run_id = result.run_id.clone();
        let lost_node = {
            let Some(run) = inner.runs.get_mut(&run_id) else { return };
            let Some(step) = run.steps.get_mut(&step_id) else { return };
            step.in_flight = false;
            step.orphan_deadline = None;
            step.record.node_id.clone()
        };
        if let Some(node_id) = lost_node
            && let Some(assignments) = inner.in_flight_by_node.get_mut(&node_id)
        {
            assignments.retain(|(rid, sid)| !(rid == &run_id && sid == &step_id));
        }

        if let Some(question) = result.request.as_deref() {
            self.park_for_request(&mut inner, &run_id, &step_id, question);
        } else {
            match (&result.error, &result.output) {
                (Some(error), _) => {
                    warn!(run_id = %run_id, step_id = %step_id, %error, "step reported a retryable failure");
                    self.record_retryable_failure(&mut inner, &run_id, &step_id);
                }
                (None, Some(output)) => match &result.port {
                    None => self.record_success(&mut inner, &run_id, &step_id, output),
                    Some(port) => self.record_fail_port(&mut inner, &run_id, &step_id, port, output),
                },
                (None, None) => {
                    warn!(run_id = %run_id, step_id = %step_id, "empty step result; treating as retryable failure");
                    self.record_retryable_failure(&mut inner, &run_id, &step_id);
                }
            }
        }

        let refire = {
            let Some(run) = inner.runs.get_mut(&run_id) else { return };
            let Some(step) = run.steps.get_mut(&step_id) else { return };
            if step.record.state.is_terminal() {
                false
            } else if let Some(output) = step.record.pending_refire.take() {
                run.retry_overrides.remove(&step_id);
                step.requeue(Some(output));
                let _ = self.hub_state.upsert_step(&run_id, &step.record);
                true
            } else {
                false
            }
        };
        if refire {
            self.run_step(&mut inner, &run_id, &step_id);
        }
        self.settle_check(&mut inner, &run_id);
    }

    fn record_retryable_failure(&self, inner: &mut EngineInner, run_id: &str, step_id: &str) {
        let max_attempts = {
            let Some(run) = inner.runs.get(run_id) else { return };
            run.workflow
                .step(step_id)
                .or_else(|| {
                    run.steps
                        .get(step_id)
                        .and_then(|step| step.record.pool_id.as_deref())
                        .and_then(|pool_id| run.workflow.step(pool_id))
                })
                .map_or(crate::workflow::DEFAULT_MAX_ATTEMPTS, StepDef::max_attempts)
        };
        let retry = {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(step_id) else { return };
            if step.record.attempts < max_attempts {
                step.record.state = StepState::Queued;
                step.record.node_id = None;
                step.retry_at = Some(deadline_after(self.config.retry_delay));
                let _ = self.hub_state.upsert_step(run_id, &step.record);
                true
            } else {
                false
            }
        };
        if retry {
            self.emit(run_id, "step.retryable_failure", format!("step {step_id} scheduled for retry"));
        } else {
            self.crystallize(inner, run_id, step_id, None);
        }
    }

    fn record_success(&self, inner: &mut EngineInner, run_id: &str, step_id: &str, output: &str) {
        let (pool_id, origin, transcript) = {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(step_id) else { return };
            step.record.state = StepState::Completed;
            step.record.output = Some(output.to_owned());
            step.record.port = None;
            step.record.node_id = None;
            step.retry_at = None;
            let _ = self.hub_state.upsert_step(run_id, &step.record);
            let transcript = (step.record.attempts, step.last_prompt.clone());
            (step.record.pool_id.clone(), step.record.origin, transcript)
        };
        let (attempts, last_prompt) = transcript;
        self.emit(run_id, "step.completed", format!("step {step_id} completed on attempt {attempts}"));
        self.emit_transcript(run_id, step_id, attempts, last_prompt.as_deref(), output);
        self.emit_artifact(run_id, step_id, output);
        {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(step_id) else { return };
            if let Some(injected) = step.record.pending_refire.take() {
                run.retry_overrides.remove(step_id);
                step.requeue(Some(injected));
                let _ = self.hub_state.upsert_step(run_id, &step.record);
                self.run_step(inner, run_id, step_id);
                return;
            }
        }
        {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            for (index, edge) in run.workflow.edges.iter().enumerate() {
                if edge.from == step_id
                    && let EdgeKind::Loopback { budget, .. } = &edge.kind
                {
                    run.budgets.insert(index, *budget);
                }
            }
            let budget_rows: Vec<(usize, u32)> = run.budgets.iter().map(|(index, remaining)| (*index, *remaining)).collect();
            let _ = self.hub_state.save_budgets(run_id, &budget_rows);
        }
        if origin == StepOrigin::Worker
            && let Some(pool_id) = pool_id
        {
            self.check_pool_fanin(inner, run_id, &pool_id);
        }
        self.evaluate_outgoing(inner, run_id, step_id);
    }

    fn record_fail_port(&self, inner: &mut EngineInner, run_id: &str, step_id: &str, port: &str, output: &str) {
        let loopbacks: Vec<(usize, String, u32)> = {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(step_id) else { return };
            step.record.port = Some(port.to_owned());
            step.record.output = Some(output.to_owned());
            step.record.node_id = None;
            step.retry_at = None;
            run.workflow
                .edges
                .iter()
                .enumerate()
                .filter(|(_, edge)| edge.from == step_id && matches!(&edge.kind, EdgeKind::Loopback { port: edge_port, .. } if edge_port == port))
                .filter_map(|(index, edge)| match &edge.kind {
                    EdgeKind::Loopback { budget, .. } => Some((index, edge.to.clone(), *budget)),
                    _ => None,
                })
                .collect()
        };
        let mut exhausted = loopbacks.is_empty();
        for (index, _, budget) in &loopbacks {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let remaining = run.budgets.entry(*index).or_insert(*budget);
            *remaining = remaining.saturating_sub(1);
            exhausted |= *remaining == 0;
        }
        {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let budget_rows: Vec<(usize, u32)> = run.budgets.iter().map(|(index, remaining)| (*index, *remaining)).collect();
            let _ = self.hub_state.save_budgets(run_id, &budget_rows);
        }
        if exhausted {
            self.crystallize(inner, run_id, step_id, Some(port));
            return;
        }
        for (_, target_id, _) in &loopbacks {
            self.fire_loopback_target(inner, run_id, target_id, step_id, output);
        }
        let Some(run) = inner.runs.get_mut(run_id) else { return };
        let Some(step) = run.steps.get_mut(step_id) else { return };
        step.record.awaiting_refire = true;
        step.record.state = StepState::Running;
        let _ = self.hub_state.upsert_step(run_id, &step.record);
    }

    fn crystallize(&self, inner: &mut EngineInner, run_id: &str, step_id: &str, port: Option<&str>) {
        let (pool_id, origin, transcript) = {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(step_id) else { return };
            step.record.state = StepState::Failed;
            step.record.node_id = None;
            step.record.awaiting_refire = false;
            step.record.pending_refire = None;
            step.retry_at = None;
            step.orphan_deadline = None;
            step.record.port = port.map(str::to_owned);
            let _ = self.hub_state.upsert_step(run_id, &step.record);
            let transcript = step
                .record
                .output
                .clone()
                .map(|output| (step.record.attempts, step.last_prompt.clone(), output));
            (step.record.pool_id.clone(), step.record.origin, transcript)
        };
        info!(run_id = %run_id, step_id = %step_id, ?port, "crystallized into a work failure carried by the step");
        self.emit(
            run_id,
            "step.failed",
            format!(
                "step {step_id} crystallized as failed{}",
                port.map_or(String::new(), |port| format!(" on port {port}"))
            ),
        );
        if let Some((attempts, last_prompt, output)) = transcript {
            self.emit_transcript(run_id, step_id, attempts, last_prompt.as_deref(), &output);
        }
        if origin == StepOrigin::Worker
            && let Some(pool_id) = pool_id
        {
            self.check_pool_fanin(inner, run_id, &pool_id);
        }
        if let Some(port) = port {
            let branches: Vec<String> = {
                let Some(run) = inner.runs.get(run_id) else { return };
                run.workflow.branches_from(step_id, port).into_iter().map(|edge| edge.to.clone()).collect()
            };
            for target_id in branches {
                self.run_step(inner, run_id, &target_id);
            }
        }
        self.evaluate_outgoing(inner, run_id, step_id);
    }

    fn fire_loopback_target(&self, inner: &mut EngineInner, run_id: &str, target_id: &str, source_id: &str, output: &str) {
        let path = {
            let Some(run) = inner.runs.get(run_id) else { return };
            let Some(step) = run.steps.get(target_id) else { return };
            if !matches!(step.record.state, StepState::Completed | StepState::Running | StepState::Queued) {
                return;
            }
            steps_between(&run.workflow, target_id, source_id)
        };
        for step_id in path {
            self.reset_path_step(inner, run_id, &step_id);
        }
        let requeue = {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(target_id) else { return };
            match step.record.state {
                StepState::Completed => {
                    run.retry_overrides.remove(target_id);
                    step.requeue(Some(output.to_owned()));
                    let _ = self.hub_state.upsert_step(run_id, &step.record);
                    true
                }
                StepState::Running if step.record.awaiting_refire => {
                    step.record.injected = Some(output.to_owned());
                    let _ = self.hub_state.upsert_step(run_id, &step.record);
                    false
                }
                StepState::Running => {
                    step.record.pending_refire = Some(output.to_owned());
                    let _ = self.hub_state.upsert_step(run_id, &step.record);
                    false
                }
                StepState::Queued => {
                    step.record.injected = Some(output.to_owned());
                    let _ = self.hub_state.upsert_step(run_id, &step.record);
                    false
                }
                _ => false,
            }
        };
        if requeue {
            let target_id = target_id.to_owned();
            self.run_step(inner, run_id, &target_id);
        }
    }

    fn reset_path_step(&self, inner: &mut EngineInner, run_id: &str, step_id: &str) {
        let Some(run) = inner.runs.get_mut(run_id) else { return };
        let workers: Vec<String> = run
            .steps
            .iter()
            .filter(|(_, step)| step.record.pool_id.as_deref() == Some(step_id))
            .map(|(worker_id, _)| worker_id.clone())
            .collect();
        for worker_id in &workers {
            run.steps.remove(worker_id);
            if let Err(error) = self.hub_state.delete_step(run_id, worker_id) {
                warn!(run_id = %run_id, step_id = %worker_id, %error, "step row delete failed");
            }
        }
        let Some(step) = run.steps.get_mut(step_id) else { return };
        if step.record.state == StepState::Queued {
            return;
        }
        run.retry_overrides.remove(step_id);
        step.requeue(None);
        let _ = self.hub_state.upsert_step(run_id, &step.record);
        run.decisions.retain(|decision_id, tracked| {
            if tracked.step_id.as_deref() != Some(step_id) {
                return true;
            }
            if let Err(error) = self.hub_state.close_decision(decision_id, Resolution::Superseded) {
                warn!(decision_id = %decision_id, %error, "loopback decision close failed");
            }
            false
        });
        for assignments in inner.in_flight_by_node.values_mut() {
            assignments.retain(|(rid, sid)| !(rid == run_id && (sid == step_id || workers.contains(sid))));
        }
    }

    fn evaluate_outgoing(&self, inner: &mut EngineInner, run_id: &str, source_id: &str) {
        let targets: Vec<String> = {
            let Some(run) = inner.runs.get(run_id) else { return };
            run.workflow.outgoing_dependencies(source_id).into_iter().map(|edge| edge.to.clone()).collect()
        };
        for target_id in targets {
            let decision = {
                let Some(run) = inner.runs.get(run_id) else { return };
                let deps_terminal = run
                    .workflow
                    .incoming_dependencies(&target_id)
                    .iter()
                    .all(|edge| run.steps.get(&edge.from).is_some_and(|step| step.record.state.is_terminal()));
                if deps_terminal {
                    let unmet = run
                        .workflow
                        .incoming_dependencies(&target_id)
                        .iter()
                        .any(|edge| matches!(&edge.kind, EdgeKind::Dependency { minimum, .. } if Self::contribution(run, &edge.from) < *minimum));
                    Some(unmet)
                } else {
                    None
                }
            };
            match decision {
                None => {}
                Some(true) => self.skip_step(inner, run_id, &target_id),
                Some(false) => self.run_step(inner, run_id, &target_id),
            }
        }
    }

    fn contribution(run: &RunRuntime, source_id: &str) -> u32 {
        let Some(step) = run.steps.get(source_id) else { return 0 };
        if step.record.origin == StepOrigin::Worker {
            return 0;
        }
        if run.workflow.step(source_id).is_some_and(StepDef::is_pool) {
            let completed = run
                .steps
                .values()
                .filter(|candidate| candidate.record.pool_id.as_deref() == Some(source_id) && candidate.record.state == StepState::Completed)
                .count();
            return u32::try_from(completed).unwrap_or(u32::MAX);
        }
        u32::from(step.record.state == StepState::Completed)
    }

    fn skip_step(&self, inner: &mut EngineInner, run_id: &str, step_id: &str) {
        let skipped = {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(step_id) else { return };
            if step.in_flight || step.record.state.is_terminal() {
                false
            } else {
                step.record.state = StepState::Skipped;
                step.record.node_id = None;
                step.record.awaiting_refire = false;
                step.record.pending_refire = None;
                step.retry_at = None;
                step.orphan_deadline = None;
                let _ = self.hub_state.upsert_step(run_id, &step.record);
                true
            }
        };
        if !skipped {
            return;
        }
        info!(run_id = %run_id, step_id = %step_id, "step skipped: dependency minimum unmet");
        self.emit(run_id, "step.skipped", format!("step {step_id} skipped: dependency minimum unmet"));
        {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            if run.state == RunState::Running || run.state == RunState::Queued {
                run.state = RunState::AwaitingDecision;
                let _ = self.hub_state.update_run_state(run_id, run.state);
            }
        }
        self.ensure_recovery_decision(inner, run_id);
        let step_id = step_id.to_owned();
        self.evaluate_outgoing(inner, run_id, &step_id);
    }

    fn run_step(&self, inner: &mut EngineInner, run_id: &str, step_id: &str) {
        let terminal = {
            let Some(run) = inner.runs.get(run_id) else { return };
            run.state.is_terminal()
        };
        if terminal {
            return;
        }
        let refire = {
            let Some(run) = inner.runs.get(run_id) else { return };
            let Some(step) = run.steps.get(step_id) else { return };
            step.record.awaiting_refire && !step.record.state.is_terminal() && !step.in_flight && Self::deps_satisfied(run, step_id)
        };
        if refire {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(step_id) else { return };
            run.retry_overrides.remove(step_id);
            let injected = step.record.injected.take();
            step.requeue(injected);
            let _ = self.hub_state.upsert_step(run_id, &step.record);
        }
        let actionable = {
            let Some(run) = inner.runs.get(run_id) else { return };
            let Some(step) = run.steps.get(step_id) else { return };
            step.record.state == StepState::Queued && Self::deps_satisfied(run, step_id)
        };
        if !actionable {
            return;
        }
        let kind = {
            let Some(run) = inner.runs.get(run_id) else { return };
            run.workflow.step(step_id).map(|def| def.kind)
        };
        match kind {
            Some(StepKind::Hitl) => self.open_gate(inner, run_id, step_id),
            Some(StepKind::Pool) => self.materialize_pool(inner, run_id, step_id),
            _ => self.dispatch(inner, run_id, step_id),
        }
    }

    fn deps_satisfied(run: &RunRuntime, step_id: &str) -> bool {
        let branches = run.workflow.incoming_branches(step_id);
        if !branches.is_empty() && !branches.iter().any(|edge| Self::branch_fired(run, edge)) {
            return false;
        }
        run.workflow
            .incoming_dependencies(step_id)
            .iter()
            .all(|edge| run.steps.get(&edge.from).is_some_and(|source| source.record.state.is_terminal()))
    }

    fn branch_fired(run: &RunRuntime, edge: &ClassifiedEdge) -> bool {
        let EdgeKind::Branch { port } = &edge.kind else { return false };
        run.steps
            .get(&edge.from)
            .is_some_and(|source| source.record.state == StepState::Failed && source.record.port.as_deref() == Some(port.as_str()))
    }

    fn materialize_pool(&self, inner: &mut EngineInner, run_id: &str, pool_id: &str) {
        let (cap, source_output) = {
            let Some(run) = inner.runs.get(run_id) else { return };
            let Some(def) = run.workflow.step(pool_id) else { return };
            let output = run.workflow.incoming_dependencies(pool_id).iter().find_map(|edge| {
                run.steps
                    .get(&edge.from)
                    .filter(|source| source.record.state == StepState::Completed)
                    .and_then(|source| source.record.output.as_deref())
            });
            (def.cap.unwrap_or(1), output.map(str::to_owned))
        };
        let requests: Vec<String> = source_output.as_deref().map_or_else(Vec::new, |output| {
            output.lines().map(str::trim).filter(|line| !line.is_empty()).map(str::to_owned).collect()
        });
        if requests.is_empty() {
            warn!(run_id = %run_id, pool_id = %pool_id, "pool parse failure: upstream output yielded no member requests");
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(pool) = run.steps.get_mut(pool_id) else { return };
            pool.record.attempts += 1;
            self.record_retryable_failure(inner, run_id, pool_id);
            self.settle_check(inner, run_id);
            return;
        }
        let truncated = requests.len().min(cap);
        {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(pool) = run.steps.get_mut(pool_id) else { return };
            pool.record.state = StepState::Running;
            pool.record.node_id = None;
            let _ = self.hub_state.upsert_step(run_id, &pool.record);
        }
        let worker_ids: Vec<String> = (1..=truncated)
            .map(|index| {
                let step_id = format!("{pool_id}#{index}");
                let mut record = StepRecord::new(&step_id, StepOrigin::Worker);
                record.pool_id = Some(pool_id.to_owned());
                record.injected = Some(requests[index - 1].clone());
                let _ = self.hub_state.insert_step(run_id, &record);
                if let Some(run) = inner.runs.get_mut(run_id) {
                    run.steps.insert(step_id.clone(), StepRuntime::from_record(record));
                }
                step_id
            })
            .collect();
        info!(run_id = %run_id, pool_id = %pool_id, workers = truncated, requested = requests.len(), "worker pool materialized");
        for step_id in worker_ids {
            self.run_step(inner, run_id, &step_id);
        }
    }

    fn check_pool_fanin(&self, inner: &mut EngineInner, run_id: &str, pool_id: &str) {
        let settled = {
            let Some(run) = inner.runs.get(run_id) else { return };
            let members_terminal = run
                .steps
                .values()
                .filter(|step| step.record.pool_id.as_deref() == Some(pool_id))
                .all(|step| step.record.state.is_terminal());
            if !members_terminal {
                return;
            }
            let mut outputs: Vec<_> = run
                .steps
                .values()
                .filter(|step| step.record.pool_id.as_deref() == Some(pool_id) && step.record.state == StepState::Completed)
                .filter_map(|step| step.record.output.as_ref().map(|output| (&step.record.step_id, output)))
                .collect();
            outputs.sort_by(|a, b| a.0.cmp(b.0));
            let output = outputs.into_iter().map(|(_, output)| output.as_str()).collect::<Vec<_>>().join("\n");
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(pool) = run.steps.get_mut(pool_id) else { return };
            if pool.record.state.is_terminal() {
                false
            } else {
                pool.record.state = StepState::Completed;
                pool.record.output = Some(output);
                let _ = self.hub_state.upsert_step(run_id, &pool.record);
                true
            }
        };
        if settled {
            let pool_id = pool_id.to_owned();
            self.evaluate_outgoing(inner, run_id, &pool_id);
        }
    }

    fn dispatch(&self, inner: &mut EngineInner, run_id: &str, step_id: &str) {
        let (prompt, context, requirement, pin) = {
            let Some(run) = inner.runs.get(run_id) else { return };
            let def = run.workflow.step(step_id).or_else(|| {
                run.steps
                    .get(step_id)
                    .and_then(|step| step.record.pool_id.as_deref())
                    .and_then(|pool_id| run.workflow.step(pool_id))
            });
            let prompt = def.map_or(String::new(), |def| def.prompt.clone());
            let mut inputs: Vec<&str> = run
                .workflow
                .edges
                .iter()
                .filter(|edge| edge.to == step_id)
                .filter(|edge| match &edge.kind {
                    EdgeKind::Dependency { .. } => run.steps.get(&edge.from).is_some_and(|source| source.record.state == StepState::Completed),
                    EdgeKind::Branch { .. } => Self::branch_fired(run, edge),
                    EdgeKind::Loopback { .. } => false,
                })
                .filter_map(|edge| run.steps.get(&edge.from).and_then(|source| source.record.output.as_deref()))
                .collect();
            if let Some(injected) = run.steps.get(step_id).and_then(|step| step.record.injected.as_deref()) {
                inputs.push(injected);
            }
            let context = (!inputs.is_empty()).then(|| inputs.join("\n"));
            let requirement = Self::requirement_for(run, step_id);
            let pin = def.and_then(|def| def.pin.clone());
            (prompt, context, requirement, pin)
        };
        let Some(routed) = self.route_step(inner, run_id, step_id, &requirement, pin.as_deref()) else {
            return;
        };
        let (placement, model, source) = routed;
        let dispatch_id = random_hex();
        let attempt = {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(step_id) else { return };
            step.record.attempts += 1;
            step.record.dispatch_id = Some(dispatch_id.clone());
            step.record.state = StepState::Running;
            step.record.node_id = Some(placement.node_id.clone());
            step.record.queued_reason = None;
            step.retry_at = None;
            step.orphan_deadline = None;
            step.in_flight = true;
            step.last_prompt = Some(prompt.clone());
            let _ = self.hub_state.upsert_step(run_id, &step.record);
            step.record.attempts
        };
        {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            if run.state == RunState::Queued {
                run.state = RunState::Running;
                let _ = self.hub_state.update_run_state(run_id, run.state);
            }
        }
        inner
            .in_flight_by_node
            .entry(placement.node_id.clone())
            .or_default()
            .push((run_id.to_owned(), step_id.to_owned()));
        self.prefetch_weights(inner, run_id, step_id, &placement.node_id);
        if let Some(content_id) = source.as_ref().and_then(SourceSpec::content_id) {
            let newly = {
                let Some(run) = inner.runs.get_mut(run_id) else { return };
                run.pinned.insert((content_id.clone(), placement.node_id.clone()))
            };
            if newly {
                let message = Message::WeightUse(WeightUse {
                    model: content_id,
                    in_use: true,
                });
                if self.dispatch_tx.blocking_send((placement.node_id.clone(), message)).is_err() {
                    warn!(run_id = %run_id, "dispatch channel closed; weight pin dropped");
                }
            }
        }
        self.emit(
            run_id,
            "step.dispatched",
            format!(
                "step {step_id} dispatched to {} (attempt {attempt}, model {})",
                placement.node_id,
                model.as_deref().unwrap_or("unspecified")
            ),
        );
        let dispatch = StepDispatch {
            run_id: run_id.to_owned(),
            step_id: step_id.to_owned(),
            attempt,
            dispatch_id,
            prompt,
            context,
            model,
            engine: Some(placement.engine),
            source,
        };
        if self.dispatch_tx.blocking_send((placement.node_id, Message::StepDispatch(dispatch))).is_err() {
            warn!(run_id = %run_id, step_id = %step_id, "dispatch channel closed");
        }
    }

    fn route_step(
        &self,
        inner: &mut EngineInner,
        run_id: &str,
        step_id: &str,
        requirement: &Requirement,
        pin: Option<&str>,
    ) -> Option<(Placement, Option<String>, Option<SourceSpec>)> {
        let lab = match self.hub_state.lab_snapshot() {
            Ok(lab) => lab,
            Err(error) => {
                warn!(run_id = %run_id, step_id = %step_id, %error, "lab config read failed");
                self.note_queued(inner, run_id, step_id, "lab config unavailable");
                return None;
            }
        };
        let resolved = match resolve_model(&lab, requirement) {
            Ok(resolved) => resolved,
            Err(reason) => {
                self.note_queued(inner, run_id, step_id, &reason);
                return None;
            }
        };
        let registry = match self.hub_state.registry_entries() {
            Ok(registry) => registry,
            Err(error) => {
                warn!(run_id = %run_id, step_id = %step_id, %error, "registry read failed");
                self.note_queued(inner, run_id, step_id, "node registry unavailable");
                return None;
            }
        };
        let telemetry = match self.hub_state.latest_samples() {
            Ok(samples) => samples,
            Err(error) => {
                warn!(run_id = %run_id, step_id = %step_id, %error, "telemetry read failed");
                self.note_queued(inner, run_id, step_id, "telemetry unavailable");
                return None;
            }
        };
        let telemetry: Vec<NodeTelemetry> = telemetry
            .into_iter()
            .map(|(node_id, _ts_ms, os, engines)| NodeTelemetry { node_id, os, engines })
            .collect();
        let outcome = route(&RouteInput {
            model: resolved.model.as_deref(),
            footprint_bytes: resolved.footprint_bytes,
            pin,
            registry: &registry,
            connected: &inner.connected,
            in_flight_by_node: &inner.in_flight_by_node,
            node_cap: self.config.node_step_cap,
            telemetry: &telemetry,
        });
        match outcome {
            RouteOutcome::Placed(placement) => Some((placement, resolved.model, resolved.source)),
            RouteOutcome::Queued(reason) => {
                self.note_queued(inner, run_id, step_id, &reason);
                None
            }
        }
    }

    fn note_queued(&self, inner: &mut EngineInner, run_id: &str, step_id: &str, reason: &str) {
        let record = {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(step_id) else { return };
            if step.record.state != StepState::Queued || step.record.queued_reason.as_deref() == Some(reason) {
                return;
            }
            step.record.queued_reason = Some(reason.to_owned());
            step.record.clone()
        };
        info!(run_id = %run_id, step_id = %step_id, %reason, "step waits in queue for routing");
        let _ = self.hub_state.upsert_step(run_id, &record);
    }

    fn dispatch_due(&self, inner: &mut EngineInner, run_id: &str, step_id: &str) {
        let ready = {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(step_id) else { return };
            if step.in_flight || step.record.state != StepState::Queued {
                step.retry_at = None;
                false
            } else {
                step.retry_at = None;
                true
            }
        };
        if ready {
            self.run_step(inner, run_id, step_id);
        }
    }

    fn settle_check(&self, inner: &mut EngineInner, run_id: &str) {
        let Some(run) = inner.runs.get_mut(run_id) else { return };
        if run.state.is_terminal() {
            return;
        }
        let inactive: Vec<String> = run
            .steps
            .iter()
            .filter(|(step_id, step)| {
                if step.record.state != StepState::Queued && !step.record.awaiting_refire {
                    return false;
                }
                let branches = run.workflow.incoming_branches(step_id);
                if branches.is_empty() {
                    return false;
                }
                let sources_terminal = branches
                    .iter()
                    .all(|edge| run.steps.get(&edge.from).is_some_and(|source| source.record.state.is_terminal()));
                let fired = branches.iter().any(|edge| Self::branch_fired(run, edge));
                sources_terminal && !fired
            })
            .map(|(step_id, _)| step_id.clone())
            .collect();
        for step_id in inactive {
            if let Some(step) = run.steps.get_mut(&step_id) {
                step.record.state = StepState::Inactive;
                step.record.awaiting_refire = false;
                info!(run_id = %run_id, step_id = %step_id, "branch target inactive: condition never met");
                let _ = self.hub_state.upsert_step(run_id, &step.record);
            }
        }
        let pending = run.steps.values().any(|step| !step.record.state.is_terminal() || step.retry_at.is_some())
            || inner.in_flight_by_node.values().flatten().any(|(rid, _)| rid == run_id);
        if pending {
            return;
        }
        if run.state == RunState::AwaitingDecision {
            return;
        }
        let any_failed = run.steps.values().any(|step| step.record.state == StepState::Failed);
        let any_skipped = run.steps.values().any(|step| step.record.state == StepState::Skipped);
        run.state = if any_skipped {
            RunState::AwaitingDecision
        } else if any_failed {
            RunState::CompletedWithFailures
        } else {
            RunState::Completed
        };
        info!(run_id = %run_id, state = ?run.state, "run settled");
        let _ = self.hub_state.update_run_state(run_id, run.state);
        let settled = run.state;
        if settled.is_terminal() {
            self.emit(run_id, "run.settled", format!("run settled as {settled:?}"));
            self.unpin_models(inner, run_id);
        }
        if settled == RunState::AwaitingDecision {
            self.ensure_recovery_decision(inner, run_id);
        }
    }

    fn ensure_recovery_decision(&self, inner: &mut EngineInner, run_id: &str) {
        let has_open = {
            let Some(run) = inner.runs.get(run_id) else { return };
            run.decisions.values().any(|tracked| tracked.kind == DecisionKind::Recovery)
        };
        if has_open {
            return;
        }
        let prompt =
            "run paused for recovery: a dependency minimum went unmet and downstream steps were skipped; choose cancel, re-run, force-proceed, or edit";
        match self.hub_state.open_decision(run_id, None, DecisionKind::Recovery, prompt) {
            Ok(decision_id) => {
                info!(run_id = %run_id, decision_id = %decision_id, "recovery decision opened");
                self.emit(run_id, "decision.opened", format!("recovery decision {decision_id} opened"));
                if let Some(run) = inner.runs.get_mut(run_id) {
                    run.decisions.insert(
                        decision_id,
                        OpenDecision {
                            kind: DecisionKind::Recovery,
                            step_id: None,
                            seen_turns: 0,
                        },
                    );
                }
            }
            Err(error) => warn!(run_id = %run_id, %error, "recovery decision insert failed"),
        }
    }

    fn open_gate(&self, inner: &mut EngineInner, run_id: &str, step_id: &str) {
        let prompt = {
            let Some(run) = inner.runs.get(run_id) else { return };
            run.workflow.step(step_id).map_or(String::new(), |def| def.prompt.clone())
        };
        let decision_id = match self.hub_state.open_decision(run_id, Some(step_id), DecisionKind::Gate, &prompt) {
            Ok(decision_id) => decision_id,
            Err(error) => {
                warn!(run_id = %run_id, step_id = %step_id, %error, "gate decision insert failed");
                return;
            }
        };
        {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(step_id) else { return };
            step.record.state = StepState::AwaitingDecision;
            step.orphan_deadline = None;
            let _ = self.hub_state.upsert_step(run_id, &step.record);
            if run.state == RunState::Running || run.state == RunState::Queued {
                run.state = RunState::AwaitingDecision;
                let _ = self.hub_state.update_run_state(run_id, run.state);
            }
            run.decisions.insert(
                decision_id.clone(),
                OpenDecision {
                    kind: DecisionKind::Gate,
                    step_id: Some(step_id.to_owned()),
                    seen_turns: 0,
                },
            );
        }
        info!(run_id = %run_id, step_id = %step_id, decision_id = %decision_id, "hitl gate opened a decision");
        self.emit(run_id, "decision.opened", format!("gate decision {decision_id} opened for step {step_id}"));
    }

    fn park_for_request(&self, inner: &mut EngineInner, run_id: &str, step_id: &str, question: &str) {
        {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(step_id) else { return };
            step.record.state = StepState::AwaitingDecision;
            step.record.node_id = None;
            step.retry_at = None;
            step.orphan_deadline = None;
            step.record.awaiting_refire = false;
            let _ = self.hub_state.upsert_step(run_id, &step.record);
            if run.state == RunState::Running || run.state == RunState::Queued {
                run.state = RunState::AwaitingDecision;
                let _ = self.hub_state.update_run_state(run_id, run.state);
            }
        }
        let existing = {
            let Some(run) = inner.runs.get(run_id) else { return };
            run.decisions
                .iter()
                .find(|(_, tracked)| tracked.kind == DecisionKind::Request && tracked.step_id.as_deref() == Some(step_id))
                .map(|(decision_id, _)| decision_id.clone())
        };
        let decision_id = match existing {
            Some(decision_id) => {
                if let Err(error) = self.hub_state.update_decision_prompt(&decision_id, question) {
                    warn!(run_id = %run_id, decision_id = %decision_id, %error, "decision re-presentation update failed");
                }
                decision_id
            }
            None => match self.hub_state.open_decision(run_id, Some(step_id), DecisionKind::Request, question) {
                Ok(decision_id) => decision_id,
                Err(error) => {
                    warn!(run_id = %run_id, step_id = %step_id, %error, "request decision insert failed");
                    return;
                }
            },
        };
        if let Err(error) = self.hub_state.add_exchange(&decision_id, ExchangeAuthor::Agent, question) {
            warn!(run_id = %run_id, decision_id = %decision_id, %error, "request exchange append failed");
        }
        if let Some(run) = inner.runs.get_mut(run_id) {
            match run.decisions.get_mut(&decision_id) {
                Some(tracked) => tracked.seen_turns += 1,
                None => {
                    run.decisions.insert(
                        decision_id.clone(),
                        OpenDecision {
                            kind: DecisionKind::Request,
                            step_id: Some(step_id.to_owned()),
                            seen_turns: 1,
                        },
                    );
                }
            }
        }
        info!(run_id = %run_id, step_id = %step_id, decision_id = %decision_id, "agent request parked the step for a human answer");
        self.emit(run_id, "decision.opened", format!("request decision {decision_id} opened for step {step_id}"));
    }

    fn poll_decisions(&self, inner: &mut EngineInner) {
        let tracked: Vec<(String, String)> = {
            let mut tracked = Vec::new();
            for (run_id, run) in &inner.runs {
                if run.state.is_terminal() {
                    continue;
                }
                for decision_id in run.decisions.keys() {
                    tracked.push((run_id.clone(), decision_id.clone()));
                }
            }
            tracked
        };
        let mut snapshot: Vec<(String, String, HitlDecision, Vec<HitlExchange>)> = Vec::new();
        for (run_id, decision_id) in &tracked {
            let fetched = self.hub_state.decision(decision_id);
            match fetched {
                Ok(Some(decision)) => match self.hub_state.exchanges(decision_id) {
                    Ok(exchanges) => snapshot.push((run_id.clone(), decision_id.clone(), decision, exchanges)),
                    Err(error) => warn!(decision_id = %decision_id, %error, "decision poll failed"),
                },
                Ok(None) => {
                    if let Some(run) = inner.runs.get_mut(run_id) {
                        run.decisions.remove(decision_id);
                    }
                }
                Err(error) => warn!(decision_id = %decision_id, %error, "decision poll failed"),
            }
        }
        let mut resolved_runs: BTreeSet<String> = BTreeSet::new();
        for (run_id, decision_id, decision, exchanges) in &snapshot {
            match decision.state {
                DecisionState::Resolved => {
                    if !self.apply_resolution(inner, run_id, decision) {
                        continue;
                    }
                    if let Err(error) = self.hub_state.mark_applied(decision_id) {
                        warn!(decision_id = %decision_id, %error, "mark decision applied failed");
                    }
                    if let Some(run) = inner.runs.get_mut(run_id) {
                        run.decisions.remove(decision_id);
                    }
                    resolved_runs.insert(run_id.clone());
                }
                DecisionState::Open => self.poll_open_decision(inner, run_id, decision_id, decision, exchanges),
                DecisionState::Applied => {
                    if let Some(run) = inner.runs.get_mut(run_id) {
                        run.decisions.remove(decision_id);
                    }
                }
            }
        }
        let superseded: Vec<(String, String)> = {
            let mut superseded = Vec::new();
            for (run_id, run) in &inner.runs {
                if run.state.is_terminal() {
                    continue;
                }
                for (decision_id, tracked) in &run.decisions {
                    let Some(step_id) = &tracked.step_id else { continue };
                    if run.steps.get(step_id).is_some_and(|step| step.record.state.is_terminal()) {
                        superseded.push((run_id.clone(), decision_id.clone()));
                    }
                }
            }
            superseded
        };
        for (run_id, decision_id) in superseded {
            if let Err(error) = self.hub_state.close_decision(&decision_id, Resolution::Superseded) {
                warn!(decision_id = %decision_id, %error, "supersede close failed");
            }
            if let Some(run) = inner.runs.get_mut(&run_id) {
                run.decisions.remove(&decision_id);
            }
            info!(run_id = %run_id, decision_id = %decision_id, "decision superseded: its step reached a terminal state");
        }
        for run_id in resolved_runs {
            self.after_decision_resolved(inner, &run_id);
        }
    }

    fn poll_open_decision(&self, inner: &mut EngineInner, run_id: &str, decision_id: &str, decision: &HitlDecision, exchanges: &[HitlExchange]) {
        let seen = {
            let Some(run) = inner.runs.get(run_id) else { return };
            run.decisions.get(decision_id).map_or(0, |tracked| tracked.seen_turns)
        };
        let operator_turn = exchanges.len() > seen && exchanges.last().is_some_and(|turn| turn.author == ExchangeAuthor::Operator);
        if operator_turn
            && decision.kind == DecisionKind::Request
            && let Some(step_id) = &decision.step_id
        {
            let parked = {
                let Some(run) = inner.runs.get(run_id) else { return };
                run.steps.get(step_id).is_some_and(|step| step.record.state == StepState::AwaitingDecision)
            };
            if parked {
                info!(run_id = %run_id, decision_id = %decision_id, step_id = %step_id, "decision reframed; re-presented to the requesting agent");
                self.emit(
                    run_id,
                    "decision.reframed",
                    format!("decision {decision_id} reframed; re-presented to the requesting agent"),
                );
                self.resume_parked_step(inner, run_id, step_id, format_thread(exchanges));
            }
        }
        if let Some(run) = inner.runs.get_mut(run_id)
            && let Some(tracked) = run.decisions.get_mut(decision_id)
        {
            tracked.seen_turns = exchanges.len();
        }
    }

    fn apply_resolution(&self, inner: &mut EngineInner, run_id: &str, decision: &HitlDecision) -> bool {
        if let Some(resolution) = decision.resolution {
            self.emit(
                run_id,
                "decision.resolved",
                format!("decision {} resolved as {resolution:?}", decision.decision_id),
            );
        }
        match (decision.kind, decision.resolution) {
            (DecisionKind::Recovery, Some(Resolution::Cancel)) => self.cancel_run(inner, run_id),
            (DecisionKind::Recovery, Some(Resolution::Rerun)) => self.rerun_run(inner, run_id, decision),
            (DecisionKind::Recovery, Some(Resolution::ForceProceed)) => self.force_proceed(inner, run_id),
            (DecisionKind::Recovery, Some(Resolution::Edit)) => return self.edit_run(inner, run_id, decision),
            (DecisionKind::Gate, Some(Resolution::Approve)) => self.approve_gate(inner, run_id, decision),
            (DecisionKind::Gate, Some(Resolution::Reject)) => self.reject_gate(inner, run_id, decision),
            (DecisionKind::Request, Some(Resolution::Answer)) => self.answer_request(inner, run_id, decision),
            _ => {}
        }
        true
    }

    fn cancel_run(&self, inner: &mut EngineInner, run_id: &str) {
        {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            run.state = RunState::Cancelled;
            let _ = self.hub_state.update_run_state(run_id, run.state);
            let live: Vec<String> = run
                .steps
                .iter()
                .filter(|(_, step)| !step.record.state.is_terminal())
                .map(|(step_id, _)| step_id.clone())
                .collect();
            for step_id in live {
                if let Some(step) = run.steps.get_mut(&step_id) {
                    step.record.state = StepState::Cancelled;
                    step.in_flight = false;
                    step.record.awaiting_refire = false;
                    step.record.pending_refire = None;
                    step.retry_at = None;
                    step.orphan_deadline = None;
                    let _ = self.hub_state.upsert_step(run_id, &step.record);
                }
            }
            let open: Vec<String> = run.decisions.keys().cloned().collect();
            for decision_id in open {
                if let Err(error) = self.hub_state.close_decision(&decision_id, Resolution::Superseded) {
                    warn!(decision_id = %decision_id, %error, "cancel decision close failed");
                }
            }
            run.decisions.clear();
        }
        self.emit(run_id, "run.cancelled", "run cancelled by its recovery decision".to_owned());
        self.unpin_models(inner, run_id);
        for assignments in inner.in_flight_by_node.values_mut() {
            assignments.retain(|(rid, _)| rid != run_id);
        }
        info!(run_id = %run_id, "run cancelled by its recovery decision");
    }

    fn rerun_run(&self, inner: &mut EngineInner, run_id: &str, decision: &HitlDecision) {
        let (reset, failed): (Vec<String>, Vec<String>) = {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let failed_pools: HashSet<String> = run
                .steps
                .values()
                .filter(|step| step.record.origin == StepOrigin::Worker && step.record.state == StepState::Failed)
                .filter_map(|step| step.record.pool_id.clone())
                .collect();
            let ids: Vec<String> = run
                .steps
                .iter()
                .filter(|(id, step)| matches!(step.record.state, StepState::Failed | StepState::Skipped | StepState::Inactive) || failed_pools.contains(*id))
                .map(|(step_id, _)| step_id.clone())
                .collect();
            let failed: Vec<String> = ids
                .iter()
                .filter(|step_id| run.steps.get(*step_id).is_some_and(|step| step.record.state == StepState::Failed))
                .cloned()
                .collect();
            for step_id in &ids {
                if let Some(step) = run.steps.get_mut(step_id) {
                    step.record.state = StepState::Queued;
                    step.record.attempts = 0;
                    step.record.port = None;
                    step.record.output = None;
                    if step.record.origin != StepOrigin::Worker {
                        step.record.injected = None;
                    }
                    step.record.node_id = None;
                    step.record.awaiting_refire = false;
                    step.record.pending_refire = None;
                    step.retry_at = None;
                    step.orphan_deadline = None;
                    let _ = self.hub_state.upsert_step(run_id, &step.record);
                }
            }
            (ids, failed)
        };
        {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            for pool_id in &reset {
                if run.workflow.step(pool_id).is_some_and(StepDef::is_pool)
                    && run.steps.values().any(|step| step.record.pool_id.as_deref() == Some(pool_id))
                    && let Some(pool) = run.steps.get_mut(pool_id)
                {
                    pool.record.state = StepState::Running;
                    let _ = self.hub_state.upsert_step(run_id, &pool.record);
                }
            }
            run.budgets = initial_budgets(&run.workflow).into_iter().collect();
            let budget_rows: Vec<(usize, u32)> = run.budgets.iter().map(|(index, remaining)| (*index, *remaining)).collect();
            let _ = self.hub_state.save_budgets(run_id, &budget_rows);
            run.retry_overrides.clear();
            let retry = decision
                .role
                .clone()
                .map(RetryOverride::Role)
                .or_else(|| decision.model.clone().map(RetryOverride::Model));
            if let Some(retry) = retry {
                for step_id in &failed {
                    run.retry_overrides.insert(step_id.clone(), retry.clone());
                }
            }
            run.state = RunState::Running;
            let _ = self.hub_state.update_run_state(run_id, run.state);
        }
        info!(run_id = %run_id, steps = reset.len(), "run re-running after its recovery decision");
        self.emit(run_id, "run.rerun", format!("run re-running with {} steps reset", reset.len()));
    }

    fn force_proceed(&self, inner: &mut EngineInner, run_id: &str) {
        let forced: Vec<String> = {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let ids: Vec<String> = run
                .steps
                .iter()
                .filter(|(_, step)| step.record.state == StepState::Skipped)
                .map(|(step_id, _)| step_id.clone())
                .collect();
            for step_id in &ids {
                if let Some(step) = run.steps.get_mut(step_id) {
                    step.record.state = StepState::Queued;
                    step.record.attempts = 0;
                    step.record.port = None;
                    step.record.output = None;
                    step.record.node_id = None;
                    step.retry_at = None;
                    step.orphan_deadline = None;
                    let _ = self.hub_state.upsert_step(run_id, &step.record);
                }
            }
            ids
        };
        {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            run.state = RunState::Running;
            let _ = self.hub_state.update_run_state(run_id, run.state);
        }
        info!(run_id = %run_id, steps = forced.len(), "run force-proceeding skipped steps with missing input");
        self.emit(run_id, "run.force_proceeded", format!("force-proceed re-queued {} skipped steps", forced.len()));
    }

    fn edit_run(&self, inner: &mut EngineInner, run_id: &str, decision: &HitlDecision) -> bool {
        let Some(definition) = decision.edit_definition.as_deref() else {
            return false;
        };
        let workflow: Workflow = match serde_json::from_str(definition) {
            Ok(workflow) => workflow,
            Err(error) => {
                warn!(run_id = %run_id, %error, "edited definition unparseable; run stays paused");
                return false;
            }
        };
        let classified = match workflow.validate() {
            Ok(classified) => classified,
            Err(error) => {
                warn!(run_id = %run_id, %error, "edited definition invalid; run stays paused");
                return false;
            }
        };
        let Some(run) = inner.runs.get_mut(run_id) else { return false };
        let new_ids: BTreeSet<&str> = classified.steps.iter().map(|step| step.id.as_str()).collect();
        let mut steps = run.steps.clone();
        steps.retain(|id, step| match &step.record.pool_id {
            Some(pool_id) => {
                classified.step(pool_id).is_some_and(StepDef::is_pool) && run.steps.get(pool_id).is_some_and(|pool| pool.record.state == StepState::Completed)
            }
            None => new_ids.contains(id.as_str()),
        });
        for def in &classified.steps {
            let step = steps
                .entry(def.id.clone())
                .or_insert_with(|| StepRuntime::from_record(StepRecord::new(&def.id, StepOrigin::Authored)));
            if step.record.state != StepState::Completed {
                step.record.state = StepState::Queued;
                step.record.attempts = 0;
                step.record.port = None;
                step.record.output = None;
                step.record.injected = None;
                step.record.node_id = None;
                step.in_flight = false;
                step.record.awaiting_refire = false;
                step.record.pending_refire = None;
                step.retry_at = None;
                step.orphan_deadline = None;
            }
        }
        let budgets = initial_budgets(&classified);
        let records: Vec<_> = steps.values().map(|step| step.record.clone()).collect();
        if let Err(error) = self
            .hub_state
            .replace_run_definition(run_id, definition, &records, &budgets, &decision.decision_id)
        {
            warn!(run_id = %run_id, %error, "recovery edit persistence failed");
            return false;
        }
        for decision_id in run.decisions.keys() {
            if let Err(error) = self.hub_state.close_decision(decision_id, Resolution::Superseded) {
                warn!(decision_id = %decision_id, %error, "edit decision close failed");
            }
        }
        run.decisions.clear();
        run.steps = steps;
        run.workflow = classified;
        run.budgets = budgets.into_iter().collect();
        run.retry_overrides.clear();
        run.state = RunState::Running;
        for assignments in inner.in_flight_by_node.values_mut() {
            assignments.retain(|(rid, _)| rid != run_id);
        }
        self.emit(run_id, "run.edited", "run definition edited; resuming on the edited definition".to_owned());
        info!(run_id = %run_id, "run definition edited; resuming on the edited definition");
        self.settle_check(inner, run_id);
        true
    }

    fn approve_gate(&self, inner: &mut EngineInner, run_id: &str, decision: &HitlDecision) {
        let Some(step_id) = decision.step_id.as_deref() else { return };
        {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(step_id) else { return };
            step.record.state = StepState::Completed;
            step.record.output.clone_from(&decision.note);
            step.record.node_id = None;
            step.retry_at = None;
            step.orphan_deadline = None;
            let _ = self.hub_state.upsert_step(run_id, &step.record);
        }
        info!(run_id = %run_id, step_id = %step_id, "hitl gate approved");
        self.emit(run_id, "gate.approved", format!("hitl gate approved for step {step_id}"));
        self.evaluate_outgoing(inner, run_id, step_id);
    }

    fn reject_gate(&self, inner: &mut EngineInner, run_id: &str, decision: &HitlDecision) {
        let Some(step_id) = decision.step_id.as_deref() else { return };
        info!(run_id = %run_id, step_id = %step_id, "hitl gate rejected");
        self.crystallize(inner, run_id, step_id, None);
    }

    fn answer_request(&self, inner: &mut EngineInner, run_id: &str, decision: &HitlDecision) {
        let Some(step_id) = decision.step_id.as_deref() else { return };
        let exchanges = match self.hub_state.exchanges(&decision.decision_id) {
            Ok(exchanges) => exchanges,
            Err(error) => {
                warn!(decision_id = %decision.decision_id, %error, "exchange read failed; resuming without thread context");
                Vec::new()
            }
        };
        info!(run_id = %run_id, step_id = %step_id, decision_id = %decision.decision_id, "request answered; re-presenting the step with the exchange");
        self.resume_parked_step(inner, run_id, step_id, format_thread(&exchanges));
    }

    fn resume_parked_step(&self, inner: &mut EngineInner, run_id: &str, step_id: &str, context: String) {
        let ready = {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(step_id) else { return };
            if step.record.state == StepState::AwaitingDecision {
                step.record.state = StepState::Queued;
                step.record.attempts = 0;
                step.record.injected = Some(context);
                step.retry_at = None;
                step.orphan_deadline = None;
                step.record.awaiting_refire = false;
                let _ = self.hub_state.upsert_step(run_id, &step.record);
                true
            } else {
                false
            }
        };
        if ready {
            self.run_step(inner, run_id, step_id);
        }
    }

    fn after_decision_resolved(&self, inner: &mut EngineInner, run_id: &str) {
        let has_open = {
            let Some(run) = inner.runs.get(run_id) else { return };
            !run.decisions.is_empty()
        };
        if has_open {
            return;
        }
        let resumed = {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            if run.state == RunState::AwaitingDecision {
                run.state = RunState::Running;
                let _ = self.hub_state.update_run_state(run_id, run.state);
                true
            } else {
                false
            }
        };
        if resumed {
            self.settle_check(inner, run_id);
        }
    }

    fn emit(&self, run_id: &str, kind: &str, detail: String) {
        let Some(tx) = &self.provenance_tx else {
            return;
        };
        let event = ProvenanceEvent {
            at_ms: now_ms(),
            kind: kind.to_owned(),
            detail,
        };
        let message = Message::RunProvenance(RunProvenance {
            run_id: run_id.to_owned(),
            events: vec![event],
        });
        if tx.send(message).is_err() {
            debug!(run_id = %run_id, %kind, "provenance channel closed; event dropped");
        }
    }

    fn emit_transcript(&self, run_id: &str, step_id: &str, attempt: u32, prompt: Option<&str>, output: &str) {
        let Some(tx) = &self.provenance_tx else {
            return;
        };
        let content = match prompt {
            Some(prompt) => format!("prompt:\n{prompt}\n\noutput:\n{output}"),
            None => output.to_owned(),
        };
        let message = Message::RunTranscript(RunTranscript {
            run_id: run_id.to_owned(),
            step_id: step_id.to_owned(),
            attempt,
            content,
        });
        if tx.send(message).is_err() {
            debug!(run_id = %run_id, step_id = %step_id, "provenance channel closed; transcript dropped");
        }
    }

    fn emit_artifact(&self, run_id: &str, step_id: &str, output: &str) {
        let Some(tx) = &self.provenance_tx else {
            return;
        };
        let message = Message::RunArtifact(RunArtifact {
            run_id: run_id.to_owned(),
            path: format!("steps/{step_id}.txt"),
            bytes: aankh_protocol::hex::encode(output.as_bytes()),
        });
        if tx.send(message).is_err() {
            debug!(run_id = %run_id, step_id = %step_id, "provenance channel closed; artifact dropped");
        }
    }

    fn unpin_models(&self, inner: &mut EngineInner, run_id: &str) {
        let pinned: Vec<(String, String)> = {
            let Some(run) = inner.runs.get_mut(run_id) else {
                return;
            };
            std::mem::take(&mut run.pinned).into_iter().collect()
        };
        for (model, node_id) in pinned {
            let message = Message::WeightUse(WeightUse { model, in_use: false });
            if self.dispatch_tx.blocking_send((node_id, message)).is_err() {
                debug!(run_id = %run_id, "dispatch channel closed; weight unpin dropped");
            }
        }
    }

    fn requirement_for(run: &RunRuntime, step_id: &str) -> Requirement {
        let def = run.workflow.step(step_id).or_else(|| {
            run.steps
                .get(step_id)
                .and_then(|step| step.record.pool_id.as_deref())
                .and_then(|pool_id| run.workflow.step(pool_id))
        });
        let retry_override = run.retry_overrides.get(step_id).or_else(|| {
            run.steps
                .get(step_id)
                .and_then(|step| step.record.pool_id.as_deref())
                .and_then(|pool_id| run.retry_overrides.get(pool_id))
        });
        match retry_override {
            Some(RetryOverride::Role(role)) => Requirement::Role(role.clone()),
            Some(RetryOverride::Model(model)) => Requirement::Model(model.clone()),
            None => match (def.and_then(|def| def.model.clone()), def.and_then(|def| def.role.clone())) {
                (Some(model), _) => Requirement::Model(model),
                (None, Some(role)) => Requirement::Role(role),
                (None, None) => Requirement::Unspecified,
            },
        }
    }

    fn prefetch_weights(&self, inner: &mut EngineInner, run_id: &str, step_id: &str, node_id: &str) {
        let lab = match self.hub_state.lab_snapshot() {
            Ok(lab) => lab,
            Err(error) => {
                debug!(run_id = %run_id, step_id = %step_id, %error, "lab config unavailable for weight prefetch");
                return;
            }
        };
        let wanted: Vec<(String, Option<SourceSpec>)> = {
            let Some(run) = inner.runs.get(run_id) else {
                return;
            };
            let mut targets = vec![step_id.to_owned()];
            targets.extend(run.workflow.outgoing_dependencies(step_id).into_iter().map(|edge| edge.to.clone()));
            let mut wanted = Vec::new();
            for target in targets {
                let requirement = Self::requirement_for(run, &target);
                if let Ok(resolved) = resolve_model(&lab, &requirement)
                    && let Some(model) = resolved.model
                {
                    wanted.push((model, resolved.source));
                }
            }
            wanted
        };
        for (model, source) in wanted {
            if inner.prefetched.insert((node_id.to_owned(), model.clone())) {
                let message = Message::WeightFetch(WeightFetch { model: model.clone(), source });
                if self.dispatch_tx.blocking_send((node_id.to_owned(), message)).is_err() {
                    warn!(run_id = %run_id, step_id = %step_id, "dispatch channel closed; weight prefetch dropped");
                } else {
                    debug!(run_id = %run_id, node_id = %node_id, model = %model, "hub instructed a weight prefetch");
                }
            }
        }
    }
}

pub fn initial_budgets(classified: &ClassifiedWorkflow) -> Vec<(usize, u32)> {
    classified
        .edges
        .iter()
        .enumerate()
        .filter_map(|(index, edge)| match &edge.kind {
            EdgeKind::Loopback { budget, .. } => Some((index, *budget)),
            _ => None,
        })
        .collect()
}

fn steps_between(workflow: &ClassifiedWorkflow, target: &str, source: &str) -> Vec<String> {
    let downstream = reachable(workflow, target, |edge| (&edge.from, &edge.to));
    let upstream = reachable(workflow, source, |edge| (&edge.to, &edge.from));
    workflow
        .steps
        .iter()
        .map(|step| step.id.as_str())
        .filter(|id| *id != target && *id != source && downstream.contains(id) && upstream.contains(id))
        .map(str::to_owned)
        .collect()
}

fn reachable<'a>(workflow: &'a ClassifiedWorkflow, start: &'a str, ends: fn(&'a ClassifiedEdge) -> (&'a str, &'a str)) -> HashSet<&'a str> {
    let mut seen = HashSet::new();
    let mut frontier = vec![start];
    while let Some(id) = frontier.pop() {
        for edge in workflow.edges.iter().filter(|edge| !matches!(edge.kind, EdgeKind::Loopback { .. })) {
            let (near, far) = ends(edge);
            if near == id && seen.insert(far) {
                frontier.push(far);
            }
        }
    }
    seen
}

fn load_runtime(loaded: &LoadedRun) -> Result<RunRuntime> {
    let workflow: Workflow = serde_json::from_str(&loaded.record.definition).context("parse stored workflow definition")?;
    let classified = workflow.validate().context("validate stored workflow definition")?;
    let steps: HashMap<String, StepRuntime> = loaded
        .steps
        .iter()
        .map(|record| (record.step_id.clone(), StepRuntime::from_record(record.clone())))
        .collect();
    let budgets: HashMap<usize, u32> = loaded.budgets.iter().map(|(index, remaining)| (*index, *remaining)).collect();
    Ok(RunRuntime {
        workflow: classified,
        state: loaded.record.state,
        steps,
        budgets,
        decisions: HashMap::new(),
        retry_overrides: HashMap::new(),
        pinned: BTreeSet::new(),
    })
}

fn format_thread(exchanges: &[HitlExchange]) -> String {
    exchanges
        .iter()
        .map(|turn| format!("{}: {}", turn.author.as_str(), turn.text))
        .collect::<Vec<_>>()
        .join("\n")
}

fn now_ms() -> u64 {
    match SystemTime::now().duration_since(SystemTime::UNIX_EPOCH) {
        Ok(duration) => u64::try_from(duration.as_millis()).unwrap_or(u64::MAX),
        Err(_) => 0,
    }
}
