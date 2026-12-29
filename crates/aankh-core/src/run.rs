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
use crate::hub_state::SchedulerDecisionMutation;
use crate::hub_state::SchedulerResultMutation;
use crate::hub_state::SchedulerResultOutcome;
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

#[derive(Clone)]
struct OpenDecision {
    kind: DecisionKind,
    step_id: Option<String>,
    seen_turns: usize,
}

#[derive(Clone)]
struct RunRuntime {
    workflow: ClassifiedWorkflow,
    state: RunState,
    steps: HashMap<String, StepRuntime>,
    budgets: HashMap<usize, u32>,
    decisions: HashMap<String, OpenDecision>,
    retry_overrides: HashMap<String, RetryOverride>,
    pinned: BTreeSet<(String, String)>,
}

enum ResultDecision {
    Open {
        id: String,
        step_id: Option<String>,
        kind: DecisionKind,
        prompt: String,
    },
    Prompt {
        id: String,
        prompt: String,
    },
    Exchange {
        id: String,
        author: ExchangeAuthor,
        text: String,
    },
    Close {
        id: String,
        resolution: Resolution,
    },
    Apply {
        id: String,
    },
}

impl ResultDecision {
    fn as_mutation(&self) -> SchedulerDecisionMutation<'_> {
        match self {
            Self::Open { id, step_id, kind, prompt } => SchedulerDecisionMutation::Open {
                id,
                step_id: step_id.as_deref(),
                kind: *kind,
                prompt,
            },
            Self::Prompt { id, prompt } => SchedulerDecisionMutation::Prompt { id, prompt },
            Self::Exchange { id, author, text } => SchedulerDecisionMutation::Exchange { id, author: *author, text },
            Self::Close { id, resolution } => SchedulerDecisionMutation::Close { id, resolution: *resolution },
            Self::Apply { id } => SchedulerDecisionMutation::Apply { id },
        }
    }
}

struct ResultPlan {
    run: RunRuntime,
    decisions: Vec<ResultDecision>,
    provenance: Vec<Message>,
}

impl ResultPlan {
    fn apply(&mut self, result: &StepResult, retry_delay: Duration) -> Result<()> {
        let run_id = result.run_id.as_str();
        let step_id = result.step_id.as_str();
        let step = self.run.steps.get_mut(step_id).context("result step missing")?;
        step.in_flight = false;
        step.orphan_deadline = None;
        if let Some(question) = result.request.as_deref() {
            self.request(run_id, step_id, question)?;
        } else if result.error.is_some() || result.output.is_none() {
            let max_attempts = self
                .run
                .workflow
                .step(step_id)
                .or_else(|| {
                    self.run
                        .steps
                        .get(step_id)
                        .and_then(|step| step.record.pool_id.as_deref())
                        .and_then(|pool_id| self.run.workflow.step(pool_id))
                })
                .map_or(crate::workflow::DEFAULT_MAX_ATTEMPTS, StepDef::max_attempts);
            let step = self.run.steps.get_mut(step_id).context("result step missing")?;
            if step.record.attempts < max_attempts {
                step.record.state = StepState::Queued;
                step.record.node_id = None;
                step.retry_at = Some(deadline_after(retry_delay));
                self.event(run_id, "step.retryable_failure", format!("step {step_id} scheduled for retry"));
            } else {
                self.crystallize(run_id, step_id, None)?;
                self.propagate(run_id, step_id, retry_delay)?;
            }
        } else if let Some(output) = result.output.as_deref() {
            if let Some(port) = result.port.as_deref() {
                let step = self.run.steps.get_mut(step_id).context("result step missing")?;
                step.record.port = Some(port.to_owned());
                step.record.output = Some(output.to_owned());
                step.record.node_id = None;
                step.retry_at = None;
                let loopbacks: Vec<_> = self
                    .run
                    .workflow
                    .edges
                    .iter()
                    .enumerate()
                    .filter_map(|(index, edge)| match &edge.kind {
                        EdgeKind::Loopback { port: edge_port, budget } if edge.from == step_id && edge_port == port => Some((index, edge.to.clone(), *budget)),
                        _ => None,
                    })
                    .collect();
                let mut exhausted = loopbacks.is_empty();
                for (index, _, budget) in &loopbacks {
                    let remaining = self.run.budgets.entry(*index).or_insert(*budget);
                    *remaining = remaining.saturating_sub(1);
                    exhausted |= *remaining == 0;
                }
                if exhausted {
                    self.crystallize(run_id, step_id, Some(port))?;
                    let branches: Vec<_> = self.run.workflow.branches_from(step_id, port).into_iter().map(|edge| edge.to.clone()).collect();
                    for target in branches {
                        self.prepare_ready(run_id, &target, retry_delay)?;
                    }
                    self.propagate(run_id, step_id, retry_delay)?;
                } else {
                    let ready: Vec<_> = loopbacks
                        .iter()
                        .filter(|(_, target, _)| self.run.steps.get(target).is_some_and(|step| step.record.state == StepState::Completed))
                        .map(|(_, target, _)| target.clone())
                        .collect();
                    for (_, target, _) in &loopbacks {
                        self.fire_loopback(target, step_id, output);
                    }
                    let step = self.run.steps.get_mut(step_id).context("result step missing")?;
                    step.record.awaiting_refire = true;
                    step.record.state = StepState::Running;
                    for target in ready {
                        self.prepare_ready(run_id, &target, retry_delay)?;
                    }
                }
            } else {
                let prompt = self.prompt_for(step_id);
                let step = self.run.steps.get_mut(step_id).context("result step missing")?;
                step.record.state = StepState::Completed;
                step.record.output = Some(output.to_owned());
                step.record.port = None;
                step.record.node_id = None;
                step.retry_at = None;
                let attempt = step.record.attempts;
                let pending = step.record.pending_refire.take();
                self.event(run_id, "step.completed", format!("step {step_id} completed on attempt {attempt}"));
                self.transcript(run_id, step_id, attempt, prompt.as_deref(), output);
                self.provenance.push(Message::RunArtifact(RunArtifact {
                    run_id: run_id.to_owned(),
                    path: format!("steps/{step_id}.txt"),
                    bytes: aankh_protocol::hex::encode(output.as_bytes()),
                }));
                if let Some(injected) = pending {
                    self.run.retry_overrides.remove(step_id);
                    self.run.steps.get_mut(step_id).context("result step missing")?.requeue(Some(injected));
                } else {
                    for (index, edge) in self.run.workflow.edges.iter().enumerate() {
                        if edge.from == step_id
                            && let EdgeKind::Loopback { budget, .. } = &edge.kind
                        {
                            self.run.budgets.insert(index, *budget);
                        }
                    }
                    self.propagate(run_id, step_id, retry_delay)?;
                }
            }
        }
        let step = self.run.steps.get_mut(step_id).context("result step missing")?;
        if !step.record.state.is_terminal()
            && let Some(injected) = step.record.pending_refire.take()
        {
            self.run.retry_overrides.remove(step_id);
            step.requeue(Some(injected));
        }
        self.settle(run_id);
        Ok(())
    }

    fn prompt_for(&self, step_id: &str) -> Option<String> {
        let step = self.run.steps.get(step_id)?;
        step.last_prompt.clone().or_else(|| {
            self.run
                .workflow
                .step(step_id)
                .or_else(|| step.record.pool_id.as_deref().and_then(|pool_id| self.run.workflow.step(pool_id)))
                .map(|def| def.prompt.clone())
        })
    }

    fn event(&mut self, run_id: &str, kind: &str, detail: String) {
        self.provenance.push(Message::RunProvenance(RunProvenance {
            run_id: run_id.to_owned(),
            events: vec![ProvenanceEvent {
                at_ms: now_ms(),
                kind: kind.to_owned(),
                detail,
            }],
        }));
    }

    fn transcript(&mut self, run_id: &str, step_id: &str, attempt: u32, prompt: Option<&str>, output: &str) {
        let content = prompt.map_or_else(|| output.to_owned(), |prompt| format!("prompt:\n{prompt}\n\noutput:\n{output}"));
        self.provenance.push(Message::RunTranscript(RunTranscript {
            run_id: run_id.to_owned(),
            step_id: step_id.to_owned(),
            attempt,
            content,
        }));
    }

    fn request(&mut self, run_id: &str, step_id: &str, question: &str) -> Result<()> {
        let step = self.run.steps.get_mut(step_id).context("result step missing")?;
        step.record.state = StepState::AwaitingDecision;
        step.record.node_id = None;
        step.record.awaiting_refire = false;
        step.retry_at = None;
        step.orphan_deadline = None;
        if matches!(self.run.state, RunState::Running | RunState::Queued) {
            self.run.state = RunState::AwaitingDecision;
        }
        let existing = self
            .run
            .decisions
            .iter()
            .find(|(_, tracked)| tracked.kind == DecisionKind::Request && tracked.step_id.as_deref() == Some(step_id))
            .map(|(id, _)| id.clone());
        let id = if let Some(id) = existing {
            self.decisions.push(ResultDecision::Prompt {
                id: id.clone(),
                prompt: question.to_owned(),
            });
            id
        } else {
            let id = new_decision_id();
            self.decisions.push(ResultDecision::Open {
                id: id.clone(),
                step_id: Some(step_id.to_owned()),
                kind: DecisionKind::Request,
                prompt: question.to_owned(),
            });
            self.run.decisions.insert(
                id.clone(),
                OpenDecision {
                    kind: DecisionKind::Request,
                    step_id: Some(step_id.to_owned()),
                    seen_turns: 0,
                },
            );
            id
        };
        self.decisions.push(ResultDecision::Exchange {
            id: id.clone(),
            author: ExchangeAuthor::Agent,
            text: question.to_owned(),
        });
        if let Some(tracked) = self.run.decisions.get_mut(&id) {
            tracked.seen_turns += 1;
        }
        self.event(run_id, "decision.opened", format!("request decision {id} opened for step {step_id}"));
        Ok(())
    }

    fn reset_path_step(&mut self, step_id: &str) {
        let workers: Vec<String> = self
            .run
            .steps
            .iter()
            .filter(|(_, step)| step.record.pool_id.as_deref() == Some(step_id))
            .map(|(id, _)| id.clone())
            .collect();
        for id in workers {
            self.run.steps.remove(&id);
        }
        let Some(step) = self.run.steps.get_mut(step_id) else { return };
        if step.record.state == StepState::Queued {
            return;
        }
        self.run.retry_overrides.remove(step_id);
        step.requeue(None);
        let decisions: Vec<String> = self
            .run
            .decisions
            .iter()
            .filter(|(_, tracked)| tracked.step_id.as_deref() == Some(step_id))
            .map(|(id, _)| id.clone())
            .collect();
        for id in decisions {
            self.run.decisions.remove(&id);
            self.decisions.push(ResultDecision::Close {
                id,
                resolution: Resolution::Superseded,
            });
        }
    }

    fn fire_loopback(&mut self, target: &str, source: &str, output: &str) {
        if !self
            .run
            .steps
            .get(target)
            .is_some_and(|step| matches!(step.record.state, StepState::Completed | StepState::Running | StepState::Queued))
        {
            return;
        }
        for id in steps_between(&self.run.workflow, target, source) {
            self.reset_path_step(&id);
        }
        let Some(step) = self.run.steps.get_mut(target) else { return };
        match step.record.state {
            StepState::Completed => {
                self.run.retry_overrides.remove(target);
                step.requeue(Some(output.to_owned()));
            }
            StepState::Running if step.record.awaiting_refire => step.record.injected = Some(output.to_owned()),
            StepState::Running => step.record.pending_refire = Some(output.to_owned()),
            StepState::Queued => step.record.injected = Some(output.to_owned()),
            _ => {}
        }
    }

    fn crystallize(&mut self, run_id: &str, step_id: &str, port: Option<&str>) -> Result<()> {
        let prompt = self.prompt_for(step_id);
        let step = self.run.steps.get_mut(step_id).context("result step missing")?;
        step.record.state = StepState::Failed;
        step.record.node_id = None;
        step.record.awaiting_refire = false;
        step.record.pending_refire = None;
        step.record.port = port.map(str::to_owned);
        step.retry_at = None;
        step.orphan_deadline = None;
        let transcript = step.record.output.clone().map(|output| (step.record.attempts, prompt, output));
        self.event(
            run_id,
            "step.failed",
            format!(
                "step {step_id} crystallized as failed{}",
                port.map_or(String::new(), |port| format!(" on port {port}"))
            ),
        );
        if let Some((attempt, prompt, output)) = transcript {
            self.transcript(run_id, step_id, attempt, prompt.as_deref(), &output);
        }
        Ok(())
    }

    fn settle_pool(&mut self, step_id: &str) -> Option<String> {
        let step = self.run.steps.get(step_id)?;
        let pool_id = (step.record.origin == StepOrigin::Worker).then(|| step.record.pool_id.clone()).flatten()?;
        if self
            .run
            .steps
            .values()
            .any(|step| step.record.pool_id.as_deref() == Some(&pool_id) && !step.record.state.is_terminal())
        {
            return None;
        }
        let mut outputs: Vec<_> = self
            .run
            .steps
            .values()
            .filter(|step| step.record.pool_id.as_deref() == Some(&pool_id) && step.record.state == StepState::Completed)
            .filter_map(|step| step.record.output.as_ref().map(|output| (&step.record.step_id, output)))
            .collect();
        outputs.sort_by(|a, b| a.0.cmp(b.0));
        let output = outputs.into_iter().map(|(_, output)| output.as_str()).collect::<Vec<_>>().join("\n");
        let pool = self.run.steps.get_mut(&pool_id)?;
        if pool.record.state.is_terminal() {
            return None;
        }
        pool.record.state = StepState::Completed;
        pool.record.output = Some(output);
        Some(pool_id)
    }

    fn prepare_ready(&mut self, run_id: &str, step_id: &str, retry_delay: Duration) -> Result<()> {
        if self.run.state.is_terminal() || !RunEngine::deps_satisfied(&self.run, step_id) {
            return Ok(());
        }
        let Some(step) = self.run.steps.get_mut(step_id) else { return Ok(()) };
        if step.record.awaiting_refire && !step.record.state.is_terminal() && !step.in_flight {
            self.run.retry_overrides.remove(step_id);
            let injected = step.record.injected.take();
            step.requeue(injected);
        }
        if step.record.state != StepState::Queued || step.in_flight || step.retry_at.is_some() {
            return Ok(());
        }
        let Some(def) = self.run.workflow.step(step_id) else { return Ok(()) };
        match def.kind {
            StepKind::Hitl => {
                let prompt = def.prompt.clone();
                let id = new_decision_id();
                self.decisions.push(ResultDecision::Open {
                    id: id.clone(),
                    step_id: Some(step_id.to_owned()),
                    kind: DecisionKind::Gate,
                    prompt,
                });
                let step = self.run.steps.get_mut(step_id).context("gate step missing")?;
                step.record.state = StepState::AwaitingDecision;
                step.orphan_deadline = None;
                if matches!(self.run.state, RunState::Running | RunState::Queued) {
                    self.run.state = RunState::AwaitingDecision;
                }
                self.run.decisions.insert(
                    id.clone(),
                    OpenDecision {
                        kind: DecisionKind::Gate,
                        step_id: Some(step_id.to_owned()),
                        seen_turns: 0,
                    },
                );
                self.event(run_id, "decision.opened", format!("gate decision {id} opened for step {step_id}"));
            }
            StepKind::Pool => {
                let cap = def.cap.unwrap_or(1);
                let output = self.run.workflow.incoming_dependencies(step_id).iter().find_map(|edge| {
                    self.run
                        .steps
                        .get(&edge.from)
                        .filter(|source| source.record.state == StepState::Completed)
                        .and_then(|source| source.record.output.as_deref())
                });
                let requests: Vec<String> = output.map_or_else(Vec::new, |text| {
                    text.lines()
                        .map(str::trim)
                        .filter(|line| !line.is_empty())
                        .take(cap)
                        .map(str::to_owned)
                        .collect()
                });
                if requests.is_empty() {
                    let max_attempts = def.max_attempts();
                    let step = self.run.steps.get_mut(step_id).context("pool step missing")?;
                    step.record.attempts += 1;
                    if step.record.attempts < max_attempts {
                        step.record.state = StepState::Queued;
                        step.record.node_id = None;
                        step.retry_at = Some(deadline_after(retry_delay));
                        self.event(run_id, "step.retryable_failure", format!("step {step_id} scheduled for retry"));
                    } else {
                        self.crystallize(run_id, step_id, None)?;
                        self.propagate(run_id, step_id, retry_delay)?;
                    }
                } else {
                    let pool = self.run.steps.get_mut(step_id).context("pool step missing")?;
                    pool.record.state = StepState::Running;
                    pool.record.node_id = None;
                    for (index, request) in requests.into_iter().enumerate() {
                        let id = format!("{step_id}#{}", index + 1);
                        let mut record = StepRecord::new(&id, StepOrigin::Worker);
                        record.pool_id = Some(step_id.to_owned());
                        record.injected = Some(request);
                        self.run.steps.insert(id, StepRuntime::from_record(record));
                    }
                }
            }
            StepKind::Inference => {}
        }
        Ok(())
    }

    fn propagate(&mut self, run_id: &str, source_id: &str, retry_delay: Duration) -> Result<()> {
        let mut sources = vec![source_id.to_owned()];
        if let Some(pool_id) = self.settle_pool(source_id) {
            sources.push(pool_id);
        }
        while let Some(source) = sources.pop() {
            let targets: Vec<_> = self
                .run
                .workflow
                .outgoing_dependencies(&source)
                .into_iter()
                .map(|edge| edge.to.clone())
                .collect();
            for target in targets {
                let deps = self.run.workflow.incoming_dependencies(&target);
                let terminal = deps
                    .iter()
                    .all(|edge| self.run.steps.get(&edge.from).is_some_and(|step| step.record.state.is_terminal()));
                let unmet = deps
                    .iter()
                    .any(|edge| matches!(&edge.kind, EdgeKind::Dependency { minimum, .. } if RunEngine::contribution(&self.run, &edge.from) < *minimum));
                if !terminal {
                    continue;
                }
                if !unmet {
                    self.prepare_ready(run_id, &target, retry_delay)?;
                    continue;
                }
                let Some(step) = self.run.steps.get_mut(&target) else { continue };
                if step.in_flight || step.record.state.is_terminal() {
                    continue;
                }
                step.record.state = StepState::Skipped;
                step.record.node_id = None;
                step.record.awaiting_refire = false;
                step.record.pending_refire = None;
                step.retry_at = None;
                step.orphan_deadline = None;
                self.event(run_id, "step.skipped", format!("step {target} skipped: dependency minimum unmet"));
                if matches!(self.run.state, RunState::Running | RunState::Queued) {
                    self.run.state = RunState::AwaitingDecision;
                }
                if !self.run.decisions.values().any(|tracked| tracked.kind == DecisionKind::Recovery) {
                    let id = new_decision_id();
                    let prompt = "run paused for recovery: a dependency minimum went unmet and downstream steps were skipped; choose cancel, re-run, force-proceed, or edit";
                    self.decisions.push(ResultDecision::Open {
                        id: id.clone(),
                        step_id: None,
                        kind: DecisionKind::Recovery,
                        prompt: prompt.to_owned(),
                    });
                    self.run.decisions.insert(
                        id.clone(),
                        OpenDecision {
                            kind: DecisionKind::Recovery,
                            step_id: None,
                            seen_turns: 0,
                        },
                    );
                    self.event(run_id, "decision.opened", format!("recovery decision {id} opened"));
                }
                sources.push(target);
            }
        }
        Ok(())
    }

    fn settle(&mut self, run_id: &str) {
        if self.run.state.is_terminal() {
            return;
        }
        let inactive: Vec<_> = self
            .run
            .steps
            .iter()
            .filter(|(id, step)| {
                if step.record.state != StepState::Queued && !step.record.awaiting_refire {
                    return false;
                }
                let branches = self.run.workflow.incoming_branches(id);
                !branches.is_empty()
                    && branches
                        .iter()
                        .all(|edge| self.run.steps.get(&edge.from).is_some_and(|step| step.record.state.is_terminal()))
                    && !branches.iter().any(|edge| RunEngine::branch_fired(&self.run, edge))
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in inactive {
            if let Some(step) = self.run.steps.get_mut(&id) {
                step.record.state = StepState::Inactive;
                step.record.awaiting_refire = false;
            }
        }
        if self
            .run
            .steps
            .values()
            .any(|step| !step.record.state.is_terminal() || step.retry_at.is_some() || step.in_flight)
            || self.run.state == RunState::AwaitingDecision
        {
            return;
        }
        self.run.state = if self.run.steps.values().any(|step| step.record.state == StepState::Skipped) {
            RunState::AwaitingDecision
        } else if self.run.steps.values().any(|step| step.record.state == StepState::Failed) {
            RunState::CompletedWithFailures
        } else {
            RunState::Completed
        };
        if self.run.state.is_terminal() {
            self.event(run_id, "run.settled", format!("run settled as {:?}", self.run.state));
        }
    }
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
                    for (step_id, step) in &mut runtime.steps {
                        if step.in_flight {
                            if let Some(node_id) = &step.record.node_id {
                                inner
                                    .in_flight_by_node
                                    .entry(node_id.clone())
                                    .or_default()
                                    .push((loaded.record.run_id.clone(), step_id.clone()));
                            }
                            step.orphan_deadline = Some(deadline_after(config.orphan_grace));
                        }
                    }
                    for decision in hub_state.pending_decisions(&loaded.record.run_id).context("load pending decisions")? {
                        let exchanges = hub_state.exchanges(&decision.decision_id).context("load decision exchanges")?;
                        let seen_turns = if decision.kind == DecisionKind::Request {
                            exchanges
                                .iter()
                                .rposition(|turn| turn.author == ExchangeAuthor::Agent)
                                .map_or(0, |index| index + 1)
                        } else {
                            exchanges.len()
                        };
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
        let step_count = classified.steps.len();
        let provenance = Message::RunProvenance(RunProvenance {
            run_id: run_id.clone(),
            events: vec![ProvenanceEvent {
                at_ms: now_ms(),
                kind: "run.submitted".to_owned(),
                detail: format!("run submitted with {step_count} steps"),
            }],
        });
        self.hub_state.commit_run_submission(&run_id, &definition, &records, &budgets, &provenance)?;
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
        if let Some(tx) = &self.provenance_tx
            && tx.send(provenance).is_err()
        {
            debug!(run_id = %run_id, "provenance channel closed");
        }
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
                        crate::wire::hub::HubEvent::DurableStepResult { sender, result, reply } => {
                            let _ = reply.send(engine.apply_durable_result(&sender, &result));
                        }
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
        if inner.needs_reconcile {
            return;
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
        let orphans: Vec<(String, String, String)> = {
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
        for (node_id, run_id, step_id) in orphans {
            self.orphan_step(&mut inner, &node_id, &run_id, &step_id);
        }
        let mut queued: Vec<(String, String)> = {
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
        queued.sort_unstable();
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
        warn!(run_id = %run_id, step_id = %step_id, node_id = %node_id, "orphaned step failed per retry policy");
        if self.fail_step(inner, run_id, step_id)
            && let Some(assignments) = inner.in_flight_by_node.get_mut(node_id)
        {
            assignments.retain(|(rid, sid)| !(rid == run_id && sid == step_id));
        }
    }

    fn apply_durable_result(&self, sender: &str, result: &StepResult) -> Result<bool> {
        if let Some(outcome) = self.hub_state.scheduler_result_receipt(sender, result)? {
            return Ok(outcome == SchedulerResultOutcome::Replayed);
        }
        if result.outbox_id == 0 {
            return Ok(false);
        }
        let mut inner = lock(&self.inner);
        let Some(run) = inner.runs.get(&result.run_id) else { return Ok(false) };
        let Some(step) = run.steps.get(&result.step_id) else { return Ok(false) };
        if run.state.is_terminal()
            || !step.in_flight
            || step.record.node_id.as_deref() != Some(sender)
            || step.record.dispatch_id.as_deref() != Some(&result.dispatch_id)
            || step.record.attempts != result.attempt
        {
            return Ok(false);
        }
        let mut plan = ResultPlan {
            run: run.clone(),
            decisions: Vec::new(),
            provenance: Vec::new(),
        };
        plan.apply(result, self.config.retry_delay)?;
        let steps: Vec<_> = plan.run.steps.values().map(|step| step.record.clone()).collect();
        let budgets: Vec<_> = plan.run.budgets.iter().map(|(index, remaining)| (*index, *remaining)).collect();
        let decisions: Vec<_> = plan.decisions.iter().map(ResultDecision::as_mutation).collect();
        let mutation = SchedulerResultMutation {
            state: plan.run.state,
            steps: &steps,
            budgets: &budgets,
            decisions: &decisions,
            provenance: &plan.provenance,
        };
        match self.hub_state.commit_scheduler_result(sender, result, &mutation)? {
            SchedulerResultOutcome::Rejected => return Ok(false),
            SchedulerResultOutcome::Replayed => return Ok(true),
            SchedulerResultOutcome::Applied => {}
        }
        for assignments in inner.in_flight_by_node.values_mut() {
            assignments.retain(|(run_id, step_id)| run_id != &result.run_id || plan.run.steps.get(step_id).is_some_and(|step| step.in_flight));
        }
        let terminal = plan.run.state.is_terminal();
        self.publish_provenance(&result.run_id, plan.provenance);
        inner.runs.insert(result.run_id.clone(), plan.run);
        if terminal {
            self.unpin_models(&mut inner, &result.run_id);
        }
        Ok(true)
    }

    fn commit_transition(&self, inner: &mut EngineInner, run_id: &str, plan: ResultPlan) -> bool {
        if plan.decisions.is_empty()
            && plan.provenance.is_empty()
            && inner.runs.get(run_id).is_some_and(|previous| {
                previous.state == plan.run.state
                    && previous.budgets == plan.run.budgets
                    && previous.steps.len() == plan.run.steps.len()
                    && plan
                        .run
                        .steps
                        .iter()
                        .all(|(id, step)| previous.steps.get(id).is_some_and(|old| old.record == step.record))
            })
        {
            inner.runs.insert(run_id.to_owned(), plan.run);
            return true;
        }
        let steps: Vec<_> = plan.run.steps.values().map(|step| step.record.clone()).collect();
        let budgets: Vec<_> = plan.run.budgets.iter().map(|(index, remaining)| (*index, *remaining)).collect();
        let decisions: Vec<_> = plan.decisions.iter().map(ResultDecision::as_mutation).collect();
        let mutation = SchedulerResultMutation {
            state: plan.run.state,
            steps: &steps,
            budgets: &budgets,
            decisions: &decisions,
            provenance: &plan.provenance,
        };
        if let Err(error) = self.hub_state.commit_scheduler_transition(run_id, &mutation) {
            warn!(run_id, %error, "scheduler transition persistence failed");
            return false;
        }
        let terminal = plan.run.state.is_terminal();
        self.publish_provenance(run_id, plan.provenance);
        inner.runs.insert(run_id.to_owned(), plan.run);
        if terminal {
            self.unpin_models(inner, run_id);
        }
        true
    }

    fn publish_provenance(&self, run_id: &str, messages: Vec<Message>) {
        if let Some(tx) = &self.provenance_tx {
            for message in messages {
                if tx.send(message).is_err() {
                    debug!(run_id, "provenance channel closed");
                    break;
                }
            }
        }
    }

    fn fail_step(&self, inner: &mut EngineInner, run_id: &str, step_id: &str) -> bool {
        let Some(run) = inner.runs.get(run_id).cloned() else { return false };
        let mut plan = ResultPlan {
            run,
            decisions: Vec::new(),
            provenance: Vec::new(),
        };
        let max_attempts = plan
            .run
            .workflow
            .step(step_id)
            .or_else(|| {
                plan.run
                    .steps
                    .get(step_id)
                    .and_then(|step| step.record.pool_id.as_deref())
                    .and_then(|pool_id| plan.run.workflow.step(pool_id))
            })
            .map_or(crate::workflow::DEFAULT_MAX_ATTEMPTS, StepDef::max_attempts);
        let Some(step) = plan.run.steps.get_mut(step_id) else { return false };
        if step.record.state.is_terminal() {
            return false;
        }
        step.in_flight = false;
        step.orphan_deadline = None;
        if step.record.attempts < max_attempts {
            step.record.state = StepState::Queued;
            step.record.node_id = None;
            step.retry_at = Some(deadline_after(self.config.retry_delay));
            plan.event(run_id, "step.retryable_failure", format!("step {step_id} scheduled for retry"));
        } else if let Err(error) = plan
            .crystallize(run_id, step_id, None)
            .and_then(|()| plan.propagate(run_id, step_id, self.config.retry_delay))
        {
            warn!(run_id, step_id, %error, "failed to plan step failure");
            return false;
        }
        plan.settle(run_id);
        self.commit_transition(inner, run_id, plan)
    }

    fn evaluate_outgoing(&self, inner: &mut EngineInner, run_id: &str, source_id: &str) {
        let Some(run) = inner.runs.get(run_id).cloned() else { return };
        let mut plan = ResultPlan {
            run,
            decisions: Vec::new(),
            provenance: Vec::new(),
        };
        if let Err(error) = plan.propagate(run_id, source_id, self.config.retry_delay) {
            warn!(run_id, source_id, %error, "failed to plan outgoing steps");
            inner.needs_reconcile = true;
            return;
        }
        plan.settle(run_id);
        if !self.commit_transition(inner, run_id, plan) {
            inner.needs_reconcile = true;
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
        let Some(run) = inner.runs.get(run_id).cloned() else { return };
        let mut plan = ResultPlan {
            run,
            decisions: Vec::new(),
            provenance: Vec::new(),
        };
        if let Err(error) = plan.prepare_ready(run_id, pool_id, self.config.retry_delay) {
            warn!(run_id, pool_id, %error, "failed to plan pool");
            return;
        }
        plan.settle(run_id);
        self.commit_transition(inner, run_id, plan);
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
        let (record, run_state) = {
            let Some(run) = inner.runs.get(run_id) else { return };
            let Some(step) = run.steps.get(step_id) else { return };
            let mut record = step.record.clone();
            record.attempts += 1;
            record.dispatch_id = Some(dispatch_id.clone());
            record.state = StepState::Running;
            record.node_id = Some(placement.node_id.clone());
            record.queued_reason = None;
            (record, (run.state == RunState::Queued).then_some(RunState::Running))
        };
        let provenance = Message::RunProvenance(RunProvenance {
            run_id: run_id.to_owned(),
            events: vec![ProvenanceEvent {
                at_ms: now_ms(),
                kind: "step.dispatched".to_owned(),
                detail: format!(
                    "step {step_id} dispatched to {} (attempt {}, model {})",
                    placement.node_id,
                    record.attempts,
                    model.as_deref().unwrap_or("unspecified")
                ),
            }],
        });
        if let Err(error) = self.hub_state.commit_dispatch(run_id, &record, run_state, &provenance) {
            warn!(run_id = %run_id, step_id = %step_id, %error, "dispatch persistence failed");
            return;
        }
        let attempt = record.attempts;
        {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(step_id) else { return };
            step.record = record;
            step.retry_at = None;
            step.orphan_deadline = None;
            step.in_flight = true;
            step.last_prompt = Some(prompt.clone());
            if let Some(state) = run_state {
                run.state = state;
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
        let Some(run) = inner.runs.get(run_id).cloned() else { return };
        let mut plan = ResultPlan {
            run,
            decisions: Vec::new(),
            provenance: Vec::new(),
        };
        let previous_state = plan.run.state;
        let previous_steps: Vec<_> = plan.run.steps.values().map(|step| step.record.clone()).collect();
        plan.settle(run_id);
        let changed = plan.run.state != previous_state
            || previous_steps
                .iter()
                .any(|old| plan.run.steps.get(&old.step_id).is_some_and(|step| step.record != *old));
        if changed && !self.commit_transition(inner, run_id, plan) {
            inner.needs_reconcile = true;
            return;
        }
        if inner
            .runs
            .get(run_id)
            .is_some_and(|run| run.state == RunState::AwaitingDecision && run.steps.values().any(|step| step.record.state == StepState::Skipped))
        {
            self.ensure_recovery_decision(inner, run_id);
        }
    }

    fn ensure_recovery_decision(&self, inner: &mut EngineInner, run_id: &str) {
        let Some(run) = inner.runs.get(run_id).cloned() else { return };
        if run.decisions.values().any(|tracked| tracked.kind == DecisionKind::Recovery) {
            return;
        }
        let mut plan = ResultPlan {
            run,
            decisions: Vec::new(),
            provenance: Vec::new(),
        };
        let id = new_decision_id();
        let prompt =
            "run paused for recovery: a dependency minimum went unmet and downstream steps were skipped; choose cancel, re-run, force-proceed, or edit";
        plan.decisions.push(ResultDecision::Open {
            id: id.clone(),
            step_id: None,
            kind: DecisionKind::Recovery,
            prompt: prompt.to_owned(),
        });
        plan.run.decisions.insert(
            id.clone(),
            OpenDecision {
                kind: DecisionKind::Recovery,
                step_id: None,
                seen_turns: 0,
            },
        );
        plan.event(run_id, "decision.opened", format!("recovery decision {id} opened"));
        if !self.commit_transition(inner, run_id, plan) {
            inner.needs_reconcile = true;
        }
    }

    fn open_gate(&self, inner: &mut EngineInner, run_id: &str, step_id: &str) {
        let Some(run) = inner.runs.get(run_id).cloned() else { return };
        let mut plan = ResultPlan {
            run,
            decisions: Vec::new(),
            provenance: Vec::new(),
        };
        if let Err(error) = plan.prepare_ready(run_id, step_id, self.config.retry_delay) {
            warn!(run_id, step_id, %error, "failed to plan gate");
            return;
        }
        self.commit_transition(inner, run_id, plan);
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
        for (run_id, decision_id, decision, exchanges) in &snapshot {
            if !inner
                .runs
                .get(run_id)
                .is_some_and(|run| !run.state.is_terminal() && run.decisions.contains_key(decision_id))
            {
                continue;
            }
            match decision.state {
                DecisionState::Resolved => {
                    self.apply_resolution(inner, run_id, decision);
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
            let Some(run) = inner.runs.get(&run_id).cloned() else { continue };
            let mut plan = ResultPlan {
                run,
                decisions: vec![ResultDecision::Close {
                    id: decision_id.clone(),
                    resolution: Resolution::Superseded,
                }],
                provenance: Vec::new(),
            };
            plan.run.decisions.remove(&decision_id);
            self.commit_transition(inner, &run_id, plan);
        }
    }

    fn poll_open_decision(&self, inner: &mut EngineInner, run_id: &str, decision_id: &str, decision: &HitlDecision, exchanges: &[HitlExchange]) {
        let Some(run) = inner.runs.get(run_id).cloned() else { return };
        let seen = run.decisions.get(decision_id).map_or(0, |tracked| tracked.seen_turns);
        let operator_turn = exchanges.len() > seen && exchanges.last().is_some_and(|turn| turn.author == ExchangeAuthor::Operator);
        if operator_turn
            && decision.kind == DecisionKind::Request
            && let Some(step_id) = &decision.step_id
            && run.steps.get(step_id).is_some_and(|step| step.record.state == StepState::AwaitingDecision)
        {
            let mut plan = ResultPlan {
                run,
                decisions: Vec::new(),
                provenance: Vec::new(),
            };
            let Some(step) = plan.run.steps.get_mut(step_id) else { return };
            step.record.state = StepState::Queued;
            step.record.attempts = 0;
            step.record.injected = Some(format_thread(exchanges));
            step.retry_at = None;
            step.orphan_deadline = None;
            step.record.awaiting_refire = false;
            if let Some(tracked) = plan.run.decisions.get_mut(decision_id) {
                tracked.seen_turns = exchanges.len();
            }
            plan.event(
                run_id,
                "decision.reframed",
                format!("decision {decision_id} reframed; re-presented to the requesting agent"),
            );
            self.commit_transition(inner, run_id, plan);
            return;
        }
        if let Some(run) = inner.runs.get_mut(run_id)
            && let Some(tracked) = run.decisions.get_mut(decision_id)
        {
            tracked.seen_turns = exchanges.len();
        }
    }

    fn apply_resolution(&self, inner: &mut EngineInner, run_id: &str, decision: &HitlDecision) -> bool {
        if decision.kind == DecisionKind::Recovery && decision.resolution == Some(Resolution::Edit) {
            return self.edit_run(inner, run_id, decision);
        }
        let Some(run) = inner.runs.get(run_id).cloned() else { return false };
        let mut plan = ResultPlan {
            run,
            decisions: Vec::new(),
            provenance: Vec::new(),
        };
        if let Err(error) = self.plan_resolution(run_id, decision, &mut plan) {
            warn!(run_id, decision_id = %decision.decision_id, %error, "failed to plan decision resolution");
            return false;
        }
        let cancelled = plan.run.state == RunState::Cancelled;
        if !self.commit_transition(inner, run_id, plan) {
            return false;
        }
        if cancelled {
            for assignments in inner.in_flight_by_node.values_mut() {
                assignments.retain(|(rid, _)| rid != run_id);
            }
        }
        true
    }

    fn plan_resolution(&self, run_id: &str, decision: &HitlDecision, plan: &mut ResultPlan) -> Result<()> {
        let id = &decision.decision_id;
        if let Some(resolution) = decision.resolution {
            plan.event(run_id, "decision.resolved", format!("decision {id} resolved as {resolution:?}"));
        }
        plan.decisions.push(ResultDecision::Apply { id: id.clone() });
        plan.run.decisions.remove(id);
        match (decision.kind, decision.resolution) {
            (DecisionKind::Recovery, Some(Resolution::Cancel)) => {
                plan.run.state = RunState::Cancelled;
                for step in plan.run.steps.values_mut().filter(|step| !step.record.state.is_terminal()) {
                    step.record.state = StepState::Cancelled;
                    step.in_flight = false;
                    step.record.awaiting_refire = false;
                    step.record.pending_refire = None;
                    step.retry_at = None;
                    step.orphan_deadline = None;
                }
                for other in plan.run.decisions.keys() {
                    if self.hub_state.decision(other)?.is_some_and(|decision| decision.state == DecisionState::Open) {
                        plan.decisions.push(ResultDecision::Close {
                            id: other.clone(),
                            resolution: Resolution::Superseded,
                        });
                    }
                }
                plan.run.decisions.clear();
                plan.event(run_id, "run.cancelled", "run cancelled by its recovery decision".to_owned());
            }
            (DecisionKind::Recovery, Some(Resolution::Rerun)) => {
                let failed_pools: HashSet<_> = plan
                    .run
                    .steps
                    .values()
                    .filter(|step| step.record.origin == StepOrigin::Worker && step.record.state == StepState::Failed)
                    .filter_map(|step| step.record.pool_id.clone())
                    .collect();
                let ids: Vec<_> = plan
                    .run
                    .steps
                    .iter()
                    .filter(|(id, step)| {
                        matches!(step.record.state, StepState::Failed | StepState::Skipped | StepState::Inactive) || failed_pools.contains(*id)
                    })
                    .map(|(id, _)| id.clone())
                    .collect();
                let failed: Vec<_> = ids
                    .iter()
                    .filter(|id| plan.run.steps.get(*id).is_some_and(|step| step.record.state == StepState::Failed))
                    .cloned()
                    .collect();
                for id in &ids {
                    let step = plan.run.steps.get_mut(id).context("rerun step missing")?;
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
                }
                for pool_id in &ids {
                    if plan.run.workflow.step(pool_id).is_some_and(StepDef::is_pool)
                        && plan.run.steps.values().any(|step| step.record.pool_id.as_deref() == Some(pool_id))
                        && let Some(pool) = plan.run.steps.get_mut(pool_id)
                    {
                        pool.record.state = StepState::Running;
                    }
                }
                plan.run.budgets = initial_budgets(&plan.run.workflow).into_iter().collect();
                plan.run.retry_overrides.clear();
                if let Some(retry) = decision
                    .role
                    .clone()
                    .map(RetryOverride::Role)
                    .or_else(|| decision.model.clone().map(RetryOverride::Model))
                {
                    for id in failed {
                        plan.run.retry_overrides.insert(id, retry.clone());
                    }
                }
                plan.run.state = RunState::Running;
                plan.event(run_id, "run.rerun", format!("run re-running with {} steps reset", ids.len()));
            }
            (DecisionKind::Recovery, Some(Resolution::ForceProceed)) => {
                let mut count = 0;
                for step in plan.run.steps.values_mut().filter(|step| step.record.state == StepState::Skipped) {
                    step.record.state = StepState::Queued;
                    step.record.attempts = 0;
                    step.record.port = None;
                    step.record.output = None;
                    step.record.node_id = None;
                    step.retry_at = None;
                    step.orphan_deadline = None;
                    count += 1;
                }
                plan.run.state = RunState::Running;
                plan.event(run_id, "run.force_proceeded", format!("force-proceed re-queued {count} skipped steps"));
            }
            (DecisionKind::Gate, Some(Resolution::Approve)) => {
                let step_id = decision.step_id.as_deref().context("approved gate step missing")?;
                let step = plan.run.steps.get_mut(step_id).context("approved gate step missing")?;
                step.record.state = StepState::Completed;
                step.record.output.clone_from(&decision.note);
                step.record.node_id = None;
                step.retry_at = None;
                step.orphan_deadline = None;
                plan.event(run_id, "gate.approved", format!("hitl gate approved for step {step_id}"));
                plan.propagate(run_id, step_id, self.config.retry_delay)?;
            }
            (DecisionKind::Gate, Some(Resolution::Reject)) => {
                let step_id = decision.step_id.as_deref().context("rejected gate step missing")?;
                plan.crystallize(run_id, step_id, None)?;
                plan.propagate(run_id, step_id, self.config.retry_delay)?;
            }
            (DecisionKind::Request, Some(Resolution::Answer)) => {
                let step_id = decision.step_id.as_deref().context("answered request step missing")?;
                let exchanges = self.hub_state.exchanges(id)?;
                let step = plan.run.steps.get_mut(step_id).context("answered request step missing")?;
                if step.record.state == StepState::AwaitingDecision {
                    step.record.state = StepState::Queued;
                    step.record.attempts = 0;
                    step.record.injected = Some(format_thread(&exchanges));
                    step.retry_at = None;
                    step.orphan_deadline = None;
                    step.record.awaiting_refire = false;
                }
            }
            _ => {}
        }
        if plan.run.decisions.is_empty() && plan.run.state == RunState::AwaitingDecision {
            plan.run.state = RunState::Running;
        }
        plan.settle(run_id);
        Ok(())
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
        run.decisions.clear();
        run.steps = steps;
        run.workflow = classified;
        run.budgets = budgets.into_iter().collect();
        run.retry_overrides.clear();
        run.state = RunState::Running;
        for assignments in inner.in_flight_by_node.values_mut() {
            assignments.retain(|(rid, _)| rid != run_id);
        }
        if let Some(tx) = &self.provenance_tx {
            for (kind, detail) in [
                ("decision.resolved", format!("decision {} resolved as Edit", decision.decision_id)),
                ("run.edited", "run definition edited; resuming on the edited definition".to_owned()),
            ] {
                let event = Message::RunProvenance(RunProvenance {
                    run_id: run_id.to_owned(),
                    events: vec![ProvenanceEvent {
                        at_ms: now_ms(),
                        kind: kind.to_owned(),
                        detail,
                    }],
                });
                if tx.send(event).is_err() {
                    break;
                }
            }
        }
        info!(run_id = %run_id, "run definition edited; resuming on the edited definition");
        self.settle_check(inner, run_id);
        true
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

#[cfg(test)]
mod transition_tests {
    use super::*;
    use crate::hub_state::DecisionResolution;
    use rusqlite::Connection;

    fn fixture(kind: StepKind) -> Result<(std::path::PathBuf, Arc<HubState>, Connection, Workflow)> {
        let root = std::env::temp_dir().join(format!("aankh-transition-{}", new_run_id()));
        std::fs::create_dir_all(&root)?;
        let path = root.join("hub.sqlite");
        let state = Arc::new(HubState::open(&path)?);
        let external = Connection::open(path)?;
        let workflow = Workflow {
            steps: vec![StepDef {
                id: "step".into(),
                kind,
                prompt: "prompt".into(),
                model: None,
                role: None,
                pin: None,
                max_attempts: Some(1),
                cap: None,
            }],
            edges: vec![],
        };
        Ok((root, state, external, workflow))
    }

    fn engine(state: &Arc<HubState>) -> Result<RunEngine> {
        let (dispatch, _receiver) = mpsc::channel(16);
        RunEngine::new(
            Arc::clone(state),
            RunEngineConfig {
                orphan_grace: Duration::ZERO,
                ..RunEngineConfig::default()
            },
            dispatch,
        )
    }

    fn events(state: &HubState) -> Result<Vec<String>> {
        Ok(state
            .pending_scheduler_provenance(100)?
            .into_iter()
            .flat_map(|(_, message)| match message {
                Message::RunProvenance(record) => record.events.into_iter().map(|event| event.kind).collect::<Vec<_>>(),
                _ => Vec::new(),
            })
            .collect())
    }

    #[test]
    fn full_provenance_spool_preserves_queued_hitl_until_storage_ack() -> Result<()> {
        let (root, state, external, workflow) = fixture(StepKind::Hitl)?;
        let engine = engine(&state)?;
        let run_id = engine.submit(&workflow)?;
        let first = state.pending_scheduler_provenance(1)?[0].0;
        let pending_bytes = external.query_row("SELECT LENGTH(CAST(payload_json AS BLOB)) FROM scheduler_provenance", [], |row| {
            row.get::<_, i64>(0)
        })?;
        state.set_scheduler_spool_limit(u64::try_from(pending_bytes)? + 128)?;
        engine.tick();
        assert_eq!(state.load_run(&run_id)?.context("run missing")?.record.state, RunState::Queued);
        assert!(state.pending_decisions(&run_id)?.is_empty());
        assert_eq!(events(&state)?, ["run.submitted"]);
        state.acknowledge_scheduler_provenance(first)?;
        engine.tick();
        assert_eq!(state.open_decisions(&run_id)?.len(), 1);
        assert_eq!(events(&state)?, ["decision.opened"]);
        drop(engine);
        drop(external);
        drop(state);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn gate_open_and_resolution_roll_back_with_audit_failure() -> Result<()> {
        let (root, state, external, workflow) = fixture(StepKind::Hitl)?;
        let engine = engine(&state)?;
        let run_id = engine.submit(&workflow)?;
        external.execute_batch("CREATE TRIGGER reject_audit BEFORE INSERT ON scheduler_provenance BEGIN SELECT RAISE(FAIL, 'injected'); END;")?;
        engine.tick();
        let stored = state.load_run(&run_id)?.context("run missing")?;
        assert_eq!(stored.record.state, RunState::Queued);
        assert_eq!(stored.steps[0].state, StepState::Queued);
        assert!(state.pending_decisions(&run_id)?.is_empty());
        assert_eq!(events(&state)?, ["run.submitted"]);
        external.execute_batch("DROP TRIGGER reject_audit;")?;
        engine.tick();
        let decision = state.open_decisions(&run_id)?.into_iter().next().context("gate missing")?;
        assert_eq!(state.load_run(&run_id)?.context("run missing")?.steps[0].state, StepState::AwaitingDecision);
        assert!(state.resolve_decision(
            &decision.decision_id,
            &DecisionResolution {
                resolution: Resolution::Approve,
                note: Some("approved".into()),
                model: None,
                role: None,
                edit_definition: None
            }
        )?);
        external.execute_batch("CREATE TRIGGER reject_audit BEFORE INSERT ON scheduler_provenance BEGIN SELECT RAISE(FAIL, 'injected'); END;")?;
        engine.tick();
        assert_eq!(
            state.decision(&decision.decision_id)?.context("decision missing")?.state,
            DecisionState::Resolved
        );
        assert_eq!(state.load_run(&run_id)?.context("run missing")?.steps[0].state, StepState::AwaitingDecision);
        assert_eq!(events(&state)?, ["run.submitted", "decision.opened"]);
        external.execute_batch("DROP TRIGGER reject_audit;")?;
        engine.tick();
        assert_eq!(
            state.decision(&decision.decision_id)?.context("decision missing")?.state,
            DecisionState::Applied
        );
        let stored = state.load_run(&run_id)?.context("run missing")?;
        assert_eq!(stored.record.state, RunState::Completed);
        assert_eq!(stored.steps[0].state, StepState::Completed);
        assert_eq!(
            events(&state)?,
            ["run.submitted", "decision.opened", "decision.resolved", "gate.approved", "run.settled"]
        );
        drop(engine);
        drop(state);
        drop(external);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn recovery_cancel_rolls_back_until_audit_is_durable() -> Result<()> {
        let (root, state, external, workflow) = fixture(StepKind::Inference)?;
        state.insert_run("run", &serde_json::to_string(&workflow)?, RunState::AwaitingDecision)?;
        let mut step = StepRecord::new("step", StepOrigin::Authored);
        step.state = StepState::Skipped;
        state.insert_step("run", &step)?;
        let decision = state.open_decision("run", None, DecisionKind::Recovery, "recover")?;
        assert!(state.resolve_decision(
            &decision,
            &DecisionResolution {
                resolution: Resolution::Cancel,
                note: None,
                model: None,
                role: None,
                edit_definition: None
            }
        )?);
        let engine = engine(&state)?;
        external.execute_batch("CREATE TRIGGER reject_audit BEFORE INSERT ON scheduler_provenance BEGIN SELECT RAISE(FAIL, 'injected'); END;")?;
        engine.tick();
        assert_eq!(state.load_run("run")?.context("run missing")?.record.state, RunState::AwaitingDecision);
        assert_eq!(state.decision(&decision)?.context("decision missing")?.state, DecisionState::Resolved);
        assert!(events(&state)?.is_empty());
        external.execute_batch("DROP TRIGGER reject_audit;")?;
        engine.tick();
        assert_eq!(state.load_run("run")?.context("run missing")?.record.state, RunState::Cancelled);
        assert_eq!(state.decision(&decision)?.context("decision missing")?.state, DecisionState::Applied);
        assert_eq!(events(&state)?, ["decision.resolved", "run.cancelled"]);
        drop(engine);
        drop(state);
        drop(external);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn recovery_rerun_and_force_proceed_retry_after_audit_failure() -> Result<()> {
        for (resolution, event) in [(Resolution::Rerun, "run.rerun"), (Resolution::ForceProceed, "run.force_proceeded")] {
            let (root, state, external, workflow) = fixture(StepKind::Inference)?;
            state.insert_run("run", &serde_json::to_string(&workflow)?, RunState::AwaitingDecision)?;
            let mut step = StepRecord::new("step", StepOrigin::Authored);
            step.state = StepState::Skipped;
            state.insert_step("run", &step)?;
            let decision = state.open_decision("run", None, DecisionKind::Recovery, "recover")?;
            assert!(state.resolve_decision(
                &decision,
                &DecisionResolution {
                    resolution,
                    note: None,
                    model: None,
                    role: None,
                    edit_definition: None
                }
            )?);
            let engine = engine(&state)?;
            external.execute_batch("CREATE TRIGGER reject_audit BEFORE INSERT ON scheduler_provenance BEGIN SELECT RAISE(FAIL, 'injected'); END;")?;
            engine.tick();
            let stored = state.load_run("run")?.context("run missing")?;
            assert_eq!(stored.record.state, RunState::AwaitingDecision);
            assert_eq!(stored.steps[0].state, StepState::Skipped);
            assert_eq!(state.decision(&decision)?.context("decision missing")?.state, DecisionState::Resolved);
            assert!(events(&state)?.is_empty());
            external.execute_batch("DROP TRIGGER reject_audit;")?;
            engine.tick();
            let stored = state.load_run("run")?.context("run missing")?;
            assert_eq!(stored.record.state, RunState::Running);
            assert_eq!(stored.steps[0].state, StepState::Queued);
            assert_eq!(state.decision(&decision)?.context("decision missing")?.state, DecisionState::Applied);
            assert_eq!(events(&state)?, ["decision.resolved", event]);
            drop(engine);
            drop(state);
            drop(external);
            std::fs::remove_dir_all(root)?;
        }
        Ok(())
    }

    #[test]
    fn reframe_after_restart_retries_failed_audit_without_losing_context() -> Result<()> {
        let (root, state, external, workflow) = fixture(StepKind::Inference)?;
        state.insert_run("run", &serde_json::to_string(&workflow)?, RunState::AwaitingDecision)?;
        let mut step = StepRecord::new("step", StepOrigin::Authored);
        step.state = StepState::AwaitingDecision;
        state.insert_step("run", &step)?;
        let decision = state.open_decision("run", Some("step"), DecisionKind::Request, "question")?;
        state.add_exchange(&decision, ExchangeAuthor::Agent, "question")?;
        state.add_exchange(&decision, ExchangeAuthor::Operator, "reframed")?;
        let engine = engine(&state)?;
        external.execute_batch("CREATE TRIGGER reject_audit BEFORE INSERT ON scheduler_provenance BEGIN SELECT RAISE(FAIL, 'injected'); END;")?;
        engine.tick();
        assert_eq!(state.load_run("run")?.context("run missing")?.steps[0].state, StepState::AwaitingDecision);
        assert!(events(&state)?.is_empty());
        external.execute_batch("DROP TRIGGER reject_audit;")?;
        engine.tick();
        let step = state.load_run("run")?.context("run missing")?.steps.remove(0);
        assert_eq!(step.state, StepState::Queued);
        assert!(
            step.injected
                .as_deref()
                .is_some_and(|context| context.contains("question") && context.contains("reframed"))
        );
        assert_eq!(events(&state)?, ["decision.reframed"]);
        drop(engine);
        drop(state);
        drop(external);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn result_callback_follows_commit_and_is_not_replayed() -> Result<()> {
        let (root, state, external, workflow) = fixture(StepKind::Inference)?;
        state.insert_run("run", &serde_json::to_string(&workflow)?, RunState::Running)?;
        let mut step = StepRecord::new("step", StepOrigin::Authored);
        step.state = StepState::Running;
        step.node_id = Some("node".into());
        step.dispatch_id = Some("dispatch".into());
        step.attempts = 1;
        state.insert_step("run", &step)?;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let engine = engine(&state)?.with_provenance(tx);
        let result = StepResult {
            run_id: "run".into(),
            step_id: "step".into(),
            attempt: 1,
            dispatch_id: "dispatch".into(),
            output: Some("output".into()),
            port: None,
            error: None,
            request: None,
            outbox_id: 1,
        };
        external.execute_batch("CREATE TRIGGER reject_audit BEFORE INSERT ON scheduler_provenance BEGIN SELECT RAISE(FAIL, 'injected'); END;")?;
        assert!(engine.apply_durable_result("node", &result).is_err());
        assert!(rx.try_recv().is_err());
        external.execute_batch("DROP TRIGGER reject_audit;")?;
        assert!(engine.apply_durable_result("node", &result)?);
        let stored: Vec<_> = state.pending_scheduler_provenance(100)?.into_iter().map(|(_, message)| message).collect();
        let received: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        assert_eq!(received, stored);
        assert!(engine.apply_durable_result("node", &result)?);
        assert!(rx.try_recv().is_err());
        drop(engine);
        drop(state);
        drop(external);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn orphan_failure_rolls_back_until_audit_is_durable() -> Result<()> {
        let (root, state, external, workflow) = fixture(StepKind::Inference)?;
        state.insert_run("run", &serde_json::to_string(&workflow)?, RunState::Running)?;
        let mut step = StepRecord::new("step", StepOrigin::Authored);
        step.state = StepState::Running;
        step.node_id = Some("node".into());
        step.dispatch_id = Some("dispatch".into());
        step.attempts = 1;
        state.insert_step("run", &step)?;
        let engine = engine(&state)?;
        external.execute_batch("CREATE TRIGGER reject_audit BEFORE INSERT ON scheduler_provenance BEGIN SELECT RAISE(FAIL, 'injected'); END;")?;
        engine.tick();
        let stored = state.load_run("run")?.context("run missing")?;
        assert_eq!(stored.record.state, RunState::Running);
        assert_eq!(stored.steps[0].state, StepState::Running);
        assert!(events(&state)?.is_empty());
        external.execute_batch("DROP TRIGGER reject_audit;")?;
        engine.tick();
        let stored = state.load_run("run")?.context("run missing")?;
        assert_eq!(stored.record.state, RunState::CompletedWithFailures);
        assert_eq!(stored.steps[0].state, StepState::Failed);
        assert_eq!(events(&state)?, ["step.failed", "run.settled"]);
        drop(engine);
        drop(state);
        drop(external);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }
}
