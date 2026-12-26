use std::collections::BTreeSet;
use std::collections::HashMap;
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
use tracing::info;
use tracing::warn;

use crate::hub_state::HubState;
use crate::workflow::ClassifiedEdge;
use crate::workflow::ClassifiedWorkflow;
use crate::workflow::EdgeKind;
use crate::workflow::Hardness;
use crate::workflow::StepDef;
use crate::workflow::Workflow;

use aankh_protocol::Message;
use aankh_protocol::StepDispatch;
use aankh_protocol::StepResult;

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
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepExecution {
    pub output: Option<String>,
    pub port: Option<String>,
    pub error: Option<String>,
}

impl StepExecution {
    pub fn success(output: impl Into<String>) -> Self {
        Self {
            output: Some(output.into()),
            port: None,
            error: None,
        }
    }

    pub fn fail_port(port: impl Into<String>, output: impl Into<String>) -> Self {
        Self {
            output: Some(output.into()),
            port: Some(port.into()),
            error: None,
        }
    }

    pub fn failure(error: impl Into<String>) -> Self {
        Self {
            output: None,
            port: None,
            error: Some(error.into()),
        }
    }
}

pub type StepFuture = Pin<Box<dyn Future<Output = StepExecution> + Send>>;
pub type StepRunner = Arc<dyn Fn(StepRequest) -> StepFuture + Send + Sync>;

pub fn new_run_id() -> String {
    use rand_core::RngCore;
    let mut bytes = [0u8; 16];
    rand_core::OsRng.fill_bytes(&mut bytes);
    aankh_protocol::hex::encode(&bytes)
}

struct StepRuntime {
    record: StepRecord,
    awaiting_refire: bool,
    pending_refire: Option<String>,
    retry_at: Option<SystemTime>,
    orphan_deadline: Option<SystemTime>,
    in_flight: bool,
}

impl StepRuntime {
    fn from_record(record: StepRecord) -> Self {
        let in_flight = record.state == StepState::Running && record.node_id.is_some();
        Self {
            record,
            awaiting_refire: false,
            pending_refire: None,
            retry_at: None,
            orphan_deadline: None,
            in_flight,
        }
    }
}

struct RunRuntime {
    workflow: ClassifiedWorkflow,
    state: RunState,
    steps: HashMap<String, StepRuntime>,
    budgets: HashMap<usize, u32>,
}

struct EngineInner {
    runs: HashMap<String, RunRuntime>,
    connected: BTreeSet<String>,
    in_flight_by_node: HashMap<String, Vec<(String, String)>>,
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
    dispatch_tx: mpsc::UnboundedSender<(String, Message)>,
    inner: Mutex<EngineInner>,
}

impl RunEngine {
    pub fn new(hub_state: Arc<HubState>, config: RunEngineConfig, dispatch_tx: mpsc::UnboundedSender<(String, Message)>) -> Result<Self> {
        let mut inner = EngineInner {
            runs: HashMap::new(),
            connected: BTreeSet::new(),
            in_flight_by_node: HashMap::new(),
        };
        for loaded in hub_state.open_runs().context("load open runs for reconcile")? {
            match load_runtime(&loaded) {
                Ok(mut runtime) => {
                    for step in runtime.steps.values_mut() {
                        if !step.record.state.is_terminal() && step.record.node_id.is_some() {
                            step.orphan_deadline = Some(deadline_after(config.orphan_grace));
                        }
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
            inner: Mutex::new(inner),
        })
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
        let runtime = RunRuntime {
            workflow: classified,
            state: RunState::Queued,
            steps: records
                .into_iter()
                .map(|record| (record.step_id.clone(), StepRuntime::from_record(record)))
                .collect(),
            budgets: budgets.into_iter().collect(),
        };
        lock(&self.inner).runs.insert(run_id.clone(), runtime);
        info!(run_id = %run_id, "run submitted");
        Ok(run_id)
    }

    pub async fn run(self: Arc<Self>, mut events: mpsc::UnboundedReceiver<crate::wire::hub::HubEvent>) {
        let mut tick = tokio::time::interval(self.config.tick);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                event = events.recv() => {
                    match event {
                        Some(crate::wire::hub::HubEvent::StepResult(result)) => self.apply_result(&result),
                        Some(crate::wire::hub::HubEvent::NodeConnected(node_id)) => self.node_connected(&node_id),
                        Some(crate::wire::hub::HubEvent::NodeDisconnected(node_id)) => self.node_disconnected(&node_id),
                        None => break,
                    }
                }
                _ = tick.tick() => self.tick(),
            }
        }
    }

    fn tick(&self) {
        let mut inner = lock(&self.inner);
        self.pickup_queued_runs(&mut inner);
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
        let queued: Vec<(String, String)> = {
            let mut queued = Vec::new();
            for (run_id, run) in &inner.runs {
                if run.state.is_terminal() {
                    continue;
                }
                for (step_id, step) in &run.steps {
                    if step.record.state == StepState::Queued && !step.in_flight && step.retry_at.is_none() {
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

    fn apply_result(&self, result: &StepResult) {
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
            step.in_flight && result.attempt == step.record.attempts
        };
        if !known {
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

        let refire = {
            let Some(run) = inner.runs.get_mut(&run_id) else { return };
            let Some(step) = run.steps.get_mut(&step_id) else { return };
            if step.record.state.is_terminal() {
                false
            } else if let Some(output) = step.pending_refire.take() {
                step.record.state = StepState::Queued;
                step.record.attempts = 0;
                step.record.iterations += 1;
                step.record.injected = Some(output);
                step.record.port = None;
                step.record.output = None;
                step.retry_at = None;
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
            run.workflow.step(step_id).map_or(crate::workflow::DEFAULT_MAX_ATTEMPTS, StepDef::max_attempts)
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
        if !retry {
            self.crystallize(inner, run_id, step_id, None);
        }
    }

    fn record_success(&self, inner: &mut EngineInner, run_id: &str, step_id: &str, output: &str) {
        let (pool_id, origin) = {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(step_id) else { return };
            step.record.state = StepState::Completed;
            step.record.output = Some(output.to_owned());
            step.record.port = None;
            step.record.node_id = None;
            step.retry_at = None;
            let _ = self.hub_state.upsert_step(run_id, &step.record);
            (step.record.pool_id.clone(), step.record.origin)
        };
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
        let mut fired = false;
        let mut exhausted = false;
        for (index, target_id, budget) in &loopbacks {
            let remaining_after = {
                let Some(run) = inner.runs.get_mut(run_id) else { return };
                let remaining = run.budgets.entry(*index).or_insert(*budget);
                if *remaining == 0 {
                    None
                } else {
                    *remaining -= 1;
                    Some(*remaining)
                }
            };
            let Some(remaining_after) = remaining_after else { continue };
            fired = true;
            let target_id = target_id.clone();
            self.fire_loopback_target(inner, run_id, &target_id, output);
            if remaining_after == 0 {
                exhausted = true;
            }
        }
        {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let budget_rows: Vec<(usize, u32)> = run.budgets.iter().map(|(index, remaining)| (*index, *remaining)).collect();
            let _ = self.hub_state.save_budgets(run_id, &budget_rows);
        }
        if !fired || exhausted {
            self.crystallize(inner, run_id, step_id, Some(port));
            return;
        }
        let Some(run) = inner.runs.get_mut(run_id) else { return };
        let Some(step) = run.steps.get_mut(step_id) else { return };
        step.awaiting_refire = true;
        step.record.state = StepState::Running;
        let _ = self.hub_state.upsert_step(run_id, &step.record);
    }

    fn crystallize(&self, inner: &mut EngineInner, run_id: &str, step_id: &str, port: Option<&str>) {
        let (pool_id, origin) = {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(step_id) else { return };
            step.record.state = StepState::Failed;
            step.record.node_id = None;
            step.awaiting_refire = false;
            step.pending_refire = None;
            step.retry_at = None;
            step.orphan_deadline = None;
            step.record.port = port.map(str::to_owned);
            let _ = self.hub_state.upsert_step(run_id, &step.record);
            (step.record.pool_id.clone(), step.record.origin)
        };
        info!(run_id = %run_id, step_id = %step_id, ?port, "crystallized into a work failure carried by the step");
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

    fn fire_loopback_target(&self, inner: &mut EngineInner, run_id: &str, target_id: &str, output: &str) {
        let requeue = {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(target_id) else { return };
            match step.record.state {
                StepState::Completed => {
                    step.record.state = StepState::Queued;
                    step.record.attempts = 0;
                    step.record.iterations += 1;
                    step.record.injected = Some(output.to_owned());
                    step.record.port = None;
                    step.record.output = None;
                    step.awaiting_refire = false;
                    step.pending_refire = None;
                    step.retry_at = None;
                    let _ = self.hub_state.upsert_step(run_id, &step.record);
                    true
                }
                StepState::Running if step.awaiting_refire => {
                    step.record.injected = Some(output.to_owned());
                    let _ = self.hub_state.upsert_step(run_id, &step.record);
                    false
                }
                StepState::Running => {
                    step.pending_refire = Some(output.to_owned());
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
                    let hard_unmet = run.workflow.incoming_dependencies(&target_id).iter().any(|edge| {
                        matches!(&edge.kind, EdgeKind::Dependency { hardness: Hardness::Hard, minimum } if Self::contribution(run, &edge.from) < *minimum)
                    });
                    Some(hard_unmet)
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
                step.awaiting_refire = false;
                step.pending_refire = None;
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
        {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            if run.state == RunState::Running || run.state == RunState::Queued {
                run.state = RunState::AwaitingDecision;
                let _ = self.hub_state.update_run_state(run_id, run.state);
            }
        }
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
            step.awaiting_refire && !step.record.state.is_terminal() && !step.in_flight && Self::deps_satisfied(run, step_id)
        };
        if refire {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(step_id) else { return };
            step.awaiting_refire = false;
            step.record.state = StepState::Queued;
            step.record.attempts = 0;
            step.record.iterations += 1;
            step.record.port = None;
            step.record.output = None;
            step.retry_at = None;
            step.orphan_deadline = None;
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
        let is_pool = {
            let Some(run) = inner.runs.get(run_id) else { return };
            run.workflow.step(step_id).is_some_and(StepDef::is_pool)
        };
        if is_pool {
            self.materialize_pool(inner, run_id, step_id);
        } else {
            self.dispatch(inner, run_id, step_id);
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
            let output = run
                .workflow
                .incoming_dependencies(pool_id)
                .iter()
                .find_map(|edge| run.steps.get(&edge.from).and_then(|source| source.record.output.as_deref()));
            (def.cap.unwrap_or(1), output.map(str::to_owned))
        };
        let requests: Vec<String> = source_output.as_deref().map_or_else(Vec::new, |output| {
            output.lines().map(str::trim).filter(|line| !line.is_empty()).map(str::to_owned).collect()
        });
        if requests.is_empty() {
            warn!(run_id = %run_id, pool_id = %pool_id, "pool parse failure: upstream output yielded no member requests");
            self.record_retryable_failure(inner, run_id, pool_id);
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
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(pool) = run.steps.get_mut(pool_id) else { return };
            if pool.record.state.is_terminal() {
                false
            } else {
                pool.record.state = StepState::Completed;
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
        let Some(node_id) = self.pick_node(inner) else { return };
        let (prompt, context, model) = {
            let Some(run) = inner.runs.get(run_id) else { return };
            let def = run.workflow.step(step_id).or_else(|| {
                run.steps
                    .get(step_id)
                    .and_then(|step| step.record.pool_id.as_deref())
                    .and_then(|pool_id| run.workflow.step(pool_id))
            });
            let prompt = def.map_or(String::new(), |def| def.prompt.clone());
            let model = def.and_then(|def| def.model.clone());
            let context = run.steps.get(step_id).and_then(|step| step.record.injected.clone());
            (prompt, context, model)
        };
        let attempt = {
            let Some(run) = inner.runs.get_mut(run_id) else { return };
            let Some(step) = run.steps.get_mut(step_id) else { return };
            step.record.attempts += 1;
            step.record.state = StepState::Running;
            step.record.node_id = Some(node_id.clone());
            step.retry_at = None;
            step.orphan_deadline = None;
            step.in_flight = true;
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
            .entry(node_id.clone())
            .or_default()
            .push((run_id.to_owned(), step_id.to_owned()));
        let dispatch = StepDispatch {
            run_id: run_id.to_owned(),
            step_id: step_id.to_owned(),
            attempt,
            prompt,
            context,
            model,
        };
        if self.dispatch_tx.send((node_id, Message::StepDispatch(dispatch))).is_err() {
            warn!(run_id = %run_id, step_id = %step_id, "dispatch channel closed");
        }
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

    fn pick_node(&self, inner: &EngineInner) -> Option<String> {
        let mut candidates: Vec<(usize, String)> = inner
            .connected
            .iter()
            .filter(|node_id| inner.in_flight_by_node.get(*node_id).map_or(0, Vec::len) < self.config.node_step_cap)
            .map(|node_id| (inner.in_flight_by_node.get(node_id).map_or(0, Vec::len), (*node_id).clone()))
            .collect();
        candidates.sort();
        candidates.first().map(|(_, node_id)| node_id.clone())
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
                if step.record.state != StepState::Queued {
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
    })
}
