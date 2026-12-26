use std::collections::BTreeMap;

use serde::Serialize;

use crate::editor::EdgeClass;
use crate::editor::EdgeView;
use crate::editor::EditorDoc;
use crate::editor::EditorState;
use crate::editor::EditorStep;
use crate::editor::EditorView;
use crate::editor::StepView;
use crate::editor::auto_layout;
use aankh_core::run::DecisionKind;
use aankh_core::run::RunState;
use aankh_core::run::StepState;
use aankh_core::workflow::StepDef;
use aankh_core::workflow::StepKind;
use aankh_core::workflow::Workflow;
use aankh_protocol::cockpit::DecisionSnapshot;
use aankh_protocol::cockpit::ExchangeSnapshot;
use aankh_protocol::cockpit::RunSnapshot;
use aankh_protocol::cockpit::RunsSnapshot;
use aankh_protocol::cockpit::StepSnapshot;

const OUTPUT_EXCERPT: usize = 800;

#[derive(Debug, Clone, Serialize)]
pub struct RunsView {
    pub runs: Vec<RunRow>,
    pub decisions: Vec<DecisionCard>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RunRow {
    pub run_id: String,
    pub label: String,
    pub state: String,
    pub state_label: String,
    pub steps_done: usize,
    pub steps_total: usize,
    pub decisions: usize,
    pub created_ms: u64,
    pub updated_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct DecisionCard {
    pub decision_id: String,
    pub run_id: String,
    pub step_id: Option<String>,
    pub kind: String,
    pub kind_label: String,
    pub prompt: String,
    pub created_ms: u64,
    pub exchanges: Vec<ExchangeTurn>,
    pub choices: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ExchangeTurn {
    pub author: String,
    pub text: String,
    pub created_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct RunDetailView {
    pub run_id: String,
    pub state: String,
    pub state_label: String,
    pub definition_error: Option<String>,
    pub nodes: Vec<DagNodeView>,
    pub edges: Vec<DagEdgeView>,
    pub workers: Vec<WorkerView>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DagNodeView {
    pub step_id: String,
    pub kind: StepKind,
    pub x: f64,
    pub y: f64,
    pub width: f64,
    pub height: f64,
    pub subtitle: Option<String>,
    pub state: Option<String>,
    pub state_label: Option<String>,
    pub attempts: u32,
    pub max_attempts: u32,
    pub iterations: u32,
    pub node_id: Option<String>,
    pub port: Option<String>,
    pub output: Option<String>,
    pub injected: Option<String>,
    pub queued_reason: Option<String>,
    pub deps: Vec<String>,
    pub cascade: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct DagEdgeView {
    pub index: usize,
    pub from: String,
    pub to: String,
    pub class: String,
    pub path: String,
    pub label: String,
    pub label_x: f64,
    pub label_y: f64,
    pub remaining: Option<u32>,
    pub cascade: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct WorkerView {
    pub step_id: String,
    pub pool_id: String,
    pub state: String,
    pub state_label: String,
    pub node_id: Option<String>,
    pub attempts: u32,
    pub iterations: u32,
    pub output: Option<String>,
}

pub fn runs_view(snapshot: &RunsSnapshot) -> RunsView {
    let mut decisions_by_run: BTreeMap<&str, usize> = BTreeMap::new();
    for decision in &snapshot.decisions {
        *decisions_by_run.entry(decision.run_id.as_str()).or_default() += 1;
    }
    let runs = snapshot.runs.iter().map(|run| run_row(run, &decisions_by_run)).collect();
    let decisions = snapshot.decisions.iter().map(decision_card).collect();
    RunsView { runs, decisions }
}

pub fn run_detail_view(run: &RunSnapshot) -> RunDetailView {
    let workers: Vec<WorkerView> = run.steps.iter().filter(|step| step.origin == "worker").map(worker_view).collect();
    let workflow = match serde_json::from_str::<Workflow>(&run.definition) {
        Ok(workflow) => workflow,
        Err(error) => {
            return RunDetailView {
                run_id: run.run_id.clone(),
                state: run.state.clone(),
                state_label: run_state_label(&run.state),
                definition_error: Some(format!("definition is not a valid workflow: {error}")),
                nodes: vec![],
                edges: vec![],
                workers,
            };
        }
    };
    let mut doc = editor_doc(&workflow);
    let positions = auto_layout(&doc);
    for step in &mut doc.steps {
        if let Some((x, y)) = positions.get(&step.id) {
            step.x = *x;
            step.y = *y;
        }
    }
    let view = EditorState { doc, zoom: 1.0 }.view();
    let step_by_id: BTreeMap<&str, &StepSnapshot> = run.steps.iter().map(|step| (step.step_id.as_str(), step)).collect();
    let budgets: BTreeMap<usize, u32> = run.budgets.iter().map(|budget| (budget.edge_index, budget.remaining)).collect();
    let nodes = view
        .steps
        .iter()
        .map(|step| dag_node(step, step_by_id.get(step.id.as_str()).copied(), &view, &workflow))
        .collect();
    let edges = view.edges.iter().map(|edge| dag_edge(edge, &step_by_id, &budgets)).collect();
    RunDetailView {
        run_id: run.run_id.clone(),
        state: run.state.clone(),
        state_label: run_state_label(&run.state),
        definition_error: None,
        nodes,
        edges,
        workers,
    }
}

fn run_row(run: &RunSnapshot, decisions_by_run: &BTreeMap<&str, usize>) -> RunRow {
    let authored: Vec<&StepSnapshot> = run.steps.iter().filter(|step| step.origin == "authored").collect();
    RunRow {
        run_id: run.run_id.clone(),
        label: short_id(&run.run_id),
        state: run.state.clone(),
        state_label: run_state_label(&run.state),
        steps_done: authored.iter().filter(|step| step.state == "completed").count(),
        steps_total: authored.len(),
        decisions: decisions_by_run.get(run.run_id.as_str()).copied().unwrap_or(0),
        created_ms: run.created_ms,
        updated_ms: run.updated_ms,
    }
}

fn decision_card(decision: &DecisionSnapshot) -> DecisionCard {
    let kind = DecisionKind::parse(&decision.kind);
    DecisionCard {
        decision_id: decision.decision_id.clone(),
        run_id: decision.run_id.clone(),
        step_id: decision.step_id.clone(),
        kind: decision.kind.clone(),
        kind_label: kind.map_or_else(|| decision.kind.clone(), decision_kind_label),
        prompt: decision.prompt.clone(),
        created_ms: decision.created_ms,
        exchanges: decision.exchanges.iter().map(exchange_turn).collect(),
        choices: kind.map_or_default(choices_for),
    }
}

fn exchange_turn(turn: &ExchangeSnapshot) -> ExchangeTurn {
    ExchangeTurn {
        author: turn.author.clone(),
        text: turn.text.clone(),
        created_ms: turn.created_ms,
    }
}

fn worker_view(step: &StepSnapshot) -> WorkerView {
    WorkerView {
        step_id: step.step_id.clone(),
        pool_id: step.pool_id.clone().unwrap_or_default(),
        state: step.state.clone(),
        state_label: step_state_label(&step.state),
        node_id: step.node_id.clone(),
        attempts: step.attempts,
        iterations: step.iterations,
        output: step.output.as_deref().map(truncate_excerpt),
    }
}

fn dag_node(step: &StepView, record: Option<&StepSnapshot>, view: &EditorView, workflow: &Workflow) -> DagNodeView {
    let deps: Vec<String> = view
        .edges
        .iter()
        .filter(|edge| edge.to == step.id)
        .map(|edge| match &edge.port {
            Some(port) => format!("{}.{}", edge.from, port),
            None => edge.from.clone(),
        })
        .collect();
    let max_attempts = workflow.steps.iter().find(|def| def.id == step.id).map_or(0, StepDef::max_attempts);
    DagNodeView {
        step_id: step.id.clone(),
        kind: step.kind,
        x: step.x,
        y: step.y,
        width: step.width,
        height: step.height,
        subtitle: step.subtitle.clone(),
        state: record.map(|record| record.state.clone()),
        state_label: record.map(|record| step_state_label(&record.state)),
        attempts: record.map_or(0, |record| record.attempts),
        max_attempts,
        iterations: record.map_or(0, |record| record.iterations),
        node_id: record.and_then(|record| record.node_id.clone()),
        port: record.and_then(|record| record.port.clone()),
        output: record.and_then(|record| record.output.as_deref().map(truncate_excerpt)),
        injected: record.and_then(|record| record.injected.as_deref().map(truncate_excerpt)),
        queued_reason: record.and_then(|record| record.queued_reason.clone()),
        deps,
        cascade: record.is_some_and(|record| record.state == "skipped"),
    }
}

fn dag_edge(edge: &EdgeView, step_by_id: &BTreeMap<&str, &StepSnapshot>, budgets: &BTreeMap<usize, u32>) -> DagEdgeView {
    let source_state = step_by_id.get(edge.from.as_str()).map(|record| record.state.as_str());
    let target_state = step_by_id.get(edge.to.as_str()).map(|record| record.state.as_str());
    let cascade = target_state == Some("skipped") && source_state != Some("completed");
    let remaining = if matches!(edge.class, EdgeClass::Loopback) {
        budgets.get(&edge.index).copied()
    } else {
        None
    };
    let label = match remaining {
        Some(remaining) => format!("{} · {remaining} left", edge.label),
        None => edge.label.clone(),
    };
    DagEdgeView {
        index: edge.index,
        from: edge.from.clone(),
        to: edge.to.clone(),
        class: class_name(edge.class).to_owned(),
        path: edge.path.clone(),
        label,
        label_x: edge.label_x,
        label_y: edge.label_y,
        remaining,
        cascade,
    }
}

fn editor_doc(workflow: &Workflow) -> EditorDoc {
    let mut ports: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    for edge in &workflow.edges {
        if let Some(port) = &edge.port {
            let entry = ports.entry(edge.from.as_str()).or_default();
            if !entry.iter().any(|known| known == port) {
                entry.push(port.clone());
            }
        }
    }
    EditorDoc {
        name: String::new(),
        steps: workflow
            .steps
            .iter()
            .map(|def| EditorStep {
                id: def.id.clone(),
                kind: def.kind,
                prompt: def.prompt.clone(),
                model: def.model.clone(),
                role: def.role.clone(),
                pin: def.pin.clone(),
                max_attempts: def.max_attempts,
                cap: def.cap,
                ports: ports.get(def.id.as_str()).cloned().unwrap_or_default(),
                x: 0.0,
                y: 0.0,
            })
            .collect(),
        edges: workflow.edges.clone(),
    }
}

fn short_id(run_id: &str) -> String {
    run_id.chars().take(8).collect()
}

fn class_name(class: EdgeClass) -> &'static str {
    match class {
        EdgeClass::Dependency => "dependency",
        EdgeClass::Loopback => "loopback",
        EdgeClass::Branch => "branch",
    }
}

fn truncate_excerpt(text: &str) -> String {
    if text.chars().count() <= OUTPUT_EXCERPT {
        return text.to_owned();
    }
    let head: String = text.chars().take(OUTPUT_EXCERPT).collect();
    format!("{head}…")
}

fn run_state_label(state: &str) -> String {
    match RunState::parse(state) {
        Some(RunState::Queued) => "Queued",
        Some(RunState::Running) => "Running",
        Some(RunState::Paused) => "Paused",
        Some(RunState::AwaitingDecision) => "Awaiting decision",
        Some(RunState::Completed) => "Completed",
        Some(RunState::CompletedWithFailures) => "Completed with failures",
        Some(RunState::Failed) => "Failed",
        Some(RunState::Cancelled) => "Cancelled",
        None => state,
    }
    .to_owned()
}

fn step_state_label(state: &str) -> String {
    match StepState::parse(state) {
        Some(StepState::Queued) => "Queued",
        Some(StepState::Running) => "Running",
        Some(StepState::AwaitingDecision) => "Awaiting decision",
        Some(StepState::Completed) => "Completed",
        Some(StepState::Failed) => "Failed",
        Some(StepState::Cancelled) => "Cancelled",
        Some(StepState::Skipped) => "Skipped",
        Some(StepState::Inactive) => "Inactive",
        None => state,
    }
    .to_owned()
}

fn decision_kind_label(kind: DecisionKind) -> String {
    match kind {
        DecisionKind::Gate => "Gate",
        DecisionKind::Recovery => "Recovery",
        DecisionKind::Request => "Request",
    }
    .to_owned()
}

fn choices_for(kind: DecisionKind) -> Vec<String> {
    match kind {
        DecisionKind::Recovery => {
            vec!["cancel".to_owned(), "rerun".to_owned(), "force_proceed".to_owned(), "edit".to_owned()]
        }
        DecisionKind::Gate => vec!["approve".to_owned(), "reject".to_owned()],
        DecisionKind::Request => vec!["answer".to_owned()],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aankh_core::workflow::EdgeDef;
    use aankh_core::workflow::Hardness;
    use aankh_core::workflow::StepDef;
    use aankh_protocol::cockpit::LoopBudget;

    fn step_snapshot(step_id: &str, state: &str) -> StepSnapshot {
        StepSnapshot {
            step_id: step_id.to_owned(),
            origin: "authored".to_owned(),
            pool_id: None,
            state: state.to_owned(),
            attempts: 0,
            iterations: 0,
            node_id: None,
            port: None,
            output: None,
            injected: None,
            queued_reason: None,
        }
    }

    fn run_snapshot(run_id: &str, state: &str, definition: &str, steps: Vec<StepSnapshot>) -> RunSnapshot {
        RunSnapshot {
            run_id: run_id.to_owned(),
            state: state.to_owned(),
            created_ms: 1,
            updated_ms: 2,
            definition: definition.to_owned(),
            steps,
            budgets: vec![],
        }
    }

    fn decision_snapshot(decision_id: &str, run_id: &str, kind: &str) -> DecisionSnapshot {
        DecisionSnapshot {
            decision_id: decision_id.to_owned(),
            run_id: run_id.to_owned(),
            step_id: None,
            kind: kind.to_owned(),
            state: "open".to_owned(),
            prompt: "proceed?".to_owned(),
            created_ms: 3,
            exchanges: vec![ExchangeSnapshot {
                seq: 1,
                author: "agent".to_owned(),
                text: "need guidance".to_owned(),
                created_ms: 4,
            }],
        }
    }

    fn step_def(id: &str, kind: StepKind) -> StepDef {
        StepDef {
            id: id.to_owned(),
            kind,
            prompt: format!("{id} prompt"),
            model: None,
            role: None,
            pin: None,
            max_attempts: None,
            cap: None,
        }
    }

    #[test]
    fn runs_view_labels_states_counts_and_choices() {
        let old = run_snapshot(
            "run-aaaa1111-old",
            "completed_with_failures",
            "{}",
            vec![step_snapshot("a", "completed"), step_snapshot("b", "failed")],
        );
        let new = run_snapshot("run-bbbb2222-new", "awaiting_decision", "{}", vec![step_snapshot("g", "awaiting_decision")]);
        let snapshot = RunsSnapshot {
            runs: vec![new, old],
            decisions: vec![
                decision_snapshot("d-recovery", "run-bbbb2222-new", "recovery"),
                decision_snapshot("d-gate", "run-bbbb2222-new", "gate"),
                decision_snapshot("d-request", "run-bbbb2222-new", "request"),
            ],
        };
        let view = runs_view(&snapshot);
        assert_eq!(view.runs.len(), 2);
        let older = &view.runs[1];
        assert_eq!(older.state_label, "Completed with failures");
        assert_eq!(older.steps_done, 1);
        assert_eq!(older.steps_total, 2);
        assert_eq!(older.label, "run-aaaa");
        let newer = &view.runs[0];
        assert_eq!(newer.state_label, "Awaiting decision");
        assert_eq!(newer.decisions, 3);
        assert_eq!(view.decisions.len(), 3);
        assert_eq!(view.decisions[0].kind_label, "Recovery");
        assert_eq!(view.decisions[0].choices, vec!["cancel", "rerun", "force_proceed", "edit"]);
        assert_eq!(view.decisions[1].choices, vec!["approve", "reject"]);
        assert_eq!(view.decisions[2].choices, vec!["answer"]);
        assert_eq!(view.decisions[0].exchanges[0].author, "agent");
        assert_eq!(view.decisions[0].exchanges[0].text, "need guidance");
    }

    #[test]
    fn run_detail_view_lays_out_dag_with_state_and_budget() {
        let workflow = Workflow {
            steps: vec![step_def("alpha", StepKind::Inference), step_def("beta", StepKind::Inference)],
            edges: vec![
                EdgeDef {
                    from: "alpha".to_owned(),
                    to: "beta".to_owned(),
                    port: None,
                    hardness: Some(Hardness::Hard),
                    minimum: Some(1),
                    budget: None,
                },
                EdgeDef {
                    from: "beta".to_owned(),
                    to: "beta".to_owned(),
                    port: Some("fail".to_owned()),
                    hardness: None,
                    minimum: None,
                    budget: Some(2),
                },
            ],
        };
        let definition = serde_json::to_string(&workflow).unwrap_or_default();
        let mut beta = step_snapshot("beta", "running");
        beta.iterations = 2;
        beta.attempts = 1;
        let mut alpha = step_snapshot("alpha", "completed");
        alpha.iterations = 1;
        alpha.output = Some("done".repeat(500));
        let run = RunSnapshot {
            budgets: vec![LoopBudget { edge_index: 1, remaining: 1 }],
            ..run_snapshot("run-cccc", "running", &definition, vec![alpha, beta])
        };
        let detail = run_detail_view(&run);
        assert!(detail.definition_error.is_none());
        assert_eq!(detail.nodes.len(), 2);
        assert_eq!(detail.edges.len(), 2);
        let alpha = &detail.nodes[0];
        let beta = &detail.nodes[1];
        assert_ne!(alpha.x, beta.x);
        assert_eq!(alpha.state_label.as_deref(), Some("Completed"));
        assert_eq!(beta.state_label.as_deref(), Some("Running"));
        assert_eq!(beta.iterations, 2);
        assert_eq!(beta.max_attempts, 3);
        assert!(!alpha.cascade && !beta.cascade);
        let dependency = &detail.edges[0];
        assert_eq!(dependency.class, "dependency");
        assert_eq!(dependency.remaining, None);
        let loopback = &detail.edges[1];
        assert_eq!(loopback.class, "loopback");
        assert_eq!(loopback.remaining, Some(1));
        assert!(loopback.label.contains("1 left"), "loopback label: {}", loopback.label);
        assert!(alpha.output.as_ref().is_some_and(|output| output.ends_with('…')));
    }

    #[test]
    fn run_detail_view_highlights_cascade_and_workers() {
        let workflow = Workflow {
            steps: vec![
                step_def("alpha", StepKind::Inference),
                step_def("beta", StepKind::Inference),
                step_def("gamma", StepKind::Pool),
            ],
            edges: vec![
                EdgeDef {
                    from: "alpha".to_owned(),
                    to: "beta".to_owned(),
                    port: None,
                    hardness: None,
                    minimum: None,
                    budget: None,
                },
                EdgeDef {
                    from: "beta".to_owned(),
                    to: "gamma".to_owned(),
                    port: None,
                    hardness: None,
                    minimum: None,
                    budget: None,
                },
            ],
        };
        let definition = serde_json::to_string(&workflow).unwrap_or_default();
        let mut gamma_worker = step_snapshot("gamma#1", "failed");
        gamma_worker.origin = "worker".to_owned();
        gamma_worker.pool_id = Some("gamma".to_owned());
        let run = run_snapshot(
            "run-dddd",
            "awaiting_decision",
            &definition,
            vec![
                step_snapshot("alpha", "failed"),
                step_snapshot("beta", "skipped"),
                step_snapshot("gamma", "skipped"),
                gamma_worker,
            ],
        );
        let detail = run_detail_view(&run);
        let alpha = &detail.nodes[0];
        let beta = &detail.nodes[1];
        let gamma = &detail.nodes[2];
        assert!(!alpha.cascade);
        assert!(beta.cascade && gamma.cascade);
        assert_eq!(gamma.state_label.as_deref(), Some("Skipped"));
        assert!(detail.edges[0].cascade && detail.edges[1].cascade);
        assert_eq!(detail.workers.len(), 1);
        assert_eq!(detail.workers[0].pool_id, "gamma");
        assert_eq!(detail.workers[0].state_label, "Failed");
    }

    #[test]
    fn run_detail_view_reports_a_bad_definition() {
        let mut worker = step_snapshot("pool#1", "running");
        worker.origin = "worker".to_owned();
        worker.pool_id = Some("pool".to_owned());
        let run = run_snapshot("run-eeee", "running", "not json", vec![worker]);
        let detail = run_detail_view(&run);
        assert!(detail.definition_error.is_some());
        assert!(detail.nodes.is_empty());
        assert_eq!(detail.workers.len(), 1);
    }
}
