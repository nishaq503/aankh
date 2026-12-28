use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::VecDeque;

use serde::Deserialize;
use serde::Serialize;

use aankh_core::workflow::ClassifiedWorkflow;
use aankh_core::workflow::DEFAULT_ITERATION_BUDGET;
use aankh_core::workflow::DEFAULT_MINIMUM;
use aankh_core::workflow::EdgeDef;
use aankh_core::workflow::Hardness;
use aankh_core::workflow::StepDef;
use aankh_core::workflow::StepKind;
use aankh_core::workflow::Workflow;

pub const BOX_WIDTH: f64 = 150.0;
pub const ZOOM_MIN: f64 = 0.4;
pub const ZOOM_MAX: f64 = 3.0;
pub const DEFAULT_PORT: &str = "out";

const ROW_PITCH: f64 = 112.0;
const COL_PITCH: f64 = 200.0;
const ORIGIN_X: f64 = 24.0;
const ORIGIN_Y: f64 = 20.0;
const PROMPT_EXCERPT: usize = 72;

fn as_f64(value: usize) -> f64 {
    f64::from(u32::try_from(value).unwrap_or_default())
}

pub fn tier_of(zoom: f64) -> usize {
    if zoom < 0.75 {
        0
    } else if zoom < 1.5 {
        1
    } else {
        2
    }
}

pub fn box_height(tier: usize) -> f64 {
    match tier {
        0 => 36.0,
        1 => 52.0,
        _ => 96.0,
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EditorDoc {
    pub name: String,
    pub steps: Vec<EditorStep>,
    pub edges: Vec<EdgeDef>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EditorStep {
    pub id: String,
    pub kind: StepKind,
    pub prompt: String,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub pin: Option<String>,
    #[serde(default)]
    pub max_attempts: Option<u32>,
    #[serde(default)]
    pub cap: Option<usize>,
    #[serde(default)]
    pub ports: Vec<String>,
    pub x: f64,
    pub y: f64,
}

impl EditorStep {
    fn to_step_def(&self) -> StepDef {
        StepDef {
            id: self.id.clone(),
            kind: self.kind,
            prompt: self.prompt.clone(),
            model: self.model.clone(),
            role: self.role.clone(),
            pin: self.pin.clone(),
            max_attempts: self.max_attempts,
            cap: self.cap,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EditorAction {
    New { name: Option<String> },
    LoadDemo,
    AddStep { kind: StepKind },
    RemoveStep { id: String },
    RenameStep { id: String, new_id: String },
    MoveStep { id: String, x: f64, y: f64 },
    PatchStep { id: String, patch: StepPatch },
    AddEdge { from: String, port: Option<String>, to: String },
    RemoveEdge { index: usize },
    PatchEdge { index: usize, patch: EdgePatch },
    SetZoom { zoom: f64 },
    AutoLayout,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct StepPatch {
    #[serde(default)]
    pub kind: Option<StepKind>,
    #[serde(default)]
    pub prompt: Option<String>,
    #[serde(default)]
    pub model: Option<Option<String>>,
    #[serde(default)]
    pub role: Option<Option<String>>,
    #[serde(default)]
    pub pin: Option<Option<String>>,
    #[serde(default)]
    pub max_attempts: Option<Option<u32>>,
    #[serde(default)]
    pub cap: Option<Option<usize>>,
    #[serde(default)]
    pub ports: Option<Vec<String>>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct EdgePatch {
    #[serde(default)]
    pub hardness: Option<Option<Hardness>>,
    #[serde(default)]
    pub minimum: Option<Option<u32>>,
    #[serde(default)]
    pub budget: Option<Option<u32>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EdgeClass {
    Dependency,
    Loopback,
    Branch,
}

#[derive(Debug, Clone, Serialize)]
pub struct EditorView {
    pub name: String,
    pub zoom: f64,
    pub tier: usize,
    pub steps: Vec<StepView>,
    pub edges: Vec<EdgeView>,
    pub errors: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StepView {
    pub id: String,
    pub kind: StepKind,
    pub x: f64,
    pub y: f64,
    pub width: f64,
    pub height: f64,
    pub prompt: String,
    pub model: Option<String>,
    pub role: Option<String>,
    pub pin: Option<String>,
    pub max_attempts: Option<u32>,
    pub cap: Option<usize>,
    pub subtitle: Option<String>,
    pub detail: Option<StepDetail>,
    pub ports: Vec<PortView>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StepDetail {
    pub prompt: String,
    pub deps: String,
    pub ports: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct PortView {
    pub name: String,
    pub default: bool,
    pub top_pct: f64,
    pub loop_source: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct EdgeView {
    pub index: usize,
    pub from: String,
    pub to: String,
    pub port: Option<String>,
    pub class: EdgeClass,
    pub hardness: Hardness,
    pub minimum: u32,
    pub budget: u32,
    pub path: String,
    pub label: String,
    pub label_x: f64,
    pub label_y: f64,
}

#[derive(Debug, Clone)]
pub struct EditorState {
    pub doc: EditorDoc,
    pub zoom: f64,
}

impl Default for EditorState {
    fn default() -> Self {
        Self {
            doc: empty_doc(None),
            zoom: 1.0,
        }
    }
}

impl EditorState {
    pub fn view(&self) -> EditorView {
        let tier = tier_of(self.zoom);
        let classes = classify(&self.doc.edges);
        let loop_sources: BTreeSet<(&str, &str)> = self
            .doc
            .edges
            .iter()
            .zip(&classes)
            .filter(|(_, class)| matches!(class, EdgeClass::Loopback))
            .map(|(edge, _)| (edge.from.as_str(), edge.port.as_deref().unwrap_or(DEFAULT_PORT)))
            .collect();
        let steps = self.doc.steps.iter().map(|step| self.step_view(step, tier, &loop_sources)).collect();
        let edges = route_edges(&self.doc, tier, &classes);
        let errors = match self.doc.validate() {
            Ok(_) => vec![],
            Err(error) => vec![error],
        };
        EditorView {
            name: self.doc.name.clone(),
            zoom: self.zoom,
            tier,
            steps,
            edges,
            errors,
        }
    }

    pub fn apply(&mut self, action: EditorAction) -> Result<(), String> {
        match action {
            EditorAction::New { name } => {
                self.doc = empty_doc(name.as_deref());
                self.zoom = 1.0;
            }
            EditorAction::LoadDemo => {
                self.doc = demo_doc();
                self.zoom = 1.0;
            }
            EditorAction::AddStep { kind } => {
                let count = self.doc.steps.len();
                let id = self.next_step_id(kind);
                self.doc.steps.push(EditorStep {
                    id,
                    kind,
                    prompt: String::new(),
                    model: None,
                    role: match kind {
                        StepKind::Hitl => None,
                        _ => Some("worker-mid".to_owned()),
                    },
                    pin: None,
                    max_attempts: None,
                    cap: match kind {
                        StepKind::Pool => Some(2),
                        _ => None,
                    },
                    ports: vec![],
                    x: 60.0 + as_f64(count) * 14.0,
                    y: 60.0 + as_f64(count) * 14.0,
                });
            }
            EditorAction::RemoveStep { id } => {
                let index = step_index(&self.doc, &id).ok_or_else(|| format!("no step {id}"))?;
                self.doc.steps.remove(index);
                self.doc.edges.retain(|edge| edge.from != id && edge.to != id);
            }
            EditorAction::RenameStep { id, new_id } => {
                let new_id = new_id.trim();
                if new_id.is_empty() {
                    return Err("step id is empty".to_owned());
                }
                if new_id == id {
                    return Ok(());
                }
                if self.doc.steps.iter().any(|step| step.id == new_id) {
                    return Err(format!("duplicate step id {new_id}"));
                }
                let index = step_index(&self.doc, &id).ok_or_else(|| format!("no step {id}"))?;
                new_id.clone_into(&mut self.doc.steps[index].id);
                for edge in &mut self.doc.edges {
                    if edge.from == id {
                        new_id.clone_into(&mut edge.from);
                    }
                    if edge.to == id {
                        new_id.clone_into(&mut edge.to);
                    }
                }
            }
            EditorAction::MoveStep { id, x, y } => {
                let index = step_index(&self.doc, &id).ok_or_else(|| format!("no step {id}"))?;
                self.doc.steps[index].x = x;
                self.doc.steps[index].y = y;
            }
            EditorAction::PatchStep { id, patch } => {
                let index = step_index(&self.doc, &id).ok_or_else(|| format!("no step {id}"))?;
                let kind_changed = patch.kind.is_some_and(|kind| kind != self.doc.steps[index].kind);
                if let Some(kind) = patch.kind {
                    self.doc.steps[index].kind = kind;
                }
                if let Some(prompt) = patch.prompt {
                    self.doc.steps[index].prompt = prompt;
                }
                if let Some(model) = patch.model {
                    self.doc.steps[index].model = model;
                }
                if let Some(role) = patch.role {
                    self.doc.steps[index].role = role;
                }
                if let Some(pin) = patch.pin {
                    self.doc.steps[index].pin = pin;
                }
                if let Some(max_attempts) = patch.max_attempts {
                    self.doc.steps[index].max_attempts = max_attempts;
                }
                if let Some(cap) = patch.cap {
                    self.doc.steps[index].cap = cap;
                }
                if let Some(ports) = patch.ports {
                    validate_ports(&ports)?;
                    self.doc.edges.retain(|edge| {
                        if edge.from != id {
                            return true;
                        }
                        match &edge.port {
                            None => true,
                            Some(port) => ports.iter().any(|declared| declared == port),
                        }
                    });
                    self.doc.steps[index].ports = ports;
                }
                if kind_changed {
                    let step = &mut self.doc.steps[index];
                    match step.kind {
                        StepKind::Hitl => {
                            step.model = None;
                            step.role = None;
                            step.pin = None;
                            step.cap = None;
                        }
                        StepKind::Inference => step.cap = None,
                        StepKind::Pool => {
                            step.cap.get_or_insert(2);
                        }
                    }
                }
            }
            EditorAction::AddEdge { from, port, to } => {
                if step_index(&self.doc, &from).is_none() {
                    return Err(format!("no step {from}"));
                }
                if step_index(&self.doc, &to).is_none() {
                    return Err(format!("no step {to}"));
                }
                if port.as_ref().is_some_and(|port| port.trim().is_empty()) {
                    return Err("edge port is empty".to_owned());
                }
                if self.doc.edges.iter().any(|edge| edge.from == from && edge.to == to && edge.port == port) {
                    return Err(format!("edge {from} -> {to} already exists"));
                }
                self.doc.edges.push(EdgeDef {
                    from,
                    to,
                    port,
                    hardness: None,
                    minimum: None,
                    budget: None,
                });
            }
            EditorAction::RemoveEdge { index } => {
                if index >= self.doc.edges.len() {
                    return Err(format!("no edge {index}"));
                }
                self.doc.edges.remove(index);
            }
            EditorAction::PatchEdge { index, patch } => {
                let edge = self.doc.edges.get_mut(index).ok_or_else(|| format!("no edge {index}"))?;
                if let Some(hardness) = patch.hardness {
                    edge.hardness = hardness;
                }
                if let Some(minimum) = patch.minimum {
                    edge.minimum = minimum;
                }
                if let Some(budget) = patch.budget {
                    edge.budget = budget;
                }
            }
            EditorAction::SetZoom { zoom } => {
                self.zoom = zoom.clamp(ZOOM_MIN, ZOOM_MAX);
            }
            EditorAction::AutoLayout => {
                let positions = auto_layout(&self.doc);
                for step in &mut self.doc.steps {
                    if let Some((x, y)) = positions.get(step.id.as_str()) {
                        step.x = *x;
                        step.y = *y;
                    }
                }
            }
        }
        Ok(())
    }

    pub fn definition(&self) -> Result<String, String> {
        let workflow = self.doc.to_workflow();
        workflow.validate().map_err(|error| error.to_string())?;
        serde_json::to_string(&workflow).map_err(|error| error.to_string())
    }

    fn step_view(&self, step: &EditorStep, tier: usize, loop_sources: &BTreeSet<(&str, &str)>) -> StepView {
        let height = box_height(tier);
        let ports = ports_of(step);
        let port_views = ports
            .iter()
            .enumerate()
            .map(|(index, name)| PortView {
                name: name.clone().unwrap_or_else(|| DEFAULT_PORT.to_owned()),
                default: name.is_none(),
                top_pct: ((as_f64(index) + 0.5) / as_f64(ports.len())) * 100.0,
                loop_source: name.as_deref().is_some_and(|port| loop_sources.contains(&(step.id.as_str(), port))),
            })
            .collect();
        let subtitle = match step.kind {
            StepKind::Pool => Some(format!("pool · cap {}", step.cap.map_or_else(|| "?".to_owned(), |cap| cap.to_string()))),
            StepKind::Hitl => step.model.clone().or_else(|| Some("human".to_owned())),
            StepKind::Inference => step.role.clone().or_else(|| step.model.clone()),
        };
        let detail = (tier >= 2).then(|| StepDetail {
            prompt: truncate(&step.prompt, PROMPT_EXCERPT),
            deps: deps_label(&self.doc, &step.id),
            ports: ports
                .iter()
                .map(|name| name.clone().unwrap_or_else(|| DEFAULT_PORT.to_owned()))
                .collect::<Vec<String>>()
                .join(", "),
        });
        StepView {
            id: step.id.clone(),
            kind: step.kind,
            x: step.x,
            y: step.y,
            width: BOX_WIDTH,
            height,
            prompt: step.prompt.clone(),
            model: step.model.clone(),
            role: step.role.clone(),
            pin: step.pin.clone(),
            max_attempts: step.max_attempts,
            cap: step.cap,
            subtitle,
            detail,
            ports: port_views,
        }
    }

    fn next_step_id(&self, kind: StepKind) -> String {
        let base = match kind {
            StepKind::Inference => "inference",
            StepKind::Pool => "pool",
            StepKind::Hitl => "gate",
        };
        let mut number = self.doc.steps.len() + 1;
        loop {
            let id = format!("{base}-{number}");
            if !self.doc.steps.iter().any(|step| step.id == id) {
                return id;
            }
            number += 1;
        }
    }
}

impl EditorDoc {
    pub fn to_workflow(&self) -> Workflow {
        Workflow {
            steps: self.steps.iter().map(EditorStep::to_step_def).collect(),
            edges: self.edges.clone(),
        }
    }

    pub fn validate(&self) -> std::result::Result<ClassifiedWorkflow, String> {
        self.to_workflow().validate().map_err(|error| error.to_string())
    }
}

pub fn demo_doc() -> EditorDoc {
    EditorDoc {
        name: "m6-demo".to_owned(),
        steps: vec![
            EditorStep {
                id: "implement".to_owned(),
                kind: StepKind::Inference,
                prompt: "Implement the change described by the plan.".to_owned(),
                model: None,
                role: Some("worker-mid".to_owned()),
                pin: None,
                max_attempts: None,
                cap: None,
                ports: vec![],
                x: 60.0,
                y: 150.0,
            },
            EditorStep {
                id: "lint".to_owned(),
                kind: StepKind::Inference,
                prompt: "Lint the changed files. Emit port:fail <detail> when problems remain.".to_owned(),
                model: None,
                role: Some("worker-small".to_owned()),
                pin: None,
                max_attempts: None,
                cap: None,
                ports: vec!["fail".to_owned()],
                x: 300.0,
                y: 150.0,
            },
            EditorStep {
                id: "alert".to_owned(),
                kind: StepKind::Inference,
                prompt: "Report the lint failure for the operator.".to_owned(),
                model: None,
                role: Some("worker-small".to_owned()),
                pin: None,
                max_attempts: None,
                cap: None,
                ports: vec![],
                x: 540.0,
                y: 60.0,
            },
        ],
        edges: vec![
            EdgeDef {
                from: "implement".to_owned(),
                to: "lint".to_owned(),
                port: None,
                hardness: None,
                minimum: None,
                budget: None,
            },
            EdgeDef {
                from: "lint".to_owned(),
                to: "implement".to_owned(),
                port: Some("fail".to_owned()),
                hardness: None,
                minimum: None,
                budget: None,
            },
            EdgeDef {
                from: "lint".to_owned(),
                to: "alert".to_owned(),
                port: Some("fail".to_owned()),
                hardness: None,
                minimum: None,
                budget: None,
            },
        ],
    }
}

fn empty_doc(name: Option<&str>) -> EditorDoc {
    EditorDoc {
        name: name.unwrap_or("untitled").to_owned(),
        steps: vec![],
        edges: vec![],
    }
}

fn step_index(doc: &EditorDoc, id: &str) -> Option<usize> {
    doc.steps.iter().position(|step| step.id == id)
}

fn ports_of(step: &EditorStep) -> Vec<Option<String>> {
    let mut ports: Vec<Option<String>> = vec![None];
    ports.extend(step.ports.iter().cloned().map(Some));
    ports
}

fn validate_ports(ports: &[String]) -> Result<(), String> {
    let mut seen = BTreeSet::new();
    for port in ports {
        if port.trim().is_empty() {
            return Err("port name is empty".to_owned());
        }
        if port == DEFAULT_PORT {
            return Err(format!("{DEFAULT_PORT} is the default port and cannot be declared"));
        }
        if !seen.insert(port.as_str()) {
            return Err(format!("duplicate port {port}"));
        }
    }
    Ok(())
}

fn hardness_label(hardness: Hardness) -> &'static str {
    match hardness {
        Hardness::Hard => "hard",
        Hardness::Soft => "soft",
    }
}

fn classify(edges: &[EdgeDef]) -> Vec<EdgeClass> {
    let mut adjacency: HashMap<&str, Vec<&str>> = HashMap::with_capacity(edges.len());
    for edge in edges {
        adjacency.entry(edge.from.as_str()).or_default().push(edge.to.as_str());
    }
    edges
        .iter()
        .map(|edge| match &edge.port {
            None => EdgeClass::Dependency,
            Some(_) => {
                if edge.to == edge.from || reaches(&adjacency, &edge.to, &edge.from) {
                    EdgeClass::Loopback
                } else {
                    EdgeClass::Branch
                }
            }
        })
        .collect()
}

fn reaches(adjacency: &HashMap<&str, Vec<&str>>, from: &str, target: &str) -> bool {
    let mut visited = BTreeSet::new();
    let mut queue: VecDeque<&str> = VecDeque::new();
    queue.push_back(from);
    while let Some(current) = queue.pop_front() {
        if current == target {
            return true;
        }
        if !visited.insert(current) {
            continue;
        }
        if let Some(next) = adjacency.get(current) {
            queue.extend(next);
        }
    }
    false
}

fn route_edges(doc: &EditorDoc, tier: usize, classes: &[EdgeClass]) -> Vec<EdgeView> {
    let height = box_height(tier);
    doc.edges
        .iter()
        .enumerate()
        .filter_map(|(index, edge)| {
            let source = doc.steps.iter().find(|step| step.id == edge.from)?;
            let target = doc.steps.iter().find(|step| step.id == edge.to)?;
            let class = classes.get(index).copied().unwrap_or(EdgeClass::Dependency);
            let ports = ports_of(source);
            let port_index = match &edge.port {
                None => 0,
                Some(port) => ports.iter().position(|name| name.as_deref() == Some(port.as_str())).unwrap_or(0),
            };
            let x1 = source.x + BOX_WIDTH;
            let y1 = source.y + ((as_f64(port_index) + 0.5) / as_f64(ports.len())) * height;
            let x2 = target.x;
            let y2 = target.y + height / 2.0;
            let mid_x = f64::midpoint(x1, x2);
            let path = format!("M {x1:.1},{y1:.1} C {mid_x:.1},{y1:.1} {mid_x:.1},{y2:.1} {x2:.1},{y2:.1}");
            let hardness = edge.hardness.unwrap_or(Hardness::Hard);
            let minimum = edge.minimum.unwrap_or(DEFAULT_MINIMUM);
            let budget = edge.budget.unwrap_or(DEFAULT_ITERATION_BUDGET);
            let label = match class {
                EdgeClass::Dependency => format!("{} ≥{minimum}", hardness_label(hardness)),
                EdgeClass::Loopback => format!("⟲ {} ≤{budget}", edge.port.as_deref().unwrap_or(DEFAULT_PORT)),
                EdgeClass::Branch => edge.port.clone().unwrap_or_else(|| DEFAULT_PORT.to_owned()),
            };
            Some(EdgeView {
                index,
                from: edge.from.clone(),
                to: edge.to.clone(),
                port: edge.port.clone(),
                class,
                hardness,
                minimum,
                budget,
                path,
                label,
                label_x: mid_x,
                label_y: f64::midpoint(y1, y2) - 7.0,
            })
        })
        .collect()
}

pub fn auto_layout(doc: &EditorDoc) -> BTreeMap<String, (f64, f64)> {
    let classes = classify(&doc.edges);
    let mut incoming: HashMap<&str, Vec<&str>> = HashMap::with_capacity(doc.edges.len());
    for (edge, class) in doc.edges.iter().zip(&classes) {
        if matches!(class, EdgeClass::Loopback) {
            continue;
        }
        incoming.entry(edge.to.as_str()).or_default().push(edge.from.as_str());
    }
    let mut memo: HashMap<&str, usize> = HashMap::with_capacity(doc.steps.len());
    let mut positions = BTreeMap::new();
    let mut columns: BTreeMap<usize, Vec<&str>> = BTreeMap::new();
    for step in &doc.steps {
        let mut stack = Vec::new();
        let depth = depth_of(step.id.as_str(), &incoming, &mut memo, &mut stack);
        columns.entry(depth).or_default().push(step.id.as_str());
    }
    for (depth, column) in columns {
        for (row, id) in column.iter().enumerate() {
            positions.insert((*id).to_owned(), (ORIGIN_X + as_f64(depth) * COL_PITCH, ORIGIN_Y + as_f64(row) * ROW_PITCH));
        }
    }
    positions
}

fn depth_of<'a>(id: &'a str, incoming: &HashMap<&'a str, Vec<&'a str>>, memo: &mut HashMap<&'a str, usize>, stack: &mut Vec<&'a str>) -> usize {
    if let Some(depth) = memo.get(id) {
        return *depth;
    }
    if stack.contains(&id) {
        return 0;
    }
    stack.push(id);
    let depth = incoming.get(id).map_or(0, |parents| {
        parents.iter().map(|parent| depth_of(parent, incoming, memo, stack) + 1).max().unwrap_or(0)
    });
    stack.pop();
    memo.insert(id, depth);
    depth
}

fn deps_label(doc: &EditorDoc, id: &str) -> String {
    let deps: Vec<String> = doc
        .edges
        .iter()
        .filter(|edge| edge.to == id)
        .map(|edge| match &edge.port {
            Some(port) => format!("{}.{}", edge.from, port),
            None => edge.from.clone(),
        })
        .collect();
    if deps.is_empty() { "root".to_owned() } else { deps.join(", ") }
}

fn truncate(text: &str, limit: usize) -> String {
    let mut chars = text.chars();
    let head: String = chars.by_ref().take(limit).collect();
    if chars.next().is_some() { format!("{head}…") } else { head }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aankh_core::workflow::EdgeKind;
    use anyhow::Result;
    use anyhow::ensure;

    fn step(id: &str, ports: &[&str]) -> EditorStep {
        EditorStep {
            id: id.to_owned(),
            kind: StepKind::Inference,
            prompt: format!("prompt for {id}"),
            model: None,
            role: Some("worker-mid".to_owned()),
            pin: None,
            max_attempts: None,
            cap: None,
            ports: ports.iter().map(|port| (*port).to_owned()).collect(),
            x: 0.0,
            y: 0.0,
        }
    }

    fn edge(from: &str, to: &str, port: Option<&str>) -> EdgeDef {
        EdgeDef {
            from: from.to_owned(),
            to: to.to_owned(),
            port: port.map(ToString::to_string),
            hardness: None,
            minimum: None,
            budget: None,
        }
    }

    #[test]
    fn demo_doc_maps_to_a_workflow_the_hub_accepts() -> Result<()> {
        let classified = demo_doc().validate().map_err(anyhow::Error::msg)?;
        let kinds: Vec<&EdgeKind> = classified.edges.iter().map(|edge| &edge.kind).collect();
        let dependency = EdgeKind::Dependency {
            hardness: Hardness::Hard,
            minimum: 1,
        };
        let loopback = EdgeKind::Loopback {
            port: "fail".to_owned(),
            budget: DEFAULT_ITERATION_BUDGET,
        };
        let branch = EdgeKind::Branch { port: "fail".to_owned() };
        let expected = vec![&dependency, &loopback, &branch];
        ensure!(kinds == expected, "unexpected kinds: {kinds:?}");
        Ok(())
    }

    #[test]
    fn classify_follows_the_topology_not_the_port_name() {
        let edges = vec![
            edge("plan", "done", None),
            edge("implement", "lint", None),
            edge("lint", "implement", Some("warn")),
            edge("lint", "alert", Some("warn")),
            edge("solo", "solo", Some("warn")),
        ];
        assert_eq!(
            classify(&edges),
            vec![
                EdgeClass::Dependency,
                EdgeClass::Dependency,
                EdgeClass::Loopback,
                EdgeClass::Branch,
                EdgeClass::Loopback,
            ]
        );
    }

    #[test]
    fn routes_with_the_recorded_bezier_geometry() {
        let mut doc = demo_doc();
        doc.edges.remove(2);
        let view = EditorState { doc, zoom: 1.0 }.view();
        let dependency = &view.edges[0];
        assert_eq!(dependency.class, EdgeClass::Dependency);
        assert_eq!(dependency.path, "M 210.0,176.0 C 255.0,176.0 255.0,176.0 300.0,176.0");
        assert_eq!(dependency.label, "hard ≥1");
        assert_eq!((dependency.label_x, dependency.label_y), (255.0, 169.0));
        let loopback = &view.edges[1];
        assert_eq!(loopback.class, EdgeClass::Loopback);
        assert_eq!(loopback.path, "M 450.0,189.0 C 255.0,189.0 255.0,176.0 60.0,176.0");
        assert_eq!(loopback.label, "⟲ fail ≤5");
    }

    #[test]
    fn named_port_anchors_split_across_the_box_edge() {
        let doc = EditorDoc {
            name: "ports".to_owned(),
            steps: vec![
                EditorStep {
                    ports: vec!["fail".to_owned(), "skip".to_owned()],
                    ..step("a", &[])
                },
                step("b", &[]),
            ],
            edges: vec![edge("a", "b", Some("skip"))],
        };
        let view = EditorState { doc, zoom: 1.0 }.view();
        let routed = &view.edges[0];
        assert_eq!(routed.class, EdgeClass::Branch);
        assert_eq!(routed.path, "M 150.0,43.3 C 75.0,43.3 75.0,26.0 0.0,26.0");
        let ports = &view.steps[0].ports;
        assert_eq!(ports.len(), 3);
        assert!(ports[0].default);
        assert_eq!(ports[1].top_pct, 50.0);
        assert!((ports[2].top_pct - 250.0 / 3.0).abs() < 1e-9);
    }

    #[test]
    fn auto_layout_columns_by_depth_and_ignores_loopbacks() {
        let positions = auto_layout(&demo_doc());
        assert_eq!(positions.get("implement"), Some(&(24.0, 20.0)));
        assert_eq!(positions.get("lint"), Some(&(224.0, 20.0)));
        assert_eq!(positions.get("alert"), Some(&(424.0, 20.0)));
    }

    #[test]
    fn auto_layout_survives_a_cycle_without_loopbacks() {
        let doc = EditorDoc {
            name: "cycle".to_owned(),
            steps: vec![step("a", &[]), step("b", &[])],
            edges: vec![edge("a", "b", None), edge("b", "a", None)],
        };
        assert_eq!(auto_layout(&doc).len(), 2);
    }

    #[test]
    fn zoom_tiers_match_the_prototype_breakpoints() {
        assert_eq!(tier_of(0.4), 0);
        assert_eq!(tier_of(0.74), 0);
        assert_eq!(tier_of(0.75), 1);
        assert_eq!(tier_of(1.49), 1);
        assert_eq!(tier_of(1.5), 2);
        assert_eq!(tier_of(3.0), 2);
        assert_eq!((box_height(0), box_height(1), box_height(2)), (36.0, 52.0, 96.0));
    }

    #[test]
    fn changing_step_kind_keeps_workflow_valid() -> Result<()> {
        let mut state = EditorState::default();
        state.apply(EditorAction::AddStep { kind: StepKind::Inference }).map_err(anyhow::Error::msg)?;
        let id = state.doc.steps[0].id.clone();
        state
            .apply(EditorAction::PatchStep {
                id: id.clone(),
                patch: StepPatch {
                    prompt: Some("Review the result".to_owned()),
                    pin: Some(Some("node-a".to_owned())),
                    ..StepPatch::default()
                },
            })
            .map_err(anyhow::Error::msg)?;
        for kind in [StepKind::Hitl, StepKind::Pool, StepKind::Inference] {
            state
                .apply(EditorAction::PatchStep {
                    id: id.clone(),
                    patch: StepPatch {
                        kind: Some(kind),
                        ..StepPatch::default()
                    },
                })
                .map_err(anyhow::Error::msg)?;
            ensure!(state.view().errors.is_empty(), "{kind:?}: {:?}", state.view().errors);
        }
        state
            .apply(EditorAction::PatchStep {
                id: id.clone(),
                patch: StepPatch {
                    model: Some(Some("model-a".to_owned())),
                    ..StepPatch::default()
                },
            })
            .map_err(anyhow::Error::msg)?;
        state
            .apply(EditorAction::PatchStep {
                id,
                patch: StepPatch {
                    kind: Some(StepKind::Hitl),
                    ..StepPatch::default()
                },
            })
            .map_err(anyhow::Error::msg)?;
        ensure!(state.view().steps[0].model.is_none(), "gate retains hidden model");
        Ok(())
    }

    #[test]
    fn add_step_ids_stay_unique_and_remove_cascades_edges() -> Result<()> {
        let mut state = EditorState::default();
        state.apply(EditorAction::LoadDemo).map_err(anyhow::Error::msg)?;
        state.apply(EditorAction::AddStep { kind: StepKind::Inference }).map_err(anyhow::Error::msg)?;
        state.apply(EditorAction::AddStep { kind: StepKind::Pool }).map_err(anyhow::Error::msg)?;
        let ids: Vec<&str> = state.doc.steps.iter().map(|step| step.id.as_str()).collect();
        ensure!(ids == vec!["implement", "lint", "alert", "inference-4", "pool-5"], "ids: {ids:?}");
        state.apply(EditorAction::RemoveStep { id: "alert".to_owned() }).map_err(anyhow::Error::msg)?;
        ensure!(state.doc.edges.len() == 2, "edge count: {}", state.doc.edges.len());
        ensure!(
            state.doc.edges.iter().all(|edge| edge.from != "alert" && edge.to != "alert"),
            "alert edges remain"
        );
        Ok(())
    }

    #[test]
    fn rename_rewires_edges_and_ports_patch_drops_orphans() -> Result<()> {
        let mut state = EditorState::default();
        state.apply(EditorAction::LoadDemo).map_err(anyhow::Error::msg)?;
        state
            .apply(EditorAction::RenameStep {
                id: "implement".to_owned(),
                new_id: "build".to_owned(),
            })
            .map_err(anyhow::Error::msg)?;
        ensure!(
            state.doc.edges.iter().any(|edge| edge.from == "build" && edge.to == "lint"),
            "build -> lint edge missing"
        );
        ensure!(
            state.doc.edges.iter().any(|edge| edge.from == "lint" && edge.to == "build"),
            "lint -> build edge missing"
        );
        ensure!(
            state
                .apply(EditorAction::RenameStep {
                    id: "build".to_owned(),
                    new_id: "lint".to_owned(),
                })
                .is_err(),
            "duplicate step id must be rejected"
        );
        state
            .apply(EditorAction::PatchStep {
                id: "lint".to_owned(),
                patch: StepPatch {
                    ports: Some(vec!["pass".to_owned()]),
                    ..StepPatch::default()
                },
            })
            .map_err(anyhow::Error::msg)?;
        ensure!(
            state.doc.edges.iter().all(|edge| edge.port.as_deref() != Some("fail")),
            "orphan fail edges remain"
        );
        ensure!(state.doc.edges.len() == 1, "edge count: {}", state.doc.edges.len());
        ensure!(
            state
                .apply(EditorAction::PatchStep {
                    id: "lint".to_owned(),
                    patch: StepPatch {
                        ports: Some(vec!["out".to_owned()]),
                        ..StepPatch::default()
                    },
                })
                .is_err(),
            "reserved port must be rejected"
        );
        Ok(())
    }

    #[test]
    fn edge_patch_sets_semantics_and_zoom_clamps() -> Result<()> {
        let mut state = EditorState::default();
        state.apply(EditorAction::LoadDemo).map_err(anyhow::Error::msg)?;
        state
            .apply(EditorAction::PatchEdge {
                index: 0,
                patch: EdgePatch {
                    hardness: Some(Some(Hardness::Soft)),
                    minimum: Some(Some(2)),
                    ..EdgePatch::default()
                },
            })
            .map_err(anyhow::Error::msg)?;
        let view = state.view();
        ensure!(view.edges[0].hardness == Hardness::Soft, "hardness not patched");
        ensure!(view.edges[0].minimum == 2, "minimum not patched");
        ensure!(view.edges[0].label == "soft ≥2", "label: {}", view.edges[0].label);
        state.apply(EditorAction::SetZoom { zoom: 9.0 }).map_err(anyhow::Error::msg)?;
        ensure!(state.zoom == ZOOM_MAX, "zoom not clamped up");
        state.apply(EditorAction::SetZoom { zoom: 0.01 }).map_err(anyhow::Error::msg)?;
        ensure!(state.zoom == ZOOM_MIN, "zoom not clamped down");
        ensure!(
            state
                .apply(EditorAction::AddEdge {
                    from: "lint".to_owned(),
                    port: Some("fail".to_owned()),
                    to: "implement".to_owned(),
                })
                .is_err(),
            "duplicate edge must be rejected"
        );
        Ok(())
    }

    #[test]
    fn view_reports_validation_and_lod_details() -> Result<()> {
        let blank = EditorState::default();
        ensure!(!blank.view().errors.is_empty(), "empty document must report errors");
        let mut state = EditorState::default();
        state.apply(EditorAction::LoadDemo).map_err(anyhow::Error::msg)?;
        let view = state.view();
        ensure!(view.errors.is_empty(), "{:?}", view.errors);
        ensure!(view.tier == 1, "tier: {}", view.tier);
        ensure!(
            view.steps[1].subtitle.as_deref() == Some("worker-small"),
            "subtitle: {:?}",
            view.steps[1].subtitle
        );
        ensure!(view.steps[0].detail.is_none(), "tier-1 detail must be absent");
        state.apply(EditorAction::SetZoom { zoom: 2.0 }).map_err(anyhow::Error::msg)?;
        let view = state.view();
        ensure!(view.tier == 2, "tier: {}", view.tier);
        let lint = view.steps[1].detail.as_ref().ok_or_else(|| anyhow::anyhow!("tier-2 detail missing"))?;
        ensure!(lint.deps == "implement", "deps: {}", lint.deps);
        ensure!(lint.ports == "out, fail", "ports: {}", lint.ports);
        ensure!(
            lint.prompt == "Lint the changed files. Emit port:fail <detail> when problems remain.",
            "prompt: {}",
            lint.prompt
        );
        Ok(())
    }

    #[test]
    fn definition_serializes_without_editor_fields() -> Result<()> {
        let state = EditorState { doc: demo_doc(), zoom: 1.0 };
        let json = state.definition().map_err(anyhow::Error::msg)?;
        let parsed: serde_json::Value = serde_json::from_str(&json).map_err(anyhow::Error::msg)?;
        ensure!(parsed["step"].is_array(), "step array missing");
        ensure!(parsed["step"][1]["ports"].is_null(), "editor ports leaked");
        ensure!(parsed["step"][0]["x"].is_null(), "editor position leaked");
        ensure!(parsed["edge"][1]["port"].as_str() == Some("fail"), "edge port mismatch");
        ensure!(parsed["edge"][0]["hardness"].is_null(), "unset hardness leaked");
        Ok(())
    }
}
