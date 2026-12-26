use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::VecDeque;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use serde::Deserialize;
use serde::Serialize;

pub const DEFAULT_MAX_ATTEMPTS: u32 = 3;
pub const DEFAULT_ITERATION_BUDGET: u32 = 5;
pub const DEFAULT_MINIMUM: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Workflow {
    #[serde(default, rename = "step")]
    pub steps: Vec<StepDef>,
    #[serde(default, rename = "edge")]
    pub edges: Vec<EdgeDef>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StepDef {
    pub id: String,
    pub kind: StepKind,
    pub prompt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pin: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_attempts: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cap: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepKind {
    Inference,
    Pool,
    Hitl,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EdgeDef {
    pub from: String,
    pub to: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hardness: Option<Hardness>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minimum: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Hardness {
    Hard,
    Soft,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EdgeKind {
    Dependency { hardness: Hardness, minimum: u32 },
    Loopback { port: String, budget: u32 },
    Branch { port: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClassifiedEdge {
    pub from: String,
    pub to: String,
    pub kind: EdgeKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClassifiedWorkflow {
    pub steps: Vec<StepDef>,
    pub edges: Vec<ClassifiedEdge>,
}

impl StepDef {
    pub fn max_attempts(&self) -> u32 {
        self.max_attempts.unwrap_or(DEFAULT_MAX_ATTEMPTS)
    }

    pub fn is_pool(&self) -> bool {
        self.kind == StepKind::Pool
    }
}

impl Workflow {
    pub fn validate(&self) -> Result<ClassifiedWorkflow> {
        ensure!(!self.steps.is_empty(), "workflow has no steps");
        let mut index: HashMap<&str, &StepDef> = HashMap::with_capacity(self.steps.len());
        for step in &self.steps {
            ensure!(!step.id.trim().is_empty(), "step id is empty");
            ensure!(index.insert(step.id.as_str(), step).is_none(), "duplicate step id {}", step.id);
            ensure!(!step.prompt.trim().is_empty(), "step {} prompt is empty", step.id);
            match step.kind {
                StepKind::Inference => ensure!(step.cap.is_none(), "step {} is not a pool; cap does not apply", step.id),
                StepKind::Hitl => {
                    ensure!(step.cap.is_none(), "step {} is not a pool; cap does not apply", step.id);
                    ensure!(step.role.is_none() && step.pin.is_none(), "gate step {} carries no role or pin", step.id);
                }
                StepKind::Pool => {
                    let cap = step.cap.context("pool step must author an instance cap")?;
                    ensure!(cap >= 1, "pool step {} cap must be at least 1", step.id);
                }
            }
            ensure!(step.model.is_none() || step.role.is_none(), "step {} declares both a model and a role", step.id);
            if let Some(role) = &step.role {
                ensure!(!role.trim().is_empty(), "step {} has an empty role", step.id);
            }
            if let Some(pin) = &step.pin {
                ensure!(!pin.trim().is_empty(), "step {} has an empty pin", step.id);
            }
        }
        for edge in &self.edges {
            ensure!(index.contains_key(edge.from.as_str()), "edge source {} is not a step", edge.from);
            ensure!(index.contains_key(edge.to.as_str()), "edge target {} is not a step", edge.to);
            if let Some(port) = &edge.port {
                ensure!(!port.trim().is_empty(), "edge {} -> {} has an empty port", edge.from, edge.to);
            }
        }

        let adjacency = self.adjacency();
        let mut edges = Vec::with_capacity(self.edges.len());
        for edge in &self.edges {
            let kind = match &edge.port {
                None => {
                    let hardness = edge.hardness.unwrap_or(Hardness::Hard);
                    let minimum = edge.minimum.unwrap_or(DEFAULT_MINIMUM);
                    let source_def = index[edge.from.as_str()];
                    let limit = if source_def.is_pool() {
                        source_def.cap.map_or(u32::MAX, |cap| u32::try_from(cap).unwrap_or(u32::MAX))
                    } else {
                        1
                    };
                    ensure!(
                        minimum <= limit,
                        "edge {} -> {} minimum {} exceeds what source {} can supply",
                        edge.from,
                        edge.to,
                        minimum,
                        edge.from
                    );
                    EdgeKind::Dependency { hardness, minimum }
                }
                Some(port) => {
                    ensure!(
                        !index[edge.from.as_str()].is_pool(),
                        "port edge {} -> {} leaves pool step {}, which has no ports",
                        edge.from,
                        edge.to,
                        edge.from
                    );
                    if edge.to == edge.from || reaches(&adjacency, &edge.to, &edge.from) {
                        let budget = edge.budget.unwrap_or(DEFAULT_ITERATION_BUDGET);
                        ensure!(budget >= 1, "loopback edge {} -> {} budget must be at least 1", edge.from, edge.to);
                        ensure!(
                            !index[edge.to.as_str()].is_pool(),
                            "loopback edge {} -> {} targets pool step {}, which cannot be re-fired",
                            edge.from,
                            edge.to,
                            edge.to
                        );
                        EdgeKind::Loopback { port: port.clone(), budget }
                    } else {
                        let target = index[edge.to.as_str()];
                        ensure!(
                            !target.is_pool(),
                            "branch edge {} -> {} targets pool step {}, which cannot instantiate behind a branch",
                            edge.from,
                            edge.to,
                            edge.to
                        );
                        ensure!(
                            self.outgoing(edge.to.as_str()).next().is_none(),
                            "branch target {} must be a terminal step",
                            edge.to
                        );
                        EdgeKind::Branch { port: port.clone() }
                    }
                }
            };
            edges.push(ClassifiedEdge {
                from: edge.from.clone(),
                to: edge.to.clone(),
                kind,
            });
        }

        ensure!(
            acyclic_without_loopbacks(&self.steps, &edges),
            "cycles are only allowed when closed by a loopback edge"
        );

        Ok(ClassifiedWorkflow {
            steps: self.steps.clone(),
            edges,
        })
    }

    fn adjacency(&self) -> HashMap<&str, Vec<&str>> {
        let mut adjacency: HashMap<&str, Vec<&str>> = HashMap::with_capacity(self.steps.len());
        for step in &self.steps {
            adjacency.entry(step.id.as_str()).or_default();
        }
        for edge in &self.edges {
            if let Some(slot) = adjacency.get_mut(edge.from.as_str()) {
                slot.push(edge.to.as_str());
            }
        }
        adjacency
    }

    fn outgoing<'a>(&'a self, id: &'a str) -> impl Iterator<Item = &'a EdgeDef> + 'a {
        self.edges.iter().filter(move |edge| edge.from == id)
    }

    pub fn step(&self, id: &str) -> Option<&StepDef> {
        self.steps.iter().find(|step| step.id == id)
    }
}

impl ClassifiedWorkflow {
    pub fn step(&self, id: &str) -> Option<&StepDef> {
        self.steps.iter().find(|step| step.id == id)
    }

    pub fn incoming_dependencies(&self, id: &str) -> Vec<&ClassifiedEdge> {
        self.edges
            .iter()
            .filter(|edge| edge.to == id && matches!(edge.kind, EdgeKind::Dependency { .. }))
            .collect()
    }

    pub fn outgoing_dependencies(&self, id: &str) -> Vec<&ClassifiedEdge> {
        self.edges
            .iter()
            .filter(|edge| edge.from == id && matches!(edge.kind, EdgeKind::Dependency { .. }))
            .collect()
    }

    pub fn loopbacks_from(&self, id: &str, port: &str) -> Vec<(usize, &ClassifiedEdge)> {
        self.edges
            .iter()
            .enumerate()
            .filter(|(_, edge)| edge.from == id && matches!(&edge.kind, EdgeKind::Loopback { port: edge_port, .. } if edge_port == port))
            .collect()
    }

    pub fn branches_from(&self, id: &str, port: &str) -> Vec<&ClassifiedEdge> {
        self.edges
            .iter()
            .filter(|edge| edge.from == id && matches!(&edge.kind, EdgeKind::Branch { port: edge_port, .. } if edge_port == port))
            .collect()
    }

    pub fn incoming_branches(&self, id: &str) -> Vec<&ClassifiedEdge> {
        self.edges
            .iter()
            .filter(|edge| edge.to == id && matches!(edge.kind, EdgeKind::Branch { .. }))
            .collect()
    }
}

pub fn canonicalize(definition: &str) -> Result<String, String> {
    let workflow: Workflow = serde_json::from_str(definition).map_err(|error| format!("definition is not a valid workflow: {error}"))?;
    workflow.validate().map_err(|error| error.to_string())?;
    serde_json::to_string(&workflow).map_err(|error| error.to_string())
}

fn reaches(adjacency: &HashMap<&str, Vec<&str>>, from: &str, target: &str) -> bool {
    let mut visited: BTreeSet<&str> = BTreeSet::new();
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

fn acyclic_without_loopbacks(steps: &[StepDef], edges: &[ClassifiedEdge]) -> bool {
    let mut indegree: HashMap<&str, usize> = HashMap::with_capacity(steps.len());
    let mut adjacency: HashMap<&str, Vec<&str>> = HashMap::with_capacity(steps.len());
    for step in steps {
        indegree.insert(step.id.as_str(), 0);
        adjacency.entry(step.id.as_str()).or_default();
    }
    for edge in edges {
        if matches!(edge.kind, EdgeKind::Loopback { .. }) {
            continue;
        }
        if let Some(degree) = indegree.get_mut(edge.to.as_str()) {
            *degree += 1;
        }
        if let Some(next) = adjacency.get_mut(edge.from.as_str()) {
            next.push(edge.to.as_str());
        }
    }
    let mut queue: VecDeque<&str> = indegree.iter().filter(|(_, degree)| **degree == 0).map(|(id, _)| *id).collect();
    let mut processed = 0;
    while let Some(current) = queue.pop_front() {
        processed += 1;
        if let Some(next) = adjacency.get(current) {
            for target in next {
                if let Some(degree) = indegree.get_mut(*target) {
                    *degree -= 1;
                    if *degree == 0 {
                        queue.push_back(target);
                    }
                }
            }
        }
    }
    processed == steps.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn workflow(toml: &str) -> Result<Workflow> {
        toml::from_str(toml).context("parse workflow")
    }

    #[test]
    fn classifies_loopback_and_branch_edges_from_one_port() -> Result<()> {
        let parsed = workflow(
            r#"
            [[step]]
            id = "implement"
            kind = "inference"
            prompt = "write"

            [[step]]
            id = "lint"
            kind = "inference"
            prompt = "lint"

            [[step]]
            id = "alert"
            kind = "inference"
            prompt = "alert"

            [[edge]]
            from = "implement"
            to = "lint"

            [[edge]]
            from = "lint"
            to = "implement"
            port = "fail"

            [[edge]]
            from = "lint"
            to = "alert"
            port = "fail"
            "#,
        )?;
        let classified = parsed.validate().context("validate")?;
        ensure!(matches!(classified.edges[1].kind, EdgeKind::Loopback { budget: 5, .. }), "assertion failed");
        ensure!(matches!(classified.edges[2].kind, EdgeKind::Branch { .. }), "assertion failed");
        Ok(())
    }

    #[test]
    fn rejects_cycles_without_a_loopback() -> Result<()> {
        let parsed = workflow(
            r#"
            [[step]]
            id = "a"
            kind = "inference"
            prompt = "a"

            [[step]]
            id = "b"
            kind = "inference"
            prompt = "b"

            [[edge]]
            from = "a"
            to = "b"

            [[edge]]
            from = "b"
            to = "a"
            "#,
        )?;
        ensure!(parsed.validate().is_err(), "assertion failed");
        Ok(())
    }

    #[test]
    fn rejects_branch_target_with_downstream() -> Result<()> {
        let parsed = workflow(
            r#"
            [[step]]
            id = "a"
            kind = "inference"
            prompt = "a"

            [[step]]
            id = "b"
            kind = "inference"
            prompt = "b"

            [[step]]
            id = "c"
            kind = "inference"
            prompt = "c"

            [[edge]]
            from = "a"
            to = "b"

            [[edge]]
            from = "a"
            to = "c"
            port = "fail"

            [[edge]]
            from = "c"
            to = "b"
            "#,
        )?;
        ensure!(parsed.validate().is_err(), "assertion failed");
        Ok(())
    }

    #[test]
    fn rejects_unsatisfiable_minimum() -> Result<()> {
        let parsed = workflow(
            r#"
            [[step]]
            id = "a"
            kind = "inference"
            prompt = "a"

            [[step]]
            id = "b"
            kind = "inference"
            prompt = "b"

            [[edge]]
            from = "a"
            to = "b"
            minimum = 2
            "#,
        )?;
        ensure!(parsed.validate().is_err(), "assertion failed");
        Ok(())
    }

    #[test]
    fn accepts_hitl_gate_kind() -> Result<()> {
        let parsed = workflow(
            r#"
            [[step]]
            id = "gate"
            kind = "hitl"
            prompt = "gate"
            "#,
        )?;
        let classified = parsed.validate().context("validate")?;
        ensure!(classified.steps[0].kind == StepKind::Hitl, "assertion failed");
        Ok(())
    }

    #[test]
    fn rejects_model_and_role_on_one_step() -> Result<()> {
        let parsed = workflow(
            r#"
            [[step]]
            id = "alpha"
            kind = "inference"
            prompt = "write"
            model = "m"
            role = "heavy"
            "#,
        )?;
        ensure!(parsed.validate().is_err(), "assertion failed");
        Ok(())
    }

    #[test]
    fn rejects_role_and_pin_on_gate_steps() -> Result<()> {
        let parsed = workflow(
            r#"
            [[step]]
            id = "ask"
            kind = "hitl"
            prompt = "confirm"
            role = "heavy"
            "#,
        )?;
        ensure!(parsed.validate().is_err(), "assertion failed");
        let parsed = workflow(
            r#"
            [[step]]
            id = "ask"
            kind = "hitl"
            prompt = "confirm"
            pin = "node-a"
            "#,
        )?;
        ensure!(parsed.validate().is_err(), "assertion failed");
        Ok(())
    }

    #[test]
    fn rejects_blank_role_and_pin() -> Result<()> {
        let parsed = workflow(
            r#"
            [[step]]
            id = "alpha"
            kind = "inference"
            prompt = "write"
            role = "  "
            "#,
        )?;
        ensure!(parsed.validate().is_err(), "assertion failed");
        let parsed = workflow(
            r#"
            [[step]]
            id = "alpha"
            kind = "inference"
            prompt = "write"
            pin = ""
            "#,
        )?;
        ensure!(parsed.validate().is_err(), "assertion failed");
        Ok(())
    }

    #[test]
    fn accepts_role_and_pin_steps() -> Result<()> {
        let parsed = workflow(
            r#"
            [[step]]
            id = "alpha"
            kind = "inference"
            prompt = "write"
            role = "heavy"

            [[step]]
            id = "beta"
            kind = "inference"
            prompt = "write"
            pin = "node-a"
            "#,
        )?;
        parsed.validate().context("validate")?;
        Ok(())
    }
}
