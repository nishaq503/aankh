use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::collections::HashMap;

use aankh_protocol::RosterEntry;
use aankh_protocol::SourceSpec;
use aankh_protocol::telemetry::EngineRecord;
use aankh_protocol::telemetry::Liveness;
use aankh_protocol::telemetry::ModelState;
use aankh_protocol::telemetry::Readiness;

use crate::hub_state::LabConfig;
use aankh_protocol::telemetry::OsSnapshot;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Requirement {
    Model(String),
    Role(String),
    Unspecified,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedModel {
    pub model: Option<String>,
    pub footprint_bytes: Option<u64>,
    pub source: Option<SourceSpec>,
}

pub fn resolve_model(lab: &LabConfig, requirement: &Requirement) -> Result<ResolvedModel, String> {
    match requirement {
        Requirement::Model(model) => {
            let mut candidates = lab
                .mappings
                .values()
                .flatten()
                .filter(|entry| entry.model == *model && entry.source.as_ref().and_then(SourceSpec::content_id).is_some());
            let first = candidates.next().ok_or_else(|| format!("model '{model}' has no approved source"))?;
            if candidates.any(|entry| entry.source != first.source) {
                return Err(format!("model '{model}' has conflicting approved sources"));
            }
            Ok(ResolvedModel {
                model: Some(model.clone()),
                footprint_bytes: first.footprint_bytes,
                source: first.source.clone(),
            })
        }
        Requirement::Role(role) => {
            let migrated = migrate_role(lab, role)?;
            if !lab.tiers.contains(&migrated) {
                return Err(if migrated == *role {
                    format!("role '{role}' is not in the tier set")
                } else {
                    format!("role '{role}' migrates to '{migrated}', which is not in the tier set")
                });
            }
            let candidates = lab
                .mappings
                .get(&migrated)
                .filter(|entries| !entries.is_empty())
                .ok_or_else(|| format!("role '{migrated}' has no candidate models"))?;
            let top = &candidates[0];
            Ok(ResolvedModel {
                model: Some(top.model.clone()),
                footprint_bytes: top.footprint_bytes,
                source: top.source.clone(),
            })
        }
        Requirement::Unspecified => Ok(ResolvedModel {
            model: None,
            footprint_bytes: None,
            source: None,
        }),
    }
}

fn migrate_role(lab: &LabConfig, role: &str) -> Result<String, String> {
    let mut current = role;
    let mut seen: BTreeSet<String> = BTreeSet::new();
    loop {
        if !seen.insert(current.to_owned()) {
            return Err(format!("role migration cycle involving '{current}'"));
        }
        match lab.migrations.get(current) {
            Some(next) => current = next,
            None => return Ok(current.to_owned()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Placement {
    pub node_id: String,
    pub engine: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteOutcome {
    Placed(Placement),
    Queued(String),
}

pub struct NodeTelemetry {
    pub node_id: String,
    pub os: OsSnapshot,
    pub engines: Vec<EngineRecord>,
}

pub struct RouteInput<'a> {
    pub model: Option<&'a str>,
    pub footprint_bytes: Option<u64>,
    pub pin: Option<&'a str>,
    pub registry: &'a [RosterEntry],
    pub connected: &'a BTreeSet<String>,
    pub in_flight_by_node: &'a HashMap<String, Vec<(String, String)>>,
    pub node_cap: usize,
    pub telemetry: &'a [NodeTelemetry],
}

pub fn route(input: &RouteInput<'_>) -> RouteOutcome {
    let pool: Vec<String> = match input.pin {
        Some(pin) => {
            let pin = pin.trim();
            match resolve_pin(input.registry, pin) {
                Some(node_id) if input.connected.contains(&node_id) => vec![node_id],
                Some(node_id) => return RouteOutcome::Queued(format!("pinned node '{node_id}' is not connected")),
                None => return RouteOutcome::Queued(format!("pinned node '{pin}' is not in the roster")),
            }
        }
        None => input.connected.iter().cloned().collect(),
    };
    if pool.is_empty() {
        return RouteOutcome::Queued("no nodes are connected".to_owned());
    }
    let mut candidates: Vec<Candidate> = Vec::new();
    let mut at_cap: Vec<String> = Vec::new();
    let mut no_telemetry: Vec<String> = Vec::new();
    let mut engine_notes: Vec<String> = Vec::new();
    for node_id in &pool {
        let in_flight = input.in_flight_by_node.get(node_id).map_or(0, Vec::len);
        if in_flight >= input.node_cap {
            at_cap.push(node_id.clone());
            continue;
        }
        let Some(sample) = input.telemetry.iter().find(|sample| sample.node_id == *node_id) else {
            no_telemetry.push(node_id.clone());
            continue;
        };
        if sample.engines.is_empty() {
            engine_notes.push(format!("node '{node_id}' reported no engines"));
            continue;
        }
        let free = free_bytes(&sample.os);
        for engine in &sample.engines {
            match engine_eligibility(input.model, engine, input.footprint_bytes, free, node_id) {
                EngineEligibility::Eligible(resident) => candidates.push(Candidate {
                    node_id: node_id.clone(),
                    engine: engine.engine.clone(),
                    resident,
                    waiting: engine.requests_waiting,
                    running: engine.requests_running,
                    headroom: free,
                    in_flight,
                }),
                EngineEligibility::Note(note) => engine_notes.push(note),
            }
        }
    }
    if candidates.is_empty() {
        return RouteOutcome::Queued(diagnose(&at_cap, &no_telemetry, &engine_notes));
    }
    candidates.sort_by(better);
    let best = &candidates[0];
    RouteOutcome::Placed(Placement {
        node_id: best.node_id.clone(),
        engine: best.engine.clone(),
    })
}

fn resolve_pin(registry: &[RosterEntry], pin: &str) -> Option<String> {
    registry
        .iter()
        .find(|entry| entry.node_id == pin)
        .or_else(|| registry.iter().find(|entry| entry.name.as_deref() == Some(pin)))
        .map(|entry| entry.node_id.clone())
}

enum EngineEligibility {
    Eligible(bool),
    Note(String),
}

fn engine_eligibility(model: Option<&str>, engine: &EngineRecord, footprint_bytes: Option<u64>, free: Option<u64>, node_id: &str) -> EngineEligibility {
    if engine.health.liveness == Liveness::Down || engine.health.readiness == Readiness::Down {
        return EngineEligibility::Note(format!("engine '{}' on node '{node_id}' is down", engine.engine));
    }
    if engine.health.readiness == Readiness::Loading {
        return EngineEligibility::Note(format!("engine '{}' on node '{node_id}' is loading", engine.engine));
    }
    let Some(model) = model else {
        return EngineEligibility::Eligible(false);
    };
    let resident = engine.models.iter().any(|info| info.name == model && info.state == ModelState::Loaded);
    if resident {
        return EngineEligibility::Eligible(true);
    }
    if !engine.models.iter().any(|info| info.name == model) {
        return EngineEligibility::Note(format!("engine '{}' on node '{node_id}' does not list model '{model}'", engine.engine));
    }
    if let (Some(footprint), Some(free)) = (footprint_bytes, free)
        && footprint > free
    {
        return EngineEligibility::Note(format!(
            "model '{model}' needs {footprint} bytes; node '{node_id}' has {free} bytes of memory headroom"
        ));
    }
    EngineEligibility::Eligible(false)
}

fn free_bytes(os: &OsSnapshot) -> Option<u64> {
    let system_free = match (os.mem_total_bytes, os.mem_used_bytes) {
        (Some(total), Some(used)) => Some(total.saturating_sub(used)),
        _ => None,
    };
    let gpu_free = os
        .gpus
        .iter()
        .filter_map(|gpu| match (gpu.mem_total_bytes, gpu.mem_used_bytes) {
            (Some(total), Some(used)) => Some(total.saturating_sub(used)),
            _ => None,
        })
        .max();
    match (system_free, gpu_free) {
        (Some(system), Some(gpu)) => Some(system.max(gpu)),
        (Some(system), None) => Some(system),
        (None, Some(gpu)) => Some(gpu),
        (None, None) => None,
    }
}

struct Candidate {
    node_id: String,
    engine: String,
    resident: bool,
    waiting: Option<u64>,
    running: Option<u64>,
    headroom: Option<u64>,
    in_flight: usize,
}

fn better(left: &Candidate, right: &Candidate) -> Ordering {
    right
        .resident
        .cmp(&left.resident)
        .then_with(|| compare_desc(left.headroom, right.headroom))
        .then_with(|| compare_asc(left.waiting, right.waiting))
        .then_with(|| compare_asc(left.running, right.running))
        .then_with(|| left.in_flight.cmp(&right.in_flight))
        .then_with(|| left.node_id.cmp(&right.node_id))
        .then_with(|| left.engine.cmp(&right.engine))
}

fn compare_desc(left: Option<u64>, right: Option<u64>) -> Ordering {
    match (left, right) {
        (Some(left), Some(right)) => right.cmp(&left),
        _ => Ordering::Equal,
    }
}

fn compare_asc(left: Option<u64>, right: Option<u64>) -> Ordering {
    match (left, right) {
        (Some(left), Some(right)) => left.cmp(&right),
        _ => Ordering::Equal,
    }
}

fn diagnose(at_cap: &[String], no_telemetry: &[String], engine_notes: &[String]) -> String {
    let mut notes: Vec<String> = Vec::new();
    for node_id in at_cap {
        notes.push(format!("node '{node_id}' is at the step cap"));
    }
    for node_id in no_telemetry {
        notes.push(format!("node '{node_id}' has not reported engine telemetry"));
    }
    notes.extend(engine_notes.iter().cloned());
    notes.join("; ")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::collections::HashMap;

    use aankh_protocol::RosterEntry;
    use aankh_protocol::telemetry::EngineRecord;
    use aankh_protocol::telemetry::HealthRecord;
    use aankh_protocol::telemetry::ModelInfo;
    use aankh_protocol::telemetry::ModelState;
    use anyhow::Result;
    use anyhow::ensure;

    use super::LabConfig;
    use super::NodeTelemetry;
    use super::Requirement;
    use super::ResolvedModel;
    use super::RouteOutcome;
    use super::resolve_model;
    use super::route;
    use crate::hub_state::RoleMappingEntry;
    use aankh_protocol::telemetry::OsSnapshot;

    type MappingSpec<'a> = (&'a str, &'a [(&'a str, Option<u64>)]);

    fn lab(tiers: &[&str], mappings: &[MappingSpec<'_>], migrations: &[(&str, &str)]) -> LabConfig {
        LabConfig {
            tiers: tiers.iter().map(|tier| (*tier).to_owned()).collect(),
            mappings: mappings
                .iter()
                .map(|(role, entries)| {
                    (
                        (*role).to_owned(),
                        entries
                            .iter()
                            .map(|(model, footprint)| RoleMappingEntry {
                                model: (*model).to_owned(),
                                footprint_bytes: *footprint,
                                source: None,
                            })
                            .collect(),
                    )
                })
                .collect(),
            migrations: migrations.iter().map(|(from, to)| ((*from).to_owned(), (*to).to_owned())).collect(),
        }
    }

    fn engine(name: &str, health: HealthRecord, models: &[(&str, ModelState)], waiting: Option<u64>, running: Option<u64>) -> EngineRecord {
        EngineRecord {
            engine: name.to_owned(),
            profile: "basalt".to_owned(),
            captured_at_ms: 0,
            health,
            requests_running: running,
            requests_waiting: waiting,
            kv: None,
            decode_tok_per_sec: None,
            prompt_tok_per_sec: None,
            models: models
                .iter()
                .map(|(name, state)| ModelInfo {
                    name: (*name).to_owned(),
                    state: *state,
                })
                .collect(),
        }
    }

    fn os(total: u64, used: u64) -> OsSnapshot {
        OsSnapshot {
            taken_at_ms: 0,
            cpu_pct: None,
            mem_total_bytes: Some(total),
            mem_used_bytes: Some(used),
            swap_total_bytes: None,
            swap_used_bytes: None,
            memory_pressure: None,
            gpus: vec![],
        }
    }

    fn node_entry(node_id: &str, name: Option<&str>) -> RosterEntry {
        RosterEntry {
            role: aankh_protocol::Role::Node,
            node_id: node_id.to_owned(),
            public_key: "k".to_owned(),
            name: name.map(str::to_owned),
            tags: vec![],
            address: None,
        }
    }

    fn route_with(
        model: Option<&str>,
        footprint: Option<u64>,
        pin: Option<&str>,
        registry: &[RosterEntry],
        connected: &BTreeSet<String>,
        in_flight: &HashMap<String, Vec<(String, String)>>,
        telemetry: &[NodeTelemetry],
    ) -> RouteOutcome {
        route(&super::RouteInput {
            model,
            footprint_bytes: footprint,
            pin,
            registry,
            connected,
            in_flight_by_node: in_flight,
            node_cap: 2,
            telemetry,
        })
    }

    fn connected(nodes: &[&str]) -> BTreeSet<String> {
        nodes.iter().map(|node| (*node).to_owned()).collect()
    }

    fn resolve(lab: &LabConfig, requirement: &Requirement) -> Result<ResolvedModel> {
        resolve_model(lab, requirement).map_err(|error| anyhow::anyhow!(error))
    }

    #[test]
    fn explicit_model_requires_an_unambiguous_approved_source() -> Result<()> {
        let mut lab = lab(&["heavy"], &[("heavy", &[("direct", Some(100))])], &[]);
        let requirement = Requirement::Model("direct".to_owned());
        ensure!(resolve(&lab, &requirement).is_err());
        let source = aankh_protocol::SourceSpec {
            registry: "https://huggingface.co".to_owned(),
            repo: "owner/repo".to_owned(),
            sha256: "a".repeat(64),
            tag: None,
            quant: None,
        };
        lab.mappings.get_mut("heavy").ok_or_else(|| anyhow::anyhow!("missing test mapping"))?[0].source = Some(source.clone());
        let resolved = resolve(&lab, &requirement)?;
        ensure!(resolved.source == Some(source.clone()) && resolved.footprint_bytes == Some(100));
        let mut conflicting = source;
        conflicting.sha256 = "b".repeat(64);
        lab.mappings
            .get_mut("heavy")
            .ok_or_else(|| anyhow::anyhow!("missing test mapping"))?
            .push(RoleMappingEntry {
                model: "direct".to_owned(),
                footprint_bytes: None,
                source: Some(conflicting),
            });
        ensure!(resolve(&lab, &requirement).is_err());
        Ok(())
    }

    #[test]
    fn role_resolves_top_candidate() -> Result<()> {
        let lab = lab(&["heavy"], &[("heavy", &[("m-a", Some(100)), ("m-b", None)])], &[]);
        let resolved = resolve(&lab, &Requirement::Role("heavy".to_owned()))?;
        ensure!(resolved.model.as_deref() == Some("m-a"), "assertion failed");
        ensure!(resolved.footprint_bytes == Some(100), "assertion failed");
        Ok(())
    }

    #[test]
    fn role_follows_migration_chain() -> Result<()> {
        let lab = lab(&["new"], &[("new", &[("m-x", None)])], &[("old", "mid"), ("mid", "new")]);
        let resolved = resolve(&lab, &Requirement::Role("old".to_owned()))?;
        ensure!(resolved.model.as_deref() == Some("m-x"), "assertion failed");
        Ok(())
    }

    #[test]
    fn role_migration_cycle_is_rejected() -> Result<()> {
        let lab = lab(&["a"], &[("a", &[("m", None)])], &[("a", "b"), ("b", "a")]);
        let error = match resolve(&lab, &Requirement::Role("a".to_owned())) {
            Ok(resolved) => anyhow::bail!("unexpected resolution: {resolved:?}"),
            Err(error) => error.to_string(),
        };
        ensure!(error.contains("cycle"), "assertion failed: {error}");
        Ok(())
    }

    #[test]
    fn unknown_role_is_rejected() -> Result<()> {
        let lab = lab(&["heavy"], &[], &[]);
        let error = match resolve(&lab, &Requirement::Role("ghost".to_owned())) {
            Ok(resolved) => anyhow::bail!("unexpected resolution: {resolved:?}"),
            Err(error) => error.to_string(),
        };
        ensure!(error.contains("ghost"), "assertion failed: {error}");
        Ok(())
    }

    #[test]
    fn empty_role_mapping_is_rejected() -> Result<()> {
        let lab = lab(&["heavy"], &[("heavy", &[])], &[]);
        let error = match resolve(&lab, &Requirement::Role("heavy".to_owned())) {
            Ok(resolved) => anyhow::bail!("unexpected resolution: {resolved:?}"),
            Err(error) => error.to_string(),
        };
        ensure!(error.contains("no candidate"), "assertion failed: {error}");
        Ok(())
    }

    #[test]
    fn migrated_role_outside_tiers_reports_both() -> Result<()> {
        let lab = lab(&[], &[], &[("old", "new")]);
        let error = match resolve(&lab, &Requirement::Role("old".to_owned())) {
            Ok(resolved) => anyhow::bail!("unexpected resolution: {resolved:?}"),
            Err(error) => error.to_string(),
        };
        ensure!(error.contains("old") && error.contains("new"), "assertion failed: {error}");
        Ok(())
    }

    #[test]
    fn unspecified_requirement_yields_no_model() -> Result<()> {
        let lab = lab(&[], &[], &[]);
        let resolved = resolve(&lab, &Requirement::Unspecified)?;
        ensure!(resolved.model.is_none(), "assertion failed");
        Ok(())
    }

    #[test]
    fn route_places_on_single_ready_engine() -> Result<()> {
        let telemetry = vec![NodeTelemetry {
            node_id: "n".to_owned(),
            os: os(100, 10),
            engines: vec![engine("e", HealthRecord::ready(), &[], None, None)],
        }];
        let outcome = route_with(None, None, None, &[node_entry("n", None)], &connected(&["n"]), &HashMap::new(), &telemetry);
        match outcome {
            RouteOutcome::Placed(placement) => {
                ensure!(placement.node_id == "n" && placement.engine == "e", "assertion failed");
            }
            RouteOutcome::Queued(reason) => anyhow::bail!("unexpected queue: {reason}"),
        }
        Ok(())
    }

    #[test]
    fn route_without_connected_nodes_queues() -> Result<()> {
        let outcome = route_with(None, None, None, &[], &BTreeSet::new(), &HashMap::new(), &[]);
        match outcome {
            RouteOutcome::Queued(reason) => ensure!(reason.contains("no nodes"), "assertion failed: {reason}"),
            RouteOutcome::Placed(_) => anyhow::bail!("unexpected placement"),
        }
        Ok(())
    }

    #[test]
    fn route_unknown_pin_is_rejected() -> Result<()> {
        let telemetry = vec![NodeTelemetry {
            node_id: "n".to_owned(),
            os: os(100, 10),
            engines: vec![engine("e", HealthRecord::ready(), &[], None, None)],
        }];
        let outcome = route_with(
            None,
            None,
            Some("ghost"),
            &[node_entry("n", None)],
            &connected(&["n"]),
            &HashMap::new(),
            &telemetry,
        );
        match outcome {
            RouteOutcome::Queued(reason) => ensure!(reason.contains("ghost"), "assertion failed: {reason}"),
            RouteOutcome::Placed(_) => anyhow::bail!("unexpected placement"),
        }
        Ok(())
    }

    #[test]
    fn route_pin_resolves_by_name_and_wins_over_score() -> Result<()> {
        let registry = vec![node_entry("alpha", Some("a-node")), node_entry("beta", Some("b-node"))];
        let telemetry = vec![
            NodeTelemetry {
                node_id: "alpha".to_owned(),
                os: os(100, 10),
                engines: vec![engine("e-alpha", HealthRecord::ready(), &[], None, None)],
            },
            NodeTelemetry {
                node_id: "beta".to_owned(),
                os: os(100, 90),
                engines: vec![engine("e-beta", HealthRecord::ready(), &[], None, None)],
            },
        ];
        let outcome = route_with(
            None,
            None,
            Some("b-node"),
            &registry,
            &connected(&["alpha", "beta"]),
            &HashMap::new(),
            &telemetry,
        );
        match outcome {
            RouteOutcome::Placed(placement) => ensure!(placement.node_id == "beta", "assertion failed"),
            RouteOutcome::Queued(reason) => anyhow::bail!("unexpected queue: {reason}"),
        }
        Ok(())
    }

    #[test]
    fn route_respects_node_cap() -> Result<()> {
        let telemetry = vec![NodeTelemetry {
            node_id: "n".to_owned(),
            os: os(100, 10),
            engines: vec![engine("e", HealthRecord::ready(), &[], None, None)],
        }];
        let mut in_flight = HashMap::new();
        in_flight.insert("n".to_owned(), vec![("r1".to_owned(), "s".to_owned()), ("r2".to_owned(), "s".to_owned())]);
        let outcome = route_with(None, None, None, &[node_entry("n", None)], &connected(&["n"]), &in_flight, &telemetry);
        match outcome {
            RouteOutcome::Queued(reason) => ensure!(reason.contains("cap"), "assertion failed: {reason}"),
            RouteOutcome::Placed(_) => anyhow::bail!("unexpected placement"),
        }
        Ok(())
    }

    #[test]
    fn route_excludes_down_and_loading_engines() -> Result<()> {
        let telemetry = vec![NodeTelemetry {
            node_id: "n".to_owned(),
            os: os(100, 10),
            engines: vec![
                engine("down-engine", HealthRecord::down("dead"), &[], None, None),
                engine("loading-engine", HealthRecord::loading(None), &[], None, None),
            ],
        }];
        let outcome = route_with(Some("m"), None, None, &[node_entry("n", None)], &connected(&["n"]), &HashMap::new(), &telemetry);
        match outcome {
            RouteOutcome::Queued(reason) => {
                ensure!(reason.contains("down") && reason.contains("loading"), "assertion failed: {reason}");
            }
            RouteOutcome::Placed(_) => anyhow::bail!("unexpected placement"),
        }
        Ok(())
    }

    #[test]
    fn route_excludes_unlisted_model_and_oversized_footprint() -> Result<()> {
        let telemetry = vec![NodeTelemetry {
            node_id: "n".to_owned(),
            os: os(100, 90),
            engines: vec![engine("e", HealthRecord::ready(), &[("other", ModelState::NotLoaded)], None, None)],
        }];
        let outcome = route_with(
            Some("m"),
            Some(50),
            None,
            &[node_entry("n", None)],
            &connected(&["n"]),
            &HashMap::new(),
            &telemetry,
        );
        match outcome {
            RouteOutcome::Queued(reason) => ensure!(reason.contains("does not list"), "assertion failed: {reason}"),
            RouteOutcome::Placed(_) => anyhow::bail!("unexpected placement"),
        }
        let telemetry = vec![NodeTelemetry {
            node_id: "n".to_owned(),
            os: os(100, 90),
            engines: vec![engine("e", HealthRecord::ready(), &[("m", ModelState::NotLoaded)], None, None)],
        }];
        let outcome = route_with(
            Some("m"),
            Some(50),
            None,
            &[node_entry("n", None)],
            &connected(&["n"]),
            &HashMap::new(),
            &telemetry,
        );
        match outcome {
            RouteOutcome::Queued(reason) => ensure!(reason.contains("memory headroom"), "assertion failed: {reason}"),
            RouteOutcome::Placed(_) => anyhow::bail!("unexpected placement"),
        }
        Ok(())
    }

    #[test]
    fn route_residency_beats_headroom() -> Result<()> {
        let telemetry = vec![
            NodeTelemetry {
                node_id: "resident".to_owned(),
                os: os(100, 99),
                engines: vec![engine("e", HealthRecord::ready(), &[("m", ModelState::Loaded)], None, None)],
            },
            NodeTelemetry {
                node_id: "roomy".to_owned(),
                os: os(1000, 10),
                engines: vec![engine("e", HealthRecord::ready(), &[("m", ModelState::NotLoaded)], None, None)],
            },
        ];
        let outcome = route_with(
            Some("m"),
            None,
            None,
            &[node_entry("resident", None), node_entry("roomy", None)],
            &connected(&["resident", "roomy"]),
            &HashMap::new(),
            &telemetry,
        );
        match outcome {
            RouteOutcome::Placed(placement) => ensure!(placement.node_id == "resident", "assertion failed"),
            RouteOutcome::Queued(reason) => anyhow::bail!("unexpected queue: {reason}"),
        }
        Ok(())
    }

    #[test]
    fn route_headroom_beats_pressure() -> Result<()> {
        let telemetry = vec![
            NodeTelemetry {
                node_id: "roomy".to_owned(),
                os: os(1000, 10),
                engines: vec![engine("e", HealthRecord::ready(), &[("m", ModelState::NotLoaded)], Some(9), Some(9))],
            },
            NodeTelemetry {
                node_id: "pressed".to_owned(),
                os: os(100, 95),
                engines: vec![engine("e", HealthRecord::ready(), &[("m", ModelState::NotLoaded)], Some(0), Some(0))],
            },
        ];
        let outcome = route_with(
            Some("m"),
            None,
            None,
            &[node_entry("roomy", None), node_entry("pressed", None)],
            &connected(&["roomy", "pressed"]),
            &HashMap::new(),
            &telemetry,
        );
        match outcome {
            RouteOutcome::Placed(placement) => ensure!(placement.node_id == "roomy", "assertion failed"),
            RouteOutcome::Queued(reason) => anyhow::bail!("unexpected queue: {reason}"),
        }
        Ok(())
    }

    #[test]
    fn route_pressure_beats_in_flight() -> Result<()> {
        let telemetry = vec![
            NodeTelemetry {
                node_id: "busy-inflight".to_owned(),
                os: os(1000, 10),
                engines: vec![engine("e", HealthRecord::ready(), &[("m", ModelState::NotLoaded)], Some(0), Some(0))],
            },
            NodeTelemetry {
                node_id: "idle-inflight".to_owned(),
                os: os(1000, 10),
                engines: vec![engine("e", HealthRecord::ready(), &[("m", ModelState::NotLoaded)], Some(9), Some(9))],
            },
        ];
        let mut in_flight = HashMap::new();
        in_flight.insert("busy-inflight".to_owned(), vec![("r".to_owned(), "s".to_owned())]);
        let outcome = route_with(
            Some("m"),
            None,
            None,
            &[node_entry("busy-inflight", None), node_entry("idle-inflight", None)],
            &connected(&["busy-inflight", "idle-inflight"]),
            &in_flight,
            &telemetry,
        );
        match outcome {
            RouteOutcome::Placed(placement) => ensure!(placement.node_id == "busy-inflight", "assertion failed"),
            RouteOutcome::Queued(reason) => anyhow::bail!("unexpected queue: {reason}"),
        }
        Ok(())
    }

    #[test]
    fn route_ties_break_on_node_id() -> Result<()> {
        let telemetry = vec![
            NodeTelemetry {
                node_id: "zeta".to_owned(),
                os: os(100, 10),
                engines: vec![engine("e", HealthRecord::ready(), &[], None, None)],
            },
            NodeTelemetry {
                node_id: "alpha".to_owned(),
                os: os(100, 10),
                engines: vec![engine("e", HealthRecord::ready(), &[], None, None)],
            },
        ];
        let outcome = route_with(
            None,
            None,
            None,
            &[node_entry("zeta", None), node_entry("alpha", None)],
            &connected(&["zeta", "alpha"]),
            &HashMap::new(),
            &telemetry,
        );
        match outcome {
            RouteOutcome::Placed(placement) => ensure!(placement.node_id == "alpha", "assertion failed"),
            RouteOutcome::Queued(reason) => anyhow::bail!("unexpected queue: {reason}"),
        }
        Ok(())
    }

    #[test]
    fn route_node_without_telemetry_is_noted() -> Result<()> {
        let outcome = route_with(None, None, None, &[node_entry("n", None)], &connected(&["n"]), &HashMap::new(), &[]);
        match outcome {
            RouteOutcome::Queued(reason) => ensure!(reason.contains("telemetry"), "assertion failed: {reason}"),
            RouteOutcome::Placed(_) => anyhow::bail!("unexpected placement"),
        }
        Ok(())
    }
}
