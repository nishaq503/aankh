use serde::Deserialize;
use serde::Serialize;

use crate::RosterEntry;
use crate::SourceSpec;
use crate::telemetry::HighWaterMark;
use crate::telemetry::SamplePayload;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CockpitSnapshot {
    pub hub_node_id: String,
    pub nodes: Vec<CockpitNode>,
    pub high_water: Vec<HighWaterMark>,
    pub series: Vec<MetricSeries>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage: Option<StorageState>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageState {
    pub node_id: String,
    pub free_bytes: u64,
    pub threshold_bytes: u64,
    pub under_pressure: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CockpitNode {
    pub entry: RosterEntry,
    pub connected: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest: Option<SamplePayload>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shed_total: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MetricSeries {
    pub node_id: String,
    pub scope: String,
    pub metric: String,
    pub points: Vec<SeriesPoint>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SeriesPoint {
    pub bucket_ms: u64,
    pub avg: f64,
    pub max: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CockpitTelemetry {
    pub node_id: String,
    pub samples: Vec<SamplePayload>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shed_total: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CockpitNodeStatus {
    pub node_id: String,
    pub connected: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunsSnapshot {
    pub runs: Vec<RunSnapshot>,
    pub decisions: Vec<DecisionSnapshot>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunSnapshot {
    pub run_id: String,
    pub state: String,
    pub created_ms: u64,
    pub updated_ms: u64,
    pub definition: String,
    pub steps: Vec<StepSnapshot>,
    pub budgets: Vec<LoopBudget>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepSnapshot {
    pub step_id: String,
    pub origin: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool_id: Option<String>,
    pub state: String,
    pub attempts: u32,
    pub iterations: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub injected: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queued_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoopBudget {
    pub edge_index: usize,
    pub remaining: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionSnapshot {
    pub decision_id: String,
    pub run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_id: Option<String>,
    pub kind: String,
    pub state: String,
    pub prompt: String,
    pub created_ms: u64,
    pub exchanges: Vec<ExchangeSnapshot>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExchangeSnapshot {
    pub seq: u32,
    pub author: String,
    pub text: String,
    pub created_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HitlResolve {
    pub decision_id: String,
    pub choice: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub definition: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HitlReframe {
    pub decision_id: String,
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HitlResolved {
    pub decision_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HitlReframed {
    pub decision_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HitlRejected {
    pub decision_id: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabSnapshot {
    pub tiers: Vec<String>,
    pub mappings: Vec<LabMapping>,
    pub migrations: Vec<LabMigration>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabMapping {
    pub role: String,
    pub entries: Vec<LabMappingEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabMappingEntry {
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub footprint_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<SourceSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabMigration {
    pub from: String,
    pub to: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabUpdate {
    pub tiers: Vec<String>,
    pub mappings: Vec<LabMapping>,
    pub migrations: Vec<LabMigration>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabOutcome {
    pub applied: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}
