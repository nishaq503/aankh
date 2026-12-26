use serde::Deserialize;
use serde::Serialize;

use crate::RosterEntry;
use crate::telemetry::HighWaterMark;
use crate::telemetry::SamplePayload;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CockpitSnapshot {
    pub nodes: Vec<CockpitNode>,
    pub high_water: Vec<HighWaterMark>,
    pub series: Vec<MetricSeries>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CockpitNode {
    pub entry: RosterEntry,
    pub connected: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest: Option<SamplePayload>,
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
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CockpitNodeStatus {
    pub node_id: String,
    pub connected: bool,
}
