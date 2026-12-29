use serde::Serialize;

use aankh_protocol::cockpit::CockpitNode;
use aankh_protocol::cockpit::CockpitSnapshot;
use aankh_protocol::cockpit::CockpitTelemetry;
use aankh_protocol::cockpit::MetricSeries;
use aankh_protocol::cockpit::SeriesPoint;
use aankh_protocol::telemetry::EngineRecord;
use aankh_protocol::telemetry::HighWaterMark;
use aankh_protocol::telemetry::Liveness;
use aankh_protocol::telemetry::MemoryPressure;
use aankh_protocol::telemetry::OsSnapshot;
use aankh_protocol::telemetry::Readiness;

#[derive(Debug, Clone, Serialize)]
pub struct CockpitView {
    pub hub_node_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub storage: Option<StorageView>,
    pub nodes: Vec<NodeView>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StorageView {
    pub node_id: String,
    pub free_bytes: u64,
    pub threshold_bytes: u64,
    pub under_pressure: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct NodeView {
    pub node_id: String,
    pub name: String,
    pub connected: bool,
    pub tags: Vec<String>,
    pub shed_total: Option<u64>,
    pub os: OsView,
    pub gpus: Vec<GpuView>,
    pub engines: Vec<EngineView>,
}

#[derive(Debug, Clone, Serialize)]
pub struct NodeLive {
    pub node_id: String,
    pub shed_total: Option<u64>,
    pub taken_at_ms: u64,
    pub os: OsView,
    pub gpus: Vec<GpuView>,
    pub engines: Vec<EngineView>,
}

#[derive(Debug, Clone, Serialize)]
pub struct OsView {
    pub cpu: GaugeView,
    pub memory: GaugeView,
    pub swap: Option<GaugeView>,
    pub memory_pressure: Option<MemoryPressure>,
}

#[derive(Debug, Clone, Serialize)]
pub struct GaugeView {
    pub label: String,
    pub unit: String,
    pub value: Option<f64>,
    pub detail: Option<String>,
    pub high_water: Option<f64>,
    pub spark: Vec<SeriesPoint>,
}

#[derive(Debug, Clone, Serialize)]
pub struct GpuView {
    pub index: u32,
    pub name: String,
    pub util: GaugeView,
    pub memory: GaugeView,
    pub power_watts: Option<f64>,
    pub temp_c: Option<f64>,
    pub pcie: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct EngineView {
    pub engine: String,
    pub profile: String,
    pub liveness: String,
    pub readiness: String,
    pub reason: Option<String>,
    pub models: Vec<String>,
    pub requests_running: Option<u64>,
    pub requests_waiting: Option<u64>,
    pub kv_pct: Option<f64>,
    pub kv_detail: Option<String>,
    pub decode_tok_per_sec: Option<f64>,
    pub prompt_tok_per_sec: Option<f64>,
    pub spark: Vec<SeriesPoint>,
    pub kv_high_water: Option<f64>,
}

struct Lookups<'a> {
    node_id: &'a str,
    marks: Option<&'a [HighWaterMark]>,
    series: Option<&'a [MetricSeries]>,
}

pub fn snapshot_view(snapshot: &CockpitSnapshot) -> CockpitView {
    let nodes = snapshot.nodes.iter().map(|node| node_view(node, snapshot)).collect();
    let storage = snapshot.storage.as_ref().map(|storage| StorageView {
        node_id: storage.node_id.clone(),
        free_bytes: storage.free_bytes,
        threshold_bytes: storage.threshold_bytes,
        under_pressure: storage.under_pressure,
    });
    CockpitView {
        hub_node_id: snapshot.hub_node_id.clone(),
        storage,
        nodes,
    }
}

pub fn live_update(batch: &CockpitTelemetry) -> Option<NodeLive> {
    let payload = batch.samples.last()?;
    let lookups = Lookups {
        node_id: &batch.node_id,
        marks: None,
        series: None,
    };
    Some(NodeLive {
        node_id: batch.node_id.clone(),
        shed_total: batch.shed_total,
        taken_at_ms: payload.taken_at_ms,
        os: os_view(Some(&payload.os), &lookups),
        gpus: gpu_views(Some(&payload.os), &lookups),
        engines: engine_views(Some(&payload.engines), &lookups),
    })
}

fn node_view(node: &CockpitNode, snapshot: &CockpitSnapshot) -> NodeView {
    let node_id = node.entry.node_id.clone();
    let lookups = Lookups {
        node_id: &node_id,
        marks: Some(&snapshot.high_water),
        series: Some(&snapshot.series),
    };
    let os = node.latest.as_ref().map(|payload| &payload.os);
    let engines = node.latest.as_ref().map(|payload| payload.engines.as_slice());
    NodeView {
        node_id: node_id.clone(),
        name: node.entry.name.clone().unwrap_or_else(|| short_id(&node_id)),
        connected: node.connected,
        tags: node.entry.tags.clone(),
        shed_total: node.shed_total,
        os: os_view(os, &lookups),
        gpus: gpu_views(os, &lookups),
        engines: engine_views(engines, &lookups),
    }
}

fn os_view(os: Option<&OsSnapshot>, lookups: &Lookups) -> OsView {
    let (mem_value, mem_detail) = memory_gauge(os);
    let (swap_value, swap_detail) = match os {
        Some(snapshot) if snapshot.swap_total_bytes.unwrap_or(0) > 0 => memory_pair(snapshot.swap_used_bytes, snapshot.swap_total_bytes),
        _ => (None, None),
    };
    OsView {
        cpu: GaugeView {
            label: "CPU".to_owned(),
            unit: "%".to_owned(),
            value: os.and_then(|snapshot| snapshot.cpu_pct),
            detail: None,
            high_water: high_water(lookups, "os", "cpu_pct"),
            spark: spark(lookups, "os", "cpu_pct"),
        },
        memory: GaugeView {
            label: "Memory".to_owned(),
            unit: "%".to_owned(),
            value: mem_value,
            detail: mem_detail,
            high_water: high_water(lookups, "os", "mem_used_pct"),
            spark: spark(lookups, "os", "mem_used_pct"),
        },
        swap: swap_value.map(|value| GaugeView {
            label: "Swap".to_owned(),
            unit: "%".to_owned(),
            value: Some(value),
            detail: swap_detail,
            high_water: high_water(lookups, "os", "swap_used_pct"),
            spark: spark(lookups, "os", "swap_used_pct"),
        }),
        memory_pressure: os.and_then(|snapshot| snapshot.memory_pressure),
    }
}

fn memory_gauge(os: Option<&OsSnapshot>) -> (Option<f64>, Option<String>) {
    match os {
        Some(snapshot) => memory_pair(snapshot.mem_used_bytes, snapshot.mem_total_bytes),
        None => (None, None),
    }
}

fn memory_pair(used: Option<u64>, total: Option<u64>) -> (Option<f64>, Option<String>) {
    match (used, total) {
        (Some(used), Some(total)) if total > 0 => (percent(used, total), Some(format!("{} / {}", gib(used), gib(total)))),
        _ => (None, None),
    }
}

fn percent(used: u64, total: u64) -> Option<f64> {
    let scaled = used.saturating_mul(1_000) / total;
    let tenths_of_percent = u32::try_from(scaled).ok()?;
    Some(f64::from(tenths_of_percent) / 10.0)
}

fn gpu_views(os: Option<&OsSnapshot>, lookups: &Lookups) -> Vec<GpuView> {
    let Some(snapshot) = os else { return Vec::new() };
    snapshot
        .gpus
        .iter()
        .map(|gpu| {
            let scope = format!("gpu:{}", gpu.index);
            let (mem_value, mem_detail) = memory_pair(gpu.mem_used_bytes, gpu.mem_total_bytes);
            GpuView {
                index: gpu.index,
                name: gpu.name.clone(),
                util: GaugeView {
                    label: "Util".to_owned(),
                    unit: "%".to_owned(),
                    value: gpu.util_pct,
                    detail: None,
                    high_water: high_water(lookups, &scope, "util_pct"),
                    spark: spark(lookups, &scope, "util_pct"),
                },
                memory: GaugeView {
                    label: "Memory".to_owned(),
                    unit: "%".to_owned(),
                    value: mem_value,
                    detail: mem_detail,
                    high_water: high_water(lookups, &scope, "mem_used_pct"),
                    spark: spark(lookups, &scope, "mem_used_pct"),
                },
                power_watts: gpu.power_watts,
                temp_c: gpu.temp_c,
                pcie: match (gpu.pcie_gen, gpu.pcie_width) {
                    (Some(pcie_gen), Some(width)) => Some(format!("Gen{pcie_gen} x{width}")),
                    _ => None,
                },
            }
        })
        .collect()
}

fn engine_views(engines: Option<&[EngineRecord]>, lookups: &Lookups) -> Vec<EngineView> {
    let Some(engines) = engines else { return Vec::new() };
    engines
        .iter()
        .map(|record| {
            let kv = record.kv.as_ref();
            EngineView {
                engine: record.engine.clone(),
                profile: record.profile.clone(),
                liveness: liveness_label(record.health.liveness).to_owned(),
                readiness: readiness_label(record.health.readiness).to_owned(),
                reason: record.health.reason.clone(),
                models: record.models.iter().map(|model| model.name.clone()).collect(),
                requests_running: record.requests_running,
                requests_waiting: record.requests_waiting,
                kv_pct: kv.and_then(|usage| usage.util_pct),
                kv_detail: kv.and_then(|usage| match (usage.used_tokens, usage.capacity_tokens) {
                    (Some(used), Some(capacity)) => Some(format!("{} / {} tok", tokens(used), tokens(capacity))),
                    _ => None,
                }),
                decode_tok_per_sec: record.decode_tok_per_sec,
                prompt_tok_per_sec: record.prompt_tok_per_sec,
                spark: spark(lookups, &record.engine, "decode_tok_per_sec"),
                kv_high_water: high_water(lookups, &record.engine, "kv_util_pct"),
            }
        })
        .collect()
}

fn liveness_label(liveness: Liveness) -> &'static str {
    match liveness {
        Liveness::Up => "up",
        Liveness::Down => "down",
    }
}

fn readiness_label(readiness: Readiness) -> &'static str {
    match readiness {
        Readiness::Ready => "ready",
        Readiness::Loading => "loading",
        Readiness::Down => "down",
    }
}

fn high_water(lookups: &Lookups, scope: &str, metric: &str) -> Option<f64> {
    let marks = lookups.marks?;
    marks
        .iter()
        .find(|mark| mark.node_id == lookups.node_id && mark.scope == scope && mark.metric == metric)
        .map(|mark| mark.value)
}

fn spark(lookups: &Lookups, scope: &str, metric: &str) -> Vec<SeriesPoint> {
    match lookups.series {
        None => Vec::new(),
        Some(series) => match series
            .iter()
            .find(|series| series.node_id == lookups.node_id && series.scope == scope && series.metric == metric)
        {
            Some(series) => series.points.clone(),
            None => Vec::new(),
        },
    }
}

fn short_id(node_id: &str) -> String {
    node_id.chars().take(8).collect()
}

const GIB: u64 = 1_073_741_824;

fn gib(bytes: u64) -> String {
    let whole = bytes / GIB;
    let tenth = (bytes % GIB) * 10 / GIB;
    format!("{whole}.{tenth} GiB")
}

fn tokens(count: u64) -> String {
    if count >= 1_000 {
        let whole = count / 1_000;
        let tenth = (count % 1_000) / 100;
        format!("{whole}.{tenth}k")
    } else {
        count.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aankh_protocol::RosterEntry;
    use aankh_protocol::telemetry::GpuSnapshot;
    use aankh_protocol::telemetry::HealthRecord;
    use aankh_protocol::telemetry::KvUsage;
    use aankh_protocol::telemetry::ModelInfo;
    use aankh_protocol::telemetry::ModelState;
    use aankh_protocol::telemetry::SamplePayload;

    const NODE_ID: &str = "node-a";

    fn roster_entry() -> RosterEntry {
        RosterEntry {
            node_id: NODE_ID.to_owned(),
            public_key: "ab".repeat(32),
            name: Some("rig-1".to_owned()),
            tags: vec!["gpu".to_owned()],
            role: aankh_protocol::Role::Node,
        }
    }

    fn os_snapshot() -> OsSnapshot {
        OsSnapshot {
            taken_at_ms: 5_000,
            cpu_pct: Some(42.0),
            mem_total_bytes: Some(16 * GIB),
            mem_used_bytes: Some(8 * GIB),
            swap_total_bytes: Some(0),
            swap_used_bytes: Some(0),
            memory_pressure: Some(MemoryPressure::Warning),
            gpus: vec![GpuSnapshot {
                index: 0,
                name: "RTX 4090".to_owned(),
                util_pct: Some(66.0),
                mem_used_bytes: Some(4 * GIB),
                mem_total_bytes: Some(8 * GIB),
                power_watts: Some(120.0),
                temp_c: Some(55.0),
                pcie_gen: Some(5),
                pcie_width: Some(16),
            }],
        }
    }

    fn engine_record() -> EngineRecord {
        EngineRecord {
            engine: "basalt".to_owned(),
            profile: "basalt".to_owned(),
            captured_at_ms: 5_000,
            health: HealthRecord {
                liveness: Liveness::Up,
                readiness: Readiness::Ready,
                reason: None,
                detail: None,
            },
            requests_running: Some(2),
            requests_waiting: Some(1),
            kv: Some(KvUsage {
                used_tokens: Some(40),
                capacity_tokens: Some(80),
                util_pct: Some(50.0),
            }),
            decode_tok_per_sec: Some(120.0),
            prompt_tok_per_sec: Some(30.0),
            models: vec![ModelInfo {
                name: "qwen-7b".to_owned(),
                state: ModelState::Loaded,
            }],
        }
    }

    fn sample() -> SamplePayload {
        SamplePayload {
            taken_at_ms: 5_000,
            os: os_snapshot(),
            engines: vec![engine_record()],
        }
    }

    fn snapshot() -> CockpitSnapshot {
        CockpitSnapshot {
            hub_node_id: "hub-node".to_owned(),
            storage: None,
            nodes: vec![CockpitNode {
                entry: roster_entry(),
                connected: true,
                latest: Some(sample()),
                shed_total: Some(4),
            }],
            high_water: vec![
                HighWaterMark {
                    node_id: NODE_ID.to_owned(),
                    scope: "os".to_owned(),
                    metric: "cpu_pct".to_owned(),
                    value: 80.0,
                    ts_ms: 1_000,
                },
                HighWaterMark {
                    node_id: NODE_ID.to_owned(),
                    scope: "basalt".to_owned(),
                    metric: "kv_util_pct".to_owned(),
                    value: 90.0,
                    ts_ms: 1_000,
                },
            ],
            series: vec![
                MetricSeries {
                    node_id: NODE_ID.to_owned(),
                    scope: "os".to_owned(),
                    metric: "cpu_pct".to_owned(),
                    points: vec![
                        SeriesPoint {
                            bucket_ms: 0,
                            avg: 10.0,
                            max: 12.0,
                        },
                        SeriesPoint {
                            bucket_ms: 60_000,
                            avg: 42.0,
                            max: 55.0,
                        },
                    ],
                },
                MetricSeries {
                    node_id: NODE_ID.to_owned(),
                    scope: "basalt".to_owned(),
                    metric: "decode_tok_per_sec".to_owned(),
                    points: vec![SeriesPoint {
                        bucket_ms: 0,
                        avg: 120.0,
                        max: 130.0,
                    }],
                },
            ],
        }
    }

    #[test]
    fn snapshot_view_maps_nodes_gauges_sparks_and_engines() {
        let view = snapshot_view(&snapshot());
        assert_eq!(view.nodes.len(), 1);
        let node = &view.nodes[0];
        assert_eq!(node.name, "rig-1");
        assert!(node.connected);
        assert_eq!(node.tags, vec!["gpu".to_owned()]);
        assert_eq!(node.shed_total, Some(4));
        assert_eq!(node.os.cpu.value, Some(42.0));
        assert_eq!(node.os.cpu.high_water, Some(80.0));
        assert_eq!(node.os.cpu.spark.len(), 2);
        assert_eq!(node.os.memory.value, Some(50.0));
        assert_eq!(node.os.memory.detail.as_deref(), Some("8.0 GiB / 16.0 GiB"));
        assert_eq!(node.os.memory.high_water, None);
        assert_eq!(node.os.memory_pressure, Some(MemoryPressure::Warning));
        assert!(node.os.swap.is_none());
        let gpu = &node.gpus[0];
        assert_eq!(gpu.name, "RTX 4090");
        assert_eq!(gpu.util.value, Some(66.0));
        assert_eq!(gpu.memory.value, Some(50.0));
        assert_eq!(gpu.pcie.as_deref(), Some("Gen5 x16"));
        let engine = &node.engines[0];
        assert_eq!(engine.engine, "basalt");
        assert_eq!(engine.liveness, "up");
        assert_eq!(engine.readiness, "ready");
        assert_eq!(engine.models, vec!["qwen-7b".to_owned()]);
        assert_eq!(engine.kv_pct, Some(50.0));
        assert_eq!(engine.kv_detail.as_deref(), Some("40 / 80 tok"));
        assert_eq!(engine.spark.len(), 1);
        assert_eq!(engine.kv_high_water, Some(90.0));
    }

    #[test]
    fn snapshot_view_falls_back_to_short_id_and_empty_state() {
        let mut snapshot = snapshot();
        snapshot.nodes[0].entry.name = None;
        snapshot.nodes[0].latest = None;
        let view = snapshot_view(&snapshot);
        let node = &view.nodes[0];
        assert_eq!(node.name, "node-a");
        assert_eq!(node.os.cpu.value, None);
        assert_eq!(node.os.memory_pressure, None);
        assert_eq!(node.os.cpu.spark.len(), 2);
        assert_eq!(node.gpus.len(), 0);
        assert_eq!(node.engines.len(), 0);
    }

    #[test]
    fn live_update_carries_values_without_history() {
        let batch = CockpitTelemetry {
            node_id: NODE_ID.to_owned(),
            samples: vec![sample()],
            shed_total: Some(7),
        };
        let live = live_update(&batch);
        assert!(live.is_some(), "a non-empty batch must produce a live update");
        let Some(live) = live else { return };
        assert_eq!(live.taken_at_ms, 5_000);
        assert_eq!(live.shed_total, Some(7));
        assert_eq!(live.os.cpu.value, Some(42.0));
        assert_eq!(live.os.memory_pressure, Some(MemoryPressure::Warning));
        assert_eq!(live.os.cpu.spark.len(), 0);
        assert_eq!(live.os.cpu.high_water, None);
        assert_eq!(live.engines.len(), 1);
        assert_eq!(live.engines[0].decode_tok_per_sec, Some(120.0));
        let empty = CockpitTelemetry {
            node_id: NODE_ID.to_owned(),
            samples: vec![],
            shed_total: Some(8),
        };
        assert!(live_update(&empty).is_none());
    }
}
