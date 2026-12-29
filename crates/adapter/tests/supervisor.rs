mod common;

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;
use std::time::Instant;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;

use aankh_core::config::Config;
use aankh_core::config::EngineConfig;
use aankh_core::config::Hub;
use aankh_core::config::ModelConfig;
use aankh_core::config::Node;
use aankh_core::config::Outbox;
use aankh_core::config::Peer;
use aankh_core::config::Storage;
use aankh_core::supervisor::Supervisor;
use aankh_core::telemetry::Store;
use aankh_protocol::telemetry::EngineRecord;
use aankh_protocol::telemetry::Readiness;
use adapter::contract::EngineMode;

use common::ADAPTER_BIN;
use common::FAKE_ENGINE;
use common::FakeEngine;
use common::PYTHON;
use common::free_port;

fn node() -> Node {
    Node {
        storage: "sqlite".to_owned(),
        hub: None,
        name: None,
        tags: vec![],
        telemetry_interval_secs: 1,
        outbox: Outbox::default(),
        weights: aankh_core::config::Weights::default(),
        adapter_bin: None,
    }
}

fn model(path: &str, alias: &str) -> ModelConfig {
    ModelConfig {
        path: path.to_owned(),
        alias: Some(alias.to_owned()),
        gpu: None,
        kv: None,
        max_context: None,
    }
}

fn latest_record(store: &Store, engine: &str) -> Result<Option<EngineRecord>> {
    let samples = store.recent_samples(5)?;
    let Some((_, _, _, records)) = samples.first() else {
        return Ok(None);
    };
    Ok(records.iter().find(|record| record.engine == engine).cloned())
}

async fn tick_until<T, F>(supervisor: &mut Supervisor, store: &Store, engine: &str, deadline: Duration, want: F) -> Result<Option<T>>
where
    F: Fn(&EngineRecord) -> Option<T>,
{
    let start = Instant::now();
    loop {
        supervisor.tick(store, None).await;
        if let Some(value) = latest_record(store, engine)?.as_ref().and_then(&want) {
            return Ok(Some(value));
        }
        if start.elapsed() >= deadline {
            return Ok(None);
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
}

#[tokio::test]
async fn attach_engine_death_is_recorded_down_and_never_restarted() -> Result<()> {
    let mut fake = FakeEngine::spawn(&["--models", "alpha", "--api-key", "sekret"]).await?;
    let engine = EngineConfig {
        name: "sup-engine".to_owned(),
        profile: "basalt".to_owned(),
        mode: EngineMode::Attach,
        executable: None,
        args: vec![],
        address: Some(format!("http://127.0.0.1:{}", fake.port)),
        ready_timeout_secs: None,
        models: vec![model("/models/alpha.gguf", "alpha")],
    };
    let config = Config {
        hub: Hub::default(),
        peer: Peer::default(),
        node: node(),
        storage: Storage::default(),
        engines: vec![engine],
    };
    let mut secrets = BTreeMap::new();
    secrets.insert("AANKH_ENGINE_API_KEY_SUP_ENGINE".to_owned(), "sekret".to_owned());
    let store = Store::open(Path::new(":memory:"), "test-node")?;
    let mut supervisor = Supervisor::new(&config, &secrets, Some(Path::new(ADAPTER_BIN)));

    let ready = tick_until(&mut supervisor, &store, "sup-engine", Duration::from_secs(30), |record| {
        (!record.models.is_empty()).then_some(record.clone())
    })
    .await?
    .context("attached engine never reached a ready record with models")?;
    ensure!(
        ready.health.readiness == Readiness::Ready,
        "attached engine ready: {:?}",
        ready.health.readiness
    );

    fake.child.start_kill().context("kill fake engine")?;
    let down = tick_until(&mut supervisor, &store, "sup-engine", Duration::from_secs(30), |record| {
        (record.health.readiness == Readiness::Down).then_some(record.clone())
    })
    .await?
    .context("engine death never recorded down")?;
    ensure!(
        down.health.reason.as_deref() == Some("engine_unreachable"),
        "down reason is engine_unreachable: {:?}",
        down.health.reason
    );
    Ok(())
}

#[tokio::test]
async fn spawn_mode_supervises_end_to_end_and_shuts_down() -> Result<()> {
    let port = free_port()?;
    let state_path = std::env::temp_dir().join(format!("aankh-fake-supspawn-{}-{port}.json", std::process::id()));
    let _ = std::fs::remove_file(&state_path);
    let terminated = format!("{}.terminated", state_path.display());
    let _ = std::fs::remove_file(&terminated);

    let engine = EngineConfig {
        name: "spawned".to_owned(),
        profile: "basalt".to_owned(),
        mode: EngineMode::Spawn,
        executable: Some(PYTHON.to_owned()),
        args: vec![
            FAKE_ENGINE.to_owned(),
            "--models".to_owned(),
            "gamma".to_owned(),
            "--state".to_owned(),
            state_path.to_string_lossy().into_owned(),
        ],
        address: None,
        ready_timeout_secs: Some(20),
        models: vec![model("/models/gamma.gguf", "gamma")],
    };
    let config = Config {
        hub: Hub::default(),
        peer: Peer::default(),
        node: node(),
        storage: Storage::default(),
        engines: vec![engine],
    };
    let store = Store::open(Path::new(":memory:"), "test-node")?;
    let mut supervisor = Supervisor::new(&config, &BTreeMap::new(), Some(Path::new(ADAPTER_BIN)));

    let ready = tick_until(&mut supervisor, &store, "spawned", Duration::from_secs(40), |record| {
        (record.health.readiness == Readiness::Ready).then_some(record.clone())
    })
    .await?
    .context("spawned engine never reached a ready record")?;
    ensure!(ready.health.readiness == Readiness::Ready, "spawned engine ready: {:?}", ready.health.readiness);

    let samples_before = store.sample_count()?;
    supervisor.shutdown().await;

    let start = Instant::now();
    let mut terminated_seen = false;
    while start.elapsed() < Duration::from_secs(15) {
        if Path::new(&terminated).exists() {
            terminated_seen = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    ensure!(terminated_seen, "engine received the graceful SIGTERM through shutdown");

    for _ in 0..3 {
        supervisor.tick(&store, None).await;
    }
    ensure!(store.sample_count()? == samples_before, "ticks after shutdown are no-ops");
    Ok(())
}
