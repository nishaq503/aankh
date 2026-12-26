use std::path::PathBuf;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use anyhow::Context;
use anyhow::Result;
use clap::Args;
use tokio::time::Interval;
use tokio::time::MissedTickBehavior;
use tracing::info;

use aankh_core::config;
use aankh_core::identity::NodeKey;
use aankh_core::secrets;
use aankh_core::supervisor::Supervisor;
use aankh_core::telemetry::Store;

#[derive(Debug, Args)]
pub struct Options {
    #[arg(long, default_value = "/etc/aankh/aankh.toml")]
    pub config: PathBuf,
    #[arg(long, default_value = "/etc/aankh/aankh.env")]
    pub env_file: PathBuf,
    #[arg(long, default_value = "/var/lib/aankh/node-key")]
    pub key_file: PathBuf,
    #[arg(long, default_value = "/var/lib/aankh")]
    pub data_dir: PathBuf,
}

pub async fn cmd(args: &Options) -> Result<()> {
    let config = config::load(&args.config).with_context(|| format!("load {}", args.config.display()))?;
    let env_secrets = secrets::load(&args.env_file).with_context(|| format!("load {}", args.env_file.display()))?;
    let node_key = NodeKey::load(&args.key_file).with_context(|| format!("load node key {}", args.key_file.display()))?;

    std::fs::create_dir_all(&args.data_dir).with_context(|| format!("create data dir {}", args.data_dir.display()))?;
    let db_path = args.data_dir.join("telemetry.sqlite");
    let store = Store::open(&db_path).with_context(|| format!("open telemetry db {}", db_path.display()))?;

    let mut supervisor = Supervisor::new(&config, &env_secrets, config.node.adapter_bin.as_deref());
    info!(
        storage = %config.node.storage,
        name = ?config.node.name,
        public_key = %node_key.public_hex(),
        secrets_loaded = env_secrets.len(),
        engines = config.engines.len(),
        data_dir = %args.data_dir.display(),
        "aankhd ready"
    );

    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut maintain = tokio::time::interval(Duration::from_secs(config.node.telemetry_interval_secs.max(1)));
    maintain.set_missed_tick_behavior(MissedTickBehavior::Delay);

    tokio::select! {
        () = run_loop(&mut supervisor, &store, &mut tick, &mut maintain) => {}
        () = wait_for_shutdown() => {}
    }
    supervisor.shutdown().await;
    Ok(())
}

async fn run_loop(supervisor: &mut Supervisor, store: &Store, tick: &mut Interval, maintain: &mut Interval) {
    loop {
        tokio::select! {
            _ = tick.tick() => supervisor.tick(store).await,
            _ = maintain.tick() => {
                if let Err(error) = store.maintain(now_ms()) {
                    tracing::error!(%error, "telemetry maintenance failed");
                }
            }
        }
    }
}

fn now_ms() -> u64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => u64::try_from(duration.as_millis()).unwrap_or(u64::MAX),
        Err(_) => 0,
    }
}

async fn wait_for_shutdown() {
    use tokio::signal::unix::SignalKind;
    let terminate = tokio::signal::unix::signal(SignalKind::terminate());
    let interrupt = tokio::signal::unix::signal(SignalKind::interrupt());
    let (Ok(mut terminate), Ok(mut interrupt)) = (terminate, interrupt) else {
        return;
    };
    tokio::select! {
        _ = terminate.recv() => {}
        _ = interrupt.recv() => {}
    }
}
