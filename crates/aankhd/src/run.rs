use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use anyhow::Context;
use anyhow::Result;
use clap::Args;
use tokio::sync::mpsc;
use tokio::time::Interval;
use tokio::time::MissedTickBehavior;
use tracing::info;

use aankh_core::config;
use aankh_core::hub_state::HubState;
use aankh_core::identity::NodeKey;
use aankh_core::outbox::Outbox;
use aankh_core::promotion;
use aankh_core::roster::RosterStore;
use aankh_core::run::RunEngineConfig;
use aankh_core::secrets;
use aankh_core::step_runner;
use aankh_core::supervisor::EngineView;
use aankh_core::supervisor::Supervisor;
use aankh_core::telemetry;
use aankh_core::telemetry::Store;
use aankh_core::wire;
use aankh_protocol::RosterEntry;

const OUTBOX_QUEUE: usize = 8;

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
    let store = Arc::new(Store::open(&db_path, &node_key.node_id()).with_context(|| format!("open telemetry db {}", db_path.display()))?);
    let outbox_path = args.data_dir.join("outbox.sqlite");
    let outbox = Arc::new(Outbox::open(&outbox_path, (&config.node.outbox).into()).with_context(|| format!("open outbox db {}", outbox_path.display()))?);
    let weights_dir = config.node.weights.cache_dir.clone().unwrap_or_else(|| args.data_dir.join("weights"));
    let weights = Arc::new(
        aankh_core::weights::WeightCache::open(&weights_dir, config.node.weights.free_floor_bytes)
            .with_context(|| format!("open weight cache {}", weights_dir.display()))?,
    );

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

    let roster_path = aankh_core::roster::db_path(&args.data_dir);
    let roster = Arc::new(RosterStore::open(&roster_path).with_context(|| format!("open roster db {}", roster_path.display()))?);

    let mut hub_state: Option<Arc<HubState>> = None;

    let engine_views: Arc<std::sync::Mutex<Vec<EngineView>>> = Arc::new(std::sync::Mutex::new(Vec::new()));

    let mut wire_tasks = Vec::new();
    let mut storage_store: Option<Arc<wire::storage::StorageStore>> = None;
    if let Some(bind) = config.storage.bind.as_deref() {
        let storage_dir = config.storage.data_dir.as_deref().map_or_else(|| args.data_dir.clone(), PathBuf::from);
        std::fs::create_dir_all(&storage_dir).with_context(|| format!("create storage dir {}", storage_dir.display()))?;
        let store_path = wire::storage::db_path(&storage_dir);
        let store = Arc::new(wire::storage::StorageStore::open(&store_path).with_context(|| format!("open storage db {}", store_path.display()))?);
        if let Some(floor) = config.storage.weight_floor_bytes {
            store
                .set_eviction_floor(floor)
                .with_context(|| format!("set the weight eviction floor to {floor}"))?;
        }
        if let Some(pressure) = config.storage.pressure_bytes {
            store
                .set_pressure_threshold(pressure)
                .with_context(|| format!("set the disk pressure threshold to {pressure}"))?;
        }
        let mut hub_ids = Vec::with_capacity(config.storage.hub_keys.len() + 1);
        for hub_key in &config.storage.hub_keys {
            let bytes = aankh_protocol::hex::decode(hub_key)
                .ok()
                .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
                .with_context(|| format!("[storage] hub_keys entry {hub_key} is not a public key"))?;
            hub_ids.push(aankh_protocol::derive_node_id(&bytes));
        }
        if config.hub.bind.is_some() {
            hub_ids.push(node_key.node_id());
        }
        store.set_hub_ids(hub_ids);
        storage_store = Some(Arc::clone(&store));
        let listener = tokio::net::TcpListener::bind(bind).await.with_context(|| format!("bind storage wire {bind}"))?;
        info!(address = %wire::tls::format_address(bind, &node_key.public_hex()), "storage wire capability enabled");
        let storage_key = node_key.clone();
        wire_tasks.push(tokio::spawn(async move {
            if let Err(error) = wire::storage::serve(listener, store, &storage_key).await {
                tracing::error!(%error, "storage wire server stopped");
            }
        }));
    }
    if let Some(bind) = config.peer.bind.as_deref() {
        let listener = tokio::net::TcpListener::bind(bind).await.with_context(|| format!("bind peer wire {bind}"))?;
        info!(bind = %bind, "peer wire capability enabled");
        let peer_roster = Arc::clone(&roster);
        let peer_key = node_key.clone();
        wire_tasks.push(tokio::spawn(async move {
            if let Err(error) = wire::peer::serve(listener, peer_roster, &peer_key).await {
                tracing::error!(%error, "peer wire server stopped");
            }
        }));
    }
    if let Some(bind) = config.hub.bind.as_deref() {
        let self_entry = RosterEntry {
            node_id: node_key.node_id(),
            public_key: node_key.public_hex(),
            name: config.node.name.clone(),
            tags: config.node.tags.clone(),
            role: aankh_protocol::Role::Operator,
            address: None,
        };
        if roster.admit(&self_entry).context("self-admit the hub node")? {
            info!("hub self-admitted to the roster");
        }
        let state_path = aankh_core::hub_state::db_path(&args.data_dir);
        let opened = Arc::new(HubState::open(&state_path).with_context(|| format!("open hub state db {}", state_path.display()))?);
        opened.record_admission(&self_entry).context("record hub self-admission in the registry")?;
        info!(path = %state_path.display(), "hub state db ready");
        let hub_address = promotion::wire_address_for(bind, config.hub.advertise.as_deref(), &node_key.public_hex())
            .with_context(|| format!("resolve the hub wire address for {bind}"))?;
        info!(address = %hub_address, "hub wire address");
        let capability = promotion::HubCapability {
            bind: bind.to_owned(),
            hub_address,
            hub_state: Arc::clone(&opened),
            roster: Arc::clone(&roster),
            node_key: node_key.clone(),
            storage_address: config.node.storage.clone(),
            data_dir: args.data_dir.clone(),
            engine_config: RunEngineConfig {
                node_step_cap: config.hub.step_cap.unwrap_or(2),
                ..RunEngineConfig::default()
            },
            outbox: Arc::clone(&outbox),
        };
        info!(bind = %bind, "hub capability enabled; serving follows the current-hub record");
        wire_tasks.push(tokio::spawn(capability.run()));
        hub_state = Some(opened);
    }
    {
        let state = Arc::new(wire::node::NodeState::default());
        state.set_roster_store(Arc::clone(&roster));
        state.set_epoch_file(promotion::epoch_path(&args.data_dir)).context("restore last hub epoch")?;
        let client = wire::node::NodeClientConfig {
            hub_address: config.node.hub.clone().unwrap_or_default(),
            storage_address: Some(config.node.storage.clone()),
            node_key: node_key.clone(),
            name: config.node.name.clone(),
            tags: config.node.tags.clone(),
            weights: Some(Arc::clone(&weights)),
            pressure: storage_store.clone(),
        };
        let (outgoing_tx, outgoing_rx) = mpsc::channel(OUTBOX_QUEUE);
        info!(hub = ?config.node.hub, storage = %config.node.storage, "node backbone enabled");
        let runner = step_runner::engine_runner(Arc::clone(&engine_views));
        wire_tasks.push(tokio::spawn(wire::node::run(client, state, Arc::clone(&outbox), outgoing_rx, runner)));
        let group_commit = Duration::from_millis(config.node.outbox.group_commit_ms.max(1));
        let push_interval = Duration::from_secs(config.node.telemetry_interval_secs.max(1));
        wire_tasks.push(tokio::spawn(telemetry::push_loop(
            Arc::clone(&outbox),
            outgoing_tx,
            group_commit,
            push_interval,
        )));
    }
    if let Some(storage_store) = storage_store {
        let pressure_interval = Duration::from_secs(config.node.telemetry_interval_secs.max(1));
        wire_tasks.push(tokio::spawn(async move {
            let mut interval = tokio::time::interval(pressure_interval);
            interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                match storage_store.under_pressure() {
                    Ok(true) => tracing::warn!("storage disk pressure: free space is below the configured threshold"),
                    Ok(false) => {}
                    Err(error) => tracing::debug!(%error, "storage pressure probe failed"),
                }
            }
        }));
    }

    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut maintain = tokio::time::interval(Duration::from_secs(config.node.telemetry_interval_secs.max(1)));
    maintain.set_missed_tick_behavior(MissedTickBehavior::Delay);

    let telemetry_outbox = Some(outbox.as_ref());
    tokio::select! {
        () = run_loop(&mut supervisor, &store, telemetry_outbox, hub_state.as_deref(), &engine_views, &mut tick, &mut maintain) => {}
        () = wait_for_shutdown() => {}
    }
    for task in wire_tasks {
        task.abort();
    }
    supervisor.shutdown().await;
    Ok(())
}

async fn run_loop(
    supervisor: &mut Supervisor,
    store: &Store,
    outbox: Option<&Outbox>,
    hub_state: Option<&HubState>,
    engine_views: &std::sync::Mutex<Vec<EngineView>>,
    tick: &mut Interval,
    maintain: &mut Interval,
) {
    loop {
        tokio::select! {
            _ = tick.tick() => {
                supervisor.tick(store, outbox).await;
                *engine_views.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = supervisor.engine_views();
            }
            _ = maintain.tick() => {
                if let Err(error) = store.maintain(now_ms()) {
                    tracing::error!(%error, "telemetry maintenance failed");
                }
                if let Some(hub_state) = hub_state
                    && let Err(error) = hub_state.maintain_telemetry(now_ms())
                {
                    tracing::error!(%error, "hub telemetry maintenance failed");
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
