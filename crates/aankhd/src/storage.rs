use std::path::Path;
use std::path::PathBuf;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use clap::Args;
use clap::Subcommand;
use tracing::info;

use aankh_core::wire::storage::StorageStore;
use aankh_core::wire::storage::db_path;

#[derive(Debug, Args)]
pub struct StorageOptions {
    #[command(subcommand)]
    pub storage: StorageCommand,
}

#[derive(Debug, Subcommand)]
pub enum StorageCommand {
    #[command(about = "Show cached weights, run provenance trees, free space, and pressure state")]
    Status(StatusOptions),
    #[command(about = "Purge a run provenance tree or a cached weight (operator decision)")]
    Purge(PurgeOptions),
}

#[derive(Debug, Args)]
pub struct StatusOptions {
    #[arg(long, default_value = "/var/lib/aankh")]
    pub data_dir: PathBuf,
}

#[derive(Debug, Args)]
pub struct PurgeOptions {
    #[arg(long, conflicts_with = "weight")]
    pub run: Option<String>,
    #[arg(long, conflicts_with = "run")]
    pub weight: Option<String>,
    #[arg(long, default_value = "/var/lib/aankh")]
    pub data_dir: PathBuf,
}

pub fn cmd(options: &StorageOptions) -> Result<()> {
    match &options.storage {
        StorageCommand::Status(opts) => status(opts),
        StorageCommand::Purge(opts) => purge(opts),
    }
}

fn status(opts: &StatusOptions) -> Result<()> {
    let store = open_store(&opts.data_dir)?;
    let weights = store.weight_list().context("read the weight registry")?;
    let runs = store.list_runs().context("read the run provenance trees")?;
    let free = store.disk_free().context("read free space")?;
    let under = store.under_pressure().context("read disk pressure")?;
    for row in weights {
        info!(model = %row.model, size_bytes = row.size_bytes, in_use = row.in_use, "cached weight");
    }
    for tree in runs {
        info!(run_id = %tree.run_id, files = tree.files, bytes = tree.bytes, "run provenance tree");
    }
    info!(
        free_bytes = free,
        floor_bytes = store.eviction_floor(),
        pressure_bytes = store.pressure_threshold(),
        under_pressure = under,
        "storage status"
    );
    Ok(())
}

fn purge(opts: &PurgeOptions) -> Result<()> {
    let store = open_store(&opts.data_dir)?;
    if let Some(run_id) = opts.run.as_deref() {
        let purged = store.purge_run(run_id).with_context(|| format!("purge run tree {run_id}"))?;
        ensure!(purged, "no run provenance tree for {run_id}");
        info!(run_id = %run_id, "run provenance purged by operator decision");
    } else if let Some(model) = opts.weight.as_deref() {
        let purged = store.purge_weight(model).with_context(|| format!("purge weight {model}"))?;
        ensure!(purged, "no cached weight for {model}");
        info!(model = %model, "weight purged by operator decision");
    } else {
        anyhow::bail!("pass --run or --weight to purge");
    }
    Ok(())
}

fn open_store(data_dir: &Path) -> Result<StorageStore> {
    let path = db_path(data_dir);
    StorageStore::open(&path).with_context(|| format!("open storage db {}", path.display()))
}
