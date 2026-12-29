use std::path::Path;
use std::path::PathBuf;

use anyhow::Context;
use anyhow::Result;
use clap::Args;
use tracing::info;

use aankh_core::config;
use aankh_core::identity::NodeKey;
use aankh_core::wire;
use aankh_core::wire::node::NodeClientConfig;

#[derive(Debug, Args)]
pub struct JoinOptions {
    #[arg(long)]
    pub hub: String,
    #[arg(long, default_value = "/etc/aankh/aankh.toml")]
    pub config: PathBuf,
    #[arg(long, default_value = "/var/lib/aankh/node-key")]
    pub key_file: PathBuf,
}

pub async fn cmd(opts: &JoinOptions) -> Result<()> {
    wire::tls::parse_address(&opts.hub).context("parse the hub wire address")?;
    let node_key = NodeKey::load(&opts.key_file).with_context(|| format!("load node key {}", opts.key_file.display()))?;
    let loaded = config::load(&opts.config).with_context(|| format!("load {}", opts.config.display()))?;
    persist_hub_address(&opts.config, &opts.hub)?;
    let client = NodeClientConfig {
        hub_address: opts.hub.clone(),
        storage_address: Some(loaded.node.storage.clone()),
        node_key,
        name: loaded.node.name.clone(),
        tags: loaded.node.tags.clone(),
        weights: None,
        pressure: None,
    };
    let (epoch, roster_entries) = wire::node::register(&client, &opts.hub).await?;
    info!(
        hub = %opts.hub,
        epoch,
        roster_entries,
        config = %opts.config.display(),
        "manual join registered against the hub; the persisted address bypasses discovery until storage discovery redirects the node"
    );
    Ok(())
}
fn persist_hub_address(path: &Path, address: &str) -> Result<()> {
    let text = std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    let mut document: toml::Value = toml::from_str(&text).with_context(|| format!("parse {}", path.display()))?;
    let node = document
        .get_mut("node")
        .and_then(|node| node.as_table_mut())
        .context("the config is missing the [node] table")?;
    node.insert("hub".to_owned(), toml::Value::String(address.to_owned()));
    let text = toml::to_string(&document).with_context(|| format!("serialize {}", path.display()))?;
    std::fs::write(path, text).with_context(|| format!("write {}", path.display()))?;
    Ok(())
}
