use std::path::PathBuf;

use anyhow::Context;
use anyhow::Result;
use clap::Args;
use tracing::info;

use aankh_core::identity::NodeKey;

#[derive(Debug, Args)]
pub struct KeygenOptions {
    #[arg(long)]
    pub key_file: PathBuf,
}

pub fn cmd(opts: &KeygenOptions) -> Result<()> {
    let key = NodeKey::generate();
    key.save(&opts.key_file)
        .with_context(|| format!("write node key {}", opts.key_file.display()))?;
    info!(public_key = %key.public_hex(), "generated node key");
    Ok(())
}
