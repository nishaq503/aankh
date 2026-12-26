use std::path::Path;
use std::path::PathBuf;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use clap::Args;
use clap::Subcommand;
use tracing::info;

use aankh_core::hub_state::HubState;
use aankh_core::hub_state::RoleMappingEntry;
use aankh_core::hub_state::db_path;
use aankh_protocol::SourceSpec;

#[derive(Debug, Args)]
pub struct LabOptions {
    #[command(subcommand)]
    pub lab: LabCommand,
}

#[derive(Debug, Subcommand)]
pub enum LabCommand {
    #[command(about = "Show the tier set and role mappings")]
    Show(ShowOptions),
    #[command(about = "Add a model role tier")]
    AddTier(TierOptions),
    #[command(about = "Remove a model role tier and its mappings")]
    RemoveTier(TierOptions),
    #[command(
        about = "Replace the ordered model list for a role; each model is `name`, `name=footprint_bytes`, or `name@registry/repo[:tag[:quant]][=footprint_bytes]`"
    )]
    SetMapping(SetMappingOptions),
    #[command(about = "Add an old-to-new role migration applied whenever a role is resolved")]
    Migrate(MigrateOptions),
    #[command(about = "Remove a role migration")]
    Unmigrate(UnmigrateOptions),
}

#[derive(Debug, Args)]
pub struct ShowOptions {
    #[arg(long, default_value = "/var/lib/aankh")]
    pub data_dir: PathBuf,
}

#[derive(Debug, Args)]
pub struct TierOptions {
    pub tier: String,
    #[arg(long, default_value = "/var/lib/aankh")]
    pub data_dir: PathBuf,
}

#[derive(Debug, Args)]
pub struct SetMappingOptions {
    pub role: String,
    pub models: Vec<String>,
    #[arg(long, default_value = "/var/lib/aankh")]
    pub data_dir: PathBuf,
}

#[derive(Debug, Args)]
pub struct MigrateOptions {
    #[arg(long)]
    pub from: String,
    #[arg(long)]
    pub to: String,
    #[arg(long, default_value = "/var/lib/aankh")]
    pub data_dir: PathBuf,
}

#[derive(Debug, Args)]
pub struct UnmigrateOptions {
    #[arg(long)]
    pub from: String,
    #[arg(long, default_value = "/var/lib/aankh")]
    pub data_dir: PathBuf,
}

pub fn cmd(options: &LabOptions) -> Result<()> {
    match &options.lab {
        LabCommand::Show(opts) => show(opts),
        LabCommand::AddTier(opts) => {
            let state = open(&opts.data_dir)?;
            state.add_tier(&opts.tier).with_context(|| format!("add tier {}", opts.tier))?;
            info!(tier = %opts.tier, "lab tier added");
            Ok(())
        }
        LabCommand::RemoveTier(opts) => {
            let state = open(&opts.data_dir)?;
            let removed = state.remove_tier(&opts.tier).with_context(|| format!("remove tier {}", opts.tier))?;
            ensure!(removed, "no such tier: {}", opts.tier);
            info!(tier = %opts.tier, "lab tier removed");
            Ok(())
        }
        LabCommand::SetMapping(opts) => {
            let entries = parse_models(&opts.models)?;
            let state = open(&opts.data_dir)?;
            state
                .set_role_mapping(&opts.role, &entries)
                .with_context(|| format!("set mapping for role {}", opts.role))?;
            info!(role = %opts.role, models = entries.len(), "lab role mapping set");
            Ok(())
        }
        LabCommand::Migrate(opts) => {
            let state = open(&opts.data_dir)?;
            state
                .add_role_migration(&opts.from, &opts.to)
                .with_context(|| format!("add role migration {} -> {}", opts.from, opts.to))?;
            info!(from = %opts.from, to = %opts.to, "lab role migration added");
            Ok(())
        }
        LabCommand::Unmigrate(opts) => {
            let state = open(&opts.data_dir)?;
            let removed = state
                .remove_role_migration(&opts.from)
                .with_context(|| format!("remove role migration {}", opts.from))?;
            ensure!(removed, "no such role migration: {}", opts.from);
            info!(from = %opts.from, "lab role migration removed");
            Ok(())
        }
    }
}

fn show(opts: &ShowOptions) -> Result<()> {
    let state = open(&opts.data_dir)?;
    let tiers = state.tiers().context("read tiers")?;
    let migrations = state.role_migrations().context("read role migrations")?;
    if tiers.is_empty() && migrations.is_empty() {
        info!(path = %db_path(&opts.data_dir).display(), "lab config is empty");
        return Ok(());
    }
    for tier in &tiers {
        info!(tier = %tier, "lab tier");
    }
    for (role, entries) in state.all_role_mappings().context("read role mappings")? {
        for entry in &entries {
            info!(role = %role, model = %entry.model, footprint_bytes = ?entry.footprint_bytes, source = ?entry.source, "lab role mapping");
        }
    }
    for (from, to) in &migrations {
        info!(from = %from, to = %to, "lab role migration");
    }
    Ok(())
}

fn open(data_dir: &Path) -> Result<HubState> {
    let path = db_path(data_dir);
    HubState::open(&path).with_context(|| format!("open hub state db {}", path.display()))
}

fn parse_models(models: &[String]) -> Result<Vec<RoleMappingEntry>> {
    models.iter().map(|model| parse_model_entry(model)).collect()
}

fn parse_model_entry(model: &str) -> Result<RoleMappingEntry> {
    let (name_part, footprint) = match model.split_once('=') {
        Some((name_part, footprint)) => (name_part, Some(footprint)),
        None => (model, None),
    };
    let (name, source) = match name_part.split_once('@') {
        Some((name, source)) => (name, Some(parse_source(source)?)),
        None => (name_part, None),
    };
    let name = name.trim();
    ensure!(!name.is_empty(), "model name is empty in {model}");
    let footprint_bytes = match footprint {
        Some(footprint) => Some(
            footprint
                .trim()
                .parse::<u64>()
                .with_context(|| format!("footprint bytes must be a non-negative integer: {footprint}"))?,
        ),
        None => None,
    };
    Ok(RoleMappingEntry {
        model: name.to_owned(),
        footprint_bytes,
        source,
    })
}

fn parse_source(source: &str) -> Result<SourceSpec> {
    let (registry, rest) = source
        .split_once('/')
        .with_context(|| format!("source must be registry/repo[:tag[:quant]]: {source}"))?;
    ensure!(!registry.trim().is_empty(), "source registry is empty in {source}");
    let mut parts = rest.split(':');
    let repo = parts.next().context("source repo is missing")?.trim();
    ensure!(!repo.is_empty(), "source repo is empty in {source}");
    let tag = parts.next().map(str::trim).filter(|part| !part.is_empty());
    let quant = parts.next().map(str::trim).filter(|part| !part.is_empty());
    ensure!(parts.next().is_none(), "source carries too many ':' parts in {source}");
    Ok(SourceSpec {
        registry: registry.trim().to_owned(),
        repo: repo.to_owned(),
        tag: tag.map(str::to_owned),
        quant: quant.map(str::to_owned),
    })
}
