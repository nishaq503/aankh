use std::path::Path;
use std::path::PathBuf;

use anyhow::Context;
use anyhow::Result;
use anyhow::bail;
use clap::Args;
use clap::Subcommand;
use tracing::info;

use aankh_core::hub_state::HubState;
use aankh_core::hub_state::db_path;
use aankh_core::run::RunState;
use aankh_core::run::StepOrigin;
use aankh_core::run::StepRecord;
use aankh_core::workflow::Workflow;

#[derive(Debug, Args)]
pub struct WorkflowOptions {
    #[command(subcommand)]
    pub workflow: WorkflowCommand,
}

#[derive(Debug, Subcommand)]
pub enum WorkflowCommand {
    #[command(about = "Validate and submit a workflow definition (JSON file, or --saved NAME) for execution on the hub")]
    Start(StartOptions),
    #[command(about = "List workflow definitions saved on the hub")]
    List(ListOptions),
    #[command(about = "Show a run's state, steps and loop budgets; defaults to the latest run")]
    Status(StatusOptions),
}

#[derive(Debug, Args)]
pub struct StartOptions {
    pub definition: Option<PathBuf>,
    #[arg(long)]
    pub saved: Option<String>,
    #[arg(long, default_value = "/var/lib/aankh")]
    pub data_dir: PathBuf,
}

#[derive(Debug, Args)]
pub struct ListOptions {
    #[arg(long, default_value = "/var/lib/aankh")]
    pub data_dir: PathBuf,
}

#[derive(Debug, Args)]
pub struct StatusOptions {
    pub run_id: Option<String>,
    #[arg(long, default_value = "/var/lib/aankh")]
    pub data_dir: PathBuf,
}

pub fn cmd(options: &WorkflowOptions) -> Result<()> {
    match &options.workflow {
        WorkflowCommand::Start(opts) => start(opts),
        WorkflowCommand::List(opts) => list(opts),
        WorkflowCommand::Status(opts) => status(opts),
    }
}

fn start(opts: &StartOptions) -> Result<()> {
    let state = open(&opts.data_dir)?;
    let (source, text) = match (&opts.definition, &opts.saved) {
        (Some(path), None) => (
            path.display().to_string(),
            std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?,
        ),
        (None, Some(name)) => (
            format!("saved definition {name}"),
            state
                .load_workflow_def(name)
                .context("load saved workflow definition")?
                .with_context(|| format!("no saved workflow named {name}"))?,
        ),
        _ => bail!("provide exactly one of a definition file or --saved NAME"),
    };
    let workflow: Workflow = serde_json::from_str(&text).with_context(|| format!("parse workflow definition {source}"))?;
    let classified = workflow.validate().context("validate workflow definition")?;
    let run_id = aankh_core::run::new_run_id();
    let definition = serde_json::to_string(&workflow).context("serialize workflow definition")?;
    let records: Vec<StepRecord> = classified.steps.iter().map(|step| StepRecord::new(&step.id, StepOrigin::Authored)).collect();
    let budgets = aankh_core::run::initial_budgets(&classified);
    state.insert_run(&run_id, &definition, RunState::Queued).context("insert run")?;
    state.insert_steps(&run_id, &records).context("insert run steps")?;
    state.save_budgets(&run_id, &budgets).context("save loop budgets")?;
    info!(run_id = %run_id, steps = records.len(), source = %source, "workflow submitted; the hub engine picks it up on its next tick");
    Ok(())
}

fn list(opts: &ListOptions) -> Result<()> {
    let state = open(&opts.data_dir)?;
    let defs = state.list_workflow_defs().context("list workflow definitions")?;
    if defs.is_empty() {
        info!("no workflow definitions saved yet");
    }
    for (name, updated_ms) in defs {
        info!(name = %name, updated_ms, "workflow definition");
    }
    Ok(())
}

fn status(opts: &StatusOptions) -> Result<()> {
    let state = open(&opts.data_dir)?;
    let run_id = match &opts.run_id {
        Some(run_id) => run_id.clone(),
        None => state.latest_run_id().context("read latest run id")?.context("no runs recorded yet")?,
    };
    let loaded = state.load_run(&run_id).context("load run")?.context(format!("no such run: {run_id}"))?;
    info!(run_id = %loaded.record.run_id, state = loaded.record.state.as_str(), created_ms = loaded.record.created_ms, "run");
    let mut steps = loaded.steps;
    steps.sort_by(|left, right| left.step_id.cmp(&right.step_id));
    for step in &steps {
        info!(
            step_id = %step.step_id,
            state = step.state.as_str(),
            attempts = step.attempts,
            iterations = step.iterations,
            port = ?step.port,
            node_id = ?step.node_id,
            queued_reason = ?step.queued_reason,
            "step"
        );
    }
    for (edge_index, remaining) in &loaded.budgets {
        info!(edge_index, remaining, "loop budget");
    }
    Ok(())
}

fn open(data_dir: &Path) -> Result<HubState> {
    let path = db_path(data_dir);
    HubState::open(&path).with_context(|| format!("open hub state db {}", path.display()))
}
