use std::path::Path;
use std::path::PathBuf;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use clap::Args;
use clap::Subcommand;
use tracing::info;

use aankh_core::hub_state::DecisionResolution;
use aankh_core::hub_state::HubState;
use aankh_core::hub_state::db_path;
use aankh_core::run::DecisionKind;
use aankh_core::run::DecisionState;
use aankh_core::run::ExchangeAuthor;
use aankh_core::run::Resolution;
use aankh_core::workflow::Workflow;

#[derive(Debug, Args)]
pub struct HitlOptions {
    #[command(subcommand)]
    pub hitl: HitlCommand,
}

#[derive(Debug, Subcommand)]
pub enum HitlCommand {
    #[command(about = "List open HITL decisions (run on the hub machine)")]
    List(ListOptions),
    #[command(about = "Show a HITL decision with its exchange thread")]
    Show(ShowOptions),
    #[command(about = "Resolve an open HITL decision (run on the hub machine)")]
    Resolve(ResolveOptions),
    #[command(about = "Reframe an open HITL decision back to the requesting agent with a note")]
    Reframe(ReframeOptions),
}

#[derive(Debug, Args)]
pub struct ListOptions {
    #[arg(long)]
    pub run: Option<String>,
    #[arg(long, default_value = "/var/lib/aankh")]
    pub data_dir: PathBuf,
}

#[derive(Debug, Args)]
pub struct ShowOptions {
    pub decision_id: String,
    #[arg(long, default_value = "/var/lib/aankh")]
    pub data_dir: PathBuf,
}

#[derive(Debug, Args)]
pub struct ResolveOptions {
    pub decision_id: String,
    #[arg(long)]
    pub choice: String,
    #[arg(long)]
    pub note: Option<String>,
    #[arg(long)]
    pub model: Option<String>,
    #[arg(long)]
    pub role: Option<String>,
    #[arg(long)]
    pub definition: Option<PathBuf>,
    #[arg(long, default_value = "/var/lib/aankh")]
    pub data_dir: PathBuf,
}

#[derive(Debug, Args)]
pub struct ReframeOptions {
    pub decision_id: String,
    #[arg(long)]
    pub note: String,
    #[arg(long, default_value = "/var/lib/aankh")]
    pub data_dir: PathBuf,
}

pub fn cmd(options: &HitlOptions) -> Result<()> {
    match &options.hitl {
        HitlCommand::List(opts) => list(opts),
        HitlCommand::Show(opts) => show(opts),
        HitlCommand::Resolve(opts) => resolve(opts),
        HitlCommand::Reframe(opts) => reframe(opts),
    }
}

fn list(opts: &ListOptions) -> Result<()> {
    let state = open(&opts.data_dir)?;
    let decisions = match &opts.run {
        Some(run_id) => state.open_decisions(run_id).context("list open decisions")?,
        None => state.all_open_decisions().context("list open decisions")?,
    };
    if decisions.is_empty() {
        info!("no open decisions");
    }
    for decision in decisions {
        info!(
            decision_id = %decision.decision_id,
            run_id = %decision.run_id,
            step_id = ?decision.step_id,
            kind = decision.kind.as_str(),
            prompt = %decision.prompt,
            created_ms = decision.created_ms,
            "decision"
        );
    }
    Ok(())
}

fn show(opts: &ShowOptions) -> Result<()> {
    let state = open(&opts.data_dir)?;
    let decision = state
        .decision(&opts.decision_id)
        .context("load decision")?
        .context(format!("no such decision: {}", opts.decision_id))?;
    info!(
        decision_id = %decision.decision_id,
        run_id = %decision.run_id,
        step_id = ?decision.step_id,
        kind = decision.kind.as_str(),
        state = decision.state.as_str(),
        prompt = %decision.prompt,
        resolution = ?decision.resolution.map(Resolution::as_str),
        note = ?decision.note,
        "decision"
    );
    for turn in state.exchanges(&opts.decision_id).context("load exchanges")? {
        info!(seq = turn.seq, author = turn.author.as_str(), text = %turn.text, created_ms = turn.created_ms, "exchange");
    }
    Ok(())
}

fn resolve(opts: &ResolveOptions) -> Result<()> {
    let state = open(&opts.data_dir)?;
    let decision = state
        .decision(&opts.decision_id)
        .context("load decision")?
        .context(format!("no such decision: {}", opts.decision_id))?;
    ensure!(decision.state == DecisionState::Open, "decision {} is not open", opts.decision_id);
    let resolution = Resolution::parse(&opts.choice).with_context(|| format!("unknown choice {}", opts.choice))?;
    ensure!(
        choice_allowed(decision.kind, resolution),
        "a {} decision does not accept choice {}",
        decision.kind.as_str(),
        opts.choice
    );
    ensure!(opts.model.is_none() || resolution == Resolution::Rerun, "--model applies only to re-run");
    ensure!(opts.role.is_none() || resolution == Resolution::Rerun, "--role applies only to re-run");
    ensure!(opts.role.is_none() || opts.model.is_none(), "--role and --model cannot combine");
    ensure!(resolution != Resolution::Edit || opts.definition.is_some(), "edit requires --definition");
    ensure!(
        resolution != Resolution::Answer || opts.note.as_deref().is_some_and(|note| !note.trim().is_empty()),
        "answer requires --note"
    );
    let edit_definition = match &opts.definition {
        Some(path) => {
            let text = std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
            let workflow: Workflow = serde_json::from_str(&text).with_context(|| format!("parse workflow definition {}", path.display()))?;
            workflow.validate().context("validate edited workflow definition")?;
            Some(serde_json::to_string(&workflow).context("serialize edited workflow definition")?)
        }
        None => None,
    };
    let resolution = DecisionResolution {
        resolution,
        note: opts.note.clone(),
        model: opts.model.clone(),
        role: opts.role.clone(),
        edit_definition,
    };
    let applied = state.resolve_decision(&opts.decision_id, &resolution).context("resolve decision")?;
    ensure!(applied, "decision {} was not open", opts.decision_id);
    info!(decision_id = %opts.decision_id, choice = opts.choice, "decision resolved; the hub engine applies it on its next tick");
    Ok(())
}

fn reframe(opts: &ReframeOptions) -> Result<()> {
    let state = open(&opts.data_dir)?;
    let decision = state
        .decision(&opts.decision_id)
        .context("load decision")?
        .context(format!("no such decision: {}", opts.decision_id))?;
    ensure!(decision.state == DecisionState::Open, "decision {} is not open", opts.decision_id);
    state
        .add_exchange(&opts.decision_id, ExchangeAuthor::Operator, &opts.note)
        .context("append reframe note")?;
    info!(decision_id = %opts.decision_id, "note recorded; the hub engine re-presents the decision on its next tick");
    Ok(())
}

fn choice_allowed(kind: DecisionKind, resolution: Resolution) -> bool {
    matches!(
        (kind, resolution),
        (
            DecisionKind::Recovery,
            Resolution::Cancel | Resolution::Rerun | Resolution::ForceProceed | Resolution::Edit
        ) | (DecisionKind::Gate, Resolution::Approve | Resolution::Reject)
            | (DecisionKind::Request, Resolution::Answer)
    )
}

fn open(data_dir: &Path) -> Result<HubState> {
    let path = db_path(data_dir);
    HubState::open(&path).with_context(|| format!("open hub state db {}", path.display()))
}
