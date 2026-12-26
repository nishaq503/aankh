use std::net::TcpStream;
use std::path::PathBuf;
use std::process::Command;
use std::process::Stdio;
use std::time::Duration;
use std::time::Instant;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;

use aankh_core::hub_state::HubState;
use aankh_core::hub_state::db_path;
use aankh_core::identity::NodeKey;
use aankh_core::run::DecisionKind;
use aankh_core::run::DecisionState;
use aankh_core::run::Resolution;

const AANKHD_BIN: &str = env!("CARGO_BIN_EXE_aankhd");
const WAIT_TIMEOUT: Duration = Duration::from_secs(15);

fn scratch_dir(name: &str) -> Result<PathBuf> {
    let dir = std::env::temp_dir().join(format!("aankhd-cli-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
    Ok(dir)
}

fn free_port() -> Result<u16> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").context("bind probe port")?;
    let port = listener.local_addr().context("probe address")?.port();
    drop(listener);
    Ok(port)
}

struct HubRig {
    data_dir: PathBuf,
    hub_key_path: PathBuf,
    config_path: PathBuf,
    port: u16,
    daemon: std::process::Child,
}

impl HubRig {
    fn start(name: &str) -> Result<Self> {
        let root = scratch_dir(name)?;
        let data_dir = root.join("var/lib/aankh");
        std::fs::create_dir_all(&data_dir).context("create data dir")?;
        let hub_key_path = root.join("node-key");
        let hub_key = NodeKey::generate();
        hub_key.save(&hub_key_path).context("save hub key")?;
        let port = free_port()?;
        let claim = aankh_core::promotion::HubClaim {
            node_id: hub_key.node_id(),
            address: format!("ws://127.0.0.1:{port}"),
            epoch: 1,
        };
        aankh_core::promotion::save_claim(&data_dir, &claim).context("write the hub claim")?;
        let config_path = root.join("aankh.toml");
        let config = format!("[node]\nstorage = \"ws://storage.internal:8420\"\nname = \"hub-rig\"\n\n[hub]\nbind = \"127.0.0.1:{port}\"\n");
        std::fs::write(&config_path, config).context("write config")?;
        let daemon = Command::new(AANKHD_BIN)
            .args([
                "run",
                "--config",
                config_path.to_str().context("config path is not valid UTF-8")?,
                "--key-file",
                hub_key_path.to_str().context("key path is not valid UTF-8")?,
                "--data-dir",
                data_dir.to_str().context("data dir is not valid UTF-8")?,
                "--env-file",
                root.join("aankh.env").to_str().context("env path is not valid UTF-8")?,
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .context("spawn aankhd run")?;
        let rig = Self {
            data_dir,
            hub_key_path,
            config_path,
            port,
            daemon,
        };
        rig.wait_listening()?;
        Ok(rig)
    }

    fn wait_listening(&self) -> Result<()> {
        let deadline = Instant::now() + WAIT_TIMEOUT;
        while Instant::now() < deadline {
            if TcpStream::connect(("127.0.0.1", self.port)).is_ok() {
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        anyhow::bail!("aankhd never listened on port {}", self.port)
    }

    fn hub_address(&self) -> String {
        format!("ws://127.0.0.1:{}", self.port)
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(AANKHD_BIN);
        command
            .args(args)
            .arg("--hub")
            .arg(self.hub_address())
            .arg("--key-file")
            .arg(&self.hub_key_path)
            .arg("--config")
            .arg(&self.config_path);
        command
    }

    fn roster_output(&self) -> Result<String> {
        let output = Command::new(AANKHD_BIN)
            .args(["roster", "--data-dir"])
            .arg(&self.data_dir)
            .output()
            .context("run roster")?;
        let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
        text.push_str(&String::from_utf8_lossy(&output.stderr));
        if !output.status.success() {
            anyhow::bail!("roster failed ({}): {text}", output.status);
        }
        Ok(text)
    }

    fn lab(&self, args: &[&str]) -> Result<String> {
        let output = Command::new(AANKHD_BIN)
            .args(args)
            .arg("--data-dir")
            .arg(&self.data_dir)
            .output()
            .context("run lab")?;
        let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
        text.push_str(&String::from_utf8_lossy(&output.stderr));
        if !output.status.success() {
            anyhow::bail!("lab {args:?} failed ({}): {text}", output.status);
        }
        Ok(text)
    }
}

impl Drop for HubRig {
    fn drop(&mut self) {
        let _ = self.daemon.kill();
        let _ = self.daemon.wait();
    }
}

#[test]
fn admit_revoke_roster_roundtrip() -> Result<()> {
    let rig = HubRig::start("roundtrip")?;
    let newcomer = NodeKey::generate();
    let newcomer_id = newcomer.node_id();

    let status = rig
        .command(&["admit", "--public-key", &newcomer.public_hex(), "--name", "rig-2", "--tags", "gpu,cuda"])
        .status()
        .context("run admit")?;
    ensure!(status.success(), "admit failed: {status}");

    let listing = rig.roster_output()?;
    ensure!(listing.contains(&newcomer_id), "roster missing the admitted node: {listing}");

    let status = rig.command(&["revoke", "--node-id", &newcomer_id]).status().context("run revoke")?;
    ensure!(status.success(), "revoke failed: {status}");

    let listing = rig.roster_output()?;
    ensure!(!listing.contains(&newcomer_id), "roster still lists the revoked node: {listing}");
    Ok(())
}

#[test]
fn admit_against_a_dead_hub_fails() -> Result<()> {
    let root = scratch_dir("dead-hub")?;
    let hub_key_path = root.join("node-key");
    NodeKey::generate().save(&hub_key_path).context("save key")?;
    let port = free_port()?;
    let outsider = NodeKey::generate();
    let status = Command::new(AANKHD_BIN)
        .args([
            "admit",
            "--public-key",
            &outsider.public_hex(),
            "--hub",
            &format!("ws://127.0.0.1:{port}"),
            "--key-file",
        ])
        .arg(&hub_key_path)
        .status()
        .context("run admit")?;
    ensure!(!status.success(), "admit against a dead hub must fail");
    Ok(())
}

#[test]
fn hub_registry_holds_self_admission() -> Result<()> {
    let rig = HubRig::start("registry")?;
    let hub_key = NodeKey::load(&rig.hub_key_path).context("load hub key")?;
    let hub_id = hub_key.node_id();
    let path = db_path(&rig.data_dir);
    let deadline = Instant::now() + WAIT_TIMEOUT;
    let mut admitted = false;
    while Instant::now() < deadline && !admitted {
        if let Ok(state) = HubState::open(&path) {
            admitted = state
                .registry_entries()
                .is_ok_and(|entries| entries.iter().any(|entry| entry.node_id == hub_id));
        }
        if !admitted {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    ensure!(admitted, "hub registry never held the self-admission");
    Ok(())
}

#[test]
fn lab_config_cli_round_trip() -> Result<()> {
    let rig = HubRig::start("lab")?;
    rig.lab(&["lab", "add-tier", "orchestrator"])?;
    rig.lab(&["lab", "set-mapping", "orchestrator", "qwen3:32b=68719476736", "llama3:70b"])?;
    let output = rig.lab(&["lab", "show"])?;
    ensure!(output.contains("orchestrator"), "show missing the tier: {output}");
    ensure!(output.contains("qwen3:32b"), "show missing the model: {output}");
    ensure!(output.contains("68719476736"), "show missing the footprint: {output}");
    let data_dir = rig.data_dir.to_str().context("data dir is not valid UTF-8")?;
    let status = Command::new(AANKHD_BIN)
        .args(["lab", "set-mapping", "ghost", "some-model", "--data-dir", data_dir])
        .status()
        .context("run lab set-mapping")?;
    ensure!(!status.success(), "mapping for an unknown tier must fail");
    rig.lab(&["lab", "migrate", "--from", "orchestrator", "--to", "heavy"])?;
    let output = rig.lab(&["lab", "show"])?;
    ensure!(output.contains("role migration"), "show missing the migration: {output}");
    ensure!(output.contains("heavy"), "show missing the migration target: {output}");
    rig.lab(&["lab", "unmigrate", "--from", "orchestrator"])?;
    let output = rig.lab(&["lab", "show"])?;
    ensure!(!output.contains("role migration"), "migration survived removal: {output}");
    let status = Command::new(AANKHD_BIN)
        .args(["lab", "unmigrate", "--from", "ghost", "--data-dir", data_dir])
        .status()
        .context("run unmigrate of a missing migration")?;
    ensure!(!status.success(), "unmigrating a missing migration must fail");
    rig.lab(&["lab", "remove-tier", "orchestrator"])?;
    let output = rig.lab(&["lab", "show"])?;
    ensure!(!output.contains("orchestrator"), "tier survived removal: {output}");
    Ok(())
}

#[test]
fn hitl_cli_round_trip() -> Result<()> {
    let rig = HubRig::start("hitl")?;
    let state = HubState::open(&db_path(&rig.data_dir)).context("open hub state")?;
    let gate_id = state.open_decision("run-x", Some("step-x"), DecisionKind::Gate, "approve?")?;
    let request_id = state.open_decision("run-y", None, DecisionKind::Request, "which model?")?;
    let listed = rig.lab(&["hitl", "list"])?;
    ensure!(listed.contains(&gate_id) && listed.contains(&request_id), "list missing decisions: {listed}");
    ensure!(listed.contains("gate") && listed.contains("request"), "list missing kinds: {listed}");
    let filtered = rig.lab(&["hitl", "list", "--run", "run-x"])?;
    ensure!(filtered.contains(&gate_id) && !filtered.contains(&request_id), "run filter leaked: {filtered}");
    let shown = rig.lab(&["hitl", "show", &gate_id])?;
    ensure!(shown.contains("approve?"), "show missing prompt: {shown}");
    let reframed = rig.lab(&["hitl", "reframe", &request_id, "--note", "think again"])?;
    ensure!(reframed.contains("note recorded"), "reframe failed: {reframed}");
    let shown = rig.lab(&["hitl", "show", &request_id])?;
    ensure!(shown.contains("operator") && shown.contains("think again"), "show missing exchange: {shown}");
    let resolved = rig.lab(&["hitl", "resolve", &gate_id, "--choice", "approve", "--note", "ship it"])?;
    ensure!(resolved.contains("resolved"), "resolve failed: {resolved}");
    let decision = state.decision(&gate_id)?.context("decision vanished")?;
    ensure!(
        decision.state == DecisionState::Resolved && decision.resolution == Some(Resolution::Approve),
        "decision ended {:?}",
        decision.state
    );
    ensure!(state.exchanges(&gate_id)?.len() == 1, "resolve note was not recorded");
    let data_dir = rig.data_dir.to_str().context("data dir is not valid UTF-8")?;
    let status = Command::new(AANKHD_BIN)
        .args(["hitl", "resolve", &request_id, "--choice", "approve", "--data-dir", data_dir])
        .status()
        .context("run mismatched resolve")?;
    ensure!(!status.success(), "approve must not resolve a request decision");
    let status = Command::new(AANKHD_BIN)
        .args(["hitl", "resolve", &gate_id, "--choice", "approve", "--data-dir", data_dir])
        .status()
        .context("run double resolve")?;
    ensure!(!status.success(), "resolving a closed decision must fail");
    let recovery_id = state.open_decision("run-z", Some("step-z"), DecisionKind::Recovery, "recover?")?;
    let status = Command::new(AANKHD_BIN)
        .args([
            "hitl",
            "resolve",
            &recovery_id,
            "--choice",
            "rerun",
            "--model",
            "m",
            "--role",
            "r",
            "--data-dir",
            data_dir,
        ])
        .status()
        .context("run combined role and model resolve")?;
    ensure!(!status.success(), "role and model must not combine");
    let role_resolved = rig.lab(&["hitl", "resolve", &recovery_id, "--choice", "rerun", "--role", "r"])?;
    ensure!(role_resolved.contains("resolved"), "role resolve failed: {role_resolved}");
    let recovery = state.decision(&recovery_id)?.context("recovery decision vanished")?;
    ensure!(recovery.role.as_deref() == Some("r"), "role was not recorded: {:?}", recovery.role);
    Ok(())
}

fn workflow_output(args: &[&str], data_dir: &std::path::Path) -> Result<String> {
    let output = Command::new(AANKHD_BIN)
        .args(args)
        .arg("--data-dir")
        .arg(data_dir)
        .output()
        .context("run workflow command")?;
    let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
    text.push_str(&String::from_utf8_lossy(&output.stderr));
    if !output.status.success() {
        anyhow::bail!("workflow {args:?} failed ({}): {text}", output.status);
    }
    Ok(text)
}

#[test]
fn workflow_start_and_list_round_trip() -> Result<()> {
    let root = scratch_dir("workflow")?;
    let data_dir = root.join("var/lib/aankh");
    std::fs::create_dir_all(&data_dir).context("create data dir")?;
    let state = HubState::open(&db_path(&data_dir)).context("open hub state")?;
    let definition = serde_json::json!({
        "step": [
            { "id": "build", "kind": "inference", "prompt": "Build it." },
            { "id": "ship", "kind": "inference", "prompt": "Ship it." }
        ],
        "edge": [{ "from": "build", "to": "ship" }]
    });
    let text = definition.to_string();
    state.save_workflow_def("demo-flow", &text).context("save definition")?;
    let listed = workflow_output(&["workflow", "list"], &data_dir)?;
    ensure!(listed.contains("demo-flow"), "list missing definition: {listed}");
    let started = workflow_output(&["workflow", "start", "--saved", "demo-flow"], &data_dir)?;
    ensure!(started.contains("workflow submitted"), "start --saved failed: {started}");
    let run_id = state.latest_run_id().context("read latest run")?.context("no run recorded")?;
    let run = state.load_run(&run_id).context("load run")?.context("run vanished")?;
    ensure!(run.steps.len() == 2, "run steps: {}", run.steps.len());
    let path = root.join("flow.json");
    std::fs::write(&path, &text).context("write definition file")?;
    let path_text = path.to_str().context("path is not valid UTF-8")?;
    let started = workflow_output(&["workflow", "start", path_text], &data_dir)?;
    ensure!(started.contains("workflow submitted"), "start from file failed: {started}");
    let status = Command::new(AANKHD_BIN)
        .args(["workflow", "start", "--saved", "ghost", "--data-dir"])
        .arg(&data_dir)
        .status()
        .context("run ghost start")?;
    ensure!(!status.success(), "unknown saved name must fail");
    let status = Command::new(AANKHD_BIN)
        .args(["workflow", "start", "--data-dir"])
        .arg(&data_dir)
        .status()
        .context("run sourceless start")?;
    ensure!(!status.success(), "start without a source must fail");
    Ok(())
}
