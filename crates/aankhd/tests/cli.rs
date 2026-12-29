use std::net::TcpStream;
use std::os::unix::fs::PermissionsExt;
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
use aankh_core::wire::tls;
use aankh_protocol::Role;
use aankh_protocol::RosterEntry;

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

fn wait_until(mut condition: impl FnMut() -> bool, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if condition() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    false
}

fn wait_port(port: u16) -> Result<()> {
    ensure!(
        wait_until(|| TcpStream::connect(("127.0.0.1", port)).is_ok(), WAIT_TIMEOUT),
        "aankhd never listened on port {port}"
    );
    Ok(())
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
            address: tls::format_address(&format!("127.0.0.1:{port}"), &hub_key.public_hex()),
            epoch: 1,
        };
        aankh_core::promotion::save_claim(&data_dir, &claim).context("write the hub claim")?;
        {
            let store = aankh_core::wire::storage::StorageStore::open(&aankh_core::wire::storage::db_path(&data_dir))?;
            store.set_roster(&[roster_entry(&hub_key, "hub-rig")])?;
            store.set_hub_record(&aankh_protocol::HubRecord {
                node_id: hub_key.node_id(),
                address: claim.address.clone(),
                epoch: claim.epoch,
            })?;
        }
        let config_path = root.join("aankh.toml");
        let storage_port = loop {
            let candidate = free_port()?;
            if candidate != port {
                break candidate;
            }
        };
        let storage = tls::format_address(&format!("127.0.0.1:{storage_port}"), &hub_key.public_hex());
        let config = format!(
            "[node]\nstorage = \"{storage}\"\nname = \"hub-rig\"\n\n[hub]\nbind = \"127.0.0.1:{port}\"\n\n[storage]\nbind = \"127.0.0.1:{storage_port}\"\n"
        );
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

    fn hub_address(&self) -> Result<String> {
        let key = NodeKey::load(&self.hub_key_path).context("load hub key")?;
        Ok(tls::format_address(&format!("127.0.0.1:{}", self.port), &key.public_hex()))
    }

    fn command(&self, args: &[&str]) -> Result<Command> {
        let mut command = Command::new(AANKHD_BIN);
        command
            .args(args)
            .arg("--hub")
            .arg(self.hub_address()?)
            .arg("--key-file")
            .arg(&self.hub_key_path)
            .arg("--config")
            .arg(&self.config_path);
        Ok(command)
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
        .command(&[
            "admit",
            "--public-key",
            &newcomer.public_hex(),
            "--name",
            "rig-2",
            "--tags",
            "gpu,cuda",
            "--operator",
        ])?
        .status()
        .context("run admit")?;
    ensure!(status.success(), "admit failed: {status}");

    let listing = rig.roster_output()?;
    ensure!(listing.contains(&newcomer_id), "roster missing the admitted node: {listing}");
    let roster = aankh_core::roster::RosterStore::open(&aankh_core::roster::db_path(&rig.data_dir)).context("open roster")?;
    ensure!(roster.role(&newcomer_id)? == Some(Role::Operator), "--operator must record the operator role");

    let status = rig.command(&["revoke", "--node-id", &newcomer_id])?.status().context("run revoke")?;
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
            &tls::format_address(&format!("127.0.0.1:{port}"), &outsider.public_hex()),
            "--key-file",
        ])
        .arg(&hub_key_path)
        .status()
        .context("run admit")?;
    ensure!(!status.success(), "admit against a dead hub must fail");
    Ok(())
}

#[test]
fn admit_rejects_a_malformed_node_address() -> Result<()> {
    let rig = HubRig::start("bad-address")?;
    let newcomer = NodeKey::generate();
    let newcomer_id = newcomer.node_id();
    let status = rig
        .command(&["admit", "--public-key", &newcomer.public_hex(), "--address", "not-an-address"])?
        .status()
        .context("run admit")?;
    ensure!(!status.success(), "admit with a malformed --address must fail");
    let listing = rig.roster_output()?;
    ensure!(!listing.contains(&newcomer_id), "the malformed admission must not reach the roster: {listing}");
    Ok(())
}

#[test]
fn keygen_writes_a_private_key_and_refuses_overwrite() -> Result<()> {
    let root = scratch_dir("keygen")?;
    let key_path = root.join("node-key");
    let key_arg = key_path.to_str().context("key path is not valid UTF-8")?;
    let output = Command::new(AANKHD_BIN)
        .args(["keygen", "--key-file", key_arg])
        .output()
        .context("run keygen")?;
    ensure!(output.status.success(), "keygen failed: {}", String::from_utf8_lossy(&output.stderr));
    let text = format!("{}{}", String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
    let key = NodeKey::load(&key_path).context("load the generated key")?;
    ensure!(text.contains(&key.public_hex()), "keygen output missing the public key: {text}");
    let mode = std::fs::metadata(&key_path).context("stat the key file")?.permissions().mode() & 0o777;
    ensure!(mode == 0o600, "key file mode is {mode:o}, want 600");
    let second = Command::new(AANKHD_BIN)
        .args(["keygen", "--key-file", key_arg])
        .output()
        .context("run keygen twice")?;
    ensure!(!second.status.success(), "keygen must refuse to overwrite an existing key");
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

fn roster_entry(key: &NodeKey, name: &str) -> RosterEntry {
    RosterEntry {
        node_id: key.node_id(),
        public_key: key.public_hex(),
        name: Some(name.to_owned()),
        tags: vec![],
        role: Role::Operator,
        address: None,
    }
}

struct DaemonGuard(Option<std::process::Child>);

impl Drop for DaemonGuard {
    fn drop(&mut self) {
        if let Some(child) = self.0.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn promote_cli_moves_the_hub_capability() -> Result<()> {
    use std::sync::Arc;

    use aankh_core::promotion::HubClaim;
    use aankh_core::promotion::load_claim;
    use aankh_core::promotion::save_claim;
    use aankh_core::roster::RosterStore;
    use aankh_core::wire::storage;
    use aankh_protocol::HubRecord;
    use tokio::net::TcpListener;

    let root = scratch_dir("promote")?;
    let storage_dir = root.join("storage");
    std::fs::create_dir_all(&storage_dir).context("create storage dir")?;
    let store = Arc::new(storage::StorageStore::open(&storage::db_path(&storage_dir)).context("open storage")?);
    let old_key = NodeKey::generate();
    let candidate_key = NodeKey::generate();
    let old_port = free_port().context("free port for the old hub")?;
    let candidate_port = free_port().context("free port for the candidate")?;
    let storage_key = NodeKey::generate();
    let (storage_port, storage_task) = {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.context("bind storage")?;
        let port = listener.local_addr().context("storage port")?.port();
        let store_task = {
            let store = Arc::clone(&store);
            let key = storage_key.clone();
            tokio::spawn(async move {
                let _ = storage::serve(listener, store, &key).await;
            })
        };
        (port, store_task)
    };
    let storage_address = tls::format_address(&format!("127.0.0.1:{storage_port}"), &storage_key.public_hex());
    let old_address = tls::format_address(&format!("127.0.0.1:{old_port}"), &old_key.public_hex());
    store.set_hub_ids([old_key.node_id(), candidate_key.node_id()]);
    store
        .set_roster(&[roster_entry(&old_key, "old-hub"), roster_entry(&candidate_key, "candidate")])
        .context("seed roster")?;
    store
        .set_hub_record(&HubRecord {
            node_id: old_key.node_id(),
            address: old_address.clone(),
            epoch: 1,
        })
        .context("seed hub record")?;

    let old_data = root.join("old/var/lib/aankh");
    std::fs::create_dir_all(&old_data).context("create old data dir")?;
    let old_key_path = root.join("old/node-key");
    old_key.save(&old_key_path).context("save old key")?;
    {
        let roster = RosterStore::open(&aankh_core::roster::db_path(&old_data)).context("open old roster")?;
        roster.admit(&roster_entry(&old_key, "old-hub")).context("admit old hub")?;
        roster.admit(&roster_entry(&candidate_key, "candidate")).context("admit candidate")?;
    }
    {
        let hub_state = HubState::open(&db_path(&old_data)).context("open old hub state")?;
        hub_state
            .record_admission(&roster_entry(&old_key, "old-hub"))
            .context("record old hub admission")?;
        hub_state
            .record_admission(&roster_entry(&candidate_key, "candidate"))
            .context("record candidate admission")?;
    }
    save_claim(
        &old_data,
        &HubClaim {
            node_id: old_key.node_id(),
            address: old_address.clone(),
            epoch: 1,
        },
    )
    .context("save old claim")?;
    let old_config = root.join("old/aankh.toml");
    std::fs::write(
        &old_config,
        format!("[node]\nstorage = \"{storage_address}\"\nname = \"old-hub\"\n\n[hub]\nbind = \"127.0.0.1:{old_port}\"\n"),
    )
    .context("write old config")?;
    let old_daemon = DaemonGuard(Some(
        Command::new(AANKHD_BIN)
            .args([
                "run",
                "--config",
                old_config.to_str().context("old config path")?,
                "--key-file",
                old_key_path.to_str().context("old key path")?,
                "--data-dir",
                old_data.to_str().context("old data path")?,
                "--env-file",
                root.join("old/aankh.env").to_str().context("old env path")?,
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .context("spawn old hub daemon")?,
    ));
    let deadline = Instant::now() + WAIT_TIMEOUT;
    while Instant::now() < deadline && TcpStream::connect(("127.0.0.1", old_port)).is_err() {
        std::thread::sleep(Duration::from_millis(25));
    }
    ensure!(TcpStream::connect(("127.0.0.1", old_port)).is_ok(), "the old hub never started listening");

    let candidate_data = root.join("candidate/var/lib/aankh");
    std::fs::create_dir_all(&candidate_data).context("create candidate data dir")?;
    let candidate_key_path = root.join("candidate/node-key");
    candidate_key.save(&candidate_key_path).context("save candidate key")?;
    let candidate_config = root.join("candidate/aankh.toml");
    std::fs::write(
        &candidate_config,
        format!("[node]\nstorage = \"{storage_address}\"\nname = \"candidate\"\n\n[hub]\nbind = \"127.0.0.1:{candidate_port}\"\n"),
    )
    .context("write candidate config")?;
    let output = Command::new(AANKHD_BIN)
        .args([
            "promote",
            "--old-hub",
            &old_address,
            "--storage",
            &storage_address,
            "--config",
            candidate_config.to_str().context("candidate config path")?,
            "--key-file",
            candidate_key_path.to_str().context("candidate key path")?,
            "--data-dir",
            candidate_data.to_str().context("candidate data path")?,
        ])
        .output()
        .context("run promote")?;
    let mut detail = String::from_utf8_lossy(&output.stdout).into_owned();
    detail.push_str(&String::from_utf8_lossy(&output.stderr));
    ensure!(output.status.success(), "promote must succeed: {detail}");

    let claim = load_claim(&candidate_data)
        .context("read candidate claim")?
        .context("the candidate never claimed the hub capability")?;
    ensure!(
        claim.node_id == candidate_key.node_id(),
        "the claim must belong to the candidate: {}",
        claim.node_id
    );
    ensure!(claim.epoch == 2, "the direct handoff must bump the epoch: {}", claim.epoch);
    ensure!(
        claim.address == tls::format_address(&format!("127.0.0.1:{candidate_port}"), &candidate_key.public_hex()),
        "the claim must carry the wire address derived from the hub bind: {}",
        claim.address
    );
    let candidate_roster = RosterStore::open(&aankh_core::roster::db_path(&candidate_data)).context("open candidate roster")?;
    ensure!(
        candidate_roster
            .entries()
            .context("read candidate roster")?
            .iter()
            .any(|entry| entry.node_id == old_key.node_id()),
        "the handoff snapshot must restore the acquired roster"
    );
    let record = store.hub_record().context("read hub record")?.context("the hub record vanished")?;
    ensure!(
        record.node_id == candidate_key.node_id() && record.epoch == 2 && record.address == claim.address,
        "the current-hub record must point at the candidate: {record:?}"
    );

    let deadline = Instant::now() + WAIT_TIMEOUT;
    let mut demoted = false;
    while Instant::now() < deadline && !demoted {
        demoted = load_claim(&old_data).context("read old claim")?.is_none();
        if !demoted {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    ensure!(demoted, "the old hub was never demoted");
    let deadline = Instant::now() + WAIT_TIMEOUT;
    let mut stopped = false;
    while Instant::now() < deadline && !stopped {
        stopped = TcpStream::connect(("127.0.0.1", old_port)).is_err();
        if !stopped {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    ensure!(stopped, "the old hub wire must stop serving after demotion");

    drop(old_daemon);
    storage_task.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn manual_join_persists_the_hub_address_and_registers() -> Result<()> {
    use std::sync::Arc;

    use aankh_core::wire::storage;
    use tokio::net::TcpListener;

    let rig = HubRig::start("manual-join")?;
    let hub_address = rig.hub_address()?;
    let root = scratch_dir("manual-join-node")?;
    let node_key_path = root.join("node-key");
    let node_key = NodeKey::generate();
    node_key.save(&node_key_path).context("save node key")?;

    let status = rig
        .command(&["admit", "--public-key", &node_key.public_hex(), "--name", "joiner"])?
        .status()
        .context("run admit")?;
    ensure!(status.success(), "admit failed: {status}");

    let storage_dir = root.join("storage");
    std::fs::create_dir_all(&storage_dir).context("create storage dir")?;
    let storage_key = NodeKey::generate();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.context("bind storage")?;
    let storage_port = listener.local_addr().context("storage port")?.port();
    let storage_address = tls::format_address(&format!("127.0.0.1:{storage_port}"), &storage_key.public_hex());
    let storage_store = Arc::new(storage::StorageStore::open(&storage::db_path(&storage_dir)).context("open storage")?);
    let storage_task = {
        let storage_key = storage_key.clone();
        tokio::spawn(async move {
            let _ = storage::serve(listener, storage_store, &storage_key).await;
        })
    };

    let config_path = root.join("aankh.toml");
    std::fs::write(&config_path, format!("[node]\nstorage = \"{storage_address}\"\nname = \"joiner\"\n")).context("write node config")?;

    let status = Command::new(AANKHD_BIN)
        .args([
            "join",
            "--hub",
            &hub_address,
            "--config",
            config_path.to_str().context("config path")?,
            "--key-file",
            node_key_path.to_str().context("key path")?,
        ])
        .status()
        .context("run join")?;
    ensure!(
        status.success(),
        "manual join must register against the explicit hub address with empty discovery: {status}"
    );

    let text = std::fs::read_to_string(&config_path).context("read node config")?;
    ensure!(
        text.contains(&format!("hub = \"{hub_address}\"")),
        "the hub address must be persisted into aankh.toml: {text}"
    );
    let loaded = aankh_core::config::load(&config_path).context("reload the rewritten config")?;
    ensure!(
        loaded.node.hub.as_deref() == Some(hub_address.as_str()),
        "the persisted hub address must parse back: {:?}",
        loaded.node.hub
    );

    storage_task.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn discover_after_session_overwrites_a_manually_joined_address() -> Result<()> {
    use std::sync::Arc;

    use aankh_core::promotion::HubClaim;
    use aankh_core::promotion::epoch_path;
    use aankh_core::promotion::read_last_epoch;
    use aankh_core::promotion::save_claim;
    use aankh_core::roster::RosterStore;
    use aankh_core::wire::storage;
    use aankh_protocol::HubRecord;
    use tokio::net::TcpListener;

    let root = scratch_dir("self-heal")?;
    let storage_dir = root.join("storage");
    std::fs::create_dir_all(&storage_dir).context("create storage dir")?;
    let store = Arc::new(storage::StorageStore::open(&storage::db_path(&storage_dir)).context("open storage")?);
    let old_key = NodeKey::generate();
    let new_key = NodeKey::generate();
    let node_key = NodeKey::generate();
    let old_port = free_port().context("free port for the old hub")?;
    let new_port = free_port().context("free port for the new hub")?;
    let storage_key = NodeKey::generate();
    let (storage_address, storage_task) = {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.context("bind storage")?;
        let port = listener.local_addr().context("storage port")?.port();
        let serve_key = storage_key.clone();
        let serve_store = Arc::clone(&store);
        let task = tokio::spawn(async move {
            let _ = storage::serve(listener, serve_store, &serve_key).await;
        });
        (tls::format_address(&format!("127.0.0.1:{port}"), &storage_key.public_hex()), task)
    };
    let old_address = tls::format_address(&format!("127.0.0.1:{old_port}"), &old_key.public_hex());
    let new_address = tls::format_address(&format!("127.0.0.1:{new_port}"), &new_key.public_hex());
    store.set_hub_ids([old_key.node_id(), new_key.node_id()]);
    store
        .set_roster(&[
            roster_entry(&old_key, "old-hub"),
            roster_entry(&new_key, "new-hub"),
            roster_entry(&node_key, "joiner"),
        ])
        .context("seed storage roster")?;

    let old_data = root.join("old/var/lib/aankh");
    std::fs::create_dir_all(&old_data).context("create old data dir")?;
    let old_key_path = root.join("old/node-key");
    old_key.save(&old_key_path).context("save old key")?;
    {
        let roster = RosterStore::open(&aankh_core::roster::db_path(&old_data)).context("open old roster")?;
        roster.admit(&roster_entry(&old_key, "old-hub")).context("admit old hub")?;
        roster.admit(&roster_entry(&node_key, "joiner")).context("admit joiner")?;
        roster
            .admit(&roster_entry(&new_key, "new-hub"))
            .context("admit the promotion candidate to the old hub")?;
    }
    {
        let hub_state = HubState::open(&db_path(&old_data)).context("open old hub state")?;
        hub_state
            .record_admission(&roster_entry(&old_key, "old-hub"))
            .context("record old hub admission")?;
        hub_state
            .record_admission(&roster_entry(&new_key, "new-hub"))
            .context("record the promotion candidate on the old hub")?;
        hub_state
            .record_admission(&roster_entry(&node_key, "joiner"))
            .context("record joiner admission")?;
    }
    save_claim(
        &old_data,
        &HubClaim {
            node_id: old_key.node_id(),
            address: old_address.clone(),
            epoch: 1,
        },
    )
    .context("save old claim")?;
    let old_config = root.join("old/aankh.toml");
    std::fs::write(
        &old_config,
        format!("[node]\nstorage = \"{storage_address}\"\nname = \"old-hub\"\n\n[hub]\nbind = \"127.0.0.1:{old_port}\"\n"),
    )
    .context("write old config")?;
    store
        .set_hub_record(&HubRecord {
            node_id: old_key.node_id(),
            address: old_address.clone(),
            epoch: 1,
        })
        .context("seed hub record")?;
    let old_daemon = DaemonGuard(Some(
        Command::new(AANKHD_BIN)
            .args([
                "run",
                "--config",
                old_config.to_str().context("old config path")?,
                "--key-file",
                old_key_path.to_str().context("old key path")?,
                "--data-dir",
                old_data.to_str().context("old data path")?,
                "--env-file",
                root.join("old/aankh.env").to_str().context("old env path")?,
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .context("spawn old hub daemon")?,
    ));
    wait_port(old_port)?;

    let new_data = root.join("new/var/lib/aankh");
    std::fs::create_dir_all(&new_data).context("create new data dir")?;
    let new_key_path = root.join("new/node-key");
    new_key.save(&new_key_path).context("save new key")?;
    {
        let roster = RosterStore::open(&aankh_core::roster::db_path(&new_data)).context("open new roster")?;
        roster.admit(&roster_entry(&new_key, "new-hub")).context("admit new hub")?;
        roster.admit(&roster_entry(&node_key, "joiner")).context("admit joiner to the new hub")?;
    }
    {
        let hub_state = HubState::open(&db_path(&new_data)).context("open new hub state")?;
        hub_state
            .record_admission(&roster_entry(&new_key, "new-hub"))
            .context("record new hub admission")?;
        hub_state
            .record_admission(&roster_entry(&node_key, "joiner"))
            .context("record joiner admission on the new hub")?;
    }
    save_claim(
        &new_data,
        &HubClaim {
            node_id: new_key.node_id(),
            address: new_address.clone(),
            epoch: 2,
        },
    )
    .context("save new claim")?;
    let new_config = root.join("new/aankh.toml");
    std::fs::write(
        &new_config,
        format!("[node]\nstorage = \"{storage_address}\"\nname = \"new-hub\"\n\n[hub]\nbind = \"127.0.0.1:{new_port}\"\n"),
    )
    .context("write new config")?;
    let new_daemon = DaemonGuard(Some(
        Command::new(AANKHD_BIN)
            .args([
                "run",
                "--config",
                new_config.to_str().context("new config path")?,
                "--key-file",
                new_key_path.to_str().context("new key path")?,
                "--data-dir",
                new_data.to_str().context("new data path")?,
                "--env-file",
                root.join("new/aankh.env").to_str().context("new env path")?,
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .context("spawn new hub daemon")?,
    ));

    let node_data = root.join("node/var/lib/aankh");
    std::fs::create_dir_all(&node_data).context("create node data dir")?;
    let node_key_path = root.join("node/node-key");
    node_key.save(&node_key_path).context("save node key")?;
    let node_config = root.join("node/aankh.toml");
    std::fs::write(&node_config, format!("[node]\nstorage = \"{storage_address}\"\nname = \"joiner\"\n")).context("write node config")?;

    let status = Command::new(AANKHD_BIN)
        .args([
            "join",
            "--hub",
            &old_address,
            "--config",
            node_config.to_str().context("node config path")?,
            "--key-file",
            node_key_path.to_str().context("node key path")?,
        ])
        .status()
        .context("run manual join")?;
    ensure!(status.success(), "manual join against the old hub must succeed: {status}");

    let node_daemon = DaemonGuard(Some(
        Command::new(AANKHD_BIN)
            .args([
                "run",
                "--config",
                node_config.to_str().context("node config path")?,
                "--key-file",
                node_key_path.to_str().context("node key path")?,
                "--data-dir",
                node_data.to_str().context("node data path")?,
                "--env-file",
                root.join("node/aankh.env").to_str().context("node env path")?,
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .context("spawn node daemon")?,
    ));

    let epoch_file = epoch_path(&node_data);
    ensure!(
        wait_until(|| read_last_epoch(&epoch_file).unwrap_or(0) == 1, WAIT_TIMEOUT),
        "the node never established its first session with the manually joined hub"
    );

    store
        .set_hub_record(&HubRecord {
            node_id: new_key.node_id(),
            address: new_address.clone(),
            epoch: 2,
        })
        .context("move the current-hub record to the promoted hub")?;

    ensure!(
        wait_until(|| read_last_epoch(&epoch_file).unwrap_or(0) == 2, WAIT_TIMEOUT),
        "the node never re-registered against the promoted hub after storage discovery redirected it"
    );

    let text = std::fs::read_to_string(&node_config).context("read node config")?;
    ensure!(
        text.contains(&format!("hub = \"{old_address}\"")),
        "the self-heal is in-memory only; the stale explicit address must remain on disk: {text}"
    );

    drop(node_daemon);
    drop(new_daemon);
    drop(old_daemon);
    storage_task.abort();
    Ok(())
}
