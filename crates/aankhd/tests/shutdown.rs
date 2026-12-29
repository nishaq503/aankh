use std::net::TcpStream;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::process::Stdio;
use std::time::Duration;
use std::time::Instant;

use anyhow::Context;
use anyhow::Result;
use nix::sys::signal::Signal;
use nix::unistd::Pid;

const AANKHD_BIN: &str = env!("CARGO_BIN_EXE_aankhd");
const EXIT_WINDOW: Duration = Duration::from_secs(10);

fn scratch_dir(name: &str) -> Result<PathBuf> {
    let dir = std::env::temp_dir().join(format!("aankh-shutdown-{name}-{}", std::process::id()));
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

fn wait_listening(port: u16) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline && TcpStream::connect(("127.0.0.1", port)).is_err() {
        std::thread::sleep(Duration::from_millis(25));
    }
    anyhow::ensure!(TcpStream::connect(("127.0.0.1", port)).is_ok(), "the daemon never listened on {port}");
    Ok(())
}

fn spawn_daemon(root: &Path, config: &Path, key: &Path, data_dir: &Path) -> Result<std::process::Child> {
    Command::new(AANKHD_BIN)
        .args([
            "run",
            "--config",
            config.to_str().context("config path is not valid UTF-8")?,
            "--key-file",
            key.to_str().context("key path is not valid UTF-8")?,
            "--data-dir",
            data_dir.to_str().context("data dir is not valid UTF-8")?,
            "--env-file",
            root.join("aankh.env").to_str().context("env path is not valid UTF-8")?,
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .context("spawn aankhd run")
}

fn send_sigterm(daemon: &std::process::Child) -> Result<()> {
    let pid = i32::try_from(daemon.id()).context("daemon pid out of i32 range")?;
    nix::sys::signal::kill(Pid::from_raw(pid), Signal::SIGTERM).context("send SIGTERM")?;
    Ok(())
}

fn await_exit(mut daemon: std::process::Child) -> Result<()> {
    let deadline = Instant::now() + EXIT_WINDOW;
    let mut exited = false;
    while Instant::now() < deadline {
        match daemon.try_wait().context("wait on daemon")? {
            Some(_) => {
                exited = true;
                break;
            }
            None => std::thread::sleep(Duration::from_millis(100)),
        }
    }
    if !exited {
        let _ = daemon.kill();
        let _ = daemon.wait();
    }
    anyhow::ensure!(exited, "the daemon ignored SIGTERM for {EXIT_WINDOW:?} (issue #34)");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn serving_hub_daemon_exits_on_sigterm() -> Result<()> {
    use aankh_core::identity::NodeKey;
    use aankh_core::promotion::HubClaim;
    use aankh_core::promotion::save_claim;
    use aankh_core::roster::RosterStore;
    use aankh_core::wire::storage;
    use aankh_core::wire::tls;
    use aankh_protocol::HubRecord;
    use aankh_protocol::Role;
    use aankh_protocol::RosterEntry;
    use tokio::net::TcpListener;

    let root = scratch_dir("serving")?;
    let storage_dir = root.join("storage");
    std::fs::create_dir_all(&storage_dir).context("create storage dir")?;
    let store = std::sync::Arc::new(storage::StorageStore::open(&storage::db_path(&storage_dir)).context("open storage")?);
    let key = NodeKey::generate();
    let hub_port = free_port().context("free port for the hub")?;
    let hub_address = tls::format_address(&format!("127.0.0.1:{hub_port}"), &key.public_hex());
    let storage_key = NodeKey::generate();
    store.set_hub_ids([key.node_id()]);
    let (storage_port, storage_task) = {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.context("bind storage")?;
        let port = listener.local_addr().context("storage port")?.port();
        let store_task = {
            let store = std::sync::Arc::clone(&store);
            let serve_key = storage_key.clone();
            tokio::spawn(async move {
                let _ = storage::serve(listener, store, &serve_key).await;
            })
        };
        (port, store_task)
    };
    let entry = RosterEntry {
        node_id: key.node_id(),
        public_key: key.public_hex(),
        name: Some("serving-hub".to_owned()),
        tags: Vec::new(),
        role: Role::Operator,
        address: None,
    };
    store.set_roster(std::slice::from_ref(&entry)).context("seed roster")?;
    store
        .set_hub_record(&HubRecord {
            node_id: key.node_id(),
            address: hub_address.clone(),
            epoch: 1,
        })
        .context("seed hub record")?;

    let data_dir = root.join("var/lib/aankh");
    std::fs::create_dir_all(&data_dir).context("create data dir")?;
    let key_path = root.join("node-key");
    key.save(&key_path).context("save key")?;
    RosterStore::open(&aankh_core::roster::db_path(&data_dir))
        .context("open roster")?
        .admit(&entry)
        .context("admit hub")?;
    save_claim(
        &data_dir,
        &HubClaim {
            node_id: key.node_id(),
            address: hub_address,
            epoch: 1,
        },
    )
    .context("save claim")?;
    let config_path = root.join("aankh.toml");
    let storage_address = tls::format_address(&format!("127.0.0.1:{storage_port}"), &storage_key.public_hex());
    std::fs::write(
        &config_path,
        format!("[node]\nstorage = \"{storage_address}\"\nname = \"serving-hub\"\n\n[hub]\nbind = \"127.0.0.1:{hub_port}\"\n"),
    )
    .context("write config")?;

    let daemon = spawn_daemon(&root, &config_path, &key_path, &data_dir)?;
    wait_listening(hub_port)?;
    std::thread::sleep(Duration::from_secs(3));
    send_sigterm(&daemon)?;
    await_exit(daemon)?;
    storage_task.abort();
    Ok(())
}

#[test]
fn daemon_exits_on_sigterm_while_gpu_probe_hangs() -> Result<()> {
    use aankh_core::identity::NodeKey;

    let root = scratch_dir("hung-probe")?;
    let fake_bin = root.join("fakebin");
    std::fs::create_dir_all(&fake_bin).context("create fake bin dir")?;
    let fake_smi = fake_bin.join("nvidia-smi");
    std::fs::write(&fake_smi, "#!/bin/sh\nexec sleep 3600\n").context("write fake nvidia-smi")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake_smi, std::fs::Permissions::from_mode(0o755)).context("make fake nvidia-smi executable")?;
    }

    let data_dir = root.join("var/lib/aankh");
    std::fs::create_dir_all(&data_dir).context("create data dir")?;
    let key_path = root.join("node-key");
    NodeKey::generate().save(&key_path).context("save key")?;
    let config_path = root.join("aankh.toml");
    let storage_address = aankh_core::wire::tls::format_address("127.0.0.1:1", &NodeKey::generate().public_hex());
    std::fs::write(&config_path, format!("[node]\nstorage = \"{storage_address}\"\nname = \"hung-probe\"\n")).context("write config")?;

    let path = std::env::var("PATH").context("read PATH")?;
    let daemon = Command::new(AANKHD_BIN)
        .args([
            "run",
            "--config",
            config_path.to_str().context("config path is not valid UTF-8")?,
            "--key-file",
            key_path.to_str().context("key path is not valid UTF-8")?,
            "--data-dir",
            data_dir.to_str().context("data dir is not valid UTF-8")?,
            "--env-file",
            root.join("aankh.env").to_str().context("env path is not valid UTF-8")?,
        ])
        .env("PATH", format!("{}:{path}", fake_bin.display()))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .context("spawn aankhd run")?;
    std::thread::sleep(Duration::from_secs(3));
    send_sigterm(&daemon)?;
    await_exit(daemon)
}
