use std::path::Path;
use std::path::PathBuf;
use std::process::Command;

use anyhow::Context;
use anyhow::Result;
use anyhow::bail;
use clap::Args;
use tracing::info;

use aankh_core::identity::NodeKey;

pub const SERVICE_USER: &str = "aankh";
pub const ETC_DIR: &str = "/etc/aankh";
pub const DATA_DIR: &str = "/var/lib/aankh";
pub const CONFIG_FILE: &str = "/etc/aankh/aankh.toml";
pub const ENV_FILE: &str = "/etc/aankh/aankh.env";
pub const KEY_FILE: &str = "/var/lib/aankh/node-key";

#[cfg(target_os = "linux")]
const UNIT_FILE: &str = "/etc/systemd/system/aankhd.service";
#[cfg(target_os = "macos")]
const UNIT_FILE: &str = "/Library/LaunchDaemons/com.aankh.aankhd.plist";
#[cfg(target_os = "macos")]
const PLIST_LABEL: &str = "com.aankh.aankhd";

const ENV_FILE_TEMPLATE: &str = "# aankh secrets: one KEY=VALUE per line; read by aankhd at startup (mode 0600).\n";

const ID_BINARIES: &[&str] = &["/usr/bin/id", "/bin/id"];

#[cfg(target_os = "linux")]
const USERADD_BINARIES: &[&str] = &["/usr/sbin/useradd", "/sbin/useradd", "/usr/bin/useradd"];
#[cfg(target_os = "linux")]
const USERMOD_BINARIES: &[&str] = &["/usr/sbin/usermod", "/sbin/usermod", "/usr/bin/usermod"];
#[cfg(target_os = "linux")]
const SYSTEMCTL_BINARIES: &[&str] = &["/usr/bin/systemctl", "/bin/systemctl"];

#[cfg(target_os = "macos")]
const SYSADMINCTL_BINARIES: &[&str] = &["/usr/sbin/sysadminctl"];
#[cfg(target_os = "macos")]
const LAUNCHCTL_BINARIES: &[&str] = &["/bin/launchctl", "/usr/bin/launchctl"];

#[derive(Debug, Args)]
pub struct Options {
    #[arg(long)]
    pub storage: String,
    #[arg(long, value_name = "PATH")]
    pub import_key: Option<PathBuf>,
}

struct Layout {
    config_file: PathBuf,
    env_file: PathBuf,
    key_file: PathBuf,
    unit_file: PathBuf,
    exe: PathBuf,
}

impl Layout {
    fn system(exe: PathBuf) -> Self {
        Self {
            config_file: PathBuf::from(CONFIG_FILE),
            env_file: PathBuf::from(ENV_FILE),
            key_file: PathBuf::from(KEY_FILE),
            unit_file: PathBuf::from(UNIT_FILE),
            exe,
        }
    }

    #[cfg(test)]
    fn staged(root: &Path, exe: PathBuf) -> Self {
        Self {
            config_file: root.join("etc/aankh/aankh.toml"),
            env_file: root.join("etc/aankh/aankh.env"),
            key_file: root.join("var/lib/aankh/node-key"),
            unit_file: root.join(UNIT_FILE.trim_start_matches('/')),
            exe,
        }
    }
}

pub fn cmd(args: &Options) -> Result<()> {
    install_with(&args.storage, || {
        let exe = std::env::current_exe().context("locate the aankhd executable")?;
        let layout = Layout::system(exe);
        ensure_system_user()?;
        #[cfg(target_os = "linux")]
        ensure_gpu_groups()?;
        ensure_dirs()?;
        write_service_files(&layout, &args.storage, args.import_key.as_deref())?;
        chown_service_files()?;
        activate()?;
        info!(storage = %args.storage, "aankhd service installed and started");
        Ok(())
    })
}

fn install_with(storage: &str, install: impl FnOnce() -> Result<()>) -> Result<()> {
    validate_storage(storage)?;
    install()
}

fn validate_storage(address: &str) -> Result<()> {
    let target = aankh_core::wire::tls::parse_address(address).context("invalid storage address")?;
    let (authority, _) = address
        .strip_prefix("wss://")
        .context("storage address must use wss")?
        .split_once('#')
        .context("storage address has no pinned key")?;
    if authority != target.authority {
        bail!("storage address must not contain a path");
    }
    aankh_core::wire::tls::validate_authority(target.authority).context("invalid storage address")
}

fn user_exists() -> Result<bool> {
    Command::new(command_path(ID_BINARIES)?)
        .arg("-u")
        .arg(SERVICE_USER)
        .output()
        .context("run id -u aankh")
        .map(|output| output.status.success())
}

#[cfg(target_os = "linux")]
fn ensure_system_user() -> Result<()> {
    if user_exists()? {
        return Ok(());
    }
    run_command(
        command_path(USERADD_BINARIES)?,
        &[
            "--system",
            "--comment",
            "aankh daemon",
            "--home-dir",
            DATA_DIR,
            "--shell",
            "/usr/sbin/nologin",
            SERVICE_USER,
        ],
    )
    .context("create the aankh system user (service install requires root)")
}

#[cfg(target_os = "linux")]
fn ensure_gpu_groups() -> Result<()> {
    let mut groups = Vec::new();
    for name in ["video", "render"] {
        if nix::unistd::Group::from_name(name).with_context(|| format!("look up {name} group"))?.is_some() {
            groups.push(name);
        }
    }
    if !groups.is_empty() {
        run_command(command_path(USERMOD_BINARIES)?, &["--append", "--groups", &groups.join(","), SERVICE_USER])
            .context("grant the aankh user GPU group access")?;
    }
    Ok(())
}

#[cfg(target_os = "macos")]
fn ensure_system_user() -> Result<()> {
    if user_exists()? {
        return Ok(());
    }
    let password = random_hex(16)?;
    run_command(
        command_path(SYSADMINCTL_BINARIES)?,
        &[
            "-adduser",
            SERVICE_USER,
            "-full",
            "aankh daemon",
            "-shell",
            "/usr/bin/false",
            "-home",
            DATA_DIR,
            "-password",
            &password,
        ],
    )
    .context("create the aankh user (service install requires root)")
}

#[cfg(target_os = "macos")]
fn random_hex(bytes: usize) -> Result<String> {
    use std::io::Read;
    let mut buffer = vec![0u8; bytes];
    let mut file = std::fs::File::open("/dev/urandom").context("open /dev/urandom")?;
    file.read_exact(&mut buffer).context("read /dev/urandom")?;
    Ok(aankh_core::identity::hex(&buffer))
}

fn ensure_dirs() -> Result<()> {
    for (dir, mode) in [(ETC_DIR, 0o755), (DATA_DIR, 0o750)] {
        let created = std::fs::create_dir_all(dir);
        created.with_context(|| format!("create directory {dir}"))?;
        set_mode(Path::new(dir), mode)?;
    }
    Ok(())
}

fn write_service_files(layout: &Layout, storage: &str, import_key: Option<&Path>) -> Result<()> {
    write_if_absent(&layout.config_file, &render_config(storage), 0o644)?;
    write_if_absent(&layout.env_file, ENV_FILE_TEMPLATE, 0o600)?;
    ensure_key(&layout.key_file, import_key)?;
    write_unit(layout)?;
    Ok(())
}

fn chown_service_files() -> Result<()> {
    let user = nix::unistd::User::from_name(SERVICE_USER)
        .context("look up service user")?
        .context("service user does not exist")?;
    #[cfg(target_os = "linux")]
    let group = Some(user.gid);
    #[cfg(target_os = "macos")]
    let group = None;
    for path in [ENV_FILE, KEY_FILE, DATA_DIR] {
        let file = open_owned_path(Path::new(path))?;
        nix::unistd::fchown(&file, Some(user.uid), group).with_context(|| format!("set ownership of {path}"))?;
    }
    Ok(())
}

fn write_if_absent(path: &Path, contents: &str, mode: u32) -> Result<()> {
    if path.exists() {
        info!(path = %path.display(), "keeping existing file");
        return Ok(());
    }
    ensure_parent(path)?;
    std::fs::write(path, contents).with_context(|| format!("write {}", path.display()))?;
    set_mode(path, mode)
}

fn ensure_key(path: &Path, import_key: Option<&Path>) -> Result<()> {
    if path.exists() {
        let key = NodeKey::load(path).with_context(|| format!("load existing node key {}", path.display()))?;
        info!(public_key = %key.public_hex(), "node key already present");
        return Ok(());
    }
    ensure_parent(path)?;
    if let Some(source) = import_key {
        let imported = NodeKey::load(source).with_context(|| format!("load imported node key {}", source.display()))?;
        imported.save(path).with_context(|| format!("write node key {}", path.display()))?;
        info!(public_key = %imported.public_hex(), source = %source.display(), "imported node key");
    } else {
        let generated = NodeKey::generate();
        generated.save(path).with_context(|| format!("write node key {}", path.display()))?;
        info!(public_key = %generated.public_hex(), "generated node key");
    }
    Ok(())
}

fn write_unit(layout: &Layout) -> Result<()> {
    #[cfg(target_os = "linux")]
    write_replace(&layout.unit_file, &render_unit(&layout.exe), 0o644)?;
    #[cfg(target_os = "macos")]
    write_replace(&layout.unit_file, &render_plist(&layout.exe), 0o644)?;
    Ok(())
}

fn write_replace(path: &Path, contents: &str, mode: u32) -> Result<()> {
    ensure_parent(path)?;
    std::fs::write(path, contents).with_context(|| format!("write {}", path.display()))?;
    set_mode(path, mode)
}

fn ensure_parent(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).with_context(|| format!("create directory {}", parent.display()))?;
    }
    Ok(())
}

fn set_mode(path: &Path, mode: u32) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).with_context(|| format!("set mode of {}", path.display()))
}

fn open_owned_path(path: &Path) -> Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(nix::libc::O_NOFOLLOW)
        .open(path)
        .with_context(|| format!("open {} without following symlinks", path.display()))
}

fn run_command(program: &str, args: &[&str]) -> Result<()> {
    let joined = args.join(" ");
    let status = Command::new(program).args(args).status().with_context(|| format!("run {program} {joined}"))?;
    if !status.success() {
        bail!("{program} {joined} exited with {status}");
    }
    Ok(())
}

fn command_path(candidates: &'static [&'static str]) -> Result<&'static str> {
    for candidate in candidates {
        if Path::new(candidate).exists() {
            return Ok(*candidate);
        }
    }
    bail!("none of the candidate binaries exist: {}", candidates.join(", "))
}

fn render_config(storage: &str) -> String {
    format!("# Managed by `aankhd service install`; changes apply on restart.\n[node]\nstorage = {storage:?}\n")
}

#[cfg(target_os = "linux")]
fn render_unit(exe: &Path) -> String {
    format!(
        r#"[Unit]
Description=aankh node daemon
After=network-online.target
Wants=network-online.target

[Service]
ExecStart="{exe}" run
User={user}
Group={user}
WorkingDirectory={data_dir}
Restart=on-failure
RestartSec=5
NoNewPrivileges=true

[Install]
WantedBy=multi-user.target
"#,
        exe = exe.display(),
        user = SERVICE_USER,
        data_dir = DATA_DIR
    )
}

#[cfg(target_os = "macos")]
fn render_plist(exe: &Path) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>{label}</string>
	<key>ProgramArguments</key>
	<array>
		<string>{exe}</string>
		<string>run</string>
	</array>
	<key>UserName</key>
	<string>{user}</string>
	<key>WorkingDirectory</key>
	<string>{data_dir}</string>
	<key>RunAtLoad</key>
	<true/>
	<key>KeepAlive</key>
	<dict>
		<key>SuccessfulExit</key>
		<false/>
	</dict>
</dict>
</plist>
"#,
        label = PLIST_LABEL,
        exe = xml_escape(&exe.display().to_string()),
        user = SERVICE_USER,
        data_dir = DATA_DIR
    )
}

#[cfg(target_os = "macos")]
fn xml_escape(text: &str) -> String {
    text.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

#[cfg(target_os = "linux")]
fn activate() -> Result<()> {
    let systemctl = command_path(SYSTEMCTL_BINARIES)?;
    run_command(systemctl, &["daemon-reload"])?;
    run_command(systemctl, &["enable", "--now", "aankhd.service"])?;
    Ok(())
}

#[cfg(target_os = "macos")]
fn activate() -> Result<()> {
    let launchctl = command_path(LAUNCHCTL_BINARIES)?;
    let bootout_target = format!("system/{PLIST_LABEL}");
    let _ = Command::new(launchctl).args(["bootout", &bootout_target]).status();
    run_command(launchctl, &["bootstrap", "system", UNIT_FILE])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    const TEST_EXE: &str = "/usr/local/bin/aankhd";

    fn scratch_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("aankhd-install-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let created = std::fs::create_dir_all(&dir);
        assert!(created.is_ok(), "create {}: {created:?}", dir.display());
        dir
    }

    fn staged_layout(root: &Path) -> Layout {
        Layout::staged(root, PathBuf::from(TEST_EXE))
    }

    fn mode_of(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        let metadata = std::fs::metadata(path);
        assert!(metadata.is_ok(), "stat {}: {metadata:?}", path.display());
        let Ok(metadata) = metadata else { return 0 };
        metadata.permissions().mode() & 0o777
    }

    fn read_string(path: &Path) -> String {
        let contents = std::fs::read_to_string(path);
        assert!(contents.is_ok(), "read {}: {contents:?}", path.display());
        contents.unwrap_or_default()
    }

    #[test]
    fn file_phase_writes_config_env_key_and_unit() {
        let root = scratch_dir("file-phase");
        let layout = staged_layout(&root);
        let installed = write_service_files(&layout, "ws://storage.internal:8420", None);
        assert!(installed.is_ok(), "{installed:?}");

        let loaded = aankh_core::config::load(&layout.config_file);
        assert!(loaded.is_ok(), "{loaded:?}");
        let Ok(config) = loaded else { return };
        assert_eq!(config.node.storage, "ws://storage.internal:8420");

        assert_eq!(mode_of(&layout.env_file), 0o600);
        assert_eq!(mode_of(&layout.key_file), 0o600);

        let key = NodeKey::load(&layout.key_file);
        assert!(key.is_ok(), "{key:?}");
        let Ok(key) = key else { return };
        assert_eq!(key.public_hex().len(), aankh_protocol::PUBLIC_KEY_BYTES * 2);

        let unit = read_string(&layout.unit_file);
        assert_ne!(unit, "");
    }

    #[test]
    fn reinstall_preserves_existing_config_key_and_env() {
        let root = scratch_dir("reinstall");
        let layout = staged_layout(&root);
        let first = write_service_files(&layout, "ws://first:8420", None);
        assert!(first.is_ok(), "{first:?}");
        let key_bytes = std::fs::read(&layout.key_file);
        assert!(key_bytes.is_ok(), "{key_bytes:?}");
        let key_bytes = key_bytes.unwrap_or_default();
        let env_before = read_string(&layout.env_file);

        let second = write_service_files(&layout, "ws://second:8420", None);
        assert!(second.is_ok(), "{second:?}");

        let loaded = aankh_core::config::load(&layout.config_file);
        assert!(loaded.is_ok(), "{loaded:?}");
        let Ok(config) = loaded else { return };
        assert_eq!(config.node.storage, "ws://first:8420");

        let key_after = std::fs::read(&layout.key_file);
        assert!(key_after.is_ok(), "{key_after:?}");
        assert_eq!(key_after.unwrap_or_default(), key_bytes);
        assert_eq!(read_string(&layout.env_file), env_before);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn render_unit_carries_service_directives() {
        let unit = render_unit(Path::new(TEST_EXE));
        let exec_line = format!("ExecStart=\"{TEST_EXE}\" run");
        for expected in [
            "[Unit]",
            "Description=aankh node daemon",
            "After=network-online.target",
            exec_line.as_str(),
            "User=aankh",
            "Group=aankh",
            "WorkingDirectory=/var/lib/aankh",
            "Restart=on-failure",
            "NoNewPrivileges=true",
            "WantedBy=multi-user.target",
        ] {
            assert!(unit.contains(expected), "unit missing {expected:?}: {unit}");
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn render_plist_carries_launchd_keys() {
        let plist = render_plist(Path::new(TEST_EXE));
        let exe_line = format!("<string>{TEST_EXE}</string>");
        for expected in [
            "<key>Label</key>",
            "<string>com.aankh.aankhd</string>",
            "<key>ProgramArguments</key>",
            exe_line.as_str(),
            "<key>UserName</key>",
            "<string>aankh</string>",
            "<key>RunAtLoad</key>",
            "<key>KeepAlive</key>",
            "<key>SuccessfulExit</key>",
        ] {
            assert!(plist.contains(expected), "plist missing {expected:?}: {plist}");
        }
    }

    #[test]
    fn cli_accepts_service_install_with_storage() {
        let parsed = crate::Cli::try_parse_from(["aankhd", "service", "install", "--storage", "ws://hub.internal:8420"]);
        assert!(parsed.is_ok(), "{parsed:?}");
        let Ok(cli) = parsed else { return };
        let selected = match cli.command {
            crate::Command::Service {
                service: crate::ServiceCommand::Install(args),
            } => Some(args.storage),
            _ => None,
        };
        assert_eq!(selected.as_deref(), Some("ws://hub.internal:8420"));
    }

    #[test]
    fn invalid_storage_is_rejected_before_service_changes() {
        let key = "a".repeat(64);
        for address in [
            "ws://storage:8420".to_owned(),
            "wss://storage:8420".to_owned(),
            "wss://storage:8420#bad-key".to_owned(),
            format!("wss://storage:0#{key}"),
            format!("wss://storage:65536#{key}"),
            format!("wss://storage:+8420#{key}"),
            format!("wss://:8420#{key}"),
            format!("wss://user@storage:8420#{key}"),
            format!("wss://storage/path:8420#{key}"),
            format!("wss://storage:8420/path#{key}"),
            format!("wss://storage:8420?query#{key}"),
            format!("wss://[not-ip]:8420#{key}"),
            format!("wss://999.999.999.999:8420#{key}"),
            format!("wss://::1:8420#{key}"),
        ] {
            let changed = std::cell::Cell::new(false);
            let result = install_with(&address, || {
                changed.set(true);
                Ok(())
            });
            assert!(result.is_err(), "accepted {address}");
            assert!(!changed.get(), "changed the machine for {address}");
        }
    }

    #[test]
    fn storage_accepts_pinned_dns_and_ip_addresses() {
        let key = "a".repeat(64);
        for host in ["storage.internal", "node_name.local", "127.0.0.1", "[::1]"] {
            let address = format!("wss://{host}:8420#{key}");
            assert!(validate_storage(&address).is_ok(), "rejected {address}");
        }
    }

    #[test]
    fn cli_rejects_install_without_storage() {
        let parsed = crate::Cli::try_parse_from(["aankhd", "service", "install"]);
        assert!(parsed.is_err());
    }

    #[test]
    fn ownership_open_rejects_symlink_targets() {
        use std::os::unix::fs::symlink;
        let root = scratch_dir("ownership-symlink");
        let target = root.join("target");
        let link = root.join("link");
        assert!(std::fs::write(&target, b"protected").is_ok());
        assert!(symlink(&target, &link).is_ok());
        assert!(open_owned_path(&link).is_err());
        assert!(open_owned_path(&target).is_ok());
    }

    #[test]
    fn import_key_installs_an_existing_node_key() {
        let root = scratch_dir("import-key");
        let layout = staged_layout(&root);
        let source = root.join("source-node-key");
        let generated = NodeKey::generate();
        let saved = generated.save(&source);
        assert!(saved.is_ok(), "{saved:?}");

        let installed = write_service_files(&layout, "ws://storage.internal:8420", Some(&source));
        assert!(installed.is_ok(), "{installed:?}");

        let imported = NodeKey::load(&layout.key_file);
        assert!(imported.is_ok(), "{imported:?}");
        let Ok(imported) = imported else { return };
        assert_eq!(imported.public_hex(), generated.public_hex());
        assert_eq!(mode_of(&layout.key_file), 0o600);
    }
}
