# Multi-Platform & Multi-Registry Distribution Guide for `aankh`

To ship **`aankh`** (Tauri v2 + Dioxus Desktop Hub) and **`aankhd`** (Headless Worker Daemon) across **Linux, macOS, and Windows** with zero-friction installation via **`cargo`**, **`npx` / `npm`**, **`brew`**, **`scoop` / `winget`**, **Docker/GHCR**, and **shell/PowerShell installers**, split your release automation between `tauri-action` (for the desktop app) and `cargo-dist` + platform binary wrappers (for the worker daemon).

---

## 1. Cross-Platform Target Matrix

| Component                            | Linux                                                                                    | macOS                                                                       | Windows                                               |
| :----------------------------------- | :--------------------------------------------------------------------------------------- | :-------------------------------------------------------------------------- | :---------------------------------------------------- |
| **`aankhd`** _(Worker Daemon)_       | `x86_64-unknown-linux-gnu`<br>`aarch64-unknown-linux-gnu`<br>`x86_64-unknown-linux-musl` | `aarch64-apple-darwin` _(Apple Silicon)_<br>`x86_64-apple-darwin` _(Intel)_ | `x86_64-pc-windows-msvc`<br>`aarch64-pc-windows-msvc` |
| **`aankh-desktop`** _(Tauri v2 Hub)_ | `.deb`, `.rpm`, `.AppImage`<br>(`x86_64` & `aarch64`)                                    | `.dmg` (`universal-apple-darwin`<br>or `aarch64` + `x86_64`)                | `.msi` & NSIS `.exe`<br>(`x86_64-pc-windows-msvc`)    |

---

## 2. Registry & Package Manager Channels

| Channel                          | User Install Command                                                     | Packaging Mechanism                                                                                                                                                                                               |
| :------------------------------- | :----------------------------------------------------------------------- | :---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **GitHub Releases + Installers** | `curl -fsSL .../install.sh \| sh`<br>`irm .../install.ps1 \| iex`        | `cargo-dist` auto-generates shell & PowerShell installers + SHA-256 checksums for `aankhd`; `tauri-action` builds native desktop installers for `aankh-desktop`.                                                  |
| **Homebrew (macOS & Linux)**     | `brew install <you>/tap/aankhd`<br>`brew install --cask <you>/tap/aankh` | Maintain a `homebrew-tap` repository. `cargo-dist` auto-updates the `aankhd` formula on every tag; add a Cask pointing to the macOS `.dmg` for `aankh`.                                                           |
| **npm / npx (All OSes)**         | `npx aankhd join ...`<br>`npm i -g aankhd`                               | Publish a lightweight `aankhd` wrapper package using `optionalDependencies` (`@aankh/cli-linux-x64`, `@aankh/cli-darwin-arm64`, `@aankh/cli-win32-x64`, etc.) that executes the precompiled Rust binary directly. |
| **crates.io (Rust Devs)**        | `cargo install aankhd`<br>`cargo binstall aankhd`                        | Publish `aankh-protocol` and `aankhd` to crates.io. Including `[package.metadata.binstall]` lets `cargo binstall` fetch precompiled GitHub Release archives instead of compiling from source.                     |
| **Windows Package Managers**     | `scoop install aankhd`<br>`winget install aankh`                         | `cargo-dist` updates a Scoop bucket manifest automatically; `vedantmgoyal9/winget-releaser` submits PRs to `winget-pkgs` on each release tag.                                                                     |
| **Container Registries**         | `docker run -d ghcr.io/<you>/aankhd`                                     | Multi-arch (`linux/amd64`, `linux/arm64`) images pushed to **GHCR** and **Docker Hub** for GPU worker nodes using Docker/Podman.                                                                                  |
| **Arch Linux (AUR)**             | `yay -S aankh-bin aankhd-bin`                                            | Repackage precompiled Linux release binaries in `-bin` PKGBUILDs so Arch users avoid compiling WebKitGTK or Rust locally.                                                                                         |

---

## 3. `cargo-binstall` Metadata (`crates/aankhd/Cargo.toml`)

Add this metadata block to `crates/aankhd/Cargo.toml` so `cargo binstall aankhd` downloads your precompiled GitHub Release binaries across Linux, macOS, and Windows:

```toml
[package.metadata.binstall]
pkg-url = "{ repo }/releases/download/daemon-v{ version }/aankhd-daemon-v{ version }-{ target }{ archive-suffix }"
bin-dir = "{ bin }{ binary-ext }"
pkg-fmt = "tgz"

[package.metadata.binstall.overrides.x86_64-pc-windows-msvc]
pkg-fmt = "zip"

[package.metadata.binstall.overrides.aarch64-pc-windows-msvc]
pkg-fmt = "zip"
```

---

## 4. `npx` / `npm` Cross-Platform Binary Wrapper Pattern

Instead of requiring users to compile Rust when running `npx aankhd`, use the `optionalDependencies` pattern (used by `esbuild` and `Biome`):

### Directory Layout (`npm/`)

```text
npm/
├── aankhd/
│   ├── package.json
│   └── bin/
│       └── aankhd.js
├── cli-linux-x64/package.json
├── cli-linux-arm64/package.json
├── cli-darwin-arm64/package.json
├── cli-darwin-x64/package.json
└── cli-win32-x64/package.json
```

### Main Wrapper (`npm/aankhd/package.json`)

```json
{
  "name": "aankhd",
  "version": "0.1.0",
  "description": "Homelab multi-node observability & local LLM worker daemon",
  "license": "MIT OR Apache-2.0",
  "bin": {
    "aankhd": "bin/aankhd.js"
  },
  "optionalDependencies": {
    "@aankh/cli-linux-x64": "0.1.0",
    "@aankh/cli-linux-arm64": "0.1.0",
    "@aankh/cli-darwin-arm64": "0.1.0",
    "@aankh/cli-darwin-x64": "0.1.0",
    "@aankh/cli-win32-x64": "0.1.0"
  }
}
```

### Shim Script (`npm/aankhd/bin/aankhd.js`)

```javascript
#!/usr/bin/env node
const { execFileSync } = require("node:child_process");

const PLATFORMS = {
  "linux-x64": "@aankh/cli-linux-x64/bin/aankhd",
  "linux-arm64": "@aankh/cli-linux-arm64/bin/aankhd",
  "darwin-arm64": "@aankh/cli-darwin-arm64/bin/aankhd",
  "darwin-x64": "@aankh/cli-darwin-x64/bin/aankhd",
  "win32-x64": "@aankh/cli-win32-x64/bin/aankhd.exe",
};

const key = `${process.platform}-${process.arch}`;
const target = PLATFORMS[key];

if (!target) {
  console.error(`Unsupported platform: ${key}`);
  process.exit(1);
}

try {
  const binPath = require.resolve(target);
  execFileSync(binPath, process.argv.slice(2), { stdio: "inherit" });
} catch (err) {
  process.exit(err.status ?? 1);
}
```

### Platform Package Example (`npm/cli-darwin-arm64/package.json`)

```json
{
  "name": "@aankh/cli-darwin-arm64",
  "version": "0.1.0",
  "os": ["darwin"],
  "cpu": ["arm64"],
  "files": ["bin/"]
}
```

---

## 5. Multi-Arch Worker Container (`Dockerfile.aankhd`)

Use a multi-stage build (or copy your precompiled release binary) to publish `ghcr.io/<your-handle>/aankhd`:

```dockerfile
FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    git \
    && rm -rf /var/lib/apt/lists/*

ARG TARGETARCH
COPY dist/linux-\${TARGETARCH}/aankhd /usr/local/bin/aankhd
RUN chmod +x /usr/local/bin/aankhd

ENTRYPOINT ["aankhd"]
CMD ["run"]
```

---

## 6. Recommended Release Workflow Expansion

1. **Initialize `cargo-dist` for `aankhd`:**
   Run `cargo dist init` and select `github`, `homebrew`, `shell`, `powershell`, and `npm` installers. It generates `.github/workflows/release-daemon.yml` with Windows (`.zip` + `.ps1`), macOS, and Linux targets pre-wired.
2. **Add Windows + Universal macOS to `release-desktop.yml`:**
   Expand the `tauri-action` matrix to include:
   - `macos-15` (`--target universal-apple-darwin`) → `.dmg` + `.app.tar.gz`
   - `ubuntu-latest` → `.deb`, `.rpm`, `.AppImage`
   - `windows-latest` → `.msi` + NSIS `.exe`
3. **Publish Order on Tag Push:**
   1. Compile all platform binaries (`Linux x64/arm64`, `macOS arm64/x64`, `Windows x64/arm64`).
   2. Upload archives + checksums to GitHub Releases.
   3. Publish `aankh-protocol` then `aankhd` to `crates.io`.
   4. Publish `@aankh/cli-*` platform packages, then `aankhd` to `npm`.
   5. Push multi-arch Docker image to `ghcr.io/<your-handle>/aankhd`.
   6. Update Homebrew tap, Scoop bucket, and Winget manifest.
