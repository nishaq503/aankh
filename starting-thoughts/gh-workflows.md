# GitHub Actions & Release Architecture for `aankh`

To keep Pull Request feedback fast while supporting multi-architecture worker nodes (`aankhd`) and native desktop installers (`aankh-desktop`), split your CI/CD pipelines into **three focused workflows**:

```text
.github/
└── workflows/
    ├── ci.yml                # Fast PR & push checks (lint, WASM check, headless tests, desktop build)
    ├── release-daemon.yml    # Triggered on `daemon-v*` (Linux/macOS binaries + GHCR Docker image)
    └── release-desktop.yml   # Triggered on `v*` (Tauri v2 + Dioxus `.dmg`, `.deb`, `.AppImage`)
```

---

## 1. Continuous Integration (`ci.yml`)

**Triggers:** `pull_request` and `push` to `main`.

Separates fast static analysis and headless Rust tests from heavier WebKitGTK / Tauri compilation so every PR gets quick signal.

* **Job 1: `lint-and-wasm` (`ubuntu-latest`)**
  * Runs workflow linters (`actionlint` / `zizmor`) and formatting checks (`cargo fmt --all --check`).
  * Validates frontend compilation with `cargo check -p aankh-ui --target wasm32-unknown-unknown` (no WebKitGTK or native bundling required).
* **Job 2: `headless-matrix` (`ubuntu-latest`, `macos-15`)**
  * Runs `cargo clippy` and `cargo nextest run` exclusively across `aankh-protocol`, `aankh-core`, `aankh-slack`, and `aankhd`.
  * Enforces the headless isolation rule: guarantees `aankhd` compiles cleanly on minimal Linux servers without GUI system libraries.
* **Job 3: `desktop-check` (`ubuntu-latest`, `macos-15`)**
  * Installs Linux system dependencies (`libwebkit2gtk-4.1-dev`, `libappindicator3-dev`, `librsvg2-dev`).
  * Builds the Dioxus frontend (`dx build --release`) and verifies `cargo check -p aankh-desktop`.
  * *Optimization:* Use path filters or skip heavy desktop bundling on PRs that only touch `crates/aankhd` or `crates/aankh-slack`.

---

## 2. Worker Daemon Release (`release-daemon.yml`)

**Triggers:** Git tags matching `daemon-v*` (e.g., `daemon-v0.1.0`).

Decoupling daemon releases from desktop releases lets you ship telemetry or runtime updates to your homelab nodes in ~3 minutes without waiting for macOS `.dmg` bundling.

* **Cross-Platform Binary Matrix:**
  * `x86_64-unknown-linux-gnu` (standard Linux GPU rigs; optional `x86_64-unknown-linux-musl` for static linking)
  * `aarch64-unknown-linux-gnu` (ARM64 homelab nodes, Jetson, Raspberry Pi)
  * `aarch64-apple-darwin` (Apple Silicon Macs)
* **Distribution Artifacts:**
  * Packages compressed `.tar.gz` archives + `.sha256` checksum files and attaches them to a GitHub Release.
  * Builds and pushes a multi-arch container image (`ghcr.io/<your-handle>/aankhd:latest` and `:vX.Y.Z`) for Docker/Podman deployments.
  * *(Optional)* Publishes `aankh-protocol` and `aankhd` to `crates.io` for `cargo install aankhd`.

---

## 3. Desktop Hub Release (`release-desktop.yml`)

**Triggers:** Git tags matching `v*` (e.g., `v0.1.0`).

Uses `tauri-apps/tauri-action` to compile `aankh-ui` (Dioxus WASM), bundle the native Tauri v2 application, and upload installers to a draft GitHub Release.

* **Target Matrix:**
  * **macOS (`macos-15`):** Builds Apple Silicon (`aarch64-apple-darwin`) `.dmg` and `.app.tar.gz` bundles (plus `.sig` updater signatures if Tauri's updater plugin is enabled).
  * **Linux (`ubuntu-latest`):** Builds `.deb` and `.AppImage` bundles.
  * **Windows (`windows-latest`, optional):** Builds `.msi` / NSIS `.exe` installer if Windows hub support is added later.

---

## Security & Caching Best Practices

* **Least-Privilege Permissions:** Set `permissions: contents: read` at the top level of every workflow, granting `contents: write` or `packages: write` only to the specific release job that uploads artifacts.
* **Checkout Hardening:** Set `persist-credentials: false` on `actions/checkout` steps.
* **Pin Third-Party Actions:** Pin external actions (`Swatinem/rust-cache`, `tauri-apps/tauri-action`, `docker/build-push-action`) by full commit SHA rather than mutable tags.
* **Split Rust Build Caches:** Pass distinct `shared-key` values to `Swatinem/rust-cache` (e.g., `headless` vs. `desktop`) so WebKitGTK/Tauri dependencies do not bloat caches for `aankhd` jobs.
