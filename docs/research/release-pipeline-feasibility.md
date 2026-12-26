# Research: full-matrix release pipeline feasibility

Ticket: [#4](https://github.com/nishaq503/aankh/issues/4) · Date: 2026-12-25 · Scope: Linux + macOS only (Windows channels deferred to fast-follow per map #1).

Assesses the day-one distribution matrix sketched in `starting-thoughts/distribution.md` (untracked working-tree file; not committed) against current primary-source tooling docs.

## Verdict

**Feasible with existing tooling.** Six of seven channels automate on tag push with first-party tooling (cargo-dist, tauri-action, GitHub Actions). Two need one-time manual setup or manual-per-release steps:

- **AUR**: no official automation exists; the guidelines explicitly warn automated PKGBUILD updates are "used at your own risk" and malfunctioning accounts/packages "may be removed without prior notice".
- **GHCR**: the first push creates the package **private by default**; visibility must be changed manually (UI/API) before users can pull anonymously.

The single biggest gap in `distribution.md`: **macOS code signing + notarization is entirely absent**, and it is a hard prerequisite (paid Apple Developer account) for a distributable desktop app. Without it, macOS builds can only be ad-hoc signed, which does not stop Gatekeeper from requiring users to whitelist the app.

Name availability checked 2026-12-25: `aankhd`, `aankh-protocol`, `aankh` all free on crates.io (API 404); `aankhd` and `@aankh/cli-*` unregistered on the npm registry (404). The `@aankh` npm org/user namespace could not be verified (npmjs.com bot protection); creating it is free and instant at signup.

## Per-channel matrix

| Channel | Automates on tag? | One-time manual setup | Prerequisites (secrets/accounts) | Risks |
|---|---|---|---|---|
| GitHub Releases + shell/PowerShell installers (aankhd) | Yes — cargo-dist generates the whole pipeline | `dist init` once | `GITHUB_TOKEN` (automatic) | Release must be published (not draft) for fetch installers to work |
| Homebrew formula (aankhd) | Yes — cargo-dist pushes the formula to the tap | Create `homebrew-tap` repo; add PAT | `HOMEBREW_TAP_TOKEN` secret (PAT with `repo` scope) | Only one version ever exists in a formula; prereleases off by default |
| Homebrew cask (aankh desktop) | No — cargo-dist does not support casks | Manual cask repo | — | Cask is a "future installer" request ([cargo-dist#309](https://github.com/axodotdev/cargo-dist/issues/309)) |
| npm / npx (aankhd) | Yes — cargo-dist npm installer publishes on tag | npm account (+ org for scope) | `NPM_TOKEN` secret (granular token, read+write, "All packages" initially) | Fetch-based: needs network at install time; scoped packages default to **private** |
| crates.io + `cargo binstall` | Partially — publish step is **not** built into cargo-dist | crates.io account (GitHub login + verified email) | `CARGO_REGISTRY_TOKEN` secret | Publish is permanent (yank-only); path-dep ordering; rate limits |
| Tauri desktop installers (.deb/.rpm/.AppImage/.dmg) | Yes — tauri-action builds + uploads on tag | Apple Developer account, certificates | See signing section below | macOS unsigned/ad-hoc builds trigger Gatekeeper; notarization required for Developer ID |
| GHCR multi-arch image | Yes — one workflow with buildx | None after first push | `permissions: packages: write` + `GITHUB_TOKEN` | First package is private by default; 10 GB/layer, 10 min upload limits |
| AUR (`-bin` repackaging) | No official automation | AUR account + SSH key upload | Private key as repo secret if automating | Guidelines: automated updates at your own risk; account removal possible |

## cargo-dist (now named "dist")

- The tool renamed itself from `cargo-dist` to `dist`; the CLI is `dist init` / `dist build` ([README](https://github.com/axodotdev/cargo-dist)). `distribution.md` still says "cargo-dist" — stale naming, minor.
- **Tag-driven flow**: push a git tag (`v1.0.0`, `my-app-v1.0.0`, `my-app/1.0.0` patterns) and the generated GitHub Actions workflow runs plan → build-local → build-global → host → publish → announce, creating the GitHub Release and uploading artifacts ([README](https://github.com/axodotdev/cargo-dist), [CI docs](https://axodotdev.github.io/cargo-dist/book/ci/index.html)). `create-release` defaults to `true` ([config reference](https://axodotdev.github.io/cargo-dist/book/reference/config.html#create-release)). `dispatch-releases` offers a workflow_dispatch alternative trigger ([config](https://axodotdev.github.io/cargo-dist/book/reference/config.html#dispatch-releases)).
- **Custom tag prefix**: `tag-namespace = "daemon"` makes dist require tags starting with `daemon` and renames the workflow file. This is how the sketch's `daemon-v{version}` tags would work — but note dist does not delete the old `release.yml` when the namespace changes ([config](https://axodotdev.github.io/cargo-dist/book/reference/config.html#tag-namespace)).
- **Installers**: exactly five exist — `shell`, `powershell`, `npm`, `homebrew`, `msi` ([installers index](https://axodotdev.github.io/cargo-dist/book/installers/index.html)). There is **no "github" installer**; the GitHub Release is always created. Cask, dmg/app, flatpak, docker image, winget, pypi are all unimplemented feature requests ([installers index](https://axodotdev.github.io/cargo-dist/book/installers/index.html)).
- **Targets**: `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`, `x86_64-apple-darwin`, `aarch64-apple-darwin` (plus Windows) are all supported ([config](https://axodotdev.github.io/cargo-dist/book/reference/config.html#targets)). The sketch's aankhd target list (minus Windows) is valid.
- **Runners**: defaults are `ubuntu-22.04` (Linux x64), `ubuntu-22.04-arm` (Linux aarch64, native), `macos-15-intel` (macOS x64), `macos-15` (macOS arm), overridable via `github-custom-runners` ([CI customization](https://axodotdev.github.io/cargo-dist/book/ci/customizing.html)). Cross-compilation via `cargo-zigbuild`/`cargo-xwin` is built in since 0.26.0 — no Docker/`cross` needed ([CI customization](https://axodotdev.github.io/cargo-dist/book/ci/customizing.html#cross-compilation)).
- **crates.io publishing is not a dist feature**: the config reference has zero crates.io integration; a custom `publish-jobs` entry (or a separate workflow step running `cargo publish`) is required ([config](https://axodotdev.github.io/cargo-dist/book/reference/config.html#publish-jobs)). Custom publish jobs get `{ id-token = "write", packages = "write" }` by default.
- **Actual asset naming** (verified against dist's own [v0.34.0 release](https://github.com/axodotdev/cargo-dist/releases/tag/v0.34.0)): `cargo-dist-{target}.tar.xz` (+ per-asset `.sha256`, aggregate `sha256.sum`), `cargo-dist-installer.sh`, `cargo-dist-installer.ps1`, `cargo-dist-npm-package.tar.gz`, `cargo-dist.rb` (formula), `dist-manifest.json`, `source.tar.gz`; `.zip` on Windows. Archives are **versionless** by design so `releases/latest/download/` hotlinks work ([artifact URLs](https://axodotdev.github.io/cargo-dist/book/reference/artifact-url.html)). Default archive format is `.tar.xz` on Unix, `.zip` on Windows, configurable via `unix-archive`/`windows-archive` ([archives](https://axodotdev.github.io/cargo-dist/book/artifacts/archives.html)).

## Homebrew

- Core tap rejects third-party prebuilt binaries → a custom `homebrew-tap` repo is required; dist manages its contents given a PAT (`repo` scope) stored as `HOMEBREW_TAP_TOKEN`, plus `tap = "owner/homebrew-tap"` and `publish-jobs = ["homebrew"]` in config ([homebrew installer](https://axodotdev.github.io/cargo-dist/book/installers/homebrew.html)).
- Formulae support **Linux (Linuxbrew) and macOS** since 0.6.0 — one formula serves both ([homebrew installer](https://axodotdev.github.io/cargo-dist/book/installers/homebrew.html#linuxbrew)).
- Limitations: **only one version per formula, ever** (a new publish replaces the old; prerelease publishing is disabled by default for this reason); no source-build formulae; **no casks** ([homebrew installer](https://axodotdev.github.io/cargo-dist/book/installers/homebrew.html#limitations--caveats)).
- Consequence for aankh: the aankhd formula is fully automated; the aankh desktop **cask is manual** (or dropped for day one).

## npm

- cargo-dist's npm installer generates a **fetching** package: it downloads the release archive at install time, with dependencies pinned via `npm-shrinkwrap.json` ([npm installer](https://axodotdev.github.io/cargo-dist/book/installers/npm.html)). This is *not* the `optionalDependencies`/per-platform-binary pattern the sketch hand-rolls in §4 (esbuild/Biome style). Both work; the sketch's pattern additionally needs a manual pipeline for 6 platform packages + shim, and works offline. If the dist npm installer is enabled, §4 of the sketch is redundant.
- Token setup: npm account, granular access token with read+write, "All Packages" selection (required because the package doesn't exist yet), stored as `NPM_TOKEN` secret; optional `npm-scope` config ([npm installer](https://axodotdev.github.io/cargo-dist/book/installers/npm.html)).
- Scoped packages publish with **private visibility by default** → `npm publish --access public` is required; direct publishing needs 2FA on the account or a granular token with bypass-2FA enabled; staged publishing is the no-2FA CI alternative ([scoped public packages](https://docs.npmjs.com/creating-and-publishing-scoped-public-packages)).
- Optional hardening: [provenance attestations](https://docs.npmjs.com/generating-provenance-statements) need npm CLI ≥ 9.5.0, a public `repository` field matching the publish source, and a cloud CI runner (GitHub Actions supported); trusted publishing (OIDC) removes tokens entirely.

## crates.io + binstall

- Publish prerequisites: crates.io account via GitHub login, verified email, API token (`CARGO_REGISTRY_TOKEN` in CI); `.crate` files limited to 10 MB; names are first-come-first-serve and permanent; publishes are permanent — versions can be yanked but never overwritten or deleted ([Cargo Book: publishing](https://doc.rust-lang.org/cargo/reference/publishing.html)).
- **Path-dependency ordering is real**: crates that use path-only dependencies are not permitted on crates.io; a path dep must also carry `version` and the dependency crate must already exist on crates.io ([Cargo Book: specifying dependencies](https://doc.rust-lang.org/cargo/reference/specifying-dependencies.html#local-paths-in-published-crates)). The sketch's order (publish `aankh-protocol`, then `aankhd`) is correct and mandatory.
- Rate limits: burst of **5 brand-new crates** per account, then 1 per 10 minutes; new versions: burst of 30, then 1/minute ([crates.io rate limits](https://crates.io/docs/rate-limits)). Two new crates (protocol + daemon) fit the burst; future crate splits (see ticket #5) would need pacing.
- **binstall auto-detection**: binstall fetches crate metadata from crates.io, then searches the linked repo's releases against a list of default filename/path patterns — including versionless names (`{name}-{target}{archive-suffix}`) under tags `v{version}`, `{version}`, and `{name}-v{version}` ([binstall SUPPORT.md](https://github.com/cargo-bins/cargo-binstall/blob/main/SUPPORT.md), [README](https://github.com/cargo-bins/cargo-binstall)). cargo-dist's default output (tag `v{version}` or `{name}-v{version}`, asset `{name}-{target}.tar.xz`) **matches these defaults — no `[package.metadata.binstall]` block is needed**. Explicit metadata is only required for non-standard naming/formats.
- Therefore the sketch's §3 metadata block is **wrong against dist's actual output** on three counts: (1) dist archives never contain the version in the filename, so `aankhd-daemon-v{ version }-{ target }` can never be produced; (2) `pkg-fmt = "tgz"` mismatches dist's default `.tar.xz`; (3) the block is unnecessary if dist's defaults are kept. If a custom `daemon-v` tag namespace is adopted, metadata must be written to match what dist actually uploads (versionless names under the namespaced tag).
- binstall also requires the crate to be **on crates.io** — it reads metadata from the registry, not from GitHub directly ([binstall README](https://github.com/cargo-bins/cargo-binstall)).

## Tauri desktop (aankh cockpit)

- **tauri-action** builds per-platform, creates/updates the GitHub Release, and uploads bundles; `tagName` supports `__VERSION__` substitution; it also generates updater JSON + signatures when the updater is configured (`uploadUpdaterJson`, `uploadUpdaterSignatures`, both default true) ([tauri-action README](https://github.com/tauri-apps/tauri-action)).
- **Bundle targets**: `deb`, `rpm`, `appimage`, `pacman`, `nsis`, `msi`, `app`, `dmg`, or `all` (default) ([Tauri config reference](https://v2.tauri.app/reference/config/#targets)). On Linux the default set therefore includes a `pacman` bundle too — relevant to AUR (see below).
- The official pipeline guide's example matrix builds macOS arm + macOS Intel (cross-target `--target x86_64-apple-darwin` on `macos-latest`), `ubuntu-22.04`, `ubuntu-22.04-arm` (**public repos only**), `windows-latest` ([Tauri GitHub pipeline](https://v2.tauri.app/distribute/pipelines/github/)). Trigger can be a `release` branch push or a tag push (`app-v*`).
- **Universal binary**: `tauri build --target universal-apple-darwin` is supported but requires both `aarch64-apple-darwin` and `x86_64-apple-darwin` Rust targets installed ([tauri-cli build.rs, v2.12.4](https://github.com/tauri-apps/tauri/blob/tauri-cli-v2.12.4/crates/tauri-cli/src/build.rs)). The sketch's "universal-apple-darwin or aarch64 + x86_64" option is valid; tauri-action's own example prefers two separate target builds.
- **Signing/notarization (the missing prerequisite)** ([Tauri macOS signing](https://v2.tauri.app/distribute/sign/macos/), page updated May 2026):
  - Paid Apple Developer account (**$99/year**); the free tier cannot notarize and apps show as "not verified".
  - `Developer ID Application` certificate for distribution outside the App Store; only the Account Holder role can create it.
  - CI secrets: `APPLE_CERTIFICATE` (base64 `.p12`), `APPLE_CERTIFICATE_PASSWORD`, `APPLE_ID`, `APPLE_PASSWORD` (app-specific password), `KEYCHAIN_PASSWORD`, `APPLE_SIGNING_IDENTITY`.
  - Notarization credentials: App Store Connect API (`APPLE_API_ISSUER`, `APPLE_API_KEY`, `APPLE_API_KEY_PATH`) **or** Apple ID (`APPLE_ID`, `APPLE_PASSWORD`, `APPLE_TEAM_ID`). Notarization is **required** when using a Developer ID certificate; `--skip-stapling` exists for iteration.
  - Fallback without any Apple account: ad-hoc signing (`signingIdentity: "-"`) — needed on Apple Silicon (unsigned ARM apps are treated as damaged), but it does **not** prevent Gatekeeper from requiring users to whitelist the app in Privacy & Security.
- Linux `.deb`/`.rpm`/`.AppImage` need no signing for day-one distribution (Tauri documents [Linux signing](https://v2.tauri.app/distribute/sign/linux/) as optional hardening).
- Verification gap: whether Tauri's AppImage bundling produces working aarch64 AppImages is not stated in the docs I read; the arm64 runner appears in the official example matrix, but confirm at implementation time.

## GHCR (multi-arch aankhd image)

- Auth: `docker/login-action` with `registry: ghcr.io`, `username: ${{ github.actor }}`, `password: ${{ secrets.GITHUB_TOKEN }}`; the workflow job needs `permissions: contents: read, packages: write` (plus `attestations: write, id-token: write` for attestations) ([GitHub: publishing Docker images](https://docs.github.com/en/actions/tutorials/publish-packages/publish-docker-images)).
- Publishing from a workflow auto-links the package to the repository; adding the `org.opencontainers.image.source` label is the documented way to guarantee the link ([GitHub: working with the container registry](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry)).
- **First publish is private by default** — visibility must be changed in the UI/API for anonymous `docker pull` ([container registry docs](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry)).
- Multi-arch: `docker/build-push-action` takes a `platforms` input (e.g. `linux/amd64,linux/arm64`) ([build-push-action README](https://github.com/docker/build-push-action)); cross-arch emulation uses [`docker/setup-qemu-action`](https://github.com/docker/setup-qemu-action) + buildx. Alternative: native builds on `ubuntu-22.04`/`ubuntu-22.04-arm` runners merged into one manifest. Registry limits: 10 GB per layer, 10-minute upload timeout.
- Docker Hub (sketch line 25) is optional extra: needs account + `DOCKER_USERNAME`/`DOCKER_PASSWORD` secrets; GitHub-hosted runners are exempt from Docker Hub rate limits ([publishing Docker images](https://docs.github.com/en/actions/tutorials/publish-packages/publish-docker-images)).

## AUR

- AUR contains **no binary packages** — only PKGBUILDs that fetch sources at build time. Packages using prebuilt deliverables when sources are available **must use the `-bin` suffix**; packages must support `x86_64` ([AUR submission guidelines](https://wiki.archlinux.org/title/AUR_submission_guidelines)). `aankh-bin` / `aankhd-bin` naming in the sketch complies.
- Process: AUR account, SSH public key uploaded to profile, `git clone ssh://aur@aur.archlinux.org/<pkgbase>`, commit `PKGBUILD` + `.SRCINFO` (AUR rejects pushes without `.SRCINFO`), push to `master` only ([guidelines](https://wiki.archlinux.org/title/AUR_submission_guidelines)).
- Tauri ships an official AUR guide: PKGBUILD with `source_x86_64`/`source_aarch64` pointing at the release `.deb` assets, `arch=('x86_64' 'aarch64')`, `webkit2gtk-4.1` dependency for GUI apps ([Tauri AUR guide](https://v2.tauri.app/distribute/aur/)). aankhd (headless daemon) needs none of the GUI deps. Tauri's `pacman` bundle target can also produce `.pkg.tar.zst` directly ([config reference](https://v2.tauri.app/reference/config/#targets)).
- **Automation risk**: the guidelines state automated PKGBUILD updates are "used at your own risk and any malfunctioning accounts and their packages may be removed without prior notice" ([guidelines](https://wiki.archlinux.org/title/AUR_submission_guidelines)). No first-party automation exists; a GitHub Action pushing with a deployed SSH key is possible but carries that removal risk. Treat AUR as **manual-per-release** (or best-effort automation with human review) for v0.1.

## Corrections to `distribution.md`

1. **Line 20** — installer asset names: dist uploads `<project>-installer.sh` / `<project>-installer.ps1` (not `install.sh`/`install.ps1`), plus per-asset `.sha256` and aggregate `sha256.sum`. The `curl | sh` / `irm | iex` flows themselves are correct.
2. **Line 21** — "cargo-dist auto-updates the formula on every tag" is true **only after** creating the `homebrew-tap` repo and adding the `HOMEBREW_TAP_TOKEN` PAT secret. The cask for the desktop app is **not** automated (dist has no cask support). Also: Homebrew formulas carry only one version, ever.
3. **Line 22 (§4)** — the hand-rolled `optionalDependencies` npm wrapper is a valid esbuild-style pattern, but it is **not** what cargo-dist's npm installer produces (dist generates a single fetch-based package). Enabling dist's `npm` installer makes §4 redundant; keeping §4 means a separate manual publish pipeline. Scoped packages default to private (`--access public` required).
4. **Line 23 (§3)** — the `[package.metadata.binstall]` block is unnecessary with dist's default output (binstall auto-detects versionless `{name}-{target}.tar.xz` under the release tag) **and** is wrong as written: dist never puts versions in archive filenames, `pkg-fmt = "tgz"` mismatches the default `.tar.xz`, and a `daemon-v` tag prefix requires `tag-namespace = "daemon"` in dist config with metadata matching the actual asset names.
5. **Line 24** — scoop/winget: out of scope per ticket #4 and map #1 (Windows fast-follow).
6. **Line 25** — GHCR packages are private on first publish until visibility is changed; Docker Hub needs its own account/secrets.
7. **Line 26** — AUR naming is right, but there is no automation to rely on; guidelines warn automated updates risk account/package removal.
8. **Line 159** — "`cargo dist init` and select `github`, `homebrew`, `shell`, `powershell`, and `npm` installers" is wrong: there is no "github" installer; the selectable set is `shell`, `powershell`, `npm`, `homebrew`, `msi`. The GitHub Release is created automatically (`create-release` default true).
9. **Line 162** — `--target universal-apple-darwin` works but needs both Rust targets installed; tauri-action's own example builds two separate targets instead. Intel macOS builds are viable via cross-target compile on arm runners (tauri-action example) or the `macos-15-intel` runner (dist default).
10. **Line 163** — correct; note the default target set also includes `pacman` on Linux, and arm64 Linux builds use `ubuntu-22.04-arm` (public repos only).
11. **Lines 165–171 (publish order)** — missing steps: AUR repackaging (manual), GHCR visibility change (first time), macOS signing secrets (prerequisite, not a step), and the crates.io publish is not part of dist's pipeline (needs a custom job/step). Ordering of crates.io (protocol → daemon) and npm (platform packages → wrapper, if §4 kept) is correct.
12. **Line 11** — Windows target triples for aankhd: out of scope for v0.1.
13. General — the tool is now called **dist** (formerly cargo-dist); `distribution.md` predates the rename.

## Recommended day-one shape

Two generated workflows cover most of the matrix on a single tag push:

1. `dist init` for the workspace with `installers = ["shell", "homebrew", "npm"]`, Linux + macOS targets, `tag-namespace` if a custom prefix is wanted → aankhd binaries, tarballs, checksums, installer scripts, Homebrew formula, npm package, GitHub Release.
2. tauri-action workflow for the cockpit: `macos-latest` (arm + Intel targets), `ubuntu-22.04`, `ubuntu-22.04-arm` → `.dmg`/`.app.tar.gz`, `.deb`, `.rpm`, `.AppImage` (verify aarch64 AppImage), with Apple signing secrets configured.
3. One custom publish step for crates.io (`aankh-protocol` then `aankhd`, `CARGO_REGISTRY_TOKEN`).
4. One GHCR workflow (buildx multi-arch or native arm/x64 matrix) + one-time visibility flip to public.
5. Manual/one-time: `homebrew-tap` repo + PAT, npm org + token, AUR account/keys (repackage per release or skip for v0.1), Apple Developer account + certificates.

Deferred per map: Windows channels (scoop/winget/MSI/NSIS), Docker Hub mirror, Homebrew cask for the desktop app, updater wiring (map lists auto-update as "not yet specified"; tauri-action already supports updater JSON + signatures when the updater is configured).

## Implications for aankh

For [#14 "Decide: v0.1 build sequence and milestone cut"](https://github.com/nishaq503/aankh/issues/14):

1. **The full Linux/macOS matrix is achievable day one** with two workflows plus two small custom steps — no channel requires bespoke tooling.
2. **Provision the Apple Developer account ($99/yr) before the milestone cut** if macOS desktop is in v0.1 scope; without it the cockpit ships ad-hoc-signed only, and Gatekeeper friction lands on the single user. This is a prerequisite decision, not a build task.
3. **One-time channel setup must precede the first tag**: `homebrew-tap` + PAT, npm org + `NPM_TOKEN`, crates.io account + token, GHCR (push once, flip visibility to public), AUR account + keys. None of these are automatable from the repo alone.
4. **Drop the §3 binstall metadata block and the §4 npm wrapper from the plan** (or rework them): dist's npm installer and binstall auto-detection make both redundant. This simplifies the daemon release pipeline.
5. **crates.io ordering is a hard constraint**: `aankh-protocol` must be published before `aankhd` (path-dep rule), and the two-crate burst fits the 5-new-crates rate limit. Any further crate splits (ticket #5's daemon-shape decision) must respect the 1-per-10-minutes post-burst limit.
6. **Homebrew's one-version semantics** make prerelease/version discipline part of the release plan: a stray prerelease publish would replace the stable formula (dist disables prerelease publishing by default for this reason).
7. **AUR should be scheduled as manual-per-release or explicitly deferred** — automation exists in spirit but carries account-removal risk per the guidelines; Tauri's own guide (fetch the `.deb`, repackage) is the template, and Tauri's `pacman` bundle may remove the need for hand-written source extraction.
8. **Windows-free matrix simplifies runners**: no `windows-latest` jobs, no Authenticode signing; arm64 Linux desktop needs the public-repo `ubuntu-22.04-arm` runner, and aarch64 AppImage output needs verification at implementation time.

## Sources

- cargo-dist / dist: [README](https://github.com/axodotdev/cargo-dist) · [installers index](https://axodotdev.github.io/cargo-dist/book/installers/index.html) · [homebrew](https://axodotdev.github.io/cargo-dist/book/installers/homebrew.html) · [npm](https://axodotdev.github.io/cargo-dist/book/installers/npm.html) · [archives](https://axodotdev.github.io/cargo-dist/book/artifacts/archives.html) · [artifact URLs](https://axodotdev.github.io/cargo-dist/book/reference/artifact-url.html) · [config reference](https://axodotdev.github.io/cargo-dist/book/reference/config.html) · [CI](https://axodotdev.github.io/cargo-dist/book/ci/index.html) · [CI customization](https://axodotdev.github.io/cargo-dist/book/ci/customizing.html) · [v0.34.0 release assets](https://github.com/axodotdev/cargo-dist/releases/tag/v0.34.0)
- cargo-binstall: [README](https://github.com/cargo-bins/cargo-binstall) · [SUPPORT.md](https://github.com/cargo-bins/cargo-binstall/blob/main/SUPPORT.md)
- Tauri: [GitHub pipeline guide](https://v2.tauri.app/distribute/pipelines/github/) · [macOS signing](https://v2.tauri.app/distribute/sign/macos/) · [AUR guide](https://v2.tauri.app/distribute/aur/) · [config reference](https://v2.tauri.app/reference/config/) · [tauri-action README](https://github.com/tauri-apps/tauri-action) · [tauri-cli build.rs (universal target)](https://github.com/tauri-apps/tauri/blob/tauri-cli-v2.12.4/crates/tauri-cli/src/build.rs)
- GitHub: [publishing Docker images](https://docs.github.com/en/actions/tutorials/publish-packages/publish-docker-images) · [working with the container registry](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry) · [build-push-action](https://github.com/docker/build-push-action) · [setup-qemu-action](https://github.com/docker/setup-qemu-action)
- Arch: [AUR submission guidelines](https://wiki.archlinux.org/title/AUR_submission_guidelines)
- Rust/npm registries: [Cargo Book: publishing](https://doc.rust-lang.org/cargo/reference/publishing.html) · [Cargo Book: specifying dependencies](https://doc.rust-lang.org/cargo/reference/specifying-dependencies.html#local-paths-in-published-crates) · [crates.io rate limits](https://crates.io/docs/rate-limits) · [npm scoped public packages](https://docs.npmjs.com/creating-and-publishing-scoped-public-packages) · [npm access tokens](https://docs.npmjs.com/creating-and-viewing-access-tokens) · [npm provenance](https://docs.npmjs.com/generating-provenance-statements)