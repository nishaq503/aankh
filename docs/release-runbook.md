# Release runbook

Single-operator release process for aankh. One tag per release; the first is
`v0.1.0` at milestone M14 (docs/build-plan.md).

## What fires on a tag

| Workflow                   | Trigger                      | Output                                                                                                                                |
| -------------------------- | ---------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| `release.yml` (cargo-dist) | tag push                     | GitHub Release with archives, shell/PowerShell + npm installers, hashes; `publish-homebrew-formula` job pushes the Formula to the tap |
| `release-ghcr.yml`         | tag push                     | `ghcr.io/nishaq503/aankhd:<tag>` + `:latest`, multi-arch (linux/amd64 + linux/arm64)                                                  |
| `publish-crates.yml`       | tag push                     | crates.io in dependency order: `aankh-protocol` → `aankh-core` → `aankh-adapter` → `aankhd`, waiting for the index between crates     |
| `release-desktop.yml`      | manual (`workflow_dispatch`) | Cockpit bundles (dmg/msi/AppImage/deb) as workflow artifacts; download them from the run page                                         |

The cockpit is a desktop app and is not published to crates.io
(`publish = false` in `crates/cockpit/Cargo.toml`). The adapter crate is
published as **aankh-adapter** (the bare `adapter` name is taken on crates.io);
its library name stays `adapter`, so `use adapter::…` is unchanged for
downstream consumers who declare `adapter = { package = "aankh-adapter" }`.
The build plan listed only `aankh-protocol` + `aankhd` for crates.io; the
dependency closure forces the two library crates into the order as well.

`release.yml` is generator-owned: change dist behavior through
`dist-workspace.toml` (`tap`, `publish-jobs`, `installers`) and re-run
`dist generate --mode ci`; hand edits do not survive regeneration.

## Prerequisites (one-time)

1. `CARGO_REGISTRY_TOKEN` repository secret: a crates.io API token able to
   publish the four crates above.
2. `nishaq503/homebrew-tap` repository exists, plus a `HOMEBREW_TAP_TOKEN`
   repository secret: a classic PAT with `repo` scope. The generated
   `publish-homebrew-formula` job checks the tap out with exactly that secret
   (the default `GITHUB_TOKEN` cannot push across repositories).
3. GHCR needs no setup for a public repo (`packages: write` comes from
   `GITHUB_TOKEN`); flip package visibility to public once after the first
   image push if the repo is private.
4. npm org + `NPM_TOKEN` are only needed if the npm fetch package is ever
   published manually — no automation is wired (see docs/future-works.md).

## Cutting a release

1. Bump versions in lockstep:
   - `Cargo.toml` → `[workspace.package] version`
   - `crates/cockpit/tauri.conf.json` → `version`
   - run `cargo check` so `Cargo.lock` records the new versions, then commit.
2. Tag and push:
   ```sh
   git tag v0.1.0
   git push origin v0.1.0
   ```
3. Watch the three tag workflows. `publish-crates.yml` waits up to 15 minutes
   per crate for the crates.io index; a timeout there means the index lagged —
   check what already published (`cargo search` or the crates.io page) before
   rerunning for the remaining crates.
4. For the desktop bundles, run **Release Desktop** manually and download the
   four artifacts.

## macOS Gatekeeper (ad-hoc signing)

v0.1 macOS bundles are ad-hoc signed (`signingIdentity: "-"` in
`crates/cockpit/tauri.conf.json`) — no Developer ID, no notarization. Gatekeeper
quarantines the downloaded app, so the first launch on each machine needs one
documented step:

```sh
xattr -dr com.apple.quarantine /Applications/aankh.app
```

or right-click → **Open** once, then confirm in System Settings → Privacy &
Security. Re-document this step in the release notes; a Developer ID +
notarization setup (6 CI secrets) replaces it only if aankh gets distributed
beyond the operator (docs/build-plan.md).

## Verifying

```sh
docker pull ghcr.io/nishaq503/aankhd:v0.1.0
docker run --rm ghcr.io/nishaq503/aankhd:v0.1.0 --help
cargo install aankhd --version 0.1.0   # installs aankhd + aankh-adapter
brew install nishaq503/tap/aankh       # once the tap Formula lands
```

The dist archive and the container both ship `aankhd` **and**
`aankh-adapter` side by side: the supervisor resolves the adapter binary next
to `current_exe()`, and the `aankhd` package carries an `aankh-adapter`
wrapper bin so installers never miss it.

## Rolling back

- crates.io: `cargo yank -p <crate> -V <version>` (publish is immutable; yank
  hides it from new resolves).
- GitHub Release: delete the release and the tag (`git push --delete origin
v0.1.0`, locally too).
- GHCR: delete the version from the package settings page.
- Tap: `git revert` the formula commit in `nishaq503/homebrew-tap`.

## Known gaps

- No changelog automation: dist generates release notes from tags/PRs only;
  write the highlight list by hand into the release body if needed.
- No npm publishing wired up: the npm installer artifact exists, but the npm
  package itself is not published automatically.
- The homebrew Formula ships without a `homepage` (cargo-dist warns; the
  generated job's `brew style --except FormulaAudit/Homepage` tolerates it).
  A homepage distinct from `repository` rides a real domain.
