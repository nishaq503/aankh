# Release runbook

A single approved `v<version>` tag starts the Linux and macOS release channels.
Do not create or push a production tag without separate operator approval.
Windows, the Homebrew desktop cask, and AUR are outside this release.

## Release channels

| Workflow              | Output                                                                                                 |
| --------------------- | ------------------------------------------------------------------------------------------------------ |
| `release.yml`         | GitHub Release, archives, shell installers, checksums, and Homebrew formulae                           |
| `release-npm.yml`     | `@nishaq503/aankhd` npm fetch package, downloaded from the matching GitHub Release                     |
| `publish-crates.yml`  | `aankh-protocol`, `aankh-adapter`, `aankh-core`, and `aankhd`, in dependency order                     |
| `release-ghcr.yml`    | Multi-architecture GHCR image for Linux amd64 and arm64                                                |
| `release-desktop.yml` | Cockpit bundles for macOS and Linux, attached to the GitHub Release and retained as workflow artifacts |

The `aankhd` archive and npm package contain both `aankhd` and
`aankh-adapter`. The cockpit is not published to crates.io.

## Credentials and prerequisites

- `CARGO_REGISTRY_TOKEN`: crates.io token with permission to publish all four crates.
- `HOMEBREW_TAP_TOKEN`: token with write access to the existing
  `nishaq503/homebrew-tap` repository.
- `NPM_TOKEN`: npm automation token authorized to publish the public
  `@nishaq503/aankhd` package. Create the npm scope and configure any required
  registry publication policy before releasing.
- The repository's `GITHUB_TOKEN` must be allowed to write release contents and
  GHCR packages. Check GHCR package visibility after the first image push.
- Install `cargo-dist` 0.34.0 for local release planning.

`dist-workspace.toml` sets the npm scope and release artifact targets. Its
`allow-dirty = ["ci"]` is required because the cargo-dist 0.34.0 CI template
reintroduces untrusted tag interpolation into shell commands. It disables the
CI generated-file equivalence check; it does not skip workflow linting. The
checked-in workflow retains quoted tag handling and pinned actions. Before
regenerating, review the generated changes against that workflow, preserve
those protections and the configured action pins, and rerun workflow linting.
Do not replace the hardened workflow with unreviewed generator output.

## Rehearsal before approval

Run release preparation on disposable machines and without production
credentials. These commands do not publish a release or install a system
service:

```sh
dist plan --output-format=json > /tmp/aankh-dist-plan.json
dist build --artifacts=global --output-format=json > /tmp/aankh-dist-global.json
npm publish --dry-run --ignore-scripts --access public target/distrib/aankhd-npm-package.tar.gz
actionlint .github/workflows/release-npm.yml .github/workflows/release-desktop.yml .github/workflows/release-ghcr.yml .github/workflows/publish-crates.yml
actionlint -ignore 'SC2086|SC2129|SC2001' .github/workflows/release.yml
```

The generated workflow command excludes its existing ShellCheck findings for
SC2086, SC2129, and SC2001; review those findings when changing that workflow.
Check the plan and artifacts for all four target triples, the shell installer,
formula, npm package, checksums, and both daemon binaries. Global-only builds do
not build the platform archives, so they cannot verify their checksums or run
the installers. Build the target archives in an isolated CI rehearsal and test
the downloaded shell and npm installers and Homebrew formula there. Run
`cargo publish --dry-run` in dependency order once each dependency version is
available to Cargo; a dry run does not publish an unavailable dependency for
subsequent packages. Build the container with `docker buildx build` using an
OCI output rather than `--push`, and run it on each supported architecture.
Build the Tauri bundles on each target runner and verify the macOS signature as
shown below. These are rehearsal steps, not evidence that a production
channel has been published.

## Service smoke checks

Use disposable Linux and macOS machines with an accessible storage node. Place
the release binaries at their final path first, and obtain the storage node's
public key through the trusted introduction procedure. The storage argument
must be `wss://host:port#<64-hex-public-key>`. Installing starts a system
service and creates a dedicated user and files under `/etc/aankh` and
`/var/lib/aankh`; do not run it on a production machine as a rehearsal.

On Linux, after installing in the disposable machine, check:

```sh
systemd-analyze verify /etc/systemd/system/aankhd.service
systemctl is-active aankhd.service
systemctl show aankhd.service -p User -p Group
id aankh
journalctl -u aankhd.service -b --no-pager
```

If `video` or `render` groups exist, `id aankh` must list them. Check that the
service connects to the intended storage node, and that a spawned engine can
access the machine's GPU and its model files.

On macOS, after installing in the disposable machine, check:

```sh
plutil -lint /Library/LaunchDaemons/com.aankh.aankhd.plist
sudo launchctl print system/com.aankh.aankhd
```

Check the reported process, storage connection, and engine access. Destroy the
disposable machines after testing; do not copy their node keys to production.

## Cutting a release

1. Update the workspace and cockpit versions in lockstep and update `Cargo.lock`.
   Review the release plan and complete the rehearsals above.
2. Obtain separate approval for the exact production tag and commit.
3. Create and push that tag only after approval. Watch all five workflows.
   The crates workflow waits up to 15 minutes for each dependency version in
   the crates.io index. Before rerunning a partial publication, inspect which
   versions already exist; published crate versions are immutable.
4. Check the release assets, tap formula, npm package, container image, and
   desktop bundles. Put the Gatekeeper instructions below in release notes.

## macOS Gatekeeper

The cockpit configuration requests ad-hoc signing, not Developer ID signing or
notarization. The desktop workflow verifies the built app's signature. To
verify an extracted app independently, run:

```sh
codesign --verify --deep --strict --verbose=2 /Applications/aankh.app
codesign -dv --verbose=4 /Applications/aankh.app 2>&1 | grep -Fx 'Signature=adhoc'
```

For a quarantined app, the operator can right-click and choose Open, then
confirm in System Settings, or remove quarantine after verifying the download:

```sh
xattr -dr com.apple.quarantine /Applications/aankh.app
```

## Rollback

- Yank an affected crates.io version with `cargo yank -p <crate> -V <version>`.
- Remove or mark the GitHub Release as appropriate; deleting a tag requires a
  separate operator decision.
- Delete the affected GHCR version in package settings.
- Revert the formula commit in `nishaq503/homebrew-tap`.
- Follow npm's registry policy for deprecating or unpublishing a bad version.
