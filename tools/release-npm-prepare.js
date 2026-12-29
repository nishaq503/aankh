const { copyFileSync, mkdirSync, readFileSync, writeFileSync } = require("fs");
const { join } = require("path");

const [directory, releaseFile, version, repository] = process.argv.slice(2);
if (!directory || !releaseFile || !version || !repository) throw new Error("expected package directory, release metadata, version and repository");
const release = JSON.parse(readFileSync(releaseFile));
if (release.tag_name !== `v${version}` || release.draft || release.prerelease) throw new Error("unexpected release tag or state");
const targets = ["aarch64-apple-darwin", "aarch64-unknown-linux-gnu", "x86_64-apple-darwin", "x86_64-unknown-linux-gnu"];
const supportedPlatforms = {};
for (const target of targets) {
  const artifactName = `aankhd-${target}.tar.xz`;
  const assets = release.assets.filter((asset) => asset.name === artifactName && asset.state === "uploaded");
  if (assets.length !== 1 || !/^sha256:[a-f0-9]{64}$/.test(assets[0].digest || "")) throw new Error(`missing unique trusted digest for ${artifactName}`);
  supportedPlatforms[target] = { artifactName, sha256: assets[0].digest.slice(7), bins: { aankhd: "aankhd", "aankh-adapter": "aankh-adapter" } };
}
const pkg = {
  name: "@nishaq503/aankhd", version, description: "aankh node daemon", license: "MIT OR Apache-2.0",
  repository: `https://github.com/${repository}`, engines: { node: ">=14.18", npm: ">=6" },
  dependencies: { "detect-libc": "2.1.2" },
  bin: { aankhd: "run-aankhd.js", "aankh-adapter": "run-aankh-adapter.js" },
  scripts: { postinstall: "node ./install.js" },
  artifactDownloadUrl: `https://github.com/${repository}/releases/download/v${version}`,
  supportedPlatforms,
};
mkdirSync(directory, { recursive: true });
writeFileSync(join(directory, "package.json"), `${JSON.stringify(pkg, null, 2)}\n`);
copyFileSync(join(__dirname, "release-npm-binary-install.js"), join(directory, "binary-install.js"));
copyFileSync(join(__dirname, "release-npm-entry.js"), join(directory, "binary.js"));
writeFileSync(join(directory, "install.js"), 'require("./binary").install();\n');
for (const binary of ["aankhd", "aankh-adapter"]) writeFileSync(join(directory, `run-${binary}.js`), `#!/usr/bin/env node\nrequire("./binary").run(${JSON.stringify(binary)});\n`);
