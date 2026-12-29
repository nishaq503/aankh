const assert = require("assert");
const { createHash } = require("crypto");
const fs = require("fs");
const os = require("os");
const path = require("path");
const { spawnSync } = require("child_process");

const root = fs.mkdtempSync(path.join(os.tmpdir(), "aankhd-npm-test-"));
function execute(command, args, options = {}) {
  const result = spawnSync(command, args, { encoding: "utf8", ...options });
  if (result.error) throw result.error;
  return result;
}
function success(command, args, options) {
  const result = execute(command, args, options);
  assert.strictEqual(result.status, 0, `${command}: ${result.stdout}\n${result.stderr}`);
  return result.stdout.trim();
}
try {
  const source = path.join(root, "archive", "aankhd-target");
  fs.mkdirSync(source, { recursive: true });
  for (const name of ["aankhd", "aankh-adapter"]) fs.writeFileSync(path.join(source, name), `#!/bin/sh\necho ${name}-fixture\n`, { mode: 0o755 });
  const archive = path.join(root, "good.tar.xz");
  success("tar", ["cJf", archive, "-C", path.dirname(source), path.basename(source)]);
  const contents = fs.readFileSync(archive);
  const digest = createHash("sha256").update(contents).digest("hex");
  const corrupted = Buffer.from(contents);
  corrupted[Math.floor(corrupted.length / 2)] ^= 1;
  fs.writeFileSync(path.join(root, "bad.tar.xz"), corrupted);
  const targets = ["aarch64-apple-darwin", "aarch64-unknown-linux-gnu", "x86_64-apple-darwin", "x86_64-unknown-linux-gnu"];
  const release = { tag_name: "v0.1.0", draft: false, prerelease: false, assets: targets.map((target) => ({ name: `aankhd-${target}.tar.xz`, state: "uploaded", digest: `sha256:${digest}` })) };
  const releasePath = path.join(root, "release.json");
  fs.writeFileSync(releasePath, JSON.stringify(release));
  const packageDir = path.join(root, "package");
  success(process.execPath, [path.join(__dirname, "release-npm-prepare.js"), packageDir, releasePath, "0.1.0", "example/aankh"]);
  const cache = path.join(root, "cache");
  const env = { ...process.env, HOME: root, npm_config_cache: cache, npm_config_userconfig: path.join(root, "user.npmrc"), npm_config_globalconfig: path.join(root, "global.npmrc"), NO_PROXY: "*" };
  const pack = (directory) => success("npm", ["pack", "--offline", "--pack-destination", root, directory], { cwd: root, env }).split("\n").pop();
  const packageTar = path.join(root, pack(packageDir));
  const libcDir = path.join(root, "detect-libc");
  fs.mkdirSync(libcDir);
  fs.writeFileSync(path.join(libcDir, "package.json"), JSON.stringify({ name: "detect-libc", version: "2.1.2", main: "index.js" }));
  fs.writeFileSync(path.join(libcDir, "index.js"), 'module.exports = { GLIBC: "glibc", familySync: () => "glibc", versionSync: () => "2.31" };\n');
  const libcTar = path.join(root, pack(libcDir));
  const mock = path.join(root, "mock-https.js");
  fs.writeFileSync(mock, `const https = require("https");\nconst { EventEmitter } = require("events");\nconst fs = require("fs");\nhttps.request = (_options, callback) => { const request = new EventEmitter(); request.end = () => { const response = fs.createReadStream(process.env.FIXTURE_ARCHIVE); response.statusCode = 200; response.headers = {}; process.nextTick(() => callback(response)); }; return request; };\n`);
  const tarPath = success("which", ["tar"]);
  const bin = path.join(root, "bin");
  fs.mkdirSync(bin);
  fs.writeFileSync(path.join(bin, "tar"), `#!/bin/sh\necho extracted >> "$EXTRACTION_MARKER"\nexec "${tarPath}" "$@"\n`, { mode: 0o755 });
  for (const [label, fixture] of [["good", archive], ["bad", path.join(root, "bad.tar.xz")]]) {
    const consumer = path.join(root, label);
    const marker = path.join(consumer, "extracted");
    fs.mkdirSync(consumer);
    fs.writeFileSync(path.join(consumer, "package.json"), '{"name":"fixture-consumer","version":"1.0.0","private":true,"allowScripts":{"@nishaq503/aankhd":true}}\n');
    const installEnv = { ...env, PATH: `${bin}${path.delimiter}${env.PATH}`, NODE_OPTIONS: `--require=${mock}`, npm_config_dangerously_allow_all_scripts: "true", FIXTURE_ARCHIVE: fixture, EXTRACTION_MARKER: marker };
    const result = execute("npm", ["install", "--offline", "--foreground-scripts", "--no-audit", "--no-fund", packageTar, libcTar], { cwd: consumer, env: installEnv });
    if (label === "good") {
      assert.strictEqual(result.status, 0, result.stdout + result.stderr);
      assert.ok(fs.existsSync(marker), result.stdout + result.stderr);
      const output = success(path.join(consumer, "node_modules", ".bin", "aankhd"), [], { cwd: consumer, env: installEnv });
      assert.strictEqual(output, "aankhd-fixture");
      assert.ok(fs.existsSync(path.join(consumer, "node_modules", "@nishaq503", "aankhd", "node_modules", ".bin_real", "aankh-adapter")));
    } else {
      assert.notStrictEqual(result.status, 0, result.stdout + result.stderr);
      assert.match(result.stdout + result.stderr, /archive checksum mismatch/);
      assert.ok(!fs.existsSync(marker), "corrupt archive reached extraction");
    }
  }
  const deferred = path.join(root, "deferred");
  const deferredMarker = path.join(deferred, "extracted");
  fs.mkdirSync(deferred);
  fs.writeFileSync(path.join(deferred, "package.json"), '{"name":"deferred-consumer","version":"1.0.0","private":true}\n');
  const deferredEnv = { ...env, PATH: `${bin}${path.delimiter}${env.PATH}`, NODE_OPTIONS: `--require=${mock}`, FIXTURE_ARCHIVE: path.join(root, "bad.tar.xz"), EXTRACTION_MARKER: deferredMarker };
  success("npm", ["install", "--offline", "--ignore-scripts", "--no-audit", "--no-fund", packageTar, libcTar], { cwd: deferred, env: deferredEnv });
  const deferredRun = execute(path.join(deferred, "node_modules", ".bin", "aankhd"), [], { cwd: deferred, env: deferredEnv });
  assert.notStrictEqual(deferredRun.status, 0);
  assert.match(deferredRun.stderr, /archive checksum mismatch/);
  assert.ok(!fs.existsSync(deferredMarker), "deferred corrupt archive reached extraction");
  delete release.assets[0].digest;
  fs.writeFileSync(releasePath, JSON.stringify(release));
  assert.notStrictEqual(execute(process.execPath, [path.join(__dirname, "release-npm-prepare.js"), path.join(root, "invalid"), releasePath, "0.1.0", "example/aankh"]).status, 0);
  console.log("npm verified install, corrupt and deferred archive rejection, and missing digest rejection passed");
} finally {
  fs.rmSync(root, { recursive: true, force: true });
}
