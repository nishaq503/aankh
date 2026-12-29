const assert = require("assert");
const { createHash } = require("crypto");
const fs = require("fs");
const http = require("http");
const https = require("https");
const net = require("net");
const os = require("os");
const path = require("path");
const { spawn, spawnSync } = require("child_process");

const root = fs.mkdtempSync(path.join(os.tmpdir(), "aankhd-npm-network-"));
function execute(command, args) {
  const result = spawnSync(command, args, { encoding: "utf8" });
  if (result.error) throw result.error;
  if (result.status !== 0) throw new Error(`${command}: ${result.stderr}`);
}
function listen(server) {
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => resolve(server.address().port));
  });
}
function child(command, args, env) {
  return new Promise((resolve, reject) => {
    const process = spawn(command, args, { env, stdio: ["ignore", "pipe", "pipe"] });
    let output = "";
    process.stdout.on("data", (data) => { output += data; });
    process.stderr.on("data", (data) => { output += data; });
    process.on("error", reject);
    process.on("close", (status) => resolve({ status, output }));
  });
}
async function main() {
  execute("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", path.join(root, "key.pem"), "-out", path.join(root, "cert.pem"), "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1"]);
  const source = path.join(root, "source", "archive");
  fs.mkdirSync(source, { recursive: true });
  for (const name of ["aankhd", "aankh-adapter"]) fs.writeFileSync(path.join(source, name), `${name}-fixture`);
  const archive = path.join(root, "archive.tar.xz");
  execute("tar", ["cJf", archive, "-C", path.dirname(source), path.basename(source)]);
  const contents = fs.readFileSync(archive);
  const digest = createHash("sha256").update(contents).digest("hex");
  let requests = [];
  let connects = [];
  const server = https.createServer({ key: fs.readFileSync(path.join(root, "key.pem")), cert: fs.readFileSync(path.join(root, "cert.pem")) }, (req, res) => {
    requests.push({ path: req.url, proxyAuthorization: req.headers["proxy-authorization"] });
    if (req.url === "/redirect") {
      res.writeHead(302, { location: "/archive" });
      res.end();
    } else if (req.url === "/downgrade") {
      res.writeHead(302, { location: "http://127.0.0.1/insecure" });
      res.end();
    } else if (req.url === "/archive") {
      res.end(contents);
    } else {
      res.writeHead(404);
      res.end();
    }
  });
  const proxy = http.createServer();
  proxy.on("connect", (req, socket, head) => {
    connects.push({ target: req.url, authorization: req.headers["proxy-authorization"] });
    const [host, port] = req.url.split(":");
    const upstream = net.connect(Number(port), host, () => {
      socket.write("HTTP/1.1 200 Connection Established\r\n\r\n");
      if (head.length) upstream.write(head);
      socket.pipe(upstream);
      upstream.pipe(socket);
    });
    upstream.on("error", () => socket.destroy());
    socket.on("error", () => upstream.destroy());
  });
  try {
    const serverPort = await listen(server);
    const proxyPort = await listen(proxy);
    const installerDir = path.join(root, "package");
    fs.mkdirSync(installerDir);
    fs.copyFileSync(path.join(__dirname, "release-npm-binary-install.js"), path.join(installerDir, "binary-install.js"));
    fs.writeFileSync(path.join(installerDir, "run.js"), 'const { Package } = require("./binary-install");\nconst platform = { sha256: process.argv[3] };\nnew Package(platform, "fixture", process.argv[2], "archive.tar.xz", ".tar.xz", { aankhd: "aankhd", "aankh-adapter": "aankh-adapter" }).install().catch((error) => { console.error(error.message); process.exitCode = 1; });\n');
    const env = { ...process.env, HOME: root, NODE_EXTRA_CA_CERTS: path.join(root, "cert.pem"), HTTPS_PROXY: `http://fixture:password@127.0.0.1:${proxyPort}`, https_proxy: "", NO_PROXY: "", no_proxy: "" };
    const base = `https://127.0.0.1:${serverPort}`;
    const installed = await child(process.execPath, [path.join(installerDir, "run.js"), `${base}/redirect`, digest], env);
    assert.strictEqual(installed.status, 0, installed.output);
    assert.deepStrictEqual(requests.map((request) => request.path), ["/redirect", "/archive"]);
    assert.strictEqual(connects.length, 2);
    for (const connection of connects) {
      assert.strictEqual(connection.target, `127.0.0.1:${serverPort}`);
      assert.strictEqual(connection.authorization, `Basic ${Buffer.from("fixture:password").toString("base64")}`);
    }
    assert.ok(requests.every((request) => request.proxyAuthorization === undefined));
    assert.strictEqual(fs.readFileSync(path.join(installerDir, "node_modules", ".bin_real", "aankhd"), "utf8"), "aankhd-fixture");
    fs.rmSync(path.join(installerDir, "node_modules"), { recursive: true, force: true });
    requests = [];
    connects = [];
    const downgrade = await child(process.execPath, [path.join(installerDir, "run.js"), `${base}/downgrade`, digest], env);
    assert.notStrictEqual(downgrade.status, 0, downgrade.output);
    assert.match(downgrade.output, /insecure redirect/);
    assert.deepStrictEqual(requests.map((request) => request.path), ["/downgrade"]);
    assert.strictEqual(connects.length, 1);
    assert.ok(!fs.existsSync(path.join(installerDir, "node_modules", ".bin_real", "aankhd")));
    requests = [];
    connects = [];
    const untrusted = await child(process.execPath, [path.join(installerDir, "run.js"), `${base}/archive`, digest], { ...env, NODE_EXTRA_CA_CERTS: "" });
    assert.notStrictEqual(untrusted.status, 0, untrusted.output);
    assert.match(untrusted.output, /certificate/i);
    assert.strictEqual(requests.length, 0);
    assert.strictEqual(connects.length, 1);
    assert.ok(!fs.existsSync(path.join(installerDir, "node_modules", ".bin_real", "aankhd")));
    requests = [];
    connects = [];
    const direct = await child(process.execPath, [path.join(installerDir, "run.js"), `${base}/redirect`, digest], { ...env, NO_PROXY: "127.0.0.1" });
    assert.strictEqual(direct.status, 0, direct.output);
    assert.deepStrictEqual(requests.map((request) => request.path), ["/redirect", "/archive"]);
    assert.strictEqual(connects.length, 0);
    console.log("HTTPS redirects, CONNECT proxy, TLS trust, no-proxy, and downgrade rejection passed");
  } finally {
    server.close();
    proxy.close();
  }
}
main().catch((error) => { console.error(error); process.exitCode = 1; }).finally(() => fs.rmSync(root, { recursive: true, force: true }));
