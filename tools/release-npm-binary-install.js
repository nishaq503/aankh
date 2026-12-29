const { createHash } = require("crypto");
const { createWriteStream, existsSync, mkdtempSync, mkdirSync, rmSync } = require("fs");
const http = require("http");
const https = require("https");
const net = require("net");
const tls = require("tls");
const { tmpdir } = require("os");
const { join } = require("path");
const { spawnSync } = require("child_process");
const { Transform, pipeline } = require("stream");
const { promisify } = require("util");

const pipe = promisify(pipeline);

function proxyFor(url) {
  const noProxy = process.env.NO_PROXY || process.env.no_proxy || "";
  if (noProxy.split(",").some((entry) => {
    entry = entry.trim().toLowerCase();
    const host = url.hostname.toLowerCase();
    return entry === "*" || (entry && (host === entry.replace(/^\./, "") || host.endsWith(entry.startsWith(".") ? entry : `.${entry}`)));
  })) return null;
  const value = url.protocol === "https:"
    ? process.env.HTTPS_PROXY || process.env.https_proxy
    : process.env.HTTP_PROXY || process.env.http_proxy;
  return value ? new URL(value) : null;
}

function download(address, redirects = 5) {
  return new Promise((resolve, reject) => {
    if (redirects < 0) return reject(new Error("too many redirects"));
    const url = new URL(address);
    if (url.protocol !== "https:" && url.protocol !== "http:") return reject(new Error("unsupported download protocol"));
    const proxy = proxyFor(url);
    if (proxy && proxy.protocol !== "http:") return reject(new Error("unsupported proxy protocol"));
    const headers = { "User-Agent": "aankhd-npm-installer" };
    if (proxy && (proxy.username || proxy.password)) {
      headers["Proxy-Authorization"] = `Basic ${Buffer.from(`${decodeURIComponent(proxy.username)}:${decodeURIComponent(proxy.password)}`).toString("base64")}`;
    }
    const request = (options) => {
      const client = url.protocol === "https:" ? https : http;
      const req = client.request(options, (res) => {
        if (res.statusCode >= 300 && res.statusCode < 400 && res.headers.location) {
          res.resume();
          const next = new URL(res.headers.location, url);
          if (url.protocol === "https:" && next.protocol !== "https:") return reject(new Error("insecure redirect"));
          return download(next.href, redirects - 1).then(resolve, reject);
        }
        if (res.statusCode < 200 || res.statusCode >= 300) {
          res.resume();
          return reject(new Error(`HTTP ${res.statusCode} from ${url.href}`));
        }
        resolve(res);
      });
      req.on("error", reject);
      req.end();
    };
    if (proxy && url.protocol === "https:") {
      const req = http.request({ hostname: proxy.hostname, port: proxy.port || 80, method: "CONNECT", path: `${url.hostname}:${url.port || 443}`, headers });
      req.on("connect", (res, socket) => {
        if (res.statusCode !== 200) {
          socket.destroy();
          return reject(new Error(`proxy CONNECT failed: ${res.statusCode}`));
        }
        const secure = tls.connect({ socket, host: url.hostname, servername: net.isIP(url.hostname) ? undefined : url.hostname });
        secure.on("error", reject);
        const targetHeaders = { "User-Agent": headers["User-Agent"] };
        request({ hostname: url.hostname, port: url.port || 443, path: url.pathname + url.search, headers: targetHeaders, createConnection: () => secure });
      });
      req.on("error", reject);
      req.end();
    } else if (proxy) {
      request({ hostname: proxy.hostname, port: proxy.port || 80, path: url.href, headers });
    } else {
      request({ hostname: url.hostname, port: url.port || undefined, path: url.pathname + url.search, headers });
    }
  });
}

class Package {
  constructor(platform, name, url, filename, zipExt, binaries) {
    this.platform = platform;
    this.name = name;
    this.url = url;
    this.filename = filename;
    this.zipExt = zipExt;
    this.binaries = binaries;
    this.installDirectory = join(__dirname, "node_modules", ".bin_real");
  }

  exists() {
    return Object.values(this.binaries).every((file) => existsSync(join(this.installDirectory, file)));
  }

  async install(suppressLogs = false) {
    if (this.exists()) return;
    if (!/^[a-f0-9]{64}$/.test(this.platform.sha256 || "")) throw new Error("missing trusted archive checksum");
    if (this.zipExt !== ".tar.xz") throw new Error(`unsupported archive format: ${this.zipExt}`);
    if (!suppressLogs) console.error(`Downloading release from ${this.url}`);
    const directory = mkdtempSync(join(tmpdir(), "aankhd-download-"));
    try {
      const archive = join(directory, "archive.tar.xz");
      const hash = createHash("sha256");
      const hashing = new Transform({ transform(chunk, encoding, callback) { hash.update(chunk); callback(null, chunk); } });
      await pipe(await download(this.url), hashing, createWriteStream(archive));
      if (hash.digest("hex") !== this.platform.sha256) throw new Error("archive checksum mismatch");
      rmSync(this.installDirectory, { recursive: true, force: true });
      mkdirSync(this.installDirectory, { recursive: true });
      const result = spawnSync("tar", ["xf", archive, "--strip-components", "1", "-C", this.installDirectory]);
      if (result.error) throw result.error;
      if (result.status !== 0) throw new Error(`archive extraction failed: ${result.stderr}`);
      if (!this.exists()) throw new Error("archive did not contain all expected binaries");
      if (!suppressLogs) console.error(`${this.name} has been installed!`);
    } catch (error) {
      rmSync(this.installDirectory, { recursive: true, force: true });
      throw error;
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  }

  async run(binaryName) {
    try {
      await this.install(true);
      if (!Object.hasOwnProperty.call(this.binaries, binaryName)) throw new Error(`unknown binary: ${binaryName}`);
      const result = spawnSync(join(this.installDirectory, this.binaries[binaryName]), process.argv.slice(2), { cwd: process.cwd(), stdio: "inherit" });
      if (result.error) throw result.error;
      process.exit(result.status === null ? 1 : result.status);
    } catch (error) {
      console.error(`Error fetching release: ${error.message}`);
      process.exit(1);
    }
  }
}

module.exports.Package = Package;
