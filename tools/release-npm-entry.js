const { Package } = require("./binary-install");
const { artifactDownloadUrl, supportedPlatforms } = require("./package.json");
const libc = require("detect-libc");

function getPackage() {
  const arch = { arm64: "aarch64", x64: "x86_64" }[process.arch];
  const os = { darwin: "apple-darwin", linux: "unknown-linux-gnu" }[process.platform];
  const target = `${arch}-${os}`;
  const platform = supportedPlatforms[target];
  if (!platform) throw new Error(`unsupported platform: ${process.platform}/${process.arch}`);
  if (process.platform === "linux") {
    const version = (libc.versionSync() || "").split(".").map(Number);
    if (libc.familySync() !== libc.GLIBC || !Number.isInteger(version[0]) || !Number.isInteger(version[1]) || version[0] < 2 || (version[0] === 2 && version[1] < 31)) throw new Error("aankhd requires glibc 2.31 or newer");
  }
  return new Package(platform, "aankhd", `${artifactDownloadUrl}/${platform.artifactName}`, platform.artifactName, ".tar.xz", platform.bins);
}

function fail(error) {
  console.error(`Error fetching release: ${error.message}`);
  process.exitCode = 1;
}

async function install() {
  try { await getPackage().install(); } catch (error) { fail(error); }
}

async function run(binary) {
  try { await getPackage().run(binary); } catch (error) { fail(error); }
}

module.exports = { install, run };
