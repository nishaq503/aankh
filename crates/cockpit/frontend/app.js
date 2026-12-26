const $ = (id) => document.getElementById(id);
const tauri = window.__TAURI__;
const fmt = (value, digits = 1) =>
  value == null ? "—" : Number(value).toFixed(digits);

function sparkline(points, width = 120, height = 26) {
  if (!points || points.length === 0) return "";
  const avgs = points.map((p) => p.avg);
  const min = Math.min(...avgs);
  const max = Math.max(...avgs);
  const span = max - min || 1;
  const step = points.length > 1 ? width / (points.length - 1) : width;
  const pts = points
    .map(
      (p, i) =>
        `${(i * step).toFixed(1)},${(height - 2 - ((p.avg - min) / span) * (height - 4)).toFixed(1)}`,
    )
    .join(" ");
  return `<svg class="spark" width="${width}" height="${height}" viewBox="0 0 ${width} ${height}"><polyline points="${pts}" fill="none" stroke="currentColor" stroke-width="1.5"/></svg>`;
}

function gaugeHtml(g, sparkWidth) {
  const value = g.value;
  const pct = value == null ? 0 : Math.max(0, Math.min(100, value));
  const tone = pct >= 90 ? "crit" : pct >= 70 ? "hot" : "";
  const tick =
    g.high_water == null
      ? ""
      : `<span class="bar-hwm" style="left:${Math.min(100, g.high_water).toFixed(1)}%"></span>`;
  const detail = g.detail ? ` · ${g.detail}` : "";
  return `<div class="gauge" data-gauge="${g.label}">
    <div class="gauge-head"><span class="gauge-label">${g.label}</span><span class="gauge-value">${fmt(value)}${g.unit}${detail}</span></div>
    <div class="gauge-row"><div class="bar"><span class="bar-fill ${tone}" style="width:${pct.toFixed(1)}%"></span>${tick}</div>${sparkline(g.spark, sparkWidth)}</div>
  </div>`;
}

function engineHtml(e) {
  const stClass =
    e.liveness === "up"
      ? e.readiness === "ready"
        ? "st-up"
        : "st-loading"
      : "st-down";
  const stText = e.liveness === "up" ? `up · ${e.readiness}` : "down";
  const reason = e.reason ? ` (${e.reason})` : "";
  const models = e.models.length ? e.models.join(", ") : "no models";
  const kv =
    e.kv_pct == null
      ? ""
      : `KV ${fmt(e.kv_pct, 0)}%${e.kv_detail ? " " + e.kv_detail : ""}`;
  const running =
    e.requests_running == null
      ? ""
      : `run ${e.requests_running}${e.requests_waiting == null ? "" : " wait " + e.requests_waiting}`;
  const decode =
    e.decode_tok_per_sec == null
      ? ""
      : `dec ${fmt(e.decode_tok_per_sec, 0)} t/s`;
  const prompt =
    e.prompt_tok_per_sec == null
      ? ""
      : `pre ${fmt(e.prompt_tok_per_sec, 0)} t/s`;
  return `<div class="engine-row" data-engine="${e.engine}">
    <div><span class="engine-name">${e.engine}</span> <span class="st ${stClass}">${stText}${reason}</span><div class="card-tags">${models}</div></div>
    <div class="engine-metrics"><span>${running}</span></div>
    <div class="engine-metrics"><span>${kv}</span><span>${decode}</span><span>${prompt}</span></div>
    <div>${sparkline(e.spark, 110)}</div>
  </div>`;
}

function nodeHtml(n) {
  const tags = n.tags.length ? n.tags.join(" · ") : "";
  const gpus = n.gpus
    .map(
      (g) =>
        `<div class="gpu-line"><span class="gpu-name">GPU${g.index} ${g.name}</span><span>${fmt(g.util.value, 0)}%</span>${g.memory.value == null ? "" : `<span>mem ${fmt(g.memory.value, 0)}%</span>`}${g.power_watts == null ? "" : `<span>${fmt(g.power_watts, 0)} W</span>`}${g.temp_c == null ? "" : `<span>${fmt(g.temp_c, 0)} °C</span>`}${g.pcie ? `<span>${g.pcie}</span>` : ""}</div>`,
    )
    .join("");
  const engines = n.engines.length
    ? `<div class="engines">${n.engines.map(engineHtml).join("")}</div>`
    : "";
  return `<article class="card" data-node="${n.node_id}">
    <div class="card-head"><span class="dot ${n.connected ? "on" : ""}"></span><span class="card-title">${n.name}</span><span class="card-tags">${tags}</span><span class="card-id">${n.node_id.slice(0, 8)}</span></div>
    ${gaugeHtml(n.os.cpu, 140)}
    ${gaugeHtml(n.os.memory, 140)}
    ${n.os.swap ? gaugeHtml(n.os.swap, 140) : ""}
    ${gpus}
    ${engines}
  </article>`;
}

let viewNodes = new Map();
let nodesRendered = false;
let activeTab = "nodes";

const TABS = ["nodes", "workflows", "runs", "hitl"];

function showTab(name) {
  activeTab = name;
  for (const tab of TABS) {
    $(`tab-${tab}`).classList.toggle("tab-active", name === tab);
    $(tab).classList.toggle("hidden", name !== tab);
  }
  $("empty").classList.toggle("hidden", name !== "nodes" || nodesRendered);
  if (name === "workflows") editorRefresh();
  if (name === "runs" || name === "hitl") runsRefresh();
}

function renderView(view) {
  viewNodes = new Map(view.nodes.map((n) => [n.node_id, n]));
  nodesRendered = true;
  $("nodes").innerHTML = view.nodes.map(nodeHtml).join("");
  if (activeTab === "nodes") {
    $("empty").classList.add("hidden");
    $("nodes").classList.remove("hidden");
  }
}

function patchLive(live) {
  const node = viewNodes.get(live.node_id);
  if (!node || !live) return;
  const card = document.querySelector(`[data-node="${live.node_id}"]`);
  if (!card) return;
  const patchGauge = (target, g) => {
    const el = card.querySelector(`[data-gauge="${target.label}"]`);
    if (!el) return;
    const pct = g.value == null ? 0 : Math.max(0, Math.min(100, g.value));
    const fill = el.querySelector(".bar-fill");
    fill.style.width = `${pct.toFixed(1)}%`;
    fill.className = `bar-fill ${pct >= 90 ? "crit" : pct >= 70 ? "hot" : ""}`;
    const detail = g.detail ? ` · ${g.detail}` : "";
    el.querySelector(".gauge-value").textContent =
      `${fmt(g.value)}${g.unit}${detail}`;
  };
  patchGauge(node.os.cpu, live.os.cpu);
  patchGauge(node.os.memory, live.os.memory);
  if (live.os.swap) patchGauge(node.os.swap, live.os.swap);
}

function onNodeStatus(status) {
  const card = document.querySelector(`[data-node="${status.node_id}"]`);
  if (!card) return;
  const dot = card.querySelector(".dot");
  if (dot) dot.classList.toggle("on", status.connected);
  const node = viewNodes.get(status.node_id);
  if (node) node.connected = status.connected;
}

async function connect() {
  const url = $("hub-url").value.trim();
  const btn = $("connect-btn");
  btn.disabled = true;
  setStatus(`connecting to ${url}…`);
  try {
    await tauri.core.invoke("connect_hub", { url });
  } catch (error) {
    btn.disabled = false;
    setStatus(`connect failed: ${error}`);
  }
}

function setStatus(text) {
  $("status-text").textContent = text;
}

async function init() {
  $("connect-btn").addEventListener("click", connect);
  $("tab-nodes").addEventListener("click", () => showTab("nodes"));
  $("tab-workflows").addEventListener("click", () => showTab("workflows"));
  $("tab-runs").addEventListener("click", () => showTab("runs"));
  $("tab-hitl").addEventListener("click", () => showTab("hitl"));
  try {
    const id = await tauri.core.invoke("identity");
    $("cockpit-key").textContent = id.public_key.slice(0, 16) + "…";
    $("cockpit-key").title = id.public_key;
  } catch (error) {
    $("cockpit-key").textContent = String(error);
  }
  await tauri.event.listen("cockpit://connection", (event) => {
    const chip = $("conn-chip");
    const payload = event.payload || {};
    if (payload.state === "connected") {
      chip.textContent = "connected";
      chip.className = "chip chip-ok";
      $("epoch-chip").textContent = `epoch ${payload.epoch}`;
      $("epoch-chip").classList.remove("hidden");
      $("nodes-chip").textContent = `nodes ${payload.nodes}`;
      $("nodes-chip").classList.remove("hidden");
      $("connect-btn").disabled = false;
      setStatus(`live — ${payload.url}`);
    } else if (payload.state === "reconnecting") {
      chip.textContent = "reconnecting";
      chip.className = "chip chip-warn";
      $("connect-btn").disabled = false;
      setStatus(
        payload.reason ? `reconnecting: ${payload.reason}` : "reconnecting…",
      );
    } else {
      chip.textContent = payload.state || "disconnected";
      chip.className = "chip chip-muted";
      $("connect-btn").disabled = false;
      setStatus("idle");
    }
  });
  await tauri.event.listen("cockpit://view", (event) =>
    renderView(event.payload),
  );
  await tauri.event.listen("cockpit://live", (event) =>
    patchLive(event.payload),
  );
  await tauri.event.listen("cockpit://node-status", (event) =>
    onNodeStatus(event.payload),
  );
  await tauri.event.listen("cockpit://runs", (event) =>
    renderRuns(event.payload),
  );
  await tauri.event.listen("cockpit://hitl-outcome", (event) =>
    onHitlOutcome(event.payload),
  );
}

init();
