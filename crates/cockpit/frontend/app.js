const $ = (id) => document.getElementById(id);
const tauri = window.__TAURI__;
const fmt = (value, digits = 1) =>
  value == null ? "—" : Number(value).toFixed(digits);

const esc = (value) =>
  String(value).replace(
    /[&<>"]/g,
    (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[ch],
  );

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
  const detail = g.detail ? ` · ${esc(g.detail)}` : "";
  return `<div class="gauge" data-gauge="${esc(g.label)}">
    <div class="gauge-head"><span class="gauge-label">${esc(g.label)}</span><span class="gauge-value">${fmt(value)}${esc(g.unit)}${detail}</span></div>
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
  const stText = e.liveness === "up" ? `up · ${esc(e.readiness)}` : "down";
  const reason = e.reason ? ` (${esc(e.reason)})` : "";
  const models = e.models.length ? esc(e.models.join(", ")) : "no models";
  const kv =
    e.kv_pct == null
      ? ""
      : `KV ${fmt(e.kv_pct, 0)}%${e.kv_detail ? " " + esc(e.kv_detail) : ""}`;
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
  return `<div class="engine-row" data-engine="${esc(e.engine)}">
    <div><span class="engine-name">${esc(e.engine)}</span> <span class="st ${stClass}">${stText}${reason}</span><div class="card-tags">${models}</div></div>
    <div class="engine-metrics"><span>${running}</span></div>
    <div class="engine-metrics"><span>${kv}</span><span>${decode}</span><span>${prompt}</span></div>
    <div>${sparkline(e.spark, 110)}</div>
  </div>`;
}

function nodeHtml(n) {
  const tags = n.tags.length ? esc(n.tags.join(" · ")) : "";
  const gpus = n.gpus
    .map(
      (g) =>
        `<div class="gpu-line"><span class="gpu-name">GPU${g.index} ${esc(g.name)}</span><span>${fmt(g.util.value, 0)}%</span>${g.memory.value == null ? "" : `<span>mem ${fmt(g.memory.value, 0)}%</span>`}${g.power_watts == null ? "" : `<span>${fmt(g.power_watts, 0)} W</span>`}${g.temp_c == null ? "" : `<span>${fmt(g.temp_c, 0)} °C</span>`}${g.pcie ? `<span>${esc(g.pcie)}</span>` : ""}</div>`,
    )
    .join("");
  const engines = n.engines.length
    ? `<div class="engines">${n.engines.map(engineHtml).join("")}</div>`
    : "";
  return `<article class="card" data-node="${esc(n.node_id)}">
    <div class="card-head"><span class="dot ${n.connected ? "on" : ""}"></span><span class="card-title">${esc(n.name)}</span><span class="card-tags">${tags}</span><span class="card-id">${esc(n.node_id.slice(0, 8))}</span><button class="btn btn-danger btn-sm" type="button" data-revoke="${esc(n.node_id)}" aria-label="revoke ${esc(n.name)}">Revoke</button></div>
    ${gaugeHtml(n.os.cpu, 140)}
    ${gaugeHtml(n.os.memory, 140)}
    ${n.os.swap ? gaugeHtml(n.os.swap, 140) : ""}
    <div class="card-tags">Memory pressure: ${esc(n.os.memory_pressure ?? "unknown")}</div>
    ${gpus}
    ${engines}
  </article>`;
}

let viewNodes = new Map();
let nodesRendered = false;
let activeTab = "nodes";
let lastEpoch = null;
let joinAlert = null;

const TABS = ["nodes", "workflows", "runs", "hitl", "lab"];

function showTab(name) {
  activeTab = name;
  for (const tab of TABS) {
    $(`tab-${tab}`).classList.toggle("tab-active", name === tab);
    $(tab).classList.toggle("hidden", name !== tab);
  }
  $("empty").classList.toggle("hidden", name !== "nodes" || nodesRendered);
  if (name === "workflows") editorRefresh();
  if (name === "runs" || name === "hitl") runsRefresh();
  if (name === "lab") labRefresh();
}

function renderView(view) {
  viewNodes = new Map(view.nodes.map((n) => [n.node_id, n]));
  nodesRendered = true;
  $("node-cards").innerHTML = view.nodes.map(nodeHtml).join("");
  $("hub-chip").textContent = `hub ${view.hub_node_id.slice(0, 8)}`;
  $("hub-chip").title = view.hub_node_id;
  $("hub-chip").classList.remove("hidden");
  renderStorageAlert(view.storage);
  if (activeTab === "nodes") {
    $("empty").classList.add("hidden");
    $("nodes").classList.remove("hidden");
  }
}

function patchLive(live) {
  if (!live) return;
  const node = viewNodes.get(live.node_id);
  if (!node) return;
  const card = document.querySelector(`[data-node="${live.node_id}"]`);
  if (!card) return;
  const withHistory = (gauge, previous) =>
    gauge && {
      ...gauge,
      spark: previous?.spark || [],
      high_water: previous?.high_water ?? null,
    };
  const updated = {
    ...node,
    os: {
      cpu: withHistory(live.os.cpu, node.os.cpu),
      memory: withHistory(live.os.memory, node.os.memory),
      swap: withHistory(live.os.swap, node.os.swap),
      memory_pressure: live.os.memory_pressure,
    },
    gpus: live.gpus.map((gpu) => {
      const previous = node.gpus.find((item) => item.index === gpu.index);
      return {
        ...gpu,
        util: withHistory(gpu.util, previous?.util),
        memory: withHistory(gpu.memory, previous?.memory),
      };
    }),
    engines: live.engines.map((engine) => {
      const previous = node.engines.find((item) => item.engine === engine.engine);
      return {
        ...engine,
        spark: previous?.spark || [],
        kv_high_water: previous?.kv_high_water ?? null,
      };
    }),
  };
  viewNodes.set(live.node_id, updated);
  const revokeFocused = card.querySelector("[data-revoke]") === document.activeElement;
  card.outerHTML = nodeHtml(updated);
  if (revokeFocused)
    document
      .querySelector(`[data-node="${live.node_id}"] [data-revoke]`)
      ?.focus({ preventScroll: true });
}

function onNodeStatus(status) {
  const card = document.querySelector(`[data-node="${status.node_id}"]`);
  if (!card) return;
  const dot = card.querySelector(".dot");
  if (dot) dot.classList.toggle("on", status.connected);
  const node = viewNodes.get(status.node_id);
  if (node) node.connected = status.connected;
}

function pushAlert(key, html, tone) {
  const strip = $("alerts");
  let alert = strip.querySelector(`[data-alert="${key}"]`);
  if (!alert) {
    alert = document.createElement("div");
    alert.dataset.alert = key;
    strip.appendChild(alert);
  }
  alert.className = `alert alert-${tone}`;
  alert.innerHTML = html;
}

function dismissAlert(key) {
  const alert = $("alerts").querySelector(`[data-alert="${key}"]`);
  if (alert) alert.remove();
}

function confirmDialog(message, confirmLabel) {
  if (document.querySelector('[role="alertdialog"]')) return Promise.resolve(false);
  return new Promise((resolve) => {
    const opener = document.activeElement;
    const overlay = document.createElement("div");
    overlay.className = "modal";
    overlay.innerHTML = `<div class="modal-card" role="alertdialog" aria-modal="true" aria-labelledby="confirm-dialog-title" aria-describedby="confirm-dialog-message">
      <header class="modal-head"><h3 id="confirm-dialog-title">Confirm</h3></header>
      <p id="confirm-dialog-message">${esc(message)}</p>
      <footer class="modal-actions">
        <button class="btn" type="button" data-confirm-cancel>Cancel</button>
        <button class="btn btn-danger" type="button" data-confirm-ok>${esc(confirmLabel)}</button>
      </footer>
    </div>`;
    document.body.appendChild(overlay);
    const ok = overlay.querySelector("[data-confirm-ok]");
    const cancel = overlay.querySelector("[data-confirm-cancel]");
    const close = (result) => {
      overlay.remove();
      document.removeEventListener("keydown", onKeydown, true);
      if (opener && opener.isConnected) opener.focus();
      resolve(result);
    };
    const onKeydown = (event) => {
      if (event.key === "Escape") {
        event.preventDefault();
        close(false);
      } else if (event.key === "Tab") {
        event.preventDefault();
        (event.shiftKey ? cancel : ok).focus();
      }
    };
    overlay.addEventListener("click", (event) => {
      if (
        event.target === overlay ||
        event.target.closest("[data-confirm-cancel]")
      )
        close(false);
      else if (event.target.closest("[data-confirm-ok]")) close(true);
    });
    document.addEventListener("keydown", onKeydown, true);
    cancel.focus();
  });
}

function gib(bytes) {
  return (bytes / 1073741824).toFixed(1);
}

function renderStorageAlert(storage) {
  if (!storage || !storage.under_pressure) {
    dismissAlert("disk");
    return;
  }
  pushAlert(
    "disk",
    `<strong>Disk pressure on ${esc(storage.node_id.slice(0, 8))}:</strong> ${gib(storage.free_bytes)} GiB free, under the ${gib(storage.threshold_bytes)} GiB threshold. Purge weights or run trees on the storage machine (<code>aankhd storage purge</code>).`,
    "bad",
  );
}

function onRosterOutcome(outcome) {
  if (outcome.admitted) {
    dismissAlert("join");
    setStatus(`admitted ${outcome.admitted.slice(0, 8)}`);
  } else if (outcome.revoked) {
    setStatus(`revoked ${outcome.revoked.slice(0, 8)}`);
    if (joinAlert && joinAlert.node_id === outcome.revoked) {
      dismissAlert("join-confirm");
      joinAlert = null;
    }
  } else if (outcome.refused) {
    const reason = String(outcome.refused).replaceAll("_", " ");
    pushAlert(
      "join",
      `<strong>Introduction refused:</strong> ${esc(reason)}. <button class="btn btn-sm" type="button" data-retry-admit>Retry</button>`,
      "warn",
    );
  }
}

function onJoinReport(report) {
  const failed = report.peers.filter((peer) => peer.outcome !== "confirmed");
  if (!failed.length) {
    dismissAlert("join-confirm");
    joinAlert = null;
    return;
  }
  const keep = joinAlert && joinAlert.node_id === report.node_id;
  joinAlert = { node_id: report.node_id, degraded: Boolean(keep && joinAlert.degraded), failed };
  renderJoinAlert();
}

function renderJoinAlert() {
  if (!joinAlert) return;
  const { node_id, degraded, failed } = joinAlert;
  const marks = failed
    .map((peer) => {
      const node = viewNodes.get(peer.node_id);
      const label = node ? node.name : peer.node_id.slice(0, 8);
      const outcome =
        peer.outcome === "unreachable"
          ? "unreachable"
          : `refused (${esc(String(peer.outcome.refused).replaceAll("_", " "))})`;
      return `${esc(label)}: ${outcome}`;
    })
    .join(", ");
  const lead = degraded
    ? `<strong>Join proceeding degraded for ${esc(node_id.slice(0, 8))}:</strong> ${marks}. The alert persists until a retry succeeds.`
    : `<strong>Peer confirmation failed for ${esc(node_id.slice(0, 8))}:</strong> ${marks}.`;
  const buttons = [
    `<button class="btn btn-sm" type="button" data-join-retry="${esc(node_id)}">Retry</button>`,
  ];
  if (!degraded) {
    buttons.push(
      `<button class="btn btn-sm" type="button" data-join-proceed="${esc(node_id)}">Proceed degraded</button>`,
    );
  }
  buttons.push(
    `<button class="btn btn-danger btn-sm" type="button" data-join-abort="${esc(node_id)}">Abort</button>`,
  );
  pushAlert("join-confirm", `${lead} ${buttons.join(" ")}`, "warn");
}

async function joinAlertClick(event) {
  const retry = event.target.dataset.joinRetry;
  const proceed = event.target.dataset.joinProceed;
  const abort = event.target.dataset.joinAbort;
  if (retry) {
    try {
      await tauri.core.invoke("join_resolve", { nodeId: retry, action: "retry" });
      setStatus(`re-attempting peer confirmation for ${retry.slice(0, 8)}…`);
    } catch (error) {
      pushAlert("join-fail", `<strong>Join retry failed:</strong> ${esc(error)}`, "bad");
    }
  } else if (proceed) {
    try {
      await tauri.core.invoke("join_resolve", { nodeId: proceed, action: "proceed_degraded" });
      if (joinAlert) {
        joinAlert.degraded = true;
        renderJoinAlert();
      }
      setStatus(`join proceeding degraded for ${proceed.slice(0, 8)}`);
    } catch (error) {
      pushAlert("join-fail", `<strong>Proceed degraded failed:</strong> ${esc(error)}`, "bad");
    }
  } else if (abort) {
    const node = viewNodes.get(abort);
    const label = node ? node.name : abort.slice(0, 8);
    const confirmed = await confirmDialog(
      `Abort the introduction of ${label} (${abort.slice(0, 8)})? The node is revoked on every machine and must be re-admitted.`,
      "Abort",
    );
    if (!confirmed) return;
    try {
      await tauri.core.invoke("revoke_node", { nodeId: abort });
      dismissAlert("join-confirm");
      joinAlert = null;
    } catch (error) {
      pushAlert("abort-fail", `<strong>Abort failed:</strong> ${esc(error)}`, "bad");
    }
  }
}

async function admitSubmit(event) {
  event.preventDefault();
  const public_key = $("admit-key").value.trim();
  if (!public_key) return;
  const name = $("admit-name").value.trim();
  const tags = $("admit-tags")
    .value.split(",")
    .map((tag) => tag.trim())
    .filter(Boolean);
  try {
    await tauri.core.invoke("admit_node", {
      publicKey: public_key,
      name: name || null,
      tags,
    });
    setStatus(`introduction sent for ${public_key.slice(0, 16)}…`);
  } catch (error) {
    pushAlert(
      "join-fail",
      `<strong>Admit failed:</strong> ${esc(error)}`,
      "bad",
    );
  }
}

async function revokeClick(event) {
  const node_id = event.target.dataset.revoke;
  if (!node_id) return;
  const node = viewNodes.get(node_id);
  const label = node ? node.name : node_id.slice(0, 8);
  const confirmed = await confirmDialog(
    `Revoke ${label} (${node_id.slice(0, 8)})? The node leaves the roster on every machine.`,
    "Revoke",
  );
  if (!confirmed) return;
  try {
    await tauri.core.invoke("revoke_node", { nodeId: node_id });
  } catch (error) {
    pushAlert(
      "revoke-fail",
      `<strong>Revocation failed:</strong> ${esc(error)}`,
      "bad",
    );
  }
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
    $("cockpit-key").textContent = id.public_key;
    $("cockpit-admit-command").textContent =
      `aankhd admit --public-key ${id.public_key} --name cockpit --operator`;
  } catch (error) {
    $("cockpit-key").textContent = String(error);
    $("cockpit-admit-command").textContent =
      "Admission command unavailable until the key is loaded.";
  }
  await tauri.event.listen("cockpit://connection", (event) => {
    const chip = $("conn-chip");
    const payload = event.payload || {};
    if (payload.state === "connected") {
      chip.textContent = "connected";
      chip.className = "chip chip-ok";
      $("epoch-chip").textContent = `epoch ${payload.epoch}`;
      $("epoch-chip").classList.remove("hidden");
      if (lastEpoch !== null && payload.epoch !== lastEpoch) {
        pushAlert(
          "epoch",
          `<strong>Promotion:</strong> hub authority is now epoch ${payload.epoch} (was ${lastEpoch}).`,
          "warn",
        );
      }
      lastEpoch = payload.epoch;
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
  $("tab-lab").addEventListener("click", () => showTab("lab"));
  await tauri.event.listen("cockpit://roster-outcome", (event) =>
    onRosterOutcome(event.payload),
  );
  await tauri.event.listen("cockpit://join", (event) =>
    onJoinReport(event.payload),
  );
  $("admit-form").addEventListener("submit", admitSubmit);
  $("alerts").addEventListener("click", (event) => {
    if (event.target.dataset.retryAdmit !== undefined) {
      $("admit-form").requestSubmit();
    }
    joinAlertClick(event);
  });
  $("node-cards").addEventListener("click", revokeClick);
}

init();
