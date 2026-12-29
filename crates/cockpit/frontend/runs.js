const runsState = {
  view: null,
  detail: null,
  detailRunId: null,
  selectedStep: null,
  provenance: null,
  modal: null,
  reframeNote: null,
};

function timeText(ms) {
  return ms ? new Date(ms).toLocaleTimeString() : "—";
}

function shortText(text) {
  return String(text || "").slice(0, 8);
}

async function runsRefresh() {
  try {
    await tauri.core.invoke("runs_refresh");
  } catch (error) {
    setStatus(`runs failed: ${error}`);
  }
}

function renderRuns(view) {
  runsState.view = view;
  renderRunsTable(view);
  renderHitlCards(view);
  if (runsState.modal) {
    const card = view.decisions.find(
      (item) => item.decision_id === runsState.modal.decision_id,
    );
    if (card) {
      runsState.modal = card;
      $("hitl-modal").querySelector(".hitl-prompt").textContent = card.prompt;
      $("hitl-modal").querySelector(".exchange-thread").innerHTML = card.exchanges
        .map(exchangeHtml)
        .join("");
    }
  }
  if (runsState.detailRunId) loadRunDetail(runsState.detailRunId);
}

function renderRunsTable(view) {
  const rows = view.runs
    .map(
      (run) => `<tr class="runs-row" data-run="${wfEsc(run.run_id)}">
        <td class="mono" title="${wfEsc(run.run_id)}">${wfEsc(run.label)}</td>
        <td><span class="state-dot state-${wfEsc(run.state)}"></span>${wfEsc(run.state_label)}</td>
        <td>${run.steps_done}/${run.steps_total}</td>
        <td>${run.decisions || ""}</td>
        <td class="muted">${wfEsc(timeText(run.updated_ms))}</td>
      </tr>`,
    )
    .join("");
  $("runs-table").innerHTML = rows
    ? `<table class="table">
        <thead><tr><th>Run</th><th>State</th><th>Steps</th><th>Decisions</th><th>Updated</th></tr></thead>
        <tbody>${rows}</tbody>
      </table>`
    : `<p class="empty-note">No runs yet — start one with <code>aankhd workflow start</code>.</p>`;
}

function renderHitlCards(view) {
  const badge = $("hitl-badge");
  badge.textContent = String(view.decisions.length);
  badge.classList.toggle("hidden", view.decisions.length === 0);
  $("hitl-cards").innerHTML = view.decisions.length
    ? view.decisions.map(hitlCardHtml).join("")
    : `<p class="empty-note">No open decisions.</p>`;
}

function hitlCardHtml(card) {
  const choices = card.choices
    .map(
      (choice) =>
        `<button class="btn" type="button" data-choice="${wfEsc(choice)}">${wfEsc(choice.replace(/_/g, " "))}</button>`,
    )
    .join("");
  return `<article class="hitl-card" data-decision="${wfEsc(card.decision_id)}">
    <header class="hitl-card-head">
      <span class="chip chip-warn">${wfEsc(card.kind_label)}</span>
      <span class="mono muted" title="${wfEsc(card.run_id)}">${wfEsc(shortText(card.run_id))}${card.step_id ? ` · ${wfEsc(card.step_id)}` : ""}</span>
    </header>
    <p class="hitl-prompt">${wfEsc(card.prompt)}</p>
    <div class="hitl-actions">${choices}
      <button class="btn btn-primary" type="button" data-open-modal>Open…</button>
    </div>
  </article>`;
}

function openHitlModal(card) {
  runsState.modal = card;
  const modal = $("hitl-modal");
  const recovery = card.kind === "recovery";
  const rerunFields = recovery
    ? `<div class="rerun-fields">
        <input id="hitl-model" class="hub-input" type="text" placeholder="model override (optional)" spellcheck="false" />
        <input id="hitl-role" class="hub-input" type="text" placeholder="role override (optional)" spellcheck="false" />
      </div>`
    : "";
  const editFields = recovery
    ? `<details class="hitl-edit">
        <summary>edit definition</summary>
        <textarea id="hitl-definition" class="hitl-definition" rows="6" spellcheck="false" aria-label="workflow definition json"></textarea>
      </details>`
    : "";
  modal.innerHTML = `<div class="modal-card">
    <header class="modal-head">
      <h3 id="hitl-modal-title">${wfEsc(card.kind_label)} · ${wfEsc(card.step_id || shortText(card.run_id))}</h3>
      <button class="btn" type="button" data-close-modal aria-label="close">✕</button>
    </header>
    <p class="hitl-prompt">${wfEsc(card.prompt)}</p>
    <div class="exchange-thread">${card.exchanges.map(exchangeHtml).join("")}</div>
    <label class="field-label" for="hitl-note">note</label>
    <textarea id="hitl-note" class="hitl-note" rows="2" spellcheck="false" aria-label="note"></textarea>
    ${rerunFields}
    ${editFields}
    <p id="hitl-error" class="hitl-error hidden"></p>
    <footer class="modal-actions">
      <button class="btn" type="button" data-reframe>reframe</button>
      <span class="editor-bar-gap"></span>
      ${card.choices
        .map(
          (choice) =>
            `<button class="btn${choice === "approve" || choice === "answer" ? " btn-primary" : ""}" type="button" data-choice="${wfEsc(choice)}">${wfEsc(choice.replace(/_/g, " "))}</button>`,
        )
        .join("")}
    </footer>
  </div>`;
  modal.classList.remove("hidden");
  if (recovery) prefillDefinition(card.run_id);
  $("hitl-note").focus();
}

function exchangeHtml(turn) {
  const who = turn.author === "agent" ? "agent" : "operator";
  return `<div class="exchange exchange-${who}"><span class="exchange-author">${who}:</span> ${wfEsc(turn.text)}</div>`;
}

async function prefillDefinition(runId) {
  try {
    const definition = await tauri.core.invoke("run_definition", { runId });
    const field = $("hitl-definition");
    if (field) field.value = JSON.stringify(JSON.parse(definition), null, 2);
  } catch (error) {
    setStatus(`definition prefill failed: ${error}`);
  }
}

function closeHitlModal() {
  runsState.modal = null;
  runsState.reframeNote = null;
  const modal = $("hitl-modal");
  modal.classList.add("hidden");
  modal.innerHTML = "";
}

function showHitlError(text) {
  const field = $("hitl-error");
  if (field && !$("hitl-modal").classList.contains("hidden")) {
    field.textContent = text;
    field.classList.remove("hidden");
  } else {
    setStatus(text);
  }
}

async function resolveHitl(decisionId, choice, extra) {
  try {
    await tauri.core.invoke("hitl_resolve", { decisionId, choice, ...extra });
  } catch (error) {
    showHitlError(String(error));
  }
}

async function reframeHitl(decisionId, note) {
  if (!note.trim()) {
    showHitlError("reframe needs a note");
    return;
  }
  runsState.reframeNote = note.trim();
  try {
    await tauri.core.invoke("hitl_reframe", { decisionId, note: runsState.reframeNote });
  } catch (error) {
    runsState.reframeNote = null;
    showHitlError(String(error));
  }
}

function submitChoice(card, choice) {
  const note = ($("hitl-note")?.value || "").trim();
  if (choice === "answer" && !note) {
    showHitlError("answer requires a note");
    return;
  }
  const extra = { note: note || null };
  if (choice === "edit") {
    const definition = ($("hitl-definition")?.value || "").trim();
    if (!definition) {
      showHitlError("edit requires a definition");
      return;
    }
    extra.definition = definition;
  }
  if (choice === "rerun") {
    extra.model = ($("hitl-model")?.value || "").trim() || null;
    extra.role = ($("hitl-role")?.value || "").trim() || null;
  }
  resolveHitl(card.decision_id, choice, extra);
}

function onHitlOutcome(outcome) {
  if (!outcome || !outcome.decision_id) return;
  if (outcome.outcome === "rejected") {
    runsState.reframeNote = null;
    showHitlError(outcome.reason || "hub rejected the decision");
    return;
  }
  setStatus(`decision ${shortText(outcome.decision_id)} ${outcome.outcome}`);
  if (runsState.modal && runsState.modal.decision_id === outcome.decision_id) {
    if (outcome.outcome === "reframed") {
      const note = $("hitl-note");
      if (note.value.trim() === runsState.reframeNote) note.value = "";
      $("hitl-error").classList.add("hidden");
      runsState.reframeNote = null;
    } else {
      closeHitlModal();
    }
  }
  runsRefresh();
}

async function loadRunDetail(runId) {
  if (runsState.detailRunId !== runId) {
    runsState.provenance = null;
    runsState.detail = null;
    runsState.selectedStep = null;
    $("runs-detail").classList.add("hidden");
  }
  runsState.detailRunId = runId;
  try {
    const detail = await tauri.core.invoke("run_detail", { runId });
    if (runsState.detailRunId !== runId) return;
    runsState.detail = detail;
    renderRunDetail(detail);
  } catch (error) {
    setStatus(`run detail failed: ${error}`);
  }
}

function provenanceFileName(file) {
  if (file.kind === "events") return "Events";
  if (file.kind === "transcript")
    return `${file.step_id} · attempt ${file.attempt}`;
  return file.segments.join("/");
}

function provenanceText(data) {
  const hex = data.bytes;
  if (hex.length % 2 || /[^0-9a-f]/i.test(hex))
    throw new Error("Invalid file data");
  const bytes = new Uint8Array(hex.length / 2);
  for (let i = 0; i < bytes.length; i++)
    bytes[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  let decoded = null;
  try {
    decoded = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
  } catch (error) {
    if (!(error instanceof TypeError)) throw error;
  }
  if (decoded !== null && !decoded.includes("\0"))
    return { text: decoded, binary: false };
  return { text: hex.match(/.{1,64}/g)?.join("\n") || "", binary: true };
}

async function browseProvenance(runId, file) {
  const state = (runsState.provenance ||= { runId, files: null });
  if (state.loading) return;
  state.loading = true;
  state.error = null;
  state.opened = null;
  renderRunDetail(runsState.detail);
  try {
    if (file) {
      const data = await tauri.core.invoke("run_file", { runId, file });
      state.opened = {
        name: provenanceFileName(file),
        ...provenanceText(data),
        truncated: data.truncated,
      };
    } else {
      const data = await tauri.core.invoke("run_files", { runId });
      state.files = data.files;
    }
  } catch (error) {
    state.error = String(error);
  } finally {
    state.loading = false;
    if (runsState.provenance === state && runsState.detailRunId === runId)
      renderRunDetail(runsState.detail);
  }
}

function provenanceHtml(runId) {
  const state = runsState.provenance;
  if (state?.runId !== runId) return "";
  const status = state.loading
    ? "Loading Run provenance…"
    : state.error || (state.files?.length === 0 ? "No stored files for this Run." : "");
  const files = state.files?.length
    ? `<ul>${state.files.map((file, index) => `<li><button type="button" class="btn" data-run-file="${index}" ${state.loading ? "disabled" : ""}>${wfEsc(provenanceFileName(file))}</button></li>`).join("")}</ul>`
    : "";
  const opened = state.opened
    ? `<h5>${wfEsc(state.opened.name)}${state.opened.binary ? ' <span class="muted">· hex preview</span>' : ""}</h5>${state.opened.truncated ? '<p class="muted">Showing the first 256 KiB.</p>' : ""}<pre tabindex="0">${wfEsc(state.opened.text)}</pre>`
    : "";
  return `<section class="run-provenance" aria-label="Run provenance">
    <p role="status" class="${state.error ? "hitl-error" : "muted"}">${wfEsc(status)}</p>
    ${files}${opened}
  </section>`;
}

function runBounds(detail) {
  let width = 420;
  let height = 220;
  for (const node of detail.nodes) {
    width = Math.max(width, node.x + node.width + 60);
    height = Math.max(height, node.y + node.height + 60);
  }
  return { width, height };
}

function runNodeHtml(node) {
  const state = node.state || "queued";
  const cascade = node.cascade ? " cascade" : "";
  const selected = runsState.selectedStep === node.step_id ? " sel" : "";
  const meta =
    node.state && node.state !== "queued"
      ? `<span class="run-node-meta">attempt ${node.attempts}/${node.max_attempts} · iter ${node.iterations}</span>`
      : "";
  return `<button class="run-node run-node-state-${wfEsc(state)}${cascade}${selected}" type="button" data-step="${wfEsc(node.step_id)}" style="left:${node.x}px; top:${node.y}px; width:${node.width}px; height:${node.height}px">
    <span class="run-node-head"><span class="run-node-id">${wfEsc(node.step_id)}</span><span class="run-node-kind">${wfEsc(node.kind)}</span></span>
    <span class="run-node-state"><span class="state-dot state-${wfEsc(state)}"></span>${wfEsc(node.state_label || state)}</span>
    ${meta}
  </button>`;
}

function runEdgeSvg(edge) {
  const dash = edge.class === "loopback" ? " dash-loose" : "";
  const cascade = edge.cascade ? " run-edge-cascade" : "";
  return `<g class="run-edge run-edge-${wfEsc(edge.class)}${cascade}${dash}"><path class="run-edge-line" d="${wfEsc(edge.path)}"/><text class="run-edge-label" x="${edge.label_x.toFixed(1)}" y="${edge.label_y.toFixed(1)}" text-anchor="middle">${wfEsc(edge.label)}</text></g>`;
}

function runPanelHtml(detail) {
  const node = detail.nodes.find(
    (item) => item.step_id === runsState.selectedStep,
  );
  if (!node) return `<p class="muted">Select a step for details.</p>`;
  const row = (label, value) =>
    `<dt>${wfEsc(label)}</dt><dd>${wfEsc(value)}</dd>`;
  let html = `<dl>${row("state", node.state_label || node.state || "—")}${row("attempts", `${node.attempts}/${node.max_attempts}`)}${row("iterations", node.iterations)}${row("node", node.node_id || "—")}${row("port", node.port || "—")}${row("deps", node.deps.join(", ") || "—")}</dl>`;
  for (const [label, value] of [
    ["queued_reason", node.queued_reason],
    ["output", node.output],
    ["injected", node.injected],
  ]) {
    if (value)
      html += `<span class="field-label">${wfEsc(label)}</span><pre>${wfEsc(value)}</pre>`;
  }
  return html;
}

function workerHtml(worker) {
  return `<div class="worker" data-worker="${wfEsc(worker.step_id)}">
    <span class="state-dot state-${wfEsc(worker.state)}"></span>
    <span class="mono">${wfEsc(worker.step_id)}</span>
    <span class="muted">${wfEsc(worker.state_label)}</span>
    ${worker.node_id ? `<span class="mono muted">${wfEsc(shortText(worker.node_id))}</span>` : ""}
    <span class="muted">attempt ${worker.attempts} · iter ${worker.iterations}</span>
  </div>`;
}

function renderRunDetail(detail) {
  const panel = $("runs-detail");
  panel.classList.remove("hidden");
  if (detail.definition_error) {
    panel.innerHTML = `<header class="detail-head">
      <h3 class="mono" title="${wfEsc(detail.run_id)}">${wfEsc(shortText(detail.run_id))}</h3>
      <span class="state-dot state-${wfEsc(detail.state)}"></span>${wfEsc(detail.state_label)}
      <span class="editor-bar-gap"></span>
      <button class="btn" type="button" data-browse-provenance>Browse provenance</button>
      <button class="btn" type="button" data-close-detail>close</button>
    </header>
    <p class="hitl-error">${wfEsc(detail.definition_error)}</p>
    ${provenanceHtml(detail.run_id)}`;
    return;
  }
  const bounds = runBounds(detail);
  const workers = detail.workers.length
    ? `<div class="workers"><h4>pool workers</h4>${detail.workers.map(workerHtml).join("")}</div>`
    : "";
  panel.innerHTML = `<header class="detail-head">
    <h3 class="mono" title="${wfEsc(detail.run_id)}">${wfEsc(shortText(detail.run_id))}</h3>
    <span class="state-dot state-${wfEsc(detail.state)}"></span>${wfEsc(detail.state_label)}
    <span class="editor-bar-gap"></span>
    <button class="btn" type="button" data-browse-provenance>Browse provenance</button>
    <button class="btn" type="button" data-close-detail>close</button>
  </header>
  <div class="detail-body">
    <div class="run-canvas">
      <div class="run-world" style="width:${bounds.width}px; height:${bounds.height}px">
        <svg class="run-edges" width="${bounds.width}" height="${bounds.height}" aria-hidden="true">${detail.edges.map(runEdgeSvg).join("")}</svg>
        ${detail.nodes.map(runNodeHtml).join("")}
      </div>
    </div>
    <aside class="run-panel" aria-label="step details">${runPanelHtml(detail)}</aside>
  </div>
  ${workers}${provenanceHtml(detail.run_id)}`;
}

async function initRuns() {
  $("runs-refresh").addEventListener("click", runsRefresh);
  $("hitl-refresh").addEventListener("click", runsRefresh);
  $("runs-table").addEventListener("click", (event) => {
    const row = event.target.closest("[data-run]");
    if (row) loadRunDetail(row.dataset.run);
  });
  $("runs-detail").addEventListener("click", (event) => {
    if (event.target.closest("[data-close-detail]")) {
      runsState.detail = null;
      runsState.detailRunId = null;
      runsState.selectedStep = null;
      runsState.provenance = null;
      $("runs-detail").classList.add("hidden");
      return;
    }
    if (event.target.closest("[data-browse-provenance]")) {
      browseProvenance(runsState.detail.run_id);
      return;
    }
    const fileButton = event.target.closest("[data-run-file]");
    if (fileButton) {
      const file = runsState.provenance?.files?.[fileButton.dataset.runFile];
      if (file) browseProvenance(runsState.detail.run_id, file);
      return;
    }
    const node = event.target.closest("[data-step]");
    if (node) {
      runsState.selectedStep =
        node.dataset.step === runsState.selectedStep ? null : node.dataset.step;
      if (runsState.detail) renderRunDetail(runsState.detail);
    }
  });
  $("hitl-cards").addEventListener("click", (event) => {
    const cardEl = event.target.closest("[data-decision]");
    if (!cardEl || !runsState.view) return;
    const card = runsState.view.decisions.find(
      (item) => item.decision_id === cardEl.dataset.decision,
    );
    if (!card) return;
    const choice = event.target.closest("[data-choice]");
    if (choice) {
      if (choice.dataset.choice === "edit" || choice.dataset.choice === "answer")
        openHitlModal(card);
      else resolveHitl(card.decision_id, choice.dataset.choice, { note: null });
      return;
    }
    if (event.target.closest("[data-open-modal]")) openHitlModal(card);
  });
  $("hitl-modal").addEventListener("click", (event) => {
    if (
      event.target.id === "hitl-modal" ||
      event.target.closest("[data-close-modal]")
    ) {
      closeHitlModal();
      return;
    }
    const card = runsState.modal;
    if (!card) return;
    const choice = event.target.closest("[data-choice]");
    if (choice) {
      submitChoice(card, choice.dataset.choice);
      return;
    }
    if (event.target.closest("[data-reframe]"))
      reframeHitl(card.decision_id, $("hitl-note").value);
  });
  window.addEventListener("keydown", (event) => {
    if (event.key === "Escape" && !$("hitl-modal").classList.contains("hidden"))
      closeHitlModal();
  });
}

initRuns();
