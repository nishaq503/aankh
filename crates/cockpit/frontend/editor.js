const WF_ZOOM_MIN = 0.4;
const WF_ZOOM_MAX = 3;
const WF_ZOOM_STEP = 1.12;
const WF_DEFAULT_HINT =
  "drag boxes · wheel zooms toward the cursor · click an edge to tune it";

const wf = {
  view: null,
  pan: { x: 0, y: 0 },
  selected: null,
  wireMode: false,
  wireFrom: null,
  drag: null,
  pop: null,
  inspectorKey: null,
  moved: false,
};

const wfEsc = (text) =>
  String(text).replace(
    /[&<>"]/g,
    (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[ch],
  );

async function editorRefresh() {
  try {
    renderEditor(await tauri.core.invoke("editor_view"));
  } catch (error) {
    setStatus(`editor failed: ${error}`);
  }
}

async function editorApply(action) {
  try {
    renderEditor(
      await tauri.core.invoke("editor_apply", {
        action: JSON.stringify(action),
      }),
    );
  } catch (error) {
    setStatus(`editor: ${error}`);
  }
}

function renderEditor(view) {
  wf.view = view;
  const nameInput = $("wf-name");
  if (document.activeElement !== nameInput) nameInput.value = view.name;
  $("wf-zoom").textContent = `${Math.round(view.zoom * 100)}%`;
  renderErrors(view.errors);
  renderCanvas(view);
  renderInspector(view);
}

function renderErrors(errors) {
  const list = $("wf-errors");
  list.classList.toggle("hidden", errors.length === 0);
  list.innerHTML = errors.map((error) => `<li>${wfEsc(error)}</li>`).join("");
}

function applyWorldTransform() {
  const zoom = wf.view ? wf.view.zoom : 1;
  $("wf-world").style.transform =
    `translate(${wf.pan.x}px, ${wf.pan.y}px) scale(${zoom})`;
}

function stepHtml(step) {
  const kindLabel = step.kind === "hitl" ? "gate" : step.kind;
  const selected = wf.selected === step.id ? " sel" : "";
  let inner = `<div class="wf-node-head"><span class="wf-node-id">${wfEsc(step.id)}</span><span class="wf-node-kind">${wfEsc(kindLabel)}</span></div>`;
  if (step.subtitle)
    inner += `<div class="wf-node-sub">${wfEsc(step.subtitle)}</div>`;
  if (step.detail) {
    inner += `<div class="wf-node-detail"><div>${wfEsc(step.detail.prompt)}</div><div>deps: ${wfEsc(step.detail.deps)}</div><div>ports: ${wfEsc(step.detail.ports)}</div></div>`;
  }
  inner += `<span class="wf-port in" data-step="${wfEsc(step.id)}" data-port="in" title="input"></span>`;
  for (const port of step.ports) {
    const wireFrom = wf.wireFrom;
    const pending =
      wireFrom &&
      wireFrom.step === step.id &&
      wireFrom.port === (port.default ? null : port.name)
        ? " pending"
        : "";
    const loop = port.loop_source ? " loop" : "";
    inner += `<span class="wf-port out${loop}${pending}" data-step="${wfEsc(step.id)}" data-port="${wfEsc(port.name)}" style="top:${port.top_pct.toFixed(1)}%" title="${wfEsc(port.name)}"></span>`;
  }
  return `<div class="wf-node kind-${wfEsc(step.kind)}${selected}" data-step="${wfEsc(step.id)}" style="left:${step.x}px; top:${step.y}px; width:${step.width}px; height:${step.height}px">${inner}</div>`;
}

function edgesSvg(view) {
  return view.edges
    .map((edge) => {
      const dash =
        edge.class === "loopback"
          ? " dash-loose"
          : edge.class === "dependency" && edge.hardness === "soft"
            ? " dash-soft"
            : "";
      return `<g class="wf-edge wf-edge-${edge.class}${dash}" data-edge="${edge.index}"><path class="wf-edge-hit" d="${edge.path}"/><path class="wf-edge-line" d="${edge.path}"/><text class="wf-edge-label" x="${edge.label_x.toFixed(1)}" y="${edge.label_y.toFixed(1)}" text-anchor="middle">${wfEsc(edge.label)}</text></g>`;
    })
    .join("");
}

function renderCanvas(view) {
  const world = $("wf-world");
  world.querySelectorAll(".wf-node").forEach((node) => node.remove());
  world.insertAdjacentHTML("beforeend", view.steps.map(stepHtml).join(""));
  $("wf-edges").innerHTML = edgesSvg(view);
  applyWorldTransform();
  if (wf.drag) {
    const dragged = world.querySelector(
      `[data-step="${CSS.escape(wf.drag.id)}"]`,
    );
    if (dragged) {
      dragged.style.left = `${wf.drag.x}px`;
      dragged.style.top = `${wf.drag.y}px`;
    }
  }
}

function inspectorKey(step) {
  if (!step) return "none";
  return [
    step.id,
    step.kind,
    step.ports.map((port) => port.name).join(","),
    wf.view.steps.length,
  ].join("|");
}

function renderInspector(view) {
  const el = $("wf-inspector");
  const step = view.steps.find((candidate) => candidate.id === wf.selected);
  const key = inspectorKey(step);
  if (el.contains(document.activeElement) && key === wf.inspectorKey) return;
  wf.inspectorKey = key;
  el.innerHTML = inspectorHtml(step);
}

function inspectorHtml(step) {
  if (!step) {
    return `<div class="wf-inspector-hint">Select a step box to inspect. Wire mode: click an output port (right edge), then a target's input port (left edge). Click an edge to tune hard/soft, minimums, and loop budgets.</div>`;
  }
  const isPool = step.kind === "pool";
  const isGate = step.kind === "hitl";
  const deps = wf.view.edges
    .filter((edge) => edge.to === step.id)
    .map((edge) => `${edge.from}${edge.port ? `.${edge.port}` : ""}`);
  const named = step.ports.filter((port) => !port.default);
  return `<div class="wf-field"><label for="ins-id">step id</label><input id="ins-id" class="hub-input" type="text" value="${wfEsc(step.id)}" spellcheck="false" /></div>
<div class="wf-field"><label for="ins-kind">kind</label>
<select id="ins-kind" class="hub-input">
<option value="inference"${step.kind === "inference" ? " selected" : ""}>Inference</option>
<option value="pool"${isPool ? " selected" : ""}>Pool</option>
<option value="hitl"${isGate ? " selected" : ""}>Gate</option>
</select></div>
<div class="wf-field"><label for="ins-prompt">prompt</label><textarea id="ins-prompt" rows="4" spellcheck="false">${wfEsc(step.prompt)}</textarea></div>
${
  isGate
    ? ""
    : `<div class="wf-field"><label for="ins-role">role</label><input id="ins-role" class="hub-input" type="text" value="${wfEsc(step.role ?? "")}" spellcheck="false" /></div>
<div class="wf-field"><label for="ins-model">model</label><input id="ins-model" class="hub-input" type="text" value="${wfEsc(step.model ?? "")}" spellcheck="false" /></div>
<div class="wf-field"><label for="ins-pin">pin</label><input id="ins-pin" class="hub-input" type="text" value="${wfEsc(step.pin ?? "")}" spellcheck="false" /></div>`
}
<div class="wf-field"><label for="ins-max">max attempts</label><input id="ins-max" class="hub-input" type="number" min="0" value="${step.max_attempts ?? ""}" /></div>
${isPool ? `<div class="wf-field"><label for="ins-cap">pool cap</label><input id="ins-cap" class="hub-input" type="number" min="1" value="${step.cap ?? ""}" /></div>` : ""}
<div class="wf-field"><span class="wf-field-label">output ports</span>
<div class="wf-ports">${named.map((port) => `<span class="wf-port-chip">${wfEsc(port.name)}<button type="button" data-rmport="${wfEsc(port.name)}" aria-label="remove port ${wfEsc(port.name)}">×</button></span>`).join("")}
<span class="wf-port-chip wf-port-chip-default">out</span>
<input id="ins-newport" class="hub-input wf-newport" type="text" placeholder="port name" spellcheck="false" />
<button id="ins-addport" class="btn" type="button">+ port</button></div></div>
<div class="wf-footnote">deps: ${deps.length ? wfEsc(deps.join(", ")) : "root"}</div>
<button id="ins-del" class="btn btn-danger" type="button">Delete step</button>`;
}

function commitInspector() {
  const active = document.activeElement;
  if (active && active.blur && $("wf-inspector").contains(active))
    active.blur();
}

function selectedStep() {
  return wf.view
    ? wf.view.steps.find((candidate) => candidate.id === wf.selected)
    : undefined;
}

function namedPorts() {
  const step = selectedStep();
  return step
    ? step.ports.filter((port) => !port.default).map((port) => port.name)
    : [];
}

function addPort() {
  const input = $("ins-newport");
  const name = input.value.trim();
  if (!wf.selected || !name) return;
  if (namedPorts().includes(name)) {
    setStatus(`port ${name} is already declared`);
    return;
  }
  editorApply({
    type: "patch_step",
    id: wf.selected,
    patch: { ports: [...namedPorts(), name] },
  });
}

function setWireMode(on) {
  wf.wireMode = on;
  wf.wireFrom = null;
  const btn = $("wf-wire");
  btn.classList.toggle("btn-active", on);
  btn.setAttribute("aria-pressed", String(on));
  updateHint();
  if (wf.view) renderCanvas(wf.view);
}

function updateHint() {
  const hint = $("wf-hint");
  if (!wf.wireMode) {
    hint.textContent = WF_DEFAULT_HINT;
  } else if (wf.wireFrom) {
    const from = wf.wireFrom;
    hint.textContent = `wiring from ${from.step}${from.port ? `.${from.port}` : ""} — click a target's input port (left edge), or press Esc`;
  } else {
    hint.textContent =
      "wire mode: click an output port (right edge), then a target input port (left edge)";
  }
}

function handlePortClick(port) {
  if (!wf.wireMode) return;
  const stepId = port.dataset.step;
  const name = port.dataset.port;
  if (name === "in") {
    if (!wf.wireFrom) {
      setStatus("wire mode: pick an output port first");
      return;
    }
    const from = wf.wireFrom;
    setWireMode(false);
    editorApply({
      type: "add_edge",
      from: from.step,
      port: from.port,
      to: stepId,
    });
    return;
  }
  wf.wireFrom = { step: stepId, port: name === "out" ? null : name };
  updateHint();
  if (wf.view) renderCanvas(wf.view);
}

function startDrag(node, event) {
  const id = node.dataset.step;
  const step = wf.view
    ? wf.view.steps.find((candidate) => candidate.id === id)
    : undefined;
  if (!step) return;
  commitInspector();
  wf.selected = id;
  wf.drag = { id, x: step.x, y: step.y, raf: 0 };
  const start = {
    x: event.clientX,
    y: event.clientY,
    stepX: step.x,
    stepY: step.y,
  };
  const move = (moveEvent) => {
    wf.moved = true;
    const zoom = wf.view ? wf.view.zoom : 1;
    wf.drag.x = start.stepX + (moveEvent.clientX - start.x) / zoom;
    wf.drag.y = start.stepY + (moveEvent.clientY - start.y) / zoom;
    const el = $("wf-world").querySelector(`[data-step="${CSS.escape(id)}"]`);
    if (el) {
      el.style.left = `${wf.drag.x}px`;
      el.style.top = `${wf.drag.y}px`;
    }
    if (!wf.drag.raf) {
      wf.drag.raf = requestAnimationFrame(() => {
        wf.drag.raf = 0;
        if (wf.drag)
          editorApply({
            type: "move_step",
            id: wf.drag.id,
            x: wf.drag.x,
            y: wf.drag.y,
          });
      });
    }
  };
  const up = () => {
    window.removeEventListener("pointermove", move);
    window.removeEventListener("pointerup", up);
    const drag = wf.drag;
    wf.drag = null;
    if (drag && drag.raf) cancelAnimationFrame(drag.raf);
    if (drag)
      editorApply({ type: "move_step", id: drag.id, x: drag.x, y: drag.y });
    renderInspector(wf.view);
  };
  window.addEventListener("pointermove", move);
  window.addEventListener("pointerup", up);
  renderCanvas(wf.view);
  renderInspector(wf.view);
}

function startPan(event) {
  commitInspector();
  closeEdgePop();
  const canvas = $("wf-canvas");
  canvas.classList.add("panning");
  const start = {
    x: event.clientX,
    y: event.clientY,
    panX: wf.pan.x,
    panY: wf.pan.y,
  };
  const move = (moveEvent) => {
    wf.moved = true;
    wf.pan.x = start.panX + (moveEvent.clientX - start.x);
    wf.pan.y = start.panY + (moveEvent.clientY - start.y);
    applyWorldTransform();
  };
  const up = () => {
    window.removeEventListener("pointermove", move);
    window.removeEventListener("pointerup", up);
    canvas.classList.remove("panning");
  };
  window.addEventListener("pointermove", move);
  window.addEventListener("pointerup", up);
}

function zoomAt(cx, cy, target) {
  if (!wf.view) return;
  const zoom = wf.view.zoom;
  const next = Math.max(WF_ZOOM_MIN, Math.min(WF_ZOOM_MAX, target));
  if (next === zoom) return;
  wf.pan.x = cx - (cx - wf.pan.x) * (next / zoom);
  wf.pan.y = cy - (cy - wf.pan.y) * (next / zoom);
  editorApply({ type: "set_zoom", zoom: next });
}

function zoomAtCenter(factor) {
  const rect = $("wf-canvas").getBoundingClientRect();
  const zoom = wf.view ? wf.view.zoom : 1;
  zoomAt(rect.width / 2, rect.height / 2, zoom * factor);
}

function closeEdgePop() {
  if (wf.pop) {
    wf.pop.remove();
    wf.pop = null;
  }
}

function openEdgePop(edge, cx, cy) {
  closeEdgePop();
  const pop = document.createElement("div");
  pop.className = "edgepop";
  pop.style.left = `${cx}px`;
  pop.style.top = `${cy}px`;
  const head = `${edge.from}${edge.port ? `.${edge.port}` : ""} → ${edge.to}`;
  let controls = "";
  if (edge.class === "dependency") {
    controls = `<label class="edgepop-label" for="ep-hard">hardness</label><select id="ep-hard" class="hub-input"><option value="hard"${edge.hardness === "hard" ? " selected" : ""}>hard</option><option value="soft"${edge.hardness === "soft" ? " selected" : ""}>soft</option></select><label class="edgepop-label" for="ep-min">≥</label><input id="ep-min" class="hub-input edgepop-num" type="number" min="1" value="${edge.minimum}" />`;
  } else if (edge.class === "loopback") {
    controls = `<label class="edgepop-label" for="ep-budget">iterations ≤</label><input id="ep-budget" class="hub-input edgepop-num" type="number" min="1" value="${edge.budget}" />`;
  } else {
    controls = `<span class="edgepop-cond">branch condition: ${wfEsc(edge.port ?? "")}</span>`;
  }
  pop.innerHTML = `<span class="edgepop-head">${wfEsc(head)}</span>${controls}<button id="ep-del" class="btn btn-danger" type="button" aria-label="delete edge">✕</button>${edge.class === "branch" ? "" : `<button id="ep-ok" class="btn btn-primary" type="button">ok</button>`}`;
  document.body.appendChild(pop);
  wf.pop = pop;
  pop.querySelector("#ep-del").addEventListener("click", () => {
    const index = edge.index;
    closeEdgePop();
    editorApply({ type: "remove_edge", index });
  });
  const ok = pop.querySelector("#ep-ok");
  if (ok) {
    ok.addEventListener("click", () => {
      const index = edge.index;
      let patch = {};
      if (edge.class === "dependency") {
        const minimum = Number(pop.querySelector("#ep-min").value);
        if (!Number.isFinite(minimum) || minimum < 1) {
          setStatus("edge minimum must be at least 1");
          return;
        }
        patch = { hardness: pop.querySelector("#ep-hard").value, minimum };
      } else {
        const budget = Number(pop.querySelector("#ep-budget").value);
        if (!Number.isFinite(budget) || budget < 1) {
          setStatus("loop iteration budget must be at least 1");
          return;
        }
        patch = { budget };
      }
      closeEdgePop();
      editorApply({ type: "patch_edge", index, patch });
    });
  }
  setTimeout(() => {
    window.addEventListener("pointerdown", function handler(event) {
      if (!pop.contains(event.target)) {
        closeEdgePop();
        window.removeEventListener("pointerdown", handler);
      }
    });
  }, 0);
}

async function saveWorkflow() {
  const name = $("wf-name").value.trim();
  if (!name) {
    setStatus("workflow name is empty");
    return;
  }
  try {
    await tauri.core.invoke("editor_save", { name });
    setStatus(`submitting ${name} to the hub…`);
  } catch (error) {
    setStatus(`save failed: ${error}`);
  }
}

async function initEditor() {
  const canvas = $("wf-canvas");
  canvas.addEventListener("pointerdown", (event) => {
    if (event.button !== 0) return;
    wf.moved = false;
    const port = event.target.closest(".wf-port");
    if (port) {
      handlePortClick(port);
      return;
    }
    const node = event.target.closest(".wf-node");
    if (node) {
      startDrag(node, event);
      return;
    }
    startPan(event);
  });
  canvas.addEventListener(
    "wheel",
    (event) => {
      event.preventDefault();
      const rect = canvas.getBoundingClientRect();
      const factor = event.deltaY < 0 ? WF_ZOOM_STEP : 1 / WF_ZOOM_STEP;
      zoomAt(
        event.clientX - rect.left,
        event.clientY - rect.top,
        (wf.view ? wf.view.zoom : 1) * factor,
      );
    },
    { passive: false },
  );
  $("wf-edges").addEventListener("click", (event) => {
    if (wf.moved) return;
    const group = event.target.closest("[data-edge]");
    if (!group || !wf.view) return;
    const edge = wf.view.edges[Number(group.dataset.edge)];
    if (edge) openEdgePop(edge, event.clientX, event.clientY);
  });
  $("wf-new").addEventListener("click", () => {
    wf.selected = null;
    wf.pan = { x: 0, y: 0 };
    editorApply({ type: "new" });
  });
  $("wf-demo").addEventListener("click", () => {
    wf.selected = null;
    editorApply({ type: "load_demo" });
  });
  $("wf-add").addEventListener("click", () =>
    editorApply({ type: "add_step", kind: $("wf-add-kind").value }),
  );
  $("wf-layout").addEventListener("click", () =>
    editorApply({ type: "auto_layout" }),
  );
  $("wf-wire").addEventListener("click", () => setWireMode(!wf.wireMode));
  $("wf-save").addEventListener("click", saveWorkflow);
  $("wf-zoom-in").addEventListener("click", () => zoomAtCenter(WF_ZOOM_STEP));
  $("wf-zoom-out").addEventListener("click", () =>
    zoomAtCenter(1 / WF_ZOOM_STEP),
  );
  const inspector = $("wf-inspector");
  inspector.addEventListener("change", (event) => {
    const id = wf.selected;
    if (!id) return;
    const target = event.target;
    if (target.id === "ins-id")
      editorApply({ type: "rename_step", id, new_id: target.value });
    else if (target.id === "ins-kind")
      editorApply({ type: "patch_step", id, patch: { kind: target.value } });
    else if (target.id === "ins-prompt")
      editorApply({ type: "patch_step", id, patch: { prompt: target.value } });
    else if (target.id === "ins-role")
      editorApply({
        type: "patch_step",
        id,
        patch: { role: target.value.trim() || null },
      });
    else if (target.id === "ins-model")
      editorApply({
        type: "patch_step",
        id,
        patch: { model: target.value.trim() || null },
      });
    else if (target.id === "ins-pin")
      editorApply({
        type: "patch_step",
        id,
        patch: { pin: target.value.trim() || null },
      });
    else if (target.id === "ins-max")
      editorApply({
        type: "patch_step",
        id,
        patch: {
          max_attempts: target.value === "" ? null : Number(target.value),
        },
      });
    else if (target.id === "ins-cap")
      editorApply({
        type: "patch_step",
        id,
        patch: { cap: target.value === "" ? null : Number(target.value) },
      });
  });
  inspector.addEventListener("click", (event) => {
    const id = wf.selected;
    const remove = event.target.closest("[data-rmport]");
    if (remove && id) {
      const dropped = remove.dataset.rmport;
      editorApply({
        type: "patch_step",
        id,
        patch: { ports: namedPorts().filter((name) => name !== dropped) },
      });
    } else if (event.target.id === "ins-addport") {
      addPort();
    } else if (event.target.id === "ins-del" && id) {
      wf.selected = null;
      editorApply({ type: "remove_step", id });
    }
  });
  inspector.addEventListener("keydown", (event) => {
    if (event.target.id === "ins-newport" && event.key === "Enter") addPort();
  });
  window.addEventListener("keydown", (event) => {
    if (event.key !== "Escape") return;
    if (wf.pop) closeEdgePop();
    else if (wf.wireMode || wf.wireFrom) setWireMode(false);
  });
  await tauri.event.listen("cockpit://workflow", (event) => {
    const payload = event.payload || {};
    if (payload.reason)
      setStatus(`hub rejected ${payload.name}: ${payload.reason}`);
    else
      setStatus(
        `saved ${payload.name} — run aankhd workflow start --saved ${payload.name}`,
      );
  });
  updateHint();
}

initEditor();
