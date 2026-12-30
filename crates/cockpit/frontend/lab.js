const labState = { tiers: [], mappings: [], migrations: [] };

function labEntryHtml(entry) {
  const source = entry.source || {};
  const footprint =
    entry.footprint_bytes == null
      ? ""
      : (entry.footprint_bytes / 1073741824).toFixed(1);
  return `<div class="lab-entry">
    <input class="hub-input entry-model" type="text" value="${esc(entry.model || "")}" placeholder="model id" aria-label="model id" />
    <input class="hub-input entry-footprint" type="number" min="0" step="0.1" value="${footprint}" placeholder="GiB" aria-label="footprint hint in GiB" />
    <details class="entry-source">
      <summary>source</summary>
      <input class="hub-input src-registry" type="text" value="${esc(source.registry || "")}" placeholder="registry" aria-label="registry" />
      <input class="hub-input src-repo" type="text" value="${esc(source.repo || "")}" placeholder="repo" aria-label="repo" />
      <input class="hub-input src-tag" type="text" value="${esc(source.tag || "")}" placeholder="tag" aria-label="tag" />
      <input class="hub-input src-quant" type="text" value="${esc(source.quant || "")}" placeholder="quant" aria-label="quant" />
      <input class="hub-input src-sha256" type="text" value="${esc(source.sha256 || "")}" placeholder="SHA-256 digest" aria-label="SHA-256 digest" maxlength="64" spellcheck="false" />
    </details>
    <span class="lab-entry-actions">
      <button class="btn btn-sm" type="button" data-move="up" aria-label="move entry up">up</button>
      <button class="btn btn-sm" type="button" data-move="down" aria-label="move entry down">down</button>
      <button class="btn btn-sm btn-danger" type="button" data-remove-entry aria-label="remove entry">remove</button>
    </span>
  </div>`;
}

function renderLab() {
  const tiers = labState.tiers
    .map(
      (tier) =>
        `<span class="chip tier-chip" data-tier="${esc(tier)}">${esc(tier)}<button class="btn btn-sm btn-danger chip-remove" type="button" data-remove-tier="${esc(tier)}" aria-label="remove tier ${esc(tier)}">remove</button></span>`,
    )
    .join("");
  const roles = labState.tiers
    .map((role) => {
      const mapping = labState.mappings.find((m) => m.role === role);
      const rows = mapping ? mapping.entries.map(labEntryHtml).join("") : "";
      return `<div class="lab-role" data-role="${esc(role)}">
        <div class="lab-role-head"><span class="lab-role-name">${esc(role)}</span>
          <button class="btn btn-sm" type="button" data-add-entry="${esc(role)}">add model</button></div>
        <div class="lab-entries">${rows}</div>
      </div>`;
    })
    .join("");
  const migrations = labState.migrations
    .map(
      (migration) =>
        `<div class="lab-migration">
        <input class="hub-input mig-from" type="text" value="${esc(migration.from)}" placeholder="from role" aria-label="migration from role" />
        <span class="mig-arrow" aria-hidden="true">&rarr;</span>
        <input class="hub-input mig-to" type="text" value="${esc(migration.to)}" placeholder="to role" aria-label="migration to role" />
        <button class="btn btn-sm btn-danger" type="button" data-remove-migration aria-label="remove migration">remove</button>
      </div>`,
    )
    .join("");
  $("lab-body").innerHTML = `<div class="lab-section">
      <h3 class="lab-heading">Tiers</h3>
      <div class="lab-tiers">${tiers}
        <span class="lab-add">
          <input id="tier-new" class="hub-input" type="text" placeholder="new tier" aria-label="new tier name" />
          <button class="btn btn-sm" type="button" data-add-tier>add tier</button>
        </span>
      </div>
    </div>
    <div class="lab-section">
      <h3 class="lab-heading">Role mappings</h3>
      <p class="lab-hint">Ordered top-candidate models per tier. A footprint hint is optional; the highest-ranked entry is what a step runs.</p>
      ${roles}
    </div>
    <div class="lab-section">
      <h3 class="lab-heading">Role migrations</h3>
      <p class="lab-hint">Retired roles map onto live tiers so old records keep resolving.</p>
      <div class="lab-migrations">${migrations}</div>
      <span class="lab-add">
        <input class="hub-input mig-new-from" type="text" placeholder="from role" aria-label="new migration from role" />
        <input class="hub-input mig-new-to" type="text" placeholder="to role" aria-label="new migration to role" />
        <button class="btn btn-sm" type="button" data-add-migration>add migration</button>
      </span>
    </div>`;
  $("lab-status").textContent = `${labState.tiers.length} tiers`;
  $("lab-status").className = "chip chip-muted";
}

function collectLab() {
  const body = $("lab-body");
  const tiers = [...body.querySelectorAll("[data-tier]")].map(
    (el) => el.dataset.tier,
  );
  const mappings = [];
  for (const role of tiers) {
    const section = body.querySelector(`[data-role="${CSS.escape(role)}"]`);
    if (!section) continue;
    const entries = [];
    for (const row of section.querySelectorAll(".lab-entry")) {
      const model = row.querySelector(".entry-model").value.trim();
      const footprint = row.querySelector(".entry-footprint").value.trim();
      const registry = row.querySelector(".src-registry").value.trim();
      const repo = row.querySelector(".src-repo").value.trim();
      const tag = row.querySelector(".src-tag").value.trim();
      const quant = row.querySelector(".src-quant").value.trim();
      const sha256 = row.querySelector(".src-sha256").value.trim();
      if (!model && !footprint && !registry && !repo && !tag && !quant && !sha256)
        continue;
      if (!model)
        return { error: `a mapping entry under ${role} has no model id` };
      const hasSource = registry || repo || tag || quant || sha256;
      if (hasSource && (!registry || !repo || !/^[0-9a-f]{64}$/.test(sha256)))
        return { error: `source for ${model} needs a registry, repo and 64-character lowercase SHA-256 digest` };
      const source = hasSource
        ? { registry, repo, sha256, tag: tag || null, quant: quant || null }
        : null;
      entries.push({
        model,
        footprint_bytes: footprint
          ? Math.round(Number(footprint) * 1073741824)
          : null,
        source,
      });
    }
    mappings.push({ role, entries });
  }
  const migrations = [];
  for (const row of body.querySelectorAll(".lab-migration")) {
    const from = row.querySelector(".mig-from").value.trim();
    const to = row.querySelector(".mig-to").value.trim();
    if (!from && !to) continue;
    if (!from || !to)
      return { error: "a migration needs both a from and a to role" };
    migrations.push({ from, to });
  }
  return { update: { tiers, mappings, migrations } };
}

function syncLabState() {
  const collected = collectLab();
  if (collected.error) {
    pushAlert(
      "lab",
      `<strong>Lab edit stopped:</strong> ${esc(collected.error)}`,
      "bad",
    );
    return false;
  }
  labState.tiers = collected.update.tiers;
  labState.mappings = collected.update.mappings;
  labState.migrations = collected.update.migrations;
  return true;
}

async function labSave() {
  const collected = collectLab();
  if (collected.error) {
    pushAlert(
      "lab",
      `<strong>Lab save stopped:</strong> ${esc(collected.error)}`,
      "bad",
    );
    return;
  }
  try {
    await tauri.core.invoke("lab_apply", {
      update: JSON.stringify(collected.update),
    });
  } catch (error) {
    pushAlert(
      "lab",
      `<strong>Lab save failed:</strong> ${esc(String(error))}`,
      "bad",
    );
  }
}

async function labRefresh() {
  try {
    await tauri.core.invoke("lab_refresh");
  } catch (error) {
    $("lab-status").textContent = "not connected";
    $("lab-status").className = "chip chip-warn";
    setStatus(`lab refresh failed: ${error}`);
  }
}

function onLabOutcome(outcome) {
  if (outcome.applied) {
    dismissAlert("lab");
    setStatus("lab config saved");
    labRefresh();
  } else {
    pushAlert(
      "lab",
      `<strong>Lab update rejected:</strong> ${esc(outcome.reason || "the hub refused the update")}`,
      "bad",
    );
  }
}

async function labClick(event) {
  const target = event.target;
  const body = $("lab-body");
  if (target.dataset.addTier !== undefined) {
    if (!syncLabState()) return;
    const name = $("tier-new").value.trim();
    if (!name || labState.tiers.includes(name)) return;
    labState.tiers.push(name);
    renderLab();
    return;
  }
  if (target.dataset.removeTier !== undefined) {
    if (!syncLabState()) return;
    const tier = target.dataset.removeTier;
    const confirmed = await confirmDialog(
      `Remove tier ${tier}? Its role mapping goes with it. The hub cascades the removal.`,
      "Remove",
    );
    if (!confirmed) return;
    labState.tiers = labState.tiers.filter((t) => t !== tier);
    labState.mappings = labState.mappings.filter((m) => m.role !== tier);
    renderLab();
    return;
  }
  const role = target.dataset.addEntry;
  if (role !== undefined) {
    if (!syncLabState()) return;
    let mapping = labState.mappings.find((m) => m.role === role);
    if (!mapping) {
      mapping = { role, entries: [] };
      labState.mappings.push(mapping);
    }
    mapping.entries.push({ model: "", footprint_bytes: null, source: null });
    renderLab();
    return;
  }
  if (
    target.dataset.move !== undefined ||
    target.dataset.removeEntry !== undefined
  ) {
    if (!syncLabState()) return;
    const section = target.closest("[data-role]");
    const mapping = labState.mappings.find(
      (m) => m.role === section.dataset.role,
    );
    if (!mapping) return;
    const row = target.closest(".lab-entry");
    const index = [...row.parentElement.children].indexOf(row);
    if (target.dataset.removeEntry !== undefined) {
      mapping.entries.splice(index, 1);
    } else {
      const swap = target.dataset.move === "up" ? index - 1 : index + 1;
      if (swap < 0 || swap >= mapping.entries.length) return;
      [mapping.entries[index], mapping.entries[swap]] = [
        mapping.entries[swap],
        mapping.entries[index],
      ];
    }
    renderLab();
    return;
  }
  if (target.dataset.addMigration !== undefined) {
    if (!syncLabState()) return;
    const from = body.querySelector(".mig-new-from").value.trim();
    const to = body.querySelector(".mig-new-to").value.trim();
    if (!from || !to) return;
    labState.migrations.push({ from, to });
    renderLab();
    return;
  }
  if (target.dataset.removeMigration !== undefined) {
    if (!syncLabState()) return;
    const row = target.closest(".lab-migration");
    const index = [...row.parentElement.children].indexOf(row);
    labState.migrations.splice(index, 1);
    renderLab();
    return;
  }
}

async function labInit() {
  $("lab-save").addEventListener("click", labSave);
  $("lab-refresh").addEventListener("click", labRefresh);
  $("lab-body").addEventListener("click", labClick);
  await tauri.event.listen("cockpit://lab", (event) => {
    const snapshot = event.payload || {};
    labState.tiers = snapshot.tiers || [];
    labState.mappings = (snapshot.mappings || []).map((mapping) => ({
      role: mapping.role,
      entries: (mapping.entries || []).map((entry) => ({
        model: entry.model,
        footprint_bytes: entry.footprint_bytes ?? null,
        source: entry.source || null,
      })),
    }));
    labState.migrations = (snapshot.migrations || []).map((migration) => ({
      from: migration.from,
      to: migration.to,
    }));
    renderLab();
  });
  await tauri.event.listen("cockpit://lab-outcome", (event) =>
    onLabOutcome(event.payload),
  );
}

labInit();
