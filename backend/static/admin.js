"use strict";

/*
 * RetailSync pipeline demo (/admin).
 *
 * Writes go to the source database through the normal business API. Everything else is read-only:
 * GET /api/demo/comparison returns, per product, the source row, the CDC replica row and the
 * Flink-derived availability row. An operation is "tracked" by polling that endpoint until each
 * downstream copy reaches the version the source committed.
 *
 * What is observed vs inferred:
 *   observed : source, replica and serving rows (they are database reads)
 *   inferred : Debezium, Kafka and Flink status (this page cannot query them directly)
 */

const API = "/api";
const STORE_KEY = "retailsync.admin.store.v1";
const FAST_POLL_MS = 60;
const IDLE_POLL_MS = 1500;
const TRACK_TIMEOUT_MS = 120000;
const ROW_PAGE = 100;
const ALERT_EVERY_N_TICKS = 2;

const state = {
  stores: [],
  products: new Map(),      // product_id -> product (price, threshold)
  store: localStorage.getItem(STORE_KEY) || "",
  comparison: null,         // latest response for the selected store
  op: "sell",
  orders: [],               // orders created on this page: {order_id, store_id, items[]}
  trackers: [],             // tracked operations, newest first
  history: [],
  touched: new Set(),       // product ids changed on this page
  visibleRows: ROW_PAGE,
  busy: false,
  guided: false,
  tick: 0,
  timer: null,
  loadToken: 0,
  transfers: [],            // latest stock transfers (all nodes)
  dcQty: null,              // distribution center stock of the product selected in the replenishment panel
  replenAt: 0,
  replenBusy: false,
};

const $ = (id) => document.getElementById(id);
const vnd = new Intl.NumberFormat("vi-VN", { style: "currency", currency: "VND", maximumFractionDigits: 0 });
const num = new Intl.NumberFormat("en-US");

/* ───────────────────────── helpers ───────────────────────── */

function uuid() {
  if (globalThis.crypto && typeof crypto.randomUUID === "function") return crypto.randomUUID();
  return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
    const r = (Math.random() * 16) | 0;
    return (c === "x" ? r : (r & 0x3) | 0x8).toString(16);
  });
}

function el(tag, props = {}, ...children) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(props)) {
    if (value === undefined || value === null || value === false) continue;
    if (key === "class") node.className = value;
    else if (key === "text") node.textContent = value;
    else node.setAttribute(key, value === true ? "" : value);
  }
  for (const child of children) if (child) node.append(child);
  return node;
}

function errorMessage(data, status) {
  if (data && typeof data.message === "string") return data.message;
  if (data && data.detail) {
    if (typeof data.detail === "string") return data.detail;
    if (typeof data.detail.message === "string") return data.detail.message;
    if (Array.isArray(data.detail)) return data.detail.map((d) => d.msg).join(", ");
  }
  return `Request failed (${status})`;
}

async function api(path, options = {}) {
  const response = await fetch(`${API}${path}`, {
    ...options,
    headers: { "Content-Type": "application/json", ...(options.headers || {}) },
  });
  const data = await response.json().catch(() => ({}));
  if (!response.ok) {
    const error = new Error(errorMessage(data, response.status));
    error.status = response.status;
    throw error;
  }
  return data;
}

const fmtMs = (ms) => (ms < 1000 ? `${Math.round(ms)} ms` : `${(ms / 1000).toFixed(1)} s`);
const shortId = (id) => String(id).slice(0, 8);
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function showMessage(text, kind = "") {
  const box = $("op-message");
  box.textContent = text;
  box.className = `message ${kind}`.trim();
  box.hidden = !text;
}

function productLabel(productId, fallbackSku) {
  const row = state.comparison?.rows.find((r) => r.product_id === productId);
  return row ? `${row.sku} · ${row.name}` : fallbackSku || shortId(productId);
}

/* ───────────────────────── data loading ───────────────────────── */

async function fetchComparison(storeId) {
  return api(`/demo/comparison?store_id=${encodeURIComponent(storeId)}`);
}

async function refreshSelected() {
  if (!state.store) return null;
  const token = ++state.loadToken;
  const store = state.store;
  const data = await fetchComparison(store);
  if (token !== state.loadToken || store !== state.store) return null; // user switched store meanwhile
  state.comparison = data;
  renderComparison();
  renderOperateOptions();
  renderReplenishment();
  return data;
}

async function loadAlerts() {
  const list = $("alerts");
  try {
    const alerts = await api(`/inventory/alerts?store_id=${encodeURIComponent(state.store)}&limit=10`);
    list.replaceChildren();
    if (!alerts.length) {
      list.append(el("li", { class: "empty", text: "No alerts yet. Sell a product down to its threshold to trigger one." }));
      return;
    }
    for (const a of alerts) {
      const when = new Date(a.alert_time).toLocaleTimeString();
      const isOut = a.new_status === "OUT_OF_STOCK";
      const isLow = a.new_status === "LOW_STOCK";
      const isRecovered = a.new_status === "IN_STOCK";
      const cls = isOut ? "alert-card out" : isLow ? "alert-card low" : "alert-card recovered";
      const icon = isOut ? "🚨" : isLow ? "⚠️" : "✅";
      const badgeCls = isOut ? "badge-out" : isLow ? "badge-low" : "badge-recovered";
      const was = a.old_status ? ` (from ${a.old_status})` : "";

      list.append(el("li", { class: cls },
        el("div", { class: "alert-header" },
          el("span", { class: "alert-icon" }, icon),
          el("strong", { class: "alert-product", text: productLabel(a.product_id) }),
          el("span", { class: `alert-badge ${badgeCls}`, text: a.new_status }),
        ),
        el("div", { class: "alert-details" },
          el("span", { class: "alert-stock", text: `Quantity ${a.quantity} (threshold ${a.low_stock_threshold})${was}` }),
          el("small", { class: "alert-time", text: when }),
        )
      ));
    }
  } catch (error) {
    list.replaceChildren(el("li", { class: "empty", text: "Alerts unavailable (serving database not reachable)." }));
  }
}

/* ───────────────────────── rendering: comparison ───────────────────────── */

function statusBadge(status) {
  if (!status) return el("td", { class: "missing", text: "—" });
  if (status === "OUT_OF_STOCK") return el("td", {}, el("span", { class: "badge status-out", text: "⛔ OUT OF STOCK" }));
  if (status === "LOW_STOCK") return el("td", {}, el("span", { class: "badge status-low", text: "⚠️ LOW STOCK" }));
  if (status === "IN_STOCK") return el("td", {}, el("span", { class: "badge status-in", text: "✓ IN STOCK" }));
  return el("td", { text: status });
}

function stateBadge(row, layers) {
  if (!layers.replica && !layers.serving) return el("span", { class: "badge na", text: "source only" });
  const ok = (layers.replica ? row.replica_ok : true) && (layers.serving ? row.serving_ok : true);
  if (ok) return el("span", { class: "badge ok", text: "in sync" });
  return el("span", { class: "badge wait", text: "catching up" });
}

function qtyCell(value, ok, layerAvailable) {
  if (!layerAvailable) return el("td", { class: "num missing", text: "—" });
  if (value === undefined || value === null) return el("td", { class: "num lagging", text: "missing" });
  return el("td", { class: `num${ok ? "" : " lagging"}`, text: num.format(value) });
}

function renderComparison() {
  const data = state.comparison;
  if (!data) return;
  const { layers, summary } = data;

  $("stat-source").textContent = num.format(summary.source_units);
  $("stat-source-sub").textContent = `units across ${summary.rows} products`;
  const setStat = (id, card, synced, available, label) => {
    $(id).textContent = available ? `${synced} / ${summary.rows}` : "n/a";
    $(`${id}-sub`).textContent = available ? "rows in sync" : label;
    $(card).className = `stat${available ? (synced === summary.rows ? " ok" : "") : ""}`;
  };
  setStat("stat-replica", "stat-replica-card", summary.replica_synced, layers.replica, "replica not readable");
  setStat("stat-serving", "stat-serving-card", summary.serving_synced, layers.serving, "availability not readable");

  const warning = $("layer-warning");
  const missing = [!layers.replica && "replica", !layers.serving && "Flink availability"].filter(Boolean);
  warning.hidden = missing.length === 0;
  if (missing.length) {
    warning.textContent = `Cannot read: ${missing.join(" and ")}. Set SERVING_DB_URL to the target database and make sure it is running. The source column is still correct.`;
  }

  const query = $("search").value.trim().toLowerCase();
  const onlyDiff = $("only-diff").checked;
  const filtered = data.rows.filter((row) => {
    if (query && !`${row.sku} ${row.name}`.toLowerCase().includes(query)) return false;
    if (onlyDiff) {
      const lagging = (layers.replica && !row.replica_ok) || (layers.serving && !row.serving_ok);
      if (!lagging) return false;
    }
    return true;
  });

  $("row-count").textContent = `· ${filtered.length} of ${data.rows.length} rows`;
  const body = $("compare-body");
  body.replaceChildren();
  if (!filtered.length) {
    body.append(el("tr", {}, el("td", { colspan: "7", class: "empty", text: onlyDiff ? "Everything is in sync." : "No matching rows." })));
  }
  for (const row of filtered.slice(0, state.visibleRows)) {
    body.append(el("tr", { class: state.touched.has(row.product_id) ? "touched" : "" },
      el("td", { text: row.sku }),
      el("td", { text: row.name }),
      el("td", { class: "num", text: num.format(row.source.quantity) }),
      qtyCell(row.replica?.quantity, row.replica_ok, layers.replica),
      qtyCell(row.serving?.quantity, row.serving_ok, layers.serving),
      statusBadge(layers.serving && row.serving ? row.serving.status : null),
      el("td", {}, stateBadge(row, layers)),
    ));
  }
  $("btn-more").hidden = filtered.length <= state.visibleRows;
  $("refresh-state").textContent = `updated ${new Date().toLocaleTimeString()}`;
}

/* ───────────────────────── rendering: operate form ───────────────────────── */

const isDc = () => state.stores.find((s) => s.store_id === state.store)?.node_type === "DC";

function renderStores() {
  const select = $("store-select");
  const option = (s) => el("option", { value: s.store_id, text: `${s.name}${s.location ? ` — ${s.location}` : ""}` });
  const group = (label, type) => {
    const nodes = state.stores.filter((s) => (s.node_type || "STORE") === type);
    return nodes.length ? el("optgroup", { label }, ...nodes.map(option)) : null;
  };
  select.replaceChildren(...[group("Distribution center (warehouse)", "DC"), group("Stores", "STORE")].filter(Boolean));
  select.value = state.store;
  select.disabled = false;
  renderNodeTag();
}

function renderNodeTag() {
  const dc = isDc();
  const tag = $("node-tag");
  tag.textContent = dc ? "Distribution center" : "Store";
  tag.className = `tag${dc ? " tag-dc" : ""}`;
  $("dc-note").hidden = !dc;
  document.querySelectorAll(".op-tabs button").forEach((b) => {
    const blocked = dc && b.dataset.op !== "restock";
    b.disabled = blocked;
    b.title = blocked ? "A distribution center does not sell to customers. Use Restock, or ship a transfer to a store." : "";
  });
  if (dc && state.op !== "restock") setOperation("restock");
}

function sessionOrdersForStore() {
  return state.orders.filter((o) => o.store_id === state.store && o.items.some((i) => i.eligible > 0));
}

function renderOperateOptions() {
  const rows = state.comparison?.rows || [];
  const productSelect = $("f-product");
  const previous = productSelect.value;
  const isReturn = state.op === "return";

  $("f-product-wrap").hidden = isReturn;
  $("f-order-wrap").hidden = !isReturn;
  $("f-item-wrap").hidden = true;
  $("f-extra-wrap").hidden = state.op === "restock";

  if (!isReturn) {
    productSelect.replaceChildren(...rows.map((r) => el("option", { value: r.product_id, text: `${r.sku} · ${r.name} (${r.source.quantity})` })));
    if (rows.some((r) => r.product_id === previous)) productSelect.value = previous;
    productSelect.disabled = rows.length === 0;
  } else {
    const orders = sessionOrdersForStore();
    const orderSelect = $("f-order");
    const prevOrder = orderSelect.value;
    orderSelect.replaceChildren(...orders.map((o) => el("option", { value: o.order_id, text: `Order ${shortId(o.order_id)} · ${o.items.map((i) => i.sku).join(", ")}` })));
    if (orders.some((o) => o.order_id === prevOrder)) orderSelect.value = prevOrder;
    renderReturnItems();
  }
  updateHints();
}

function renderReturnItems() {
  const order = state.orders.find((o) => o.order_id === $("f-order").value);
  const itemSelect = $("f-item");
  const items = order ? order.items.filter((i) => i.eligible > 0) : [];
  itemSelect.replaceChildren(...items.map((i) => el("option", { value: i.order_item_id, text: `${i.sku} · ${i.name} (up to ${i.eligible})` })));
  $("f-item-wrap").hidden = items.length < 2;
}

function selectedReturnItem() {
  const order = state.orders.find((o) => o.order_id === $("f-order").value);
  return order?.items.find((i) => i.order_item_id === $("f-item").value) || null;
}

function updateHints() {
  const qty = Number($("f-qty").value);
  const validQty = Number.isInteger(qty) && qty > 0;
  let stock = "—", value = "—", canSubmit = false, label = "Place order";

  if (state.op === "return") {
    label = "Return and restock";
    const item = selectedReturnItem();
    if (item) {
      stock = `${item.eligible} returnable`;
      const price = state.products.get(item.product_id)?.unit_price_vnd;
      value = price != null && validQty ? vnd.format(Number(price) * qty) : "—";
      canSubmit = validQty && qty <= item.eligible;
    }
  } else {
    const row = state.comparison?.rows.find((r) => r.product_id === $("f-product").value);
    if (row) {
      stock = num.format(row.source.quantity);
      const price = state.products.get(row.product_id)?.unit_price_vnd;
      value = price != null && validQty ? vnd.format(Number(price) * qty) : "—";
      canSubmit = validQty && (state.op === "restock" || qty <= row.source.quantity);
    }
    label = state.op === "sell" ? "Place order" : "Add stock";
  }
  $("f-stock").textContent = stock;
  $("f-value").textContent = value;
  $("btn-submit").textContent = state.busy ? "Working…" : label;
  $("btn-submit").disabled = state.busy || state.guided || !canSubmit;
}

/* ───────────────────────── rendering: pipeline + timeline ───────────────────────── */

const NODE_IDS = ["source", "debezium", "kafka", "replica", "flink", "serving"];
const PIPE_IDS = ["a-wal", "a-avro", "a-sink", "a-flink-in", "a-flink-out"];

function setNode(name, status, text) {
  const node = $(`n-${name}`);
  node.classList.remove("active", "done", "error");
  if (status !== "idle") node.classList.add(status);
  $(`s-${name}`).textContent = text;
}

function setPipe(id, status) {
  const pipe = $(id);
  pipe.classList.remove("flowing", "done");
  if (status !== "idle") pipe.classList.add(status);
}

function renderPipeline(tracker) {
  if (!tracker) {
    NODE_IDS.forEach((n) => setNode(n, "idle", "Idle"));
    PIPE_IDS.forEach((p) => setPipe(p, "idle"));
    $("pipeline-caption").textContent = "Idle";
    $("pipeline-caption").className = "tag";
    return;
  }
  const { replica, flink } = tracker;
  setNode("source", "done", `Committed v${tracker.version}`);

  const rep = replica.state;
  const repStatus = rep === "ok" ? "done" : rep === "timeout" ? "error" : rep === "na" ? "idle" : "active";
  setNode("replica", repStatus, rep === "ok" ? `v${tracker.version} in ${fmtMs(replica.ms)}` : rep === "timeout" ? "Not reached" : rep === "na" ? "Not readable" : "Waiting");
  setPipe("a-sink", rep === "wait" ? "flowing" : rep === "ok" ? "done" : "idle");

  const fl = flink.state;
  const flStatus = fl === "ok" ? "done" : fl === "timeout" ? "error" : fl === "na" ? "idle" : "active";
  setNode("flink", flStatus, fl === "ok" ? "Availability output seen" : fl === "timeout" ? "Availability not seen" : fl === "na" ? "Unknown" : "Processing availability");
  setNode("serving", flStatus, fl === "ok" ? `v${tracker.version} in ${fmtMs(flink.ms)}` : fl === "timeout" ? "Not reached" : fl === "na" ? "Not readable" : "Waiting");
  setPipe("a-flink-in", fl === "wait" ? "flowing" : fl === "ok" ? "done" : "idle");
  setPipe("a-flink-out", fl === "wait" ? "flowing" : fl === "ok" ? "done" : "idle");

  // Debezium and Kafka are shared by both branches. Either downstream copy reaching the
  // source version proves that the common CDC backbone passed the event.
  const backboneOk = rep === "ok" || fl === "ok";
  const backboneWaiting = rep === "wait" || fl === "wait";
  const backboneFailed = rep === "timeout" && fl === "timeout";
  const backboneStatus = backboneOk ? "done" : backboneFailed ? "error" : backboneWaiting ? "active" : "idle";
  const backboneText = backboneOk ? "Passed (inferred)" : backboneFailed ? "Not seen" : backboneWaiting ? "Waiting" : "Unknown";
  setNode("debezium", backboneStatus, backboneText);
  setNode("kafka", backboneStatus, backboneText);
  setPipe("a-wal", backboneWaiting ? "flowing" : backboneOk ? "done" : "idle");
  setPipe("a-avro", backboneWaiting ? "flowing" : backboneOk ? "done" : "idle");

  const caption = $("pipeline-caption");
  if (rep === "wait" || fl === "wait") { caption.textContent = "In flight"; caption.className = "tag busy"; }
  else if (rep === "timeout" || fl === "timeout") { caption.textContent = "Not seen in time"; caption.className = "tag bad"; }
  else { caption.textContent = "Complete"; caption.className = "tag"; }
}
function layerStep(number, title, subtitle, layer) {
  let cls = "running", time = "waiting…", detail = subtitle;
  if (layer.state === "ok") { cls = "done"; time = fmtMs(layer.ms); }
  else if (layer.state === "timeout") { cls = "failed"; time = `> ${fmtMs(TRACK_TIMEOUT_MS)}`; detail = `${subtitle} Not seen yet; it may still arrive.`; }
  else if (layer.state === "na") { cls = ""; time = "n/a"; detail = "Cannot be read: serving database not reachable."; }
  return el("li", { class: cls },
    el("span", { class: "step-num", text: String(number) }),
    el("div", { class: "step-body" }, el("strong", { text: title }), el("small", { text: detail })),
    el("span", { class: "step-time", text: time }),
  );
}

function renderTimeline() {
  const tracker = state.trackers[0];
  const list = $("timeline");
  $("timeline-empty").hidden = Boolean(tracker);
  list.replaceChildren();
  if (!tracker) {
    $("latest-tag").textContent = "None";
    return;
  }
  $("latest-sub").textContent = `${tracker.label} · ${tracker.product}`;
  $("latest-tag").textContent = `v${tracker.version}`;
  list.append(
    el("li", { class: "done" },
      el("span", { class: "step-num", text: "1" }),
      el("div", { class: "step-body" }, el("strong", { text: "Source commit" }), el("small", { text: `PostgreSQL transaction committed; stock is now version ${tracker.version}.` })),
      el("span", { class: "step-time", text: "0 ms" })),
    layerStep(2, "Replica updated", "Debezium reads the WAL, Kafka carries it, the JDBC sink upserts the row.", tracker.replica),
    layerStep(3, "Flink availability updated", "Flink reads the same topic and writes inventory.availability, which a sink loads.", tracker.flink),
  );
}

function renderHistory() {
  const body = $("history-body");
  $("history-count").textContent = String(state.history.length);
  body.replaceChildren();
  if (!state.history.length) {
    body.append(el("tr", {}, el("td", { colspan: "5", class: "empty", text: "No operations yet." })));
    return;
  }
  const cell = (layer) => {
    if (layer.state === "ok") return fmtMs(layer.ms);
    if (layer.state === "wait") return "waiting…";
    if (layer.state === "na") return "not readable";
    return "not seen in time";
  };
  for (const t of state.history.slice(0, 20)) {
    body.append(el("tr", {},
      el("td", { text: t.label }), el("td", { text: t.product }),
      el("td", { class: "num", text: `v${t.version}` }),
      el("td", { text: cell(t.replica) }), el("td", { text: cell(t.flink) }),
    ));
  }
}

/* ───────────────────────── tracking ───────────────────────── */

function startTracker({ label, product, productId, storeId, version }) {
  const tracker = {
    label, product, productId, storeId, version,
    t0: performance.now(),
    replica: { state: "wait", ms: null },
    flink: { state: "wait", ms: null },
    finished: null,
  };
  tracker.promise = new Promise((resolve) => { tracker.finished = resolve; });
  state.trackers.unshift(tracker);
  state.history.unshift(tracker);
  state.touched.add(productId);
  renderPipeline(tracker);
  renderTimeline();
  renderHistory();
  schedule(0);
  return tracker;
}

function evaluateTrackers(storeId, data) {
  const now = performance.now();
  for (const t of state.trackers) {
    if (t.storeId !== storeId || t.done) continue;
    const row = data.rows.find((r) => r.product_id === t.productId);
    const elapsed = now - t.t0;
    const resolve = (layer, available, reached) => {
      if (layer.state !== "wait") return;
      if (!available) { layer.state = "na"; return; }
      if (reached) { layer.state = "ok"; layer.ms = elapsed; return; }
      if (elapsed > TRACK_TIMEOUT_MS) layer.state = "timeout";
    };
    resolve(t.replica, data.layers.replica, Boolean(row?.replica && row.replica.version >= t.version));
    resolve(t.flink, data.layers.serving, Boolean(row?.serving && row.serving.source_version >= t.version));
    if (t.replica.state !== "wait" && t.flink.state !== "wait") {
      t.done = true;
      t.finished();
    }
  }
  state.trackers = state.trackers.filter((t) => !t.done || t === state.trackers[0]);
}

const hasActiveTrackers = () => state.trackers.some((t) => !t.done);

/* ───────────────────────── polling loop ───────────────────────── */

function schedule(delay) {
  clearTimeout(state.timer);
  state.timer = setTimeout(tick, delay);
}

async function tick() {
  if (document.hidden && !hasActiveTrackers()) { schedule(IDLE_POLL_MS); return; }
  state.tick += 1;
  try {
    await refreshSelected();
    const others = new Set(state.trackers.filter((t) => !t.done && t.storeId !== state.store).map((t) => t.storeId));
    const results = [[state.store, state.comparison]];
    for (const storeId of others) results.push([storeId, await fetchComparison(storeId)]);
    for (const [storeId, data] of results) if (data) evaluateTrackers(storeId, data);
    renderPipeline(state.trackers[0] || null);
    renderTimeline();
    renderHistory();
    if (state.tick % ALERT_EVERY_N_TICKS === 1 || hasActiveTrackers()) await loadAlerts();
    await refreshReplenishment();
  } catch (error) {
    $("refresh-state").textContent = "offline — retrying";
  }
  schedule(hasActiveTrackers() ? FAST_POLL_MS : IDLE_POLL_MS);
}

/* ───────────────────────── operations ───────────────────────── */

async function sell(productId, quantity) {
  const key = uuid();
  const order = await api("/orders", {
    method: "POST", headers: { "Idempotency-Key": `${key}:create` },
    body: JSON.stringify({ store_id: state.store, items: [{ product_id: productId, quantity }] }),
  });
  const done = await api(`/orders/${order.order_id}/complete`, {
    method: "POST", headers: { "Idempotency-Key": `${key}:complete` },
  });
  state.orders.unshift({
    order_id: done.order_id, store_id: done.store_id,
    items: done.items.map((i) => ({
      order_item_id: i.order_item_id, product_id: i.product_id, sku: i.sku, name: i.name,
      eligible: i.eligible_return_quantity,
    })),
  });
  return { label: `Sell ${quantity}`, productId, orderId: done.order_id };
}

async function restock(productId, quantity) {
  await api("/inventory/restocks", {
    method: "POST", headers: { "Idempotency-Key": uuid() },
    body: JSON.stringify({ store_id: state.store, product_id: productId, quantity }),
  });
  return { label: `Restock ${quantity}`, productId };
}

async function returnItem(orderId, item, quantity) {
  await api(`/orders/${orderId}/returns`, {
    method: "POST", headers: { "Idempotency-Key": uuid() },
    body: JSON.stringify({ items: [{ order_item_id: item.order_item_id, quantity, restockable: true }] }),
  });
  item.eligible -= quantity;
  return { label: `Return ${quantity}`, productId: item.product_id };
}

/* Run one operation, then start tracking the version the source committed. */
async function perform(kind, args) {
  const storeId = state.store;
  const result = kind === "sell" ? await sell(...args) : kind === "restock" ? await restock(...args) : await returnItem(...args);
  const fresh = await refreshSelected();
  const row = fresh?.rows.find((r) => r.product_id === result.productId);
  if (!row) throw new Error("The change was committed, but the new stock level could not be read back.");
  const tracker = startTracker({
    label: result.label, product: `${row.sku} · ${row.name}`, productId: result.productId,
    storeId, version: row.source.version,
  });
  return { tracker, row };
}

async function onSubmit(event) {
  event.preventDefault();
  if (state.busy || state.guided) return;
  const quantity = Number($("f-qty").value);
  state.busy = true;
  showMessage("");
  updateHints();
  try {
    let outcome;
    if (state.op === "sell") outcome = await perform("sell", [$("f-product").value, quantity]);
    else if (state.op === "restock") outcome = await perform("restock", [$("f-product").value, quantity]);
    else {
      const order = state.orders.find((o) => o.order_id === $("f-order").value);
      outcome = await perform("return", [order.order_id, selectedReturnItem(), quantity]);
    }
    showMessage(`${outcome.tracker.label} committed. ${outcome.row.sku} is now ${outcome.row.source.quantity} at version ${outcome.row.source.version}. Watching the other copies…`);
  } catch (error) {
    showMessage(error.message, "err");
  } finally {
    state.busy = false;
    renderOperateOptions();
  }
}

/* ───────────────────────── guided demo ───────────────────────── */

async function runGuided() {
  if (state.busy || state.guided) return;
  if (isDc()) { showMessage("The guided demo sells and returns, which a distribution center does not do. Pick a store.", "err"); return; }
  const candidate = state.comparison?.rows.find((r) => r.source.quantity >= 3);
  if (!candidate) { showMessage("No product with at least 3 units in this store. Restock one first.", "err"); return; }
  state.guided = true;
  $("btn-guided").disabled = true;
  updateHints();
  location.hash = "#pipeline";
  try {
    showMessage(`Guided demo on ${candidate.sku}: sell 1, return 1, restock 5.`);
    const sold = await perform("sell", [candidate.product_id, 1]);
    await sold.tracker.promise;
    const order = state.orders[0];
    const returned = await perform("return", [order.order_id, order.items[0], 1]);
    await returned.tracker.promise;
    const restocked = await perform("restock", [candidate.product_id, 5]);
    await restocked.tracker.promise;
    showMessage("Guided demo finished. Compare the three columns for this product below.");
  } catch (error) {
    showMessage(`Guided demo stopped: ${error.message}`, "err");
  } finally {
    state.guided = false;
    $("btn-guided").disabled = false;
    renderOperateOptions();
  }
}

/* ───────────────────────── replenishment orchestration ───────────────────────── */

/*
 * Flink watches store stock, thresholds and DC stock and writes `replenishment.requests`.
 * scripts/replenishment_consumer.py turns each request into a transfer through the API.
 * This panel can read the transfer (database) and the balances, but not the Kafka topic, so the
 * Flink step is shown as inferred from what follows it.
 */

const dcNode = () => state.stores.find((s) => s.node_type === "DC");
const nodeName = (id) => state.stores.find((s) => s.store_id === id)?.name || shortId(id);
const timeOf = (iso) => (iso ? new Date(iso).toLocaleTimeString() : "");
const replenRow = () => state.comparison?.rows.find((r) => r.product_id === $("replen-product").value) || null;
const thresholdOf = (productId) => state.products.get(productId)?.low_stock_threshold;

function showReplenMessage(text, kind = "") {
  const box = $("replen-message");
  box.textContent = text;
  box.className = `message ${kind}`.trim();
  box.hidden = !text;
}

function renderReplenishProducts() {
  const select = $("replen-product");
  const rows = isDc() ? [] : state.comparison?.rows || [];
  const key = `${state.store}:${rows.length}`;
  const label = (r) => `${r.sku} · ${r.name} (${r.source.quantity} / threshold ${thresholdOf(r.product_id) ?? "?"})`;
  if (select.dataset.key !== key) {
    const previous = select.value;
    select.replaceChildren(...rows.map((r) => el("option", { value: r.product_id, text: label(r) })));
    if (rows.some((r) => r.product_id === previous)) select.value = previous;
    select.dataset.key = key;
  } else {
    rows.forEach((r, i) => { select.options[i].textContent = label(r); });
  }
  select.disabled = rows.length === 0;
}

function replenStep(number, title, detail, cls, time) {
  return el("li", { class: cls },
    el("span", { class: "step-num", text: String(number) }),
    el("div", { class: "step-body" }, el("strong", { text: title }), el("small", { text: detail })),
    el("span", { class: "step-time", text: time || "" }),
  );
}

function setReplenVisual(stageStates) {
  const stages = ["shortage", "flink", "transfer", "ship", "receive", "catchup"];
  const edges = ["request", "transfer", "ship", "receive", "catchup"];
  stages.forEach((name, index) => {
    const node = document.getElementById(`rnode-${name}`);
    node.classList.remove("running", "done", "failed");
    const state = stageStates[index] || "idle";
    if (state !== "idle") node.classList.add(state);
  });
  edges.forEach((name, index) => {
    const edge = document.getElementById(`redge-${name}`);
    edge.classList.remove("running", "done");
    const destination = stageStates[index + 1] || "idle";
    if (destination === "done") edge.classList.add("done");
    else if (destination === "running") edge.classList.add("running");
  });
}
function renderReplenishSteps(row, productId) {
  const threshold = thresholdOf(productId);
  const qty = row.source.quantity;
  const low = threshold != null && qty <= threshold;
  const transfer = state.transfers.find((t) => t.to_node_id === state.store && t.product_id === productId);
  const status = transfer?.status;
  const shipped = status === "SHIPPED" || status === "RECEIVED";
  const received = status === "RECEIVED";

  setReplenVisual([
    low || transfer ? "done" : "idle",
    transfer ? "done" : low ? "running" : "idle",
    status === "CANCELLED" ? "failed" : transfer ? "done" : "idle",
    shipped ? "done" : status === "REQUESTED" ? "running" : "idle",
    received ? "done" : status === "SHIPPED" ? "running" : "idle",
    received ? (low ? "running" : "done") : "idle",
  ]);

  const tag = $("replen-tag");
  const setTag = (text, cls = "") => { tag.textContent = text; tag.className = `tag ${cls}`.trim(); };
  if (status === "CANCELLED") setTag("Cancelled", "bad");
  else if (received && !low) setTag("Complete");
  else if (transfer || (received && low)) setTag(received ? "Catching up" : "In progress", "busy");
  else if (low) setTag("Waiting for request", "busy");
  else setTag("Idle");

  $("replen-steps").replaceChildren(
    replenStep(1, "Store stock reaches the threshold",
      low || transfer ? `${nodeName(state.store)} holds ${qty}; the threshold is ${threshold}.` : `Stock is ${qty}, above the threshold of ${threshold}. Use "Sell down to threshold" to trigger replenishment.`,
      low || transfer ? "done" : "", low || transfer ? "observed" : ""),
    replenStep(2, "Flink publishes a replenishment request",
      "Flink joins store stock, the product threshold and DC stock, then writes replenishment.requests. This page cannot read the topic, so it is inferred.",
      transfer ? "done" : low ? "running" : "", transfer ? "inferred" : low ? "waiting…" : ""),
    replenStep(3, "Transfer requested",
      transfer ? `${transfer.quantity} units from ${nodeName(transfer.from_node_id)}.` : "The consumer calls POST /api/transfers for each request. If it is not running, use Request transfer manually.",
      status === "CANCELLED" ? "failed" : transfer ? "done" : "", timeOf(transfer?.requested_at)),
    replenStep(4, "Distribution center ships",
      shipped ? "Stock left the DC and is in transit." : "Shipping takes the units out of the DC balance and marks the transfer in transit.",
      shipped ? "done" : status === "REQUESTED" ? "running" : "", timeOf(transfer?.shipped_at) || (status === "REQUESTED" ? "waiting…" : "")),
    replenStep(5, "Store receives",
      received ? "The units were added to the store balance." : "Receiving adds the in-transit units to the store balance.",
      received ? "done" : status === "SHIPPED" ? "running" : "", timeOf(transfer?.received_at) || (status === "SHIPPED" ? "waiting…" : "")),
    replenStep(6, "CDC and Flink catch up",
      "The new balance flows through Debezium and Kafka. Flink sees stock above the threshold and withdraws the request (inferred).",
      received ? (low ? "running" : "done") : "", received ? (low ? "waiting…" : "inferred") : ""),
  );
}

function renderTransferTable() {
  const body = $("replen-body");
  const transfers = state.transfers.slice(0, 20);
  $("replen-count").textContent = transfers.length ? `· ${transfers.length} latest` : "";
  body.replaceChildren();
  if (!transfers.length) {
    body.append(el("tr", {}, el("td", { colspan: "6", class: "empty", text: "No transfers yet." })));
    return;
  }
  const badge = { REQUESTED: "wait", SHIPPED: "wait", RECEIVED: "ok", CANCELLED: "na" };
  const actions = { REQUESTED: [["ship", "Ship"], ["cancel", "Cancel"]], SHIPPED: [["receive", "Receive"]] };
  for (const t of transfers) {
    const product = state.products.get(t.product_id);
    body.append(el("tr", {},
      el("td", { text: product ? `${product.sku} · ${product.name}` : shortId(t.product_id) }),
      el("td", { text: `${nodeName(t.from_node_id)} → ${nodeName(t.to_node_id)}` }),
      el("td", { class: "num", text: num.format(t.quantity) }),
      el("td", {}, el("span", { class: `badge ${badge[t.status] || "na"}`, text: t.status })),
      el("td", { text: timeOf(t.requested_at) }),
      el("td", {}, el("div", { class: "row-actions" },
        ...(actions[t.status] || []).map(([action, text]) =>
          el("button", { type: "button", class: "mini-button", "data-action": action, "data-id": t.transfer_id, disabled: state.replenBusy, text })),
      )),
    ));
  }
}

function renderReplenishment() {
  const panel = $("replenish");
  panel.hidden = !dcNode();
  if (panel.hidden) return;
  const dc = isDc();
  $("replen-dc-note").hidden = !dc;
  $("replen-flow").hidden = dc;
  renderTransferTable();
  if (dc) { $("replen-tag").textContent = "Select a store"; $("replen-tag").className = "tag"; return; }

  renderReplenishProducts();
  const row = replenRow();
  const productId = row?.product_id;
  $("btn-shortage").disabled = !row || state.busy || state.guided;
  $("btn-request").disabled = !row || state.replenBusy;
  if (!row) { setReplenVisual([]); return; }

  const threshold = thresholdOf(productId);
  const qty = row.source.quantity;
  const inTransit = state.transfers
    .filter((t) => t.to_node_id === state.store && t.product_id === productId && t.status === "SHIPPED")
    .reduce((sum, t) => sum + t.quantity, 0);
  $("rs-store-label").textContent = nodeName(state.store);
  $("rs-store").textContent = num.format(qty);
  $("rs-store-sub").textContent = `threshold ${threshold ?? "?"}${threshold != null && qty <= threshold ? " · low" : ""}`;
  $("rs-store-card").className = `stat${threshold != null && qty <= threshold ? " low" : ""}`;
  $("rs-transit").textContent = num.format(inTransit);
  $("rs-transit-sub").textContent = inTransit ? "shipped, not received" : "nothing in transit";
  $("rs-dc").textContent = state.dcQty == null ? "—" : num.format(state.dcQty);
  $("rs-dc-sub").textContent = "supply for stores";
  renderReplenishSteps(row, productId);
}

async function refreshReplenishment(force = false) {
  if (!dcNode()) return;
  if (!force && performance.now() - state.replenAt < 1000) return;
  state.replenAt = performance.now();
  try {
    state.transfers = await api("/transfers?limit=50");
    const productId = $("replen-product").value;
    if (productId && !isDc()) {
      const rows = await api(`/inventory?store_id=${dcNode().store_id}&product_id=${productId}`);
      state.dcQty = rows[0]?.quantity ?? null;
    }
  } catch (error) {
    $("replen-tag").textContent = "Unavailable";
  }
  renderReplenishment();
}

async function trackNode(nodeId, productId, label) {
  try {
    const data = await fetchComparison(nodeId);
    const row = data.rows.find((r) => r.product_id === productId);
    if (row) startTracker({ label, product: `${row.sku} · ${row.name}`, productId, storeId: nodeId, version: row.source.version });
  } catch (error) { /* tracking is best effort; the transfer itself already succeeded */ }
}

async function sellDownToThreshold() {
  const row = replenRow();
  if (!row || state.busy || state.guided) return;
  const threshold = thresholdOf(row.product_id);
  const quantity = row.source.quantity - threshold;
  if (threshold == null || quantity <= 0) {
    showReplenMessage(`${row.sku} is already at or below its threshold of ${threshold}. Flink should already have raised a request.`);
    return;
  }
  state.busy = true;
  showReplenMessage("");
  renderReplenishment();
  try {
    const outcome = await perform("sell", [row.product_id, quantity]);
    showReplenMessage(`Sold ${quantity}. ${outcome.row.sku} is now ${outcome.row.source.quantity}, at the threshold of ${threshold}. Flink should publish a replenishment request within seconds.`);
  } catch (error) {
    showReplenMessage(error.message, "err");
  } finally {
    state.busy = false;
    renderOperateOptions();
    await refreshReplenishment(true);
  }
}

async function requestTransferManually() {
  const row = replenRow();
  const dc = dcNode();
  if (!row || !dc || state.replenBusy) return;
  const threshold = thresholdOf(row.product_id);
  const quantity = Math.min(2 * threshold - row.source.quantity, state.dcQty ?? 0);
  if (row.source.quantity > threshold) { showReplenMessage("The store is above its threshold. Sell down to the threshold first.", "err"); return; }
  if (quantity <= 0) { showReplenMessage("The distribution center has no stock to send for this product.", "err"); return; }
  state.replenBusy = true;
  try {
    await api("/transfers", {
      method: "POST", headers: { "Idempotency-Key": uuid() },
      body: JSON.stringify({ from_node_id: dc.store_id, to_node_id: state.store, product_id: row.product_id, quantity }),
    });
    showReplenMessage(`Transfer of ${quantity} requested manually. This is what the consumer does for each Flink request.`);
  } catch (error) {
    showReplenMessage(error.message, "err");
  } finally {
    state.replenBusy = false;
    await refreshReplenishment(true);
  }
}

async function transferAction(transferId, action) {
  if (state.replenBusy) return;
  const transfer = state.transfers.find((t) => t.transfer_id === transferId);
  state.replenBusy = true;
  renderTransferTable();
  try {
    await api(`/transfers/${transferId}/${action}`, { method: "POST", headers: { "Idempotency-Key": uuid() } });
    showReplenMessage(`Transfer ${shortId(transferId)}: ${action} done.`);
    if (transfer && action === "ship") trackNode(transfer.from_node_id, transfer.product_id, `Ship ${transfer.quantity}`);
    if (transfer && action === "receive") trackNode(transfer.to_node_id, transfer.product_id, `Receive ${transfer.quantity}`);
  } catch (error) {
    showReplenMessage(error.message, "err");
  } finally {
    state.replenBusy = false;
    await refreshReplenishment(true);
    if (!state.busy) await refreshSelected().catch(() => {});
  }
}


/* ───────────────────────── events + boot ───────────────────────── */

function setOperation(op) {
  state.op = op;
  document.querySelectorAll(".op-tabs button").forEach((b) => {
    const active = b.dataset.op === op;
    b.classList.toggle("active", active);
    b.setAttribute("aria-selected", String(active));
  });
  showMessage("");
  renderOperateOptions();
}

async function changeStore(storeId) {
  state.store = storeId;
  localStorage.setItem(STORE_KEY, storeId);
  renderNodeTag();
  state.dcQty = null;
  state.comparison = null;
  state.visibleRows = ROW_PAGE;
  $("compare-body").replaceChildren(el("tr", {}, el("td", { colspan: "7", class: "empty", text: "Loading…" })));
  try {
    await refreshSelected();
    await loadAlerts();
    await refreshReplenishment(true);
  } catch (error) {
    showMessage(error.message, "err");
  }
}

function bindEvents() {
  document.querySelectorAll(".op-tabs button").forEach((b) => b.addEventListener("click", () => setOperation(b.dataset.op)));
  $("op-form").addEventListener("submit", onSubmit);
  $("f-qty").addEventListener("input", updateHints);
  $("f-product").addEventListener("change", updateHints);
  $("f-order").addEventListener("change", () => { renderReturnItems(); updateHints(); });
  $("f-item").addEventListener("change", updateHints);
  $("store-select").addEventListener("change", (e) => changeStore(e.target.value));
  $("replen-product").addEventListener("change", () => refreshReplenishment(true));
  $("btn-shortage").addEventListener("click", sellDownToThreshold);
  $("btn-request").addEventListener("click", requestTransferManually);
  $("replen-body").addEventListener("click", (e) => {
    const button = e.target.closest("button[data-action]");
    if (button) transferAction(button.dataset.id, button.dataset.action);
  });
  $("btn-back-to-store").addEventListener("click", () => {
    const store = state.stores.find((s) => s.node_type !== "DC");
    if (!store) return;
    $("store-select").value = store.store_id;
    changeStore(store.store_id);
  });
  $("btn-guided").addEventListener("click", runGuided);
  $("search").addEventListener("input", () => { state.visibleRows = ROW_PAGE; renderComparison(); });
  $("only-diff").addEventListener("change", () => { state.visibleRows = ROW_PAGE; renderComparison(); });
  $("btn-more").addEventListener("click", () => { state.visibleRows += ROW_PAGE; renderComparison(); });
  document.addEventListener("visibilitychange", () => { if (!document.hidden) schedule(0); });
}

async function boot() {
  bindEvents();
  renderPipeline(null);
  renderHistory();
  try {
    const [stores, products] = await Promise.all([api("/stores?node_type=ALL"), api("/products?limit=500")]);
    state.stores = stores;
    state.products = new Map(products.map((p) => [p.product_id, p]));
    if (!stores.length) throw new Error("No stores found. Seed the source database first (python db/seeds/seed.py).");
    // Always open on a selling store: the sell and replenishment flows only run there.
    const saved = stores.find((s) => s.store_id === state.store);
    if (!saved || saved.node_type === "DC") state.store = (stores.find((s) => s.node_type !== "DC") || stores[0]).store_id;
    renderStores();
    await refreshSelected();
    await loadAlerts();
    await refreshReplenishment(true);
  } catch (error) {
    $("refresh-state").textContent = "offline";
    showMessage(`Cannot load the demo: ${error.message}`, "err");
  }
  schedule(IDLE_POLL_MS);
}

boot();
