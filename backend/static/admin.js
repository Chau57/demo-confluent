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
  adminPage: "orders",
  orderRecords: [],
  stores: [],
  products: new Map(),      // product_id -> product (price, threshold)
  customers: [],
  categories: [],
  managementEntity: "customers",
  editingId: null,
  store: localStorage.getItem(STORE_KEY) || "",
  comparison: null,         // latest response for the selected store
  op: "sell",
  orders: [],               // orders created on this page: {order_id, store_id, items[]}
  trackers: [],             // tracked operations, newest first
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
  const emptyState = (title, detail, unavailable = false) => el("li", { class: `alert-empty${unavailable ? " unavailable" : ""}` },
    el("span", { class: "alert-empty-icon", "aria-hidden": "true", text: unavailable ? "!" : "✓" }),
    el("span", {}, el("strong", { text: title }), el("small", { text: detail })),
  );
  try {
    const alerts = await api(`/inventory/alerts?store_id=${encodeURIComponent(state.store)}&limit=10`);
    list.replaceChildren();
    if (!alerts.length) {
      list.append(emptyState("Inventory looks healthy", "No low-stock events for this store. Sell a product down to its threshold to generate one."));
      return;
    }
    for (const a of alerts) {
      const when = new Date(a.alert_time).toLocaleTimeString();
      const isOut = a.new_status === "OUT_OF_STOCK";
      const isLow = a.new_status === "LOW_STOCK";
      const isRecovered = a.new_status === "IN_STOCK";
      const cls = isOut ? "alert-card out" : isLow ? "alert-card low" : "alert-card recovered";
      const icon = isOut ? "!" : isLow ? "↓" : "✓";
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
    list.replaceChildren(emptyState("Alerts unavailable", "The serving database could not be reached. The source workflow is still available.", true));
  }
}

/* ───────────────────────── admin pages + order tracking ───────────────────────── */

function setAdminPage(page, updateHash = true) {
  if (!['orders', 'master', 'flow'].includes(page)) page = 'orders';
  state.adminPage = page;
  document.querySelectorAll('[data-admin-page]').forEach((panel) => {
    panel.hidden = panel.dataset.adminPage !== page;
  });
  document.querySelectorAll('[data-admin-tab]').forEach((tab) => {
    const active = tab.dataset.adminTab === page;
    tab.classList.toggle('active', active);
    tab.setAttribute('aria-selected', String(active));
  });
  if (updateHash) history.replaceState(null, '', `#${page}`);
  if (page === 'orders' && !state.orderRecords.length && state.stores.length) loadOrders();
}

function orderPartyName(order, entity) {
  if (entity === 'store') {
    const store = state.stores.find((row) => row.store_id === order.store_id);
    return store ? `${store.code} · ${store.name}` : shortId(order.store_id);
  }
  if (!order.customer_id) return 'Guest checkout';
  const customer = state.customers.find((row) => row.customer_id === order.customer_id);
  return customer?.name || shortId(order.customer_id);
}

function renderOrders() {
  const all = state.orderRecords;
  const completed = all.filter((order) => order.status === 'COMPLETED');
  const pending = all.filter((order) => order.status === 'PENDING');
  $("orders-total").textContent = num.format(all.length);
  $("orders-completed").textContent = num.format(completed.length);
  $("orders-pending").textContent = num.format(pending.length);
  $("orders-revenue").textContent = vnd.format(completed.reduce((sum, order) => sum + Number(order.total_vnd), 0));

  const query = $("orders-search").value.trim().toLowerCase();
  const status = $("orders-status").value;
  const filtered = all.filter((order) => {
    if (status !== 'ALL' && order.status !== status) return false;
    const haystack = `${order.order_id} ${orderPartyName(order, 'store')} ${orderPartyName(order, 'customer')} ${order.items.map((item) => `${item.sku} ${item.name}`).join(' ')}`.toLowerCase();
    return !query || haystack.includes(query);
  });
  const body = $("orders-body");
  body.replaceChildren();
  if (!filtered.length) {
    body.append(el('tr', {}, el('td', { colspan: '7', class: 'empty', text: all.length ? 'No orders match these filters.' : 'No orders yet.' })));
    return;
  }
  for (const order of filtered) {
    const itemText = order.items.map((item) => `${item.quantity}× ${item.sku}`).join(', ');
    const statusClass = {
      PENDING: 'pending',
      SHIPPING: 'shipping',
      DELIVERED: 'delivered',
      RECEIVED: 'delivered',
      COMPLETED: 'completed',
      RETURNED: 'returned',
      CANCELLED: 'cancelled',
    }[order.status] || 'pending';
    body.append(el('tr', {},
      el('td', {}, el('strong', { text: shortId(order.order_id) }), el('small', { class: 'order-id', text: order.order_id })),
      el('td', { text: new Date(order.created_at).toLocaleString() }),
      el('td', { text: orderPartyName(order, 'store') }),
      el('td', { text: orderPartyName(order, 'customer') }),
      el('td', { title: order.items.map((item) => `${item.name} × ${item.quantity}`).join('\n'), text: itemText || '—' }),
      el('td', { class: 'num', text: vnd.format(order.total_vnd) }),
      el('td', {}, el('span', { class: `badge ${statusClass}`, text: order.status })),
    ));
  }
}

async function loadOrders() {
  const button = $("orders-refresh");
  button.disabled = true;
  $("orders-updated").textContent = 'Loading…';
  try {
    state.orderRecords = await api('/orders?limit=200');
    renderOrders();
    $("orders-updated").textContent = `Updated ${new Date().toLocaleTimeString()}`;
  } catch (error) {
    $("orders-updated").textContent = `Orders unavailable: ${error.message}`;
    $("orders-body").replaceChildren(el('tr', {}, el('td', { colspan: '7', class: 'empty', text: 'Could not load orders.' })));
  } finally {
    button.disabled = false;
  }
}

/* ───────────────────────── master data management ───────────────────────── */

function managementRows(entity) {
  if (entity === "customers") return state.customers;
  if (entity === "stores") return state.stores;
  return [...state.products.values()];
}

function actionCell(entity, id) {
  return el("td", { class: "actions-col" }, el("div", { class: "row-actions" },
    el("button", { class: "mini-button", type: "button", "data-edit": entity, "data-id": id, text: "Edit" }),
    el("button", { class: "mini-button danger", type: "button", "data-remove": entity, "data-id": id, text: "Deactivate" }),
  ));
}

function renderManagement(entity = state.managementEntity) {
  state.managementEntity = entity;
  document.querySelectorAll(".management-tabs button").forEach((button) => {
    const active = button.dataset.entity === entity;
    button.classList.toggle("active", active);
    button.setAttribute("aria-selected", String(active));
  });
  document.querySelectorAll(".management-panel").forEach((panel) => {
    panel.hidden = panel.dataset.panel !== entity;
  });

  $("customers-count").textContent = num.format(state.customers.length);
  $("stores-count").textContent = num.format(state.stores.length);
  $("products-count").textContent = num.format(state.products.size);
  const query = $(`${entity}-search`).value.trim().toLowerCase();
  const rows = managementRows(entity).filter((row) => Object.values(row).join(" ").toLowerCase().includes(query));
  const body = $(`${entity}-body`);
  body.replaceChildren();
  if (!rows.length) {
    const columns = entity === "customers" ? 4 : entity === "stores" ? 5 : 6;
    body.append(el("tr", {}, el("td", { colspan: String(columns), class: "empty", text: query ? "No matching records." : "No active records." })));
    return;
  }
  if (entity === "customers") {
    for (const customer of rows) body.append(el("tr", {},
      el("td", { text: customer.name }), el("td", { text: customer.email || "—" }),
      el("td", { text: customer.phone || "—" }), actionCell(entity, customer.customer_id),
    ));
  } else if (entity === "stores") {
    for (const store of rows) body.append(el("tr", {},
      el("td", {}, el("strong", { text: store.code })), el("td", { text: store.name }),
      el("td", {}, el("span", { class: `type-badge${store.node_type === "DC" ? " dc" : ""}`, text: store.node_type === "DC" ? "Distribution center" : "Store" })),
      el("td", { text: store.location || "—" }), actionCell(entity, store.store_id),
    ));
  } else {
    for (const product of rows) body.append(el("tr", {},
      el("td", {}, el("strong", { text: product.sku })), el("td", { text: product.name }),
      el("td", { text: product.category }), el("td", { class: "num", text: vnd.format(product.unit_price_vnd) }),
      el("td", { class: "num", text: num.format(product.low_stock_threshold) }), actionCell(entity, product.product_id),
    ));
  }
}

function field(name, label, value = "", options = {}) {
  const attrs = { name, id: `entity-${name}`, required: options.required !== false, value };
  if (options.type) attrs.type = options.type;
  if (options.min !== undefined) attrs.min = String(options.min);
  if (options.placeholder) attrs.placeholder = options.placeholder;
  const control = options.choices
    ? el("select", attrs, ...options.choices.map(([optionValue, text]) => el("option", { value: optionValue, text })))
    : el("input", attrs);
  if (options.choices) control.value = String(value);
  return el("label", { class: options.wide ? "wide" : "" }, label, control);
}

function recordFor(entity, id) {
  const idField = entity === "customers" ? "customer_id" : entity === "stores" ? "store_id" : "product_id";
  return managementRows(entity).find((row) => row[idField] === id);
}

function openEntityDialog(entity, id = null) {
  const record = id ? recordFor(entity, id) : null;
  state.managementEntity = entity;
  state.editingId = id;
  $("entity-dialog-title").textContent = `${record ? "Edit" : "Add"} ${entity.slice(0, -1)}`;
  $("entity-message").hidden = true;
  const fields = $("entity-fields");
  if (entity === "customers") fields.replaceChildren(
    field("name", "Name", record?.name, { wide: true }),
    field("email", "Email", record?.email, { type: "email", required: false, placeholder: "name@example.com" }),
    field("phone", "Phone", record?.phone, { required: false, placeholder: "+84…" }),
  );
  if (entity === "stores") fields.replaceChildren(
    field("code", "Store code", record?.code, { placeholder: "HCM-02" }),
    field("node_type", "Type", record?.node_type || "STORE", { choices: [["STORE", "Store"], ["DC", "Distribution center"]] }),
    field("name", "Name", record?.name, { wide: true }),
    field("location", "Location", record?.location, { wide: true, required: false }),
  );
  if (entity === "products") fields.replaceChildren(
    field("sku", "SKU", record?.sku, { placeholder: "RS-0201" }),
    field("category_id", "Category", record?.category_id || state.categories[0]?.category_id || "", { choices: state.categories.map((category) => [category.category_id, category.name]) }),
    field("name", "Product name", record?.name, { wide: true }),
    field("unit_price_vnd", "Price (VND)", record?.unit_price_vnd ?? 0, { type: "number", min: 0 }),
    field("low_stock_threshold", "Low-stock threshold", record?.low_stock_threshold ?? 10, { type: "number", min: 0 }),
  );
  $("entity-dialog").showModal();
}

async function reloadMasterData() {
  const [customers, stores, products, categories] = await Promise.all([
    api("/customers?limit=500"), api("/stores?node_type=ALL"), api("/products?limit=5000"), api("/products/categories"),
  ]);
  state.customers = customers;
  state.stores = stores;
  state.products = new Map(products.map((product) => [product.product_id, product]));
  state.categories = categories;
  renderManagement();
  renderStores();
  renderOperateOptions();
  renderReplenishProducts();
  if (state.orderRecords.length) renderOrders();
}

async function saveEntity(event) {
  event.preventDefault();
  const entity = state.managementEntity;
  const values = Object.fromEntries(new FormData(event.currentTarget).entries());
  if (entity === "products") {
    values.unit_price_vnd = Number(values.unit_price_vnd);
    values.low_stock_threshold = Number(values.low_stock_threshold);
  }
  for (const [key, value] of Object.entries(values)) if (value === "") values[key] = null;
  const button = $("entity-save");
  button.disabled = true;
  $("management-status").textContent = "Saving…";
  try {
    await api(`/${entity}${state.editingId ? `/${state.editingId}` : ""}`, {
      method: state.editingId ? "PUT" : "POST", body: JSON.stringify(values),
    });
    await reloadMasterData();
    $("entity-dialog").close();
    $("management-status").textContent = "Saved";
  } catch (error) {
    $("entity-message").textContent = error.message;
    $("entity-message").hidden = false;
    $("management-status").textContent = "Save failed";
  } finally {
    button.disabled = false;
  }
}

async function deactivateEntity(entity, id) {
  const record = recordFor(entity, id);
  const label = record?.name || record?.sku || record?.code || "this record";
  if (!confirm(`Deactivate ${label}? It will no longer appear in active lists.`)) return;
  $("management-status").textContent = "Updating…";
  try {
    await api(`/${entity}/${id}`, { method: "DELETE" });
    await reloadMasterData();
    if (entity === "stores" && id === state.store) {
      state.store = state.stores.find((store) => store.node_type !== "DC")?.store_id || state.stores[0]?.store_id || "";
      if (state.store) await changeStore(state.store);
    }
    $("management-status").textContent = "Deactivated";
  } catch (error) {
    $("management-status").textContent = error.message;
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
  if (!layers.replica && !layers.serving) return el("span", { class: "badge na", text: "UNAVAILABLE" });
  if (row.replica_status === "MISMATCH" || row.serving_status === "MISMATCH") {
    return el("span", { class: "badge err", text: "MISMATCH" });
  }
  if (row.replica_status === "MISSING" || row.serving_status === "MISSING") {
    return el("span", { class: "badge warn", text: "MISSING" });
  }
  if (row.replica_status === "LAGGING" || row.serving_status === "LAGGING") {
    return el("span", { class: "badge wait", text: "LAGGING" });
  }
  if (row.replica_status === "AHEAD" || row.serving_status === "AHEAD") {
    return el("span", { class: "badge wait", text: "AHEAD" });
  }
  const ok = (layers.replica ? row.replica_ok : true) && (layers.serving ? row.serving_ok : true);
  if (ok) return el("span", { class: "badge ok", text: "SYNCED" });
  return el("span", { class: "badge wait", text: "LAGGING" });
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
  const option = (s) => el("option", { value: s.store_id, text: `${s.code} · ${s.name}${s.location ? ` — ${s.location}` : ""}` });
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
    const restockTab = b.dataset.op === "restock";
    const blocked = dc ? !restockTab : restockTab;
    b.disabled = blocked;
    b.title = !blocked ? "" : dc
      ? "A distribution center does not sell to customers. Use Restock, or ship a transfer to a store."
      : "Supplier stock enters at the distribution center. Restock the DC, then ship a transfer to this store.";
  });
  if (dc && state.op !== "restock") setOperation("restock");
  if (!dc && state.op === "restock") setOperation("sell");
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

function lineageInspectorText(node) {
  if (node.dataset.lineageInfo) return node.dataset.lineageInfo;
  const label = node.querySelector("b")?.textContent.trim() || node.textContent.trim();
  if (label.includes("Source PostgreSQL")) return "The source database is the system of record. Every demo action is committed here first inside a business transaction.";
  if (label.includes("JDBC sinks")) return "JDBC sink connectors consume CDC topics and upsert rows into the operational replica.";
  if (label.includes("Derived-read")) return "These endpoints read synchronized data for application screens and verification.";
  if (label.includes("inventory.availability")) return "A compact derived topic carrying the availability result produced by Flink.";
  if (label.includes("replenishment.requests")) return "A derived topic containing replenishment requests for the demo worker.";
  return `${label} is part of the configured RetailSync data lineage.`;
}

function bindLineageInspector() {
  const tooltip = $("lineage-tooltip");
  const map = document.querySelector(".lineage-map");
  if (!tooltip || !map) return;
  document.querySelectorAll(".lineage-map .lnode, .lineage-map .route-target").forEach((node) => {
    const explain = () => {
      const label = node.querySelector("b")?.textContent.trim() || node.textContent.trim();
      const detail = lineageInspectorText(node);
      if (tooltip && map) {
        tooltip.replaceChildren(el("strong", { text: label }), el("p", { text: detail }));
        tooltip.setAttribute("aria-hidden", "false");
        tooltip.classList.add("visible");
        const nodeRect = node.getBoundingClientRect();
        const mapRect = map.getBoundingClientRect();
        const width = 250;
        let left = nodeRect.right - mapRect.left + 10;
        if (left + width > mapRect.width) left = Math.max(8, nodeRect.left - mapRect.left - width - 10);
        tooltip.style.left = `${left}px`;
        tooltip.style.top = `${Math.max(8, nodeRect.top - mapRect.top)}px`;
      }
    };
    const hide = () => {
      if (tooltip && document.activeElement !== node) {
        tooltip.classList.remove("visible");
        tooltip.setAttribute("aria-hidden", "true");
      }
    };
    node.addEventListener("mouseenter", explain);
    node.addEventListener("focus", explain);
    node.addEventListener("click", explain);
    node.addEventListener("mouseleave", hide);
    node.addEventListener("blur", hide);
  });
}

function renderPipeline(tracker) {
  const map = document.querySelector(".lineage-map");
  map?.classList.toggle("trace-active", Boolean(tracker && (tracker.replica.state === "wait" || tracker.flink.state === "wait")));
  map?.classList.toggle("trace-complete", Boolean(tracker && tracker.replica.state === "ok" && tracker.flink.state === "ok"));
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
    $("copy-source").textContent = "—";
    $("copy-replica").textContent = "—";
    $("copy-flink").textContent = "—";
    $("copy-source-meta").textContent = "PostgreSQL authority";
    $("copy-replica-meta").textContent = "Debezium → JDBC";
    $("copy-flink-meta").textContent = "Derived availability";
    return;
  }
  $("latest-sub").textContent = `${tracker.label} · ${tracker.product}`;
  $("latest-tag").textContent = `v${tracker.version}`;
  const copyValue = (layer) => layer.state === "ok" ? num.format(layer.quantity) : layer.state === "wait" ? "…" : "—";
  const copyMeta = (layer, versionLabel) => {
    if (layer.state === "ok") return `${versionLabel}${layer.version} · ${fmtMs(layer.ms)}`;
    if (layer.state === "wait") return "catching up…";
    if (layer.state === "na") return "not readable";
    return "not seen in time";
  };
  $("copy-source").textContent = num.format(tracker.sourceQuantity);
  $("copy-source-meta").textContent = `v${tracker.version} · committed (0 ms)`;
  $("copy-replica").textContent = copyValue(tracker.replica);
  $("copy-replica-meta").textContent = copyMeta(tracker.replica, "v");
  $("copy-flink").textContent = copyValue(tracker.flink);
  $("copy-flink-meta").textContent = copyMeta(tracker.flink, "source v");
  list.append(
    el("li", { class: "done" },
      el("span", { class: "step-num", text: "1" }),
      el("div", { class: "step-body" }, el("strong", { text: "Source commit" }), el("small", { text: `PostgreSQL transaction committed; stock is now version ${tracker.version}.` })),
      el("span", { class: "step-time", text: "0 ms" })),
    layerStep(2, "Replica updated", "Debezium reads the WAL, Kafka carries it, the JDBC sink upserts the row.", tracker.replica),
    layerStep(3, "Flink availability updated", "Flink reads the same topic and writes inventory.availability, which a sink loads.", tracker.flink),
  );
}

/* ───────────────────────── tracking ───────────────────────── */

function startTracker({ label, product, productId, storeId, version, sourceQuantity }) {
  const tracker = {
    label, product, productId, storeId, version, sourceQuantity,
    t0: performance.now(),
    replica: { state: "wait", ms: null },
    flink: { state: "wait", ms: null },
    finished: null,
  };
  tracker.promise = new Promise((resolve) => { tracker.finished = resolve; });
  state.trackers.unshift(tracker);
  state.touched.add(productId);
  const architecture = document.getElementById("details");
  if (architecture) architecture.open = true;
  renderPipeline(tracker);
  renderTimeline();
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
    if (t.replica.state === "ok" && t.replica.quantity == null) {
      t.replica.quantity = row.replica.quantity;
      t.replica.version = row.replica.version;
    }
    if (t.flink.state === "ok" && t.flink.quantity == null) {
      t.flink.quantity = row.serving.quantity;
      t.flink.version = row.serving.source_version;
    }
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
  loadOrders();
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
    storeId, version: row.source.version, sourceQuantity: row.source.quantity,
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
  if (!candidate) { showMessage("No product with at least 3 units in this store. Ship a transfer from the distribution center first.", "err"); return; }
  state.guided = true;
  $("btn-guided").disabled = true;
  updateHints();
  location.hash = "#operate";
  try {
    showMessage(`Guided demo on ${candidate.sku}: sell 1, then return 1.`);
    const sold = await perform("sell", [candidate.product_id, 1]);
    await sold.tracker.promise;
    const order = state.orders[0];
    const returned = await perform("return", [order.order_id, order.items[0], 1]);
    await returned.tracker.promise;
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
    if (row) startTracker({
      label, product: `${row.sku} · ${row.name}`, productId, storeId: nodeId,
      version: row.source.version, sourceQuantity: row.source.quantity,
    });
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
  bindLineageInspector();
  document.querySelectorAll("[data-admin-tab]").forEach((tab) => tab.addEventListener("click", () => setAdminPage(tab.dataset.adminTab)));
  document.querySelector('a[href="#details"]')?.addEventListener("click", () => {
    $("details").open = true;
  });
  $("orders-refresh").addEventListener("click", loadOrders);
  $("orders-search").addEventListener("input", renderOrders);
  $("orders-status").addEventListener("change", renderOrders);
  document.querySelectorAll(".management-tabs button").forEach((button) => button.addEventListener("click", () => renderManagement(button.dataset.entity)));
  document.querySelectorAll(".management-panel input[type=search]").forEach((input) => input.addEventListener("input", () => renderManagement(input.id.replace("-search", ""))));
  document.querySelectorAll("[data-add]").forEach((button) => button.addEventListener("click", () => openEntityDialog(button.dataset.add)));
  $("management").addEventListener("click", (event) => {
    const edit = event.target.closest("[data-edit]");
    const remove = event.target.closest("[data-remove]");
    if (edit) openEntityDialog(edit.dataset.edit, edit.dataset.id);
    if (remove) deactivateEntity(remove.dataset.remove, remove.dataset.id);
  });
  $("entity-form").addEventListener("submit", saveEntity);
  $("entity-dialog-close").addEventListener("click", () => $("entity-dialog").close());
  $("entity-cancel").addEventListener("click", () => $("entity-dialog").close());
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
  const requestedPage = location.hash.slice(1);
  setAdminPage(["orders", "master", "flow"].includes(requestedPage) ? requestedPage : "flow", false);
  renderPipeline(null);
  try {
    const [stores, products, customers, categories] = await Promise.all([
      api("/stores?node_type=ALL"), api("/products?limit=5000"),
      api("/customers?limit=500"), api("/products/categories"),
    ]);
    state.stores = stores;
    state.products = new Map(products.map((p) => [p.product_id, p]));
    state.customers = customers;
    state.categories = categories;
    if (!stores.length) throw new Error("No stores found. Seed the source database first (python db/seeds/seed.py).");
    // Always open on a selling store: the sell and replenishment flows only run there.
    const saved = stores.find((s) => s.store_id === state.store);
    const presentationStore = stores.find((s) => s.code === "HCM-01");
    if (!saved || saved.node_type === "DC") state.store = (presentationStore || stores.find((s) => s.node_type !== "DC") || stores[0]).store_id;
    renderStores();
    renderManagement();
    await refreshSelected();
    await loadAlerts();
    await refreshReplenishment(true);
    await loadOrders();
  } catch (error) {
    $("refresh-state").textContent = "offline";
    showMessage(`Cannot load the demo: ${error.message}`, "err");
  }
  schedule(IDLE_POLL_MS);
}

boot();
