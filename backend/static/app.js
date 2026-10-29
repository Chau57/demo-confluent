"use strict";

const STATUS_MS = 1000;
const DISPLAY_ROWS = 600;
const $ = (id) => document.getElementById(id);

let lagChart = null;
let statusTimer = null;
let demoTimer = null;
let refreshTimer = null;
let inventoryEventSource = null;
let orderProducts = [];
let orderStores = [];
let orderInventory = null;
let latestComparisonRows = [];
let currentOperation = "sell";
const recentTransactions = [];

async function api(path, options) {
  const response = await fetch(`/api${path}`, options);
  if (!response.ok) {
    let detail = `HTTP ${response.status}`;
    try { detail = (await response.json()).detail || detail; } catch (_) { /* non-JSON */ }
    const error = new Error(typeof detail === "string" ? detail : JSON.stringify(detail));
    error.status = response.status;
    throw error;
  }
  return response.json();
}

function el(tag, { text, className, title } = {}) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (className) node.className = className;
  if (title) node.title = title;
  return node;
}

function cell(text, className, title) {
  return el("td", { text, className, title });
}

function money(value) {
  return new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" }).format(value);
}

function fmtLag(value) {
  return value === null || value === undefined ? "—" : `${value} ms`;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function getSelectedProduct() {
  return orderProducts.find((product) => product.product_id === $("order-product").value);
}

function getSelectedStore() {
  return orderStores.find((store) => store.store_id === $("order-store").value);
}

function selectedComparisonRow() {
  const storeId = $("order-store").value;
  const productId = $("order-product").value;
  return latestComparisonRows.find(
    (row) => String(row.store_id) === storeId && String(row.product_id) === productId,
  );
}

function syncOrderInventoryFromComparison() {
  const row = selectedComparisonRow();
  orderInventory = row
    ? {
        store_id: row.store_id,
        product_id: row.product_id,
        quantity: row.source.quantity,
        version: row.source.version,
        updated_at: row.source.updated_at,
      }
    : null;
  updateOrderSummary();
}

function setFlow(id, state, detail) {
  const node = $(id);
  node.classList.remove("done", "pending", "failed");
  if (state) node.classList.add(state);
  node.querySelector("small").textContent = detail;
}

function updateOrderSummary() {
  const product = getSelectedProduct();
  const quantity = Number($("order-quantity").value) || 0;
  const requiresStock = currentOperation === "sell" || currentOperation === "transfer";
  const validDestination = currentOperation !== "transfer" || (
    $("order-to-store").value && $("order-to-store").value !== $("order-store").value
  );
  $("order-stock").textContent = orderInventory ? `${orderInventory.quantity} units` : "—";
  $("order-total").textContent = product ? money(product.unit_price * quantity) : "—";
  $("btn-order").disabled = !orderInventory || quantity < 1 || !validDestination || (
    requiresStock && quantity > orderInventory.quantity
  );
}

function renderSelectedComparison() {
  const row = selectedComparisonRow();
  const product = getSelectedProduct();
  const store = getSelectedStore();
  $("selected-title").textContent = product ? product.name : "Inventory item";
  $("selected-subtitle").textContent = product && store
    ? `${product.sku} · ${store.store_name}`
    : "Select a store and product to inspect.";

  if (!row) {
    ["selected-source", "selected-confluent"].forEach((id) => { $(id).textContent = "—"; });
    return;
  }
  $("selected-source").textContent = `${row.source.quantity} units`;
  $("selected-source-version").textContent = `version ${row.source.version}`;
  $("selected-confluent").textContent = row.confluent_target ? `${row.confluent_target.quantity} units` : "—";
  $("selected-confluent-version").textContent = row.confluent_target
    ? `version ${row.confluent_target.version} · ${fmtLag(row.confluent_target.lag_ms)}`
    : "Unavailable";
}

async function loadSelectedInventory() {
  const storeId = $("order-store").value;
  const productId = $("order-product").value;
  orderInventory = null;
  updateOrderSummary();
  renderSelectedComparison();
  if (!storeId || !productId) return;
  try {
    const rows = await api(`/inventory?store_id=${encodeURIComponent(storeId)}&product_id=${encodeURIComponent(productId)}&limit=1`);
    orderInventory = rows[0] || null;
  } catch (error) {
    $("order-message").hidden = false;
    $("order-message").textContent = `Could not load inventory: ${error.message}`;
  }
  updateOrderSummary();
  renderSelectedComparison();
}

function storeOptions(stores) {
  return stores.map((store) => {
    const option = document.createElement("option");
    option.value = store.store_id;
    option.textContent = store.location ? `${store.store_name} — ${store.location}` : store.store_name;
    return option;
  });
}

function inventoryStoreOptions(stores) {
  const all = document.createElement("option");
  all.value = "all";
  all.textContent = `All stores (${stores.length})`;
  return [all, ...storeOptions(stores)];
}

async function loadOrderForm() {
  try {
    const [stores, products] = await Promise.all([api("/stores"), api("/products?limit=500")]);
    orderStores = stores;
    orderProducts = products;
    $("order-store").replaceChildren(...storeOptions(stores));
    $("order-to-store").replaceChildren(...storeOptions(stores));
    $("inventory-store-filter").replaceChildren(...inventoryStoreOptions(stores));
    $("order-product").replaceChildren(...products.map((product) => {
      const option = document.createElement("option");
      option.value = product.product_id;
      option.textContent = `${product.sku} — ${product.name} · ${money(product.unit_price)}`;
      return option;
    }));
    $("order-store").disabled = stores.length === 0;
    $("order-product").disabled = products.length === 0;
    $("order-to-store").disabled = stores.length === 0;
    if (stores.length > 1) $("order-to-store").selectedIndex = 1;
    await loadSelectedInventory();
  } catch (error) {
    $("order-message").hidden = false;
    $("order-message").textContent = `Could not initialize operations: ${error.message}`;
  }
}

function selectOperation(operation) {
  currentOperation = operation;
  document.querySelectorAll("#operation-tabs button").forEach((button) => {
    button.classList.toggle("active", button.dataset.operation === operation);
  });
  const isTransfer = operation === "transfer";
  $("order-to-store-wrap").hidden = !isTransfer;
  $("order-store-label").textContent = isTransfer ? "Source store" : "Store";
  const labels = { sell: "Place order", restock: "Restock inventory", transfer: "Transfer inventory", return: "Return inventory" };
  $("btn-order").textContent = labels[operation];
  $("order-message").hidden = true;
  $("order-flow").hidden = true;
  updateOrderSummary();
}

async function waitForOrderSync(storeId, productId, expectedQuantity, expectedVersion) {
  const deadline = Date.now() + 15000;
  let confluentDone = false;
  setFlow("flow-confluent", "pending", "Replicating…");

  while (Date.now() < deadline && !confluentDone) {
    const comparison = await api(`/comparison?store_id=${encodeURIComponent(storeId)}&product_id=${encodeURIComponent(productId)}&limit=1`);
    const row = comparison.rows[0];
    const target = row && row.confluent_target;
    confluentDone = Boolean(target && target.quantity === expectedQuantity && target.version === expectedVersion);
    setFlow("flow-confluent", confluentDone ? "done" : "pending", confluentDone ? `${expectedQuantity} · synced` : "Replicating…");
    if (!confluentDone) await sleep(500);
  }
  return { confluentDone };
}

function renderRecentTransactions() {
  $("transaction-count").textContent = `${recentTransactions.length} event${recentTransactions.length === 1 ? "" : "s"}`;
  if (!recentTransactions.length) {
    $("recent-transactions").replaceChildren(el("p", { text: "No transactions yet. Run an inventory operation to see it here.", className: "empty-state" }));
    return;
  }
  $("recent-transactions").replaceChildren(...recentTransactions.map((item) => {
    const row = el("div", { className: "transaction-item" });
    row.append(
      el("span", { text: item.operation, className: "operation" }),
      el("div", { text: `${item.quantity} × ${item.product} · ${item.store}` }),
      el("small", { text: item.time }),
      el("span", { text: item.synced ? "● Synced" : "● Pending", className: item.synced ? "synced" : "warn" }),
    );
    return row;
  }));
}

async function placeOrder(event) {
  event.preventDefault();
  const button = $("btn-order");
  const message = $("order-message");
  const storeId = $("order-store").value;
  const productId = $("order-product").value;
  const quantity = Number($("order-quantity").value);
  const product = getSelectedProduct();
  const store = getSelectedStore();
  const operationId = crypto.randomUUID();
  const beforeVersion = orderInventory?.version || 0;
  const payload = { operation_id: operationId, product_id: productId, quantity };
  if (currentOperation === "transfer") {
    payload.from_store_id = storeId;
    payload.to_store_id = $("order-to-store").value;
  } else {
    payload.store_id = storeId;
  }

  button.disabled = true;
  message.hidden = false;
  message.textContent = `Submitting ${currentOperation} transaction…`;
  $("order-flow").hidden = false;
  setFlow("flow-source", "pending", "Committing…");
  setFlow("flow-confluent", "", "Waiting");

  try {
    const result = await api(`/inventory/${currentOperation}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const expectedQuantity = currentOperation === "transfer" ? result.from_new_quantity : result.new_quantity;
    const expectedVersion = result.version ?? beforeVersion + 1;
    setFlow("flow-source", "done", `${expectedQuantity} · committed`);
    message.textContent = `Source committed. Tracking the Confluent target…`;
    const sync = await waitForOrderSync(storeId, productId, expectedQuantity, expectedVersion);
    const synced = sync.confluentDone;
    message.textContent = synced
      ? `Complete — Source and Confluent target both show ${expectedQuantity} units.`
      : `Source committed, but synchronization did not finish within 15 seconds.`;
    recentTransactions.unshift({
      operation: currentOperation,
      quantity,
      product: product?.name || productId,
      store: store?.store_name || storeId,
      time: new Date().toLocaleTimeString(),
      synced,
    });
    recentTransactions.splice(8);
    renderRecentTransactions();
    await loadSelectedInventory();
    await refresh();
  } catch (error) {
    setFlow("flow-source", "failed", "Rejected");
    message.textContent = `Operation failed: ${error.message}`;
  } finally {
    updateOrderSummary();
  }
}

function renderTable(rows) {
  const fragment = document.createDocumentFragment();
  for (const row of rows.slice(0, DISPLAY_ROWS)) {
    const tr = document.createElement("tr");
    const confluent = row.confluent_target;
    const confluentSync = Boolean(confluent && confluent.quantity === row.source.quantity && confluent.version === row.source.version);
    tr.append(
      cell(row.store_name),
      cell(row.sku),
      cell(String(row.source.quantity), "num"),
      cell(String(row.source.version), "num"),
      cell(confluent ? String(confluent.quantity) : "—", confluentSync ? "num" : "num mismatch"),
      cell(confluent ? fmtLag(confluent.lag_ms) : "—", "lag"),
      cell(confluentSync ? "● In sync" : "● Catching up", confluentSync ? "status ok" : "status warn"),
    );
    fragment.append(tr);
  }
  if (!rows.length) {
    const tr = document.createElement("tr");
    const td = cell("No inventory rows.", "muted");
    td.colSpan = 7;
    tr.append(td);
    fragment.append(tr);
  }
  $("comparison-body").replaceChildren(fragment);
  $("row-count").textContent = rows.length ? `showing ${Math.min(DISPLAY_ROWS, rows.length)} of ${rows.length}` : "";
}

function renderFilteredInventory() {
  const storeId = $("inventory-store-filter").value;
  const rows = storeId === "all"
    ? latestComparisonRows
    : latestComparisonRows.filter((row) => String(row.store_id) === storeId);
  renderTable(rows);
}

function ensureChart() {
  if (lagChart || typeof Chart === "undefined") return lagChart;
  lagChart = new Chart($("lag-chart"), {
    type: "line",
    data: { labels: [], datasets: [
      { label: "Confluent", data: [], borderColor: "#e48064", backgroundColor: "#e48064", pointRadius: 0, borderWidth: 2, spanGaps: true },
    ] },
    options: { responsive: true, maintainAspectRatio: false, animation: false, plugins: { legend: { labels: { boxWidth: 10, font: { size: 9 } } } }, scales: { y: { beginAtZero: true } } },
  });
  return lagChart;
}

function renderChart(series) {
  $("chart-empty").hidden = series.length > 0;
  const chart = ensureChart();
  if (!chart) return;
  chart.data.labels = series.map((point) => new Date(point.timestamp).toLocaleTimeString());
  chart.data.datasets[0].data = series.map((point) => point.confluent_lag_ms);
  chart.update("none");
}

function renderSummary(rows) {
  const sourceTotal = rows.reduce((sum, row) => sum + row.source.quantity, 0);
  const confluentRows = rows.filter((row) => row.confluent_target);
  const confluentSync = confluentRows.length === rows.length && confluentRows.every((row) => row.confluent_target.quantity === row.source.quantity && row.confluent_target.version === row.source.version);
  $("stat-source-total").textContent = sourceTotal.toLocaleString();
  $("stat-confluent").textContent = confluentSync ? "In sync" : "Catching up";
  $("stat-confluent-detail").textContent = `${confluentRows.length}/${rows.length} records available`;
  $("path-confluent-state").textContent = confluentSync ? "In sync" : "Catching up";
  $("path-confluent-state").classList.toggle("ok", confluentSync);
}

async function refresh() {
  try {
    const [comparison, history] = await Promise.all([
      api("/comparison?limit=600"),
      api("/comparison/lag-history?limit=100"),
    ]);
    latestComparisonRows = comparison.rows;
    syncOrderInventoryFromComparison();
    renderSummary(comparison.rows);
    renderSelectedComparison();
    renderFilteredInventory();
    renderChart(history.series);
    $("refresh-state").textContent = `updated ${new Date().toLocaleTimeString()}`;
  } catch (error) {
    $("refresh-state").textContent = `refresh failed: ${error.message}`;
  }
}

function scheduleRefresh() {
  if (refreshTimer !== null) return;
  refreshTimer = setTimeout(async () => {
    refreshTimer = null;
    await refresh();
  }, 150);
}

function connectInventoryEvents() {
  if (inventoryEventSource) inventoryEventSource.close();
  inventoryEventSource = new EventSource("/api/events/inventory");
  inventoryEventSource.addEventListener("ready", () => {
    $("refresh-state").textContent = "CDC stream connected";
    scheduleRefresh();
  });
  inventoryEventSource.addEventListener("inventory", (event) => {
    const message = JSON.parse(event.data);
    // Forward to pipeline visualizer if it registered a listener
    if (typeof window.pipelineOnInventoryEvent === "function") {
      window.pipelineOnInventoryEvent(message);
    }
    if (message.stage === "application_event_received") {
      $("refresh-state").textContent = "FastAPI event received by Kafka";
      scheduleRefresh();
    } else if (message.stage === "confluent_received") {
      $("refresh-state").textContent = "Confluent event received";
      scheduleRefresh();
    } else if (message.stage === "target_applied") {
      $("refresh-state").textContent = "Confluent target applied";
      scheduleRefresh();
    } else if (message.stage.endsWith("_reconnecting")) {
      $("refresh-state").textContent = "event stream reconnecting";
    } else if (message.stage.endsWith("_connected")) {
      $("refresh-state").textContent = "CDC stream connected";
      scheduleRefresh();
    }
  });
  inventoryEventSource.onerror = () => {
    $("refresh-state").textContent = "event stream reconnecting";
  };
}

function askInt(message, defaultValue, min, max) {
  const raw = window.prompt(`${message} (${min}–${max})`, String(defaultValue));
  if (raw === null) return null;
  const value = Number(raw);
  if (!Number.isInteger(value) || value < min || value > max) {
    window.alert(`Enter a whole number between ${min} and ${max}.`);
    return null;
  }
  return value;
}

function setRunning(running) {
  $("btn-load-test").disabled = running;
  $("btn-stop").hidden = !running;
}

function describeResults(result) {
  const part = (name, stats) => `${name}: max ${fmtLag(stats.max_lag_ms)}, avg ${fmtLag(stats.avg_lag_ms)}, p95 ${fmtLag(stats.p95_lag_ms)}`;
  return `${result.total_events} events complete · ${part("Confluent", result.confluent)}`;
}

async function pollLoadTest() {
  try {
    const status = await api("/load-test/status");
    if (status.running) {
      setRunning(true);
      const done = status.events_sent + status.events_skipped;
      $("load-test-status").textContent = `${done}/${done + status.events_remaining} events · ${status.rate}/s · ${status.elapsed_seconds}s`;
      statusTimer = setTimeout(pollLoadTest, STATUS_MS);
      return;
    }
    setRunning(false);
    statusTimer = null;
    if (status.test_id) {
      try { $("load-test-status").textContent = describeResults(await api("/load-test/results")); }
      catch (_) { $("load-test-status").textContent = "Load test stopped."; }
    }
  } catch (error) {
    setRunning(false);
    $("load-test-status").textContent = `Could not read load test: ${error.message}`;
  }
}

async function startLoadTest() {
  const rate = askInt("Events per second", 50, 1, 200);
  if (rate === null) return;
  const total = askInt("Total events", 500, 1, 10000);
  if (total === null) return;
  try {
    await api("/load-test/start", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ rate, total }) });
    setRunning(true);
    clearTimeout(statusTimer);
    pollLoadTest();
  } catch (error) {
    $("load-test-status").textContent = error.status === 409 ? "A load test is already running." : error.message;
  }
}

async function stopLoadTest() {
  try { await api("/load-test/stop", { method: "POST" }); } catch (_) { /* reflected by poll */ }
  clearTimeout(statusTimer);
  pollLoadTest();
}

async function runValidate() {
  const box = $("validate-result");
  $("btn-validate").disabled = true;
  box.hidden = false;
  box.textContent = "Validating all inventory rows…";
  try {
    const result = await api("/comparison/validate");
    box.textContent = result.all_in_sync
      ? `All ${result.total_rows} rows are in sync.`
      : `${result.out_of_sync_rows} of ${result.total_rows} rows are out of sync.`;
  } catch (error) {
    box.textContent = `Validation failed: ${error.message}`;
  } finally {
    $("btn-validate").disabled = false;
  }
}

function renderDemo(log) {
  $("demo-section").hidden = false;
  const items = log.steps.map((step) => {
    const li = el("li");
    li.append(el("div", { text: `Step ${step.step} · ${step.operation} — ${step.description}` }));
    li.append(el("div", { text: step.error ? `Failed: ${step.error}` : `${step.in_sync ? "In sync" : "Catching up"} · Confluent ${fmtLag(step.confluent_lag_ms)}`, className: "mono muted" }));
    return li;
  });
  if (log.running) items.push(el("li", { text: "Running…", className: "muted" }));
  $("demo-log").replaceChildren(...items);
}

async function pollDemo() {
  try {
    const log = await api("/demo/log");
    renderDemo(log);
    if (log.running) { demoTimer = setTimeout(pollDemo, STATUS_MS); return; }
  } catch (error) {
    $("demo-log").replaceChildren(el("li", { text: error.message }));
  }
  demoTimer = null;
  $("btn-demo").disabled = false;
}

async function runDemo() {
  $("btn-demo").disabled = true;
  try {
    await api("/demo/run", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ scenario: "full_cycle" }) });
  } catch (error) {
    if (error.status !== 409) {
      $("btn-demo").disabled = false;
      $("demo-section").hidden = false;
      $("demo-log").replaceChildren(el("li", { text: error.message }));
      return;
    }
  }
  clearTimeout(demoTimer);
  pollDemo();
}

document.addEventListener("DOMContentLoaded", () => {
  $("order-form").addEventListener("submit", placeOrder);
  $("order-store").addEventListener("change", loadSelectedInventory);
  $("order-to-store").addEventListener("change", updateOrderSummary);
  $("order-product").addEventListener("change", loadSelectedInventory);
  $("order-quantity").addEventListener("input", updateOrderSummary);
  $("inventory-store-filter").addEventListener("change", renderFilteredInventory);
  document.querySelectorAll("#operation-tabs button").forEach((button) => button.addEventListener("click", () => selectOperation(button.dataset.operation)));
  $("btn-load-test").addEventListener("click", startLoadTest);
  $("btn-stop").addEventListener("click", stopLoadTest);
  $("btn-validate").addEventListener("click", runValidate);
  $("btn-demo").addEventListener("click", runDemo);
  renderRecentTransactions();
  refresh();
  connectInventoryEvents();
  loadOrderForm();
  pollLoadTest();
});
