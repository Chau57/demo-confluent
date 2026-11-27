"use strict";

const API = "/api";
const PAGE_SIZE = 24;
const CART_KEY = "retailsync.customer.cart.v2";
const STORE_KEY = "retailsync.customer.store.v1";
const CUSTOMER_KEY = "retailsync.customer.identity.v1";

const state = {
  customer: readJson(CUSTOMER_KEY), stores: [], products: [], orders: [],
  inventory: new Map(), cart: new Map(), selectedStore: localStorage.getItem(STORE_KEY) || "",
  category: "all", query: "", visible: PAGE_SIZE, pendingOperationId: null,
  loadingInventory: false, returnOrderId: null,
};

const $ = (id) => document.getElementById(id);
const money = new Intl.NumberFormat("en-US", { style: "currency", currency: "VND", maximumFractionDigits: 0 });
const shortDate = new Intl.DateTimeFormat("en-US", { dateStyle: "medium", timeStyle: "short" });

function readJson(key) { try { return JSON.parse(localStorage.getItem(key) || "null"); } catch { return null; } }
function operationId(prefix) { return `${prefix}-${crypto.randomUUID()}`; }
function escapeHtml(value) { const node = document.createElement("span"); node.textContent = String(value ?? ""); return node.innerHTML; }

async function api(path, options = {}) {
  const response = await fetch(`${API}${path}`, { ...options, headers: { "Content-Type": "application/json", ...(options.headers || {}) } });
  const data = await response.json().catch(() => ({}));
  if (!response.ok) {
    const detail = Array.isArray(data.detail) ? data.detail.map((item) => item.msg).join(", ") : data.message || data.detail || `Request failed (${response.status})`;
    throw new Error(detail);
  }
  return data;
}

function loadSavedCart() {
  const saved = readJson(CART_KEY) || [];
  state.cart = new Map(saved.filter((line) => line.product_id && line.quantity > 0).map((line) => [line.product_id, line.quantity]));
}
function saveCart() { localStorage.setItem(CART_KEY, JSON.stringify([...state.cart].map(([product_id, quantity]) => ({ product_id, quantity })))); state.pendingOperationId = null; }
function productById(id) { return state.products.find((item) => item.product_id === id); }
function storeById(id) { return state.stores.find((item) => item.store_id === id); }
function stockFor(id) { return state.inventory.get(id)?.quantity ?? 0; }
function storeName(store) { return store?.name || store?.store_name || "—"; }
function categoryLabel(value) { return value ? value.toLowerCase().replaceAll("_", " ").replace(/\b\w/g, (c) => c.toUpperCase()) : "Other"; }
function productMark(name) { return (name.trim().split(/\s+/).filter((w) => w.length > 2).slice(0, 2).map((w) => w[0]).join("") || "R").toUpperCase(); }
function tileColour(product) { const colors = ["#e6ece6", "#eee3d5", "#e5e3ef", "#e8ddd8", "#dfe9e7", "#eee8d7"]; const seed = [...`${product.category}${product.sku}`].reduce((n, c) => n + c.charCodeAt(0), 0); return colors[seed % colors.length]; }

function requireLogin() {
  if (state.customer) return true;
  $("login-dialog").showModal();
  $("login-contact").focus();
  return false;
}

function renderAccount() {
  const customer = state.customer;
  $("account-avatar").textContent = customer ? customer.name.trim().charAt(0).toUpperCase() : "?";
  $("account-name").textContent = customer?.name || "Sign in";
  $("account-menu-name").textContent = customer?.name || "";
  $("account-menu-contact").textContent = customer?.email || customer?.phone || "";
}

async function login(event) {
  event.preventDefault();
  const button = event.currentTarget.querySelector("button");
  button.disabled = true; $("login-message").textContent = "Signing in…";
  try {
    state.customer = await api("/customers/login", { method: "POST", body: JSON.stringify({ contact: $("login-contact").value }) });
    localStorage.setItem(CUSTOMER_KEY, JSON.stringify(state.customer));
    renderAccount(); $("login-dialog").close(); $("login-message").textContent = "";
    showToast(`Welcome, ${state.customer.name}`); await loadOrders();
  } catch (error) { $("login-message").textContent = error.message; }
  finally { button.disabled = false; }
}

function logout() {
  state.customer = null; state.orders = []; localStorage.removeItem(CUSTOMER_KEY); $("account-menu").hidden = true;
  renderAccount(); renderOrders(); $("login-dialog").showModal();
}

function filteredProducts() {
  const query = state.query.trim().toLowerCase();
  return state.products.filter((product) => (state.category === "all" || product.category === state.category) && (!query || product.name.toLowerCase().includes(query) || product.sku.toLowerCase().includes(query)));
}

function renderCategories() {
  const categories = ["all", ...new Set(state.products.map((p) => p.category).filter(Boolean))];
  $("category-list").replaceChildren(...categories.map((category) => {
    const button = document.createElement("button"); button.type = "button"; button.textContent = category === "all" ? "All" : categoryLabel(category); button.classList.toggle("active", state.category === category);
    button.addEventListener("click", () => { state.category = category; state.visible = PAGE_SIZE; renderCategories(); renderProducts(); }); return button;
  }));
}

function createProductCard(product) {
  const stock = stockFor(product.product_id); const card = document.createElement("article"); card.className = "product-card";
  const visual = document.createElement("div"); visual.className = "product-visual"; visual.style.setProperty("--tile", tileColour(product));
  visual.innerHTML = `<span class="stock-pill ${stock === 0 ? "out" : stock <= 5 ? "low" : ""}">${stock === 0 ? "Sold out" : stock <= 5 ? `Only ${stock} left` : `${stock} in stock`}</span><span class="product-monogram">${escapeHtml(productMark(product.name))}</span>`;
  const info = document.createElement("div"); info.className = "product-info";
  info.innerHTML = `<span class="product-category">${escapeHtml(categoryLabel(product.category))}</span><h3 title="${escapeHtml(product.name)}">${escapeHtml(product.name)}</h3><strong class="product-price">${money.format(Number(product.unit_price_vnd))}</strong><span class="product-sku">SKU ${escapeHtml(product.sku)}</span>`;
  const actions = document.createElement("div"); actions.className = "product-actions";
  const add = document.createElement("button"); add.type = "button"; add.dataset.add = product.product_id; add.textContent = "Add to cart"; add.disabled = stock === 0;
  const buy = document.createElement("button"); buy.type = "button"; buy.dataset.buy = product.product_id; buy.textContent = "Buy now"; buy.disabled = stock === 0;
  actions.append(add, buy); info.append(actions); card.append(visual, info); return card;
}

function renderProducts() {
  const products = filteredProducts(), shown = products.slice(0, state.visible);
  $("product-count").textContent = `${products.length} ${products.length === 1 ? "product" : "products"} at this store`;
  if (!shown.length) $("product-grid").innerHTML = '<div class="empty-catalog">No products match your search.</div>';
  else $("product-grid").replaceChildren(...shown.map(createProductCard));
  $("load-more").hidden = shown.length >= products.length;
}

function cartQuantity() { return [...state.cart.values()].reduce((sum, quantity) => sum + quantity, 0); }
function setCartQuantity(productId, quantity) { const max = stockFor(productId); if (quantity <= 0) state.cart.delete(productId); else state.cart.set(productId, Math.min(quantity, max)); saveCart(); renderCart(); }
function addToCart(productId) {
  if (!requireLogin()) return;
  const product = productById(productId), current = state.cart.get(productId) || 0, stock = stockFor(productId);
  if (!product || !stock) return; if (current >= stock) return showToast(`Only ${stock} units are available.`);
  setCartQuantity(productId, current + 1); showToast(`${product.name} was added to your cart.`);
}

function renderCart() {
  const lines = [...state.cart].map(([id, quantity]) => ({ product: productById(id), quantity })).filter((line) => line.product);
  $("cart-count").textContent = cartQuantity(); $("cart-footer").hidden = !lines.length;
  const store = storeById(state.selectedStore); $("cart-store-name").textContent = storeName(store); $("cart-store-location").textContent = store?.location || "";
  if (!lines.length) { $("cart-items").innerHTML = '<div class="empty-cart"><span>◇</span><strong>Your cart is empty</strong><p>Add something you love.</p></div>'; return; }
  $("cart-subtotal").textContent = money.format(lines.reduce((sum, line) => sum + Number(line.product.unit_price_vnd) * line.quantity, 0));
  $("cart-items").innerHTML = lines.map(({ product, quantity }) => `<article class="cart-line"><div class="cart-thumb" style="--tile:${tileColour(product)}">${escapeHtml(productMark(product.name))}</div><div><p>${escapeHtml(categoryLabel(product.category))}</p><h3>${escapeHtml(product.name)}</h3><div class="quantity-control"><button data-cart-action="decrease" data-product-id="${product.product_id}">−</button><span>${quantity}</span><button data-cart-action="increase" data-product-id="${product.product_id}" ${quantity >= stockFor(product.product_id) ? "disabled" : ""}>+</button></div><button class="remove-line" data-cart-action="remove" data-product-id="${product.product_id}">Remove</button></div><strong>${money.format(Number(product.unit_price_vnd) * quantity)}</strong></article>`).join("");
}

function reconcileCart() { let changed = false; for (const [id, qty] of state.cart) { const stock = stockFor(id); if (!stock) { state.cart.delete(id); changed = true; } else if (qty > stock) { state.cart.set(id, stock); changed = true; } } if (changed) saveCart(); }
async function loadInventory({ quiet = false } = {}) {
  if (!state.selectedStore || state.loadingInventory) return; state.loadingInventory = true;
  if (!quiet) $("live-status").textContent = "Refreshing live inventory…";
  try { const rows = await api(`/inventory?store_id=${encodeURIComponent(state.selectedStore)}&limit=10000`); state.inventory = new Map(rows.map((row) => [row.product_id, row])); reconcileCart(); renderProducts(); renderCart(); $("live-status").textContent = `Live · ${new Date().toLocaleTimeString("en-US", { hour: "2-digit", minute: "2-digit" })}`; document.querySelector(".live-indicator").classList.remove("error"); }
  catch (error) { $("live-status").textContent = "Inventory unavailable"; document.querySelector(".live-indicator").classList.add("error"); if (!quiet) showToast(error.message); }
  finally { state.loadingInventory = false; }
}

async function checkout(itemsOverride = null) {
  const orderItems = Array.isArray(itemsOverride)
    ? itemsOverride
    : [...state.cart].map(([product_id, quantity]) => ({ product_id, quantity }));
  if (!requireLogin() || !orderItems.length) return;
  const button = $("checkout-button"); button.disabled = true; $("checkout-message").textContent = "Creating your order…";
  const orderOperationId = itemsOverride ? operationId("buy-now") : (state.pendingOperationId ||= operationId("customer-order"));
  try {
    const order = await api("/orders", { method: "POST", headers: { "Idempotency-Key": `${orderOperationId}-create` }, body: JSON.stringify({ store_id: state.selectedStore, customer_id: state.customer.customer_id, items: orderItems }) });
    const completed = order.status === "PENDING" ? await api(`/orders/${order.order_id}/complete`, { method: "POST", headers: { "Idempotency-Key": `${orderOperationId}-complete` } }) : order;
    if (!itemsOverride) { state.cart.clear(); saveCart(); renderCart(); closeCart(); }
    $("order-reference").textContent = completed.order_id; const store = storeById(completed.store_id); $("order-store-name").textContent = storeName(store); $("order-store-location").textContent = store?.location || "";
    $("order-dialog").showModal(); await Promise.all([loadInventory({ quiet: true }), loadOrders()]);
  } catch (error) { $("checkout-message").textContent = error.message; }
  finally { button.disabled = false; }
}

function orderStage(order) {
  if (order.status === "CANCELLED") return ["Cancelled", "cancelled", 0];
  if (order.status === "PENDING") return ["Pending", "pending", 1];
  if (order.status === "SHIPPING") return ["Shipping", "shipping", 2];
  if (order.status === "DELIVERED" || order.status === "RECEIVED") return ["Delivered", "received", 3];
  if (order.status === "RETURNED") return ["Returned", "returned", 4];
  return ["Completed", "completed", 4];
}

async function loadOrders() {
  if (!state.customer) { state.orders = []; renderOrders(); return; }
  $("orders-list").innerHTML = '<div class="orders-empty">Loading orders…</div>';
  try { state.orders = await api(`/orders?customer_id=${encodeURIComponent(state.customer.customer_id)}&limit=100`); renderOrders(); }
  catch (error) { $("orders-list").innerHTML = `<div class="orders-empty error">${escapeHtml(error.message)}</div>`; }
}

function renderOrders() {
  if (!state.customer) { $("orders-list").innerHTML = '<div class="orders-empty"><strong>Sign in to view your orders</strong><button data-login>Sign in</button></div>'; return; }
  if (!state.orders.length) { $("orders-list").innerHTML = '<div class="orders-empty"><strong>You have no orders yet</strong><a href="#shop">Start shopping</a></div>'; return; }
  $("orders-list").innerHTML = state.orders.map((order) => {
    const [label, css, step] = orderStage(order); const eligible = order.items.reduce((sum, item) => sum + item.eligible_return_quantity, 0);
    const delivered = order.status === "DELIVERED" || order.status === "RECEIVED";
    const actions = order.status === "PENDING"
      ? `<button data-process="${order.order_id}">Continue processing</button>`
      : order.status === "SHIPPING"
        ? `<button data-receive="${order.order_id}">I received my order</button>`
        : delivered && eligible > 0 ? `<button data-return="${order.order_id}">Return items</button>` : "";
    const returnWindow = delivered && order.return_deadline ? `<p class="return-deadline">Return available until ${shortDate.format(new Date(order.return_deadline))}</p>` : "";
    const items = order.items.map((item) => `<li><span>${escapeHtml(item.name)} <small>× ${item.quantity}</small></span><strong>${money.format(Number(item.line_total_vnd))}</strong>${item.returned_quantity ? `<em>${item.returned_quantity} returned</em>` : ""}</li>`).join("");
    return `<article class="order-card"><header><div><span class="order-id">#${order.order_id.slice(0, 8).toUpperCase()}</span><time>${shortDate.format(new Date(order.created_at))}</time></div><span class="order-status ${css}">${label}</span></header><div class="mini-progress" style="--step:${step}"><i></i><i></i><i></i><i></i></div><ul>${items}</ul>${returnWindow}<footer><div><span>Total</span><strong>${money.format(Number(order.total_vnd))}</strong></div>${actions}</footer></article>`;
  }).join("");
}

async function receiveOrder(orderId, button) {
  button.disabled = true;
  try { await api(`/orders/${orderId}/receive`, { method: "POST", headers: { "Idempotency-Key": operationId("receive") } }); showToast("Delivery confirmed. You can now request a return."); await loadOrders(); }
  catch (error) { showToast(error.message); button.disabled = false; }
}

async function processPendingOrder(orderId, button) {
  button.disabled = true; button.textContent = "Processing…";
  try {
    await api(`/orders/${orderId}/complete`, { method: "POST", headers: { "Idempotency-Key": operationId("resume-checkout") } });
    showToast("Your order is now shipping.");
    await Promise.all([loadOrders(), loadInventory({ quiet: true })]);
  } catch (error) {
    showToast(error.message);
    button.disabled = false; button.textContent = "Try again";
  }
}

function openReturn(orderId) {
  const order = state.orders.find((item) => item.order_id === orderId); if (!order) return;
  state.returnOrderId = orderId; $("return-message").textContent = "";
  $("return-items").innerHTML = order.items.filter((item) => item.eligible_return_quantity > 0).map((item) => `<label><span>${escapeHtml(item.name)}<small>Eligible quantity: ${item.eligible_return_quantity}</small></span><input type="number" min="0" max="${item.eligible_return_quantity}" value="0" data-return-item="${item.order_item_id}"></label>`).join("");
  $("return-dialog").showModal();
}

async function submitReturn(event) {
  event.preventDefault(); const items = [...document.querySelectorAll("[data-return-item]")].map((input) => ({ order_item_id: input.dataset.returnItem, quantity: Number(input.value), restockable: $("return-restockable").checked })).filter((item) => item.quantity > 0);
  if (!items.length) { $("return-message").textContent = "Select at least one item."; return; }
  const button = event.currentTarget.querySelector("button[type=submit]"); button.disabled = true;
  try { const result = await api(`/orders/${state.returnOrderId}/returns`, { method: "POST", headers: { "Idempotency-Key": operationId("return") }, body: JSON.stringify({ items }) }); $("return-dialog").close(); showToast(`Return created · Refund ${money.format(Number(result.refund_total_vnd))}`); await Promise.all([loadOrders(), loadInventory({ quiet: true })]); }
  catch (error) { $("return-message").textContent = error.message; }
  finally { button.disabled = false; }
}

function openCart() { $("cart-drawer").classList.add("open"); $("cart-drawer").setAttribute("aria-hidden", "false"); $("cart-backdrop").hidden = false; $("cart-toggle").setAttribute("aria-expanded", "true"); }
function closeCart() { $("cart-drawer").classList.remove("open"); $("cart-drawer").setAttribute("aria-hidden", "true"); $("cart-backdrop").hidden = true; $("cart-toggle").setAttribute("aria-expanded", "false"); }
let toastTimer; function showToast(message) { clearTimeout(toastTimer); $("toast").textContent = message; $("toast").hidden = false; toastTimer = setTimeout(() => { $("toast").hidden = true; }, 3500); }

function bindEvents() {
  $("login-form").addEventListener("submit", login); $("logout-button").addEventListener("click", logout);
  $("account-button").addEventListener("click", () => { if (!state.customer) return requireLogin(); $("account-menu").hidden = !$("account-menu").hidden; });
  $("cart-toggle").addEventListener("click", () => requireLogin() && openCart()); $("cart-close").addEventListener("click", closeCart); $("cart-backdrop").addEventListener("click", closeCart);
  $("product-grid").addEventListener("click", (event) => { const add = event.target.closest("[data-add]"), buy = event.target.closest("[data-buy]"); if (add) addToCart(add.dataset.add); if (buy && requireLogin()) checkout([{ product_id: buy.dataset.buy, quantity: 1 }]); });
  $("cart-items").addEventListener("click", (event) => { const button = event.target.closest("[data-cart-action]"); if (!button) return; const id = button.dataset.productId, current = state.cart.get(id) || 0; if (button.dataset.cartAction === "increase") setCartQuantity(id, current + 1); if (button.dataset.cartAction === "decrease") setCartQuantity(id, current - 1); if (button.dataset.cartAction === "remove") setCartQuantity(id, 0); });
  $("checkout-button").addEventListener("click", () => checkout()); $("store-select").addEventListener("change", async (event) => { state.selectedStore = event.target.value; localStorage.setItem(STORE_KEY, state.selectedStore); state.cart.clear(); saveCart(); await loadInventory(); });
  $("product-search").addEventListener("input", (event) => { state.query = event.target.value; state.visible = PAGE_SIZE; renderProducts(); }); $("load-more").addEventListener("click", () => { state.visible += PAGE_SIZE; renderProducts(); });
  $("refresh-orders").addEventListener("click", loadOrders); $("orders-list").addEventListener("click", (event) => { if (event.target.closest("[data-login]")) requireLogin(); const process = event.target.closest("[data-process]"); if (process) processPendingOrder(process.dataset.process, process); const receive = event.target.closest("[data-receive]"); if (receive) receiveOrder(receive.dataset.receive, receive); const returning = event.target.closest("[data-return]"); if (returning) openReturn(returning.dataset.return); });
  $("dialog-close").addEventListener("click", () => $("order-dialog").close()); $("continue-shopping").addEventListener("click", () => $("order-dialog").close()); $("view-order").addEventListener("click", () => { $("order-dialog").close(); location.hash = "orders"; });
  $("return-close").addEventListener("click", () => $("return-dialog").close()); $("return-form").addEventListener("submit", submitReturn);
}

async function initialise() {
  bindEvents(); loadSavedCart(); renderAccount(); renderCart(); renderOrders();
  if (!state.customer) $("login-dialog").showModal();
  try {
    const [stores, products] = await Promise.all([api("/stores"), api("/products?limit=500")]); state.stores = stores; state.products = products;
    if (!stores.some((store) => store.store_id === state.selectedStore)) state.selectedStore = stores[0]?.store_id || "";
    $("store-select").replaceChildren(...stores.map((store) => { const option = document.createElement("option"); option.value = store.store_id; option.textContent = storeName(store); option.selected = store.store_id === state.selectedStore; return option; })); $("store-select").disabled = !stores.length;
    renderCategories(); await loadInventory(); if (state.customer) await loadOrders(); setInterval(() => loadInventory({ quiet: true }), 15000);
  } catch (error) { $("product-count").textContent = "Products could not be loaded."; showToast(error.message); }
}

initialise();
