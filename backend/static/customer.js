"use strict";

const API = "/api";
const PAGE_SIZE = 24;
const CART_KEY = "retailsync.customer.cart.v1";
const STORE_KEY = "retailsync.customer.store.v1";

const state = {
  stores: [],
  products: [],
  inventory: new Map(),
  cart: new Map(),
  selectedStore: localStorage.getItem(STORE_KEY) || "",
  category: "all",
  query: "",
  visible: PAGE_SIZE,
  pendingOperationId: null,
  loadingInventory: false,
};

const $ = (id) => document.getElementById(id);
const money = new Intl.NumberFormat("en-GB", { style: "currency", currency: "GBP" });

async function api(path, options = {}) {
  const response = await fetch(`${API}${path}`, {
    ...options,
    headers: { "Content-Type": "application/json", ...(options.headers || {}) },
  });
  const data = await response.json().catch(() => ({}));
  if (!response.ok) {
    const detail = Array.isArray(data.detail)
      ? data.detail.map((item) => item.msg).join(", ")
      : data.detail || `Request failed (${response.status})`;
    throw new Error(detail);
  }
  return data;
}

function loadSavedCart() {
  try {
    const saved = JSON.parse(localStorage.getItem(CART_KEY) || "[]");
    state.cart = new Map(saved.filter((line) => line.product_id && line.quantity > 0).map((line) => [line.product_id, line.quantity]));
  } catch {
    state.cart = new Map();
  }
}

function saveCart() {
  localStorage.setItem(CART_KEY, JSON.stringify([...state.cart].map(([product_id, quantity]) => ({ product_id, quantity }))));
  state.pendingOperationId = null;
}

function productById(productId) {
  return state.products.find((product) => product.product_id === productId);
}

function storeById(storeId) {
  return state.stores.find((store) => store.store_id === storeId);
}

function renderFulfillmentStore(storeId = state.selectedStore, prefix = "cart") {
  const store = storeById(storeId);
  $(`${prefix}-store-name`).textContent = store?.store_name || storeId || "Not selected";
  $(`${prefix}-store-location`).textContent = store?.location || "";
}

function stockFor(productId) {
  return state.inventory.get(productId)?.quantity ?? 0;
}

function categoryLabel(value) {
  if (!value) return "Everyday";
  return value.toLowerCase().replaceAll("_", " ").replace(/\b\w/g, (letter) => letter.toUpperCase());
}

function productMark(name) {
  const words = name.trim().split(/\s+/).filter((word) => word.length > 2);
  return (words.slice(0, 2).map((word) => word[0]).join("") || "R").toUpperCase();
}

function tileColour(product) {
  const colours = ["#e6ece6", "#eee3d5", "#e5e3ef", "#e8ddd8", "#dfe9e7", "#eee8d7", "#dfe5ec"];
  const seed = [...`${product.category}${product.sku}`].reduce((total, char) => total + char.charCodeAt(0), 0);
  return colours[seed % colours.length];
}

function filteredProducts() {
  const query = state.query.trim().toLowerCase();
  return state.products.filter((product) => {
    const matchesCategory = state.category === "all" || product.category === state.category;
    const matchesSearch = !query || product.name.toLowerCase().includes(query) || product.sku.toLowerCase().includes(query);
    return matchesCategory && matchesSearch;
  });
}

function renderCategories() {
  const categories = ["all", ...new Set(state.products.map((product) => product.category).filter(Boolean))];
  $("category-list").replaceChildren(...categories.map((category) => {
    const button = document.createElement("button");
    button.type = "button";
    button.textContent = category === "all" ? "All pieces" : categoryLabel(category);
    button.classList.toggle("active", state.category === category);
    button.addEventListener("click", () => {
      state.category = category;
      state.visible = PAGE_SIZE;
      renderCategories();
      renderProducts();
    });
    return button;
  }));
}

function createProductCard(product) {
  const stock = stockFor(product.product_id);
  const card = document.createElement("article");
  card.className = "product-card";

  const visual = document.createElement("div");
  visual.className = "product-visual";
  visual.style.setProperty("--tile", tileColour(product));

  const stockPill = document.createElement("span");
  stockPill.className = `stock-pill ${stock === 0 ? "out" : stock <= 5 ? "low" : ""}`;
  stockPill.textContent = stock === 0 ? "Sold out" : stock <= 5 ? `Only ${stock} left` : `${stock} in stock`;

  const mark = document.createElement("span");
  mark.className = "product-monogram";
  mark.textContent = productMark(product.name);

  const add = document.createElement("button");
  add.type = "button";
  add.className = "quick-add";
  add.dataset.add = product.product_id;
  add.disabled = stock === 0;
  add.setAttribute("aria-label", `Add ${product.name} to bag`);
  add.textContent = "+";
  visual.append(stockPill, mark, add);

  const info = document.createElement("div");
  info.className = "product-info";
  const category = document.createElement("span");
  category.className = "product-category";
  category.textContent = categoryLabel(product.category);
  const name = document.createElement("h3");
  name.title = product.name;
  name.textContent = product.name;
  const price = document.createElement("strong");
  price.className = "product-price";
  price.textContent = money.format(product.unit_price);
  const sku = document.createElement("span");
  sku.className = "product-sku";
  sku.textContent = `SKU ${product.sku}`;
  info.append(category, name, price, sku);
  card.append(visual, info);
  return card;
}

function renderProducts() {
  const products = filteredProducts();
  const shown = products.slice(0, state.visible);
  $("product-count").textContent = `${products.length} ${products.length === 1 ? "piece" : "pieces"} available from this store`;
  if (!shown.length) {
    const empty = document.createElement("div");
    empty.className = "empty-catalog";
    empty.textContent = "No pieces match your search. Try another category or keyword.";
    $("product-grid").replaceChildren(empty);
  } else {
    $("product-grid").replaceChildren(...shown.map(createProductCard));
  }
  $("load-more").hidden = shown.length >= products.length;
}

function cartQuantity() {
  return [...state.cart.values()].reduce((total, quantity) => total + quantity, 0);
}

function setCartQuantity(productId, quantity) {
  const max = stockFor(productId);
  if (quantity <= 0) state.cart.delete(productId);
  else state.cart.set(productId, Math.min(quantity, max));
  saveCart();
  renderCart();
  renderProducts();
}

function addToCart(productId) {
  const product = productById(productId);
  const current = state.cart.get(productId) || 0;
  const stock = stockFor(productId);
  if (!product || stock === 0) return;
  if (current >= stock) {
    showToast(`Only ${stock} units are currently available.`);
    return;
  }
  setCartQuantity(productId, current + 1);
  showToast(`${product.name} added to your bag.`);
}

function renderCart() {
  const validLines = [...state.cart]
    .map(([productId, quantity]) => ({ product: productById(productId), quantity }))
    .filter((line) => line.product);
  $("cart-count").textContent = cartQuantity();
  $("cart-footer").hidden = validLines.length === 0;
  renderFulfillmentStore();

  if (!validLines.length) {
    const empty = document.createElement("div");
    empty.className = "empty-cart";
    const icon = document.createElement("span");
    icon.textContent = "◇";
    const title = document.createElement("strong");
    title.textContent = "Your bag is empty";
    const copy = document.createElement("p");
    copy.textContent = "Add something considered and lovely.";
    empty.append(icon, title, copy);
    $("cart-items").replaceChildren(empty);
    return;
  }

  const subtotal = validLines.reduce((total, line) => total + Number(line.product.unit_price) * line.quantity, 0);
  $("cart-subtotal").textContent = money.format(subtotal);
  $("cart-items").replaceChildren(...validLines.map(({ product, quantity }) => {
    const line = document.createElement("article");
    line.className = "cart-line";

    const thumb = document.createElement("div");
    thumb.className = "cart-thumb";
    thumb.style.setProperty("--tile", tileColour(product));
    thumb.textContent = productMark(product.name);

    const detail = document.createElement("div");
    const category = document.createElement("p");
    category.textContent = categoryLabel(product.category);
    const name = document.createElement("h3");
    name.textContent = product.name;
    const quantityControl = document.createElement("div");
    quantityControl.className = "quantity-control";
    for (const [action, label] of [["decrease", "−"], ["value", String(quantity)], ["increase", "+"]]) {
      const node = action === "value" ? document.createElement("span") : document.createElement("button");
      node.textContent = label;
      if (action !== "value") {
        node.type = "button";
        node.dataset.cartAction = action;
        node.dataset.productId = product.product_id;
        node.setAttribute("aria-label", `${action} ${product.name} quantity`);
        if (action === "increase") node.disabled = quantity >= stockFor(product.product_id);
      }
      quantityControl.append(node);
    }
    const remove = document.createElement("button");
    remove.type = "button";
    remove.className = "remove-line";
    remove.dataset.cartAction = "remove";
    remove.dataset.productId = product.product_id;
    remove.textContent = "Remove";
    detail.append(category, name, quantityControl, remove);

    const lineTotal = document.createElement("strong");
    lineTotal.textContent = money.format(Number(product.unit_price) * quantity);
    line.append(thumb, detail, lineTotal);
    return line;
  }));
}

function reconcileCart() {
  let changed = false;
  for (const [productId, quantity] of state.cart) {
    const stock = stockFor(productId);
    if (stock === 0) {
      state.cart.delete(productId);
      changed = true;
    } else if (quantity > stock) {
      state.cart.set(productId, stock);
      changed = true;
    }
  }
  if (changed) {
    saveCart();
    showToast("Your bag was adjusted to the latest live stock.");
  }
}

async function loadInventory({ quiet = false } = {}) {
  if (!state.selectedStore || state.loadingInventory) return;
  state.loadingInventory = true;
  if (!quiet) $("live-status").textContent = "Refreshing live inventory…";
  try {
    const rows = await api(`/inventory?store_id=${encodeURIComponent(state.selectedStore)}&limit=10000`);
    state.inventory = new Map(rows.map((row) => [row.product_id, row]));
    reconcileCart();
    renderProducts();
    renderCart();
    $("live-status").textContent = `Live · updated ${new Date().toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })}`;
    document.querySelector(".live-indicator").classList.remove("error");
  } catch (error) {
    $("live-status").textContent = "Inventory unavailable";
    document.querySelector(".live-indicator").classList.add("error");
    if (!quiet) showToast(error.message);
  } finally {
    state.loadingInventory = false;
  }
}

function openCart() {
  $("cart-drawer").classList.add("open");
  $("cart-drawer").setAttribute("aria-hidden", "false");
  $("cart-toggle").setAttribute("aria-expanded", "true");
  $("cart-backdrop").hidden = false;
  document.body.style.overflow = "hidden";
}

function closeCart() {
  $("cart-drawer").classList.remove("open");
  $("cart-drawer").setAttribute("aria-hidden", "true");
  $("cart-toggle").setAttribute("aria-expanded", "false");
  $("cart-backdrop").hidden = true;
  document.body.style.overflow = "";
}

let toastTimer;
let inventoryRefreshTimer;
function showToast(message) {
  clearTimeout(toastTimer);
  $("toast").textContent = message;
  $("toast").hidden = false;
  toastTimer = setTimeout(() => { $("toast").hidden = true; }, 2800);
}

function connectInventoryEvents() {
  const eventSource = new EventSource("/api/events/inventory");
  eventSource.addEventListener("inventory", (event) => {
    const message = JSON.parse(event.data);
    if (!["application_event_received", "confluent_received", "target_applied"].includes(message.stage)) return;
    if (inventoryRefreshTimer) return;
    inventoryRefreshTimer = setTimeout(async () => {
      inventoryRefreshTimer = null;
      await loadInventory({ quiet: true });
    }, 150);
  });
  eventSource.onerror = () => {
    $("live-status").textContent = "Live updates reconnecting";
    document.querySelector(".live-indicator").classList.add("error");
  };
  eventSource.onopen = () => {
    document.querySelector(".live-indicator").classList.remove("error");
    $("live-status").textContent = "Live Â· connected";
    loadInventory({ quiet: true });
  };
}

async function checkout() {
  const items = [...state.cart].map(([product_id, quantity]) => ({ product_id, quantity }));
  if (!items.length) return;
  state.pendingOperationId ||= crypto.randomUUID();
  $("checkout-button").disabled = true;
  $("checkout-button").textContent = "Processing order…";
  $("checkout-message").textContent = "";
  try {
    const result = await api("/inventory/checkout", {
      method: "POST",
      body: JSON.stringify({
        operation_id: state.pendingOperationId,
        store_id: state.selectedStore,
        items,
      }),
    });
    for (const line of result.lines) {
      const inventory = state.inventory.get(line.product_id);
      if (inventory) {
        inventory.quantity = line.new_quantity;
        inventory.version = line.version;
      }
    }
    state.cart.clear();
    localStorage.removeItem(CART_KEY);
    state.pendingOperationId = null;
    renderCart();
    renderProducts();
    closeCart();
    $("order-reference").textContent = result.order_id;
    renderFulfillmentStore(result.store_id, "order");
    $("order-dialog").showModal();
  } catch (error) {
    $("checkout-message").textContent = error.message;
    await loadInventory({ quiet: true });
  } finally {
    $("checkout-button").disabled = false;
    $("checkout-button").textContent = "Place order";
  }
}

function bindEvents() {
  $("product-search").addEventListener("input", (event) => {
    state.query = event.target.value;
    state.visible = PAGE_SIZE;
    renderProducts();
  });
  $("product-grid").addEventListener("click", (event) => {
    const button = event.target.closest("[data-add]");
    if (button) addToCart(button.dataset.add);
  });
  $("load-more").addEventListener("click", () => {
    state.visible += PAGE_SIZE;
    renderProducts();
  });
  $("store-select").addEventListener("change", async (event) => {
    state.selectedStore = event.target.value;
    localStorage.setItem(STORE_KEY, state.selectedStore);
    state.inventory.clear();
    state.visible = PAGE_SIZE;
    await loadInventory();
  });
  $("cart-toggle").addEventListener("click", openCart);
  $("cart-close").addEventListener("click", closeCart);
  $("cart-backdrop").addEventListener("click", closeCart);
  $("cart-items").addEventListener("click", (event) => {
    const button = event.target.closest("[data-cart-action]");
    if (!button) return;
    const productId = button.dataset.productId;
    const current = state.cart.get(productId) || 0;
    if (button.dataset.cartAction === "increase") setCartQuantity(productId, current + 1);
    if (button.dataset.cartAction === "decrease") setCartQuantity(productId, current - 1);
    if (button.dataset.cartAction === "remove") setCartQuantity(productId, 0);
  });
  $("checkout-button").addEventListener("click", checkout);
  $("dialog-close").addEventListener("click", () => $("order-dialog").close());
  $("continue-shopping").addEventListener("click", () => $("order-dialog").close());
  document.addEventListener("keydown", (event) => {
    if (event.key === "Escape" && $("cart-drawer").classList.contains("open")) closeCart();
  });
}

async function initialise() {
  bindEvents();
  loadSavedCart();
  renderCart();
  try {
    const [stores, products] = await Promise.all([api("/stores"), api("/products?limit=500")]);
    state.stores = stores;
    state.products = products;
    if (!stores.some((store) => store.store_id === state.selectedStore)) state.selectedStore = stores[0]?.store_id || "";
    $("store-select").replaceChildren(...stores.map((store) => {
      const option = document.createElement("option");
      option.value = store.store_id;
      option.textContent = store.store_name;
      option.selected = store.store_id === state.selectedStore;
      return option;
    }));
    $("store-select").disabled = stores.length === 0;
    renderCategories();
    await loadInventory();
    connectInventoryEvents();
  } catch (error) {
    $("product-count").textContent = "The collection could not be loaded.";
    $("live-status").textContent = "Store unavailable";
    document.querySelector(".live-indicator").classList.add("error");
    showToast(error.message);
  }
}

initialise();
