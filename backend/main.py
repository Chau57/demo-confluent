"""
backend/main.py
────────────────
FastAPI application factory.

Routes
  /api/products          → routers/products.py
  /api/stores            → routers/stores.py
  /api/inventory         → routers/inventory.py   (GET)
  /api/inventory/sell    → routers/operations.py  (POST)
  /api/inventory/checkout→ routers/operations.py  (POST, atomic cart)
  /api/inventory/restock → routers/operations.py  (POST)
  /api/inventory/transfer→ routers/operations.py  (POST)
  /api/inventory/return  → routers/operations.py  (POST)
  /api/comparison        → routers/comparison.py  (GET, /validate, /lag-history)
  /api/events/inventory  → inventory_events.py    (SSE CDC + target apply events)
  /api/load-test         → routers/load_test.py   (start, status, results, stop)
  /api/demo              → routers/demo.py        (run, log)
  /customer              → static/customer.html   (customer storefront)
  /admin                 → static/index.html      (replication dashboard)
  /                      → redirects to /customer
"""

from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

import flink_feed
import inventory_command_bus
import inventory_events
from database import dispose_all_engines
from routers import comparison, demo, inventory, load_test, operations, products, stores, transforms


@asynccontextmanager
async def lifespan(app: FastAPI):  # type: ignore[type-arg]
    # Kafka is part of the write path: API commands are produced first, then
    # this process consumes and applies them to the source database.
    await inventory_command_bus.start(operations.process_inventory_command)
    await inventory_events.start()
    flink_feed.start()
    yield
    await flink_feed.stop()
    await inventory_events.stop()
    await inventory_command_bus.stop()
    await dispose_all_engines()


app = FastAPI(
    title="Retail Inventory CDC Lab",
    description=(
        "Source-of-truth inventory API for the Confluent CDC prototype. "
        "Exposes sell, restock, transfer and return operations and a real-time "
        "replication-lag comparison endpoint."
    ),
    version="1.0.0",
    lifespan=lifespan,
)

# Allow the dashboard (served from the same origin) and any local dev client
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ── API routers ───────────────────────────────────────────────────────────────
# Must be registered BEFORE the StaticFiles catch-all mount
app.include_router(products.router, prefix="/api")
app.include_router(stores.router, prefix="/api")
app.include_router(inventory.router, prefix="/api")
app.include_router(operations.router, prefix="/api")
app.include_router(comparison.router, prefix="/api")
app.include_router(comparison.flink_router, prefix="/api")
app.include_router(load_test.router, prefix="/api")
app.include_router(demo.router, prefix="/api")
app.include_router(transforms.router, prefix="/api")
app.include_router(inventory_events.router, prefix="/api")

# ── Static dashboard (Phase 4) ────────────────────────────────────────────────
STATIC_DIR = Path(__file__).parent / "static"


@app.get("/", include_in_schema=False)
async def home() -> RedirectResponse:
    return RedirectResponse(url="/customer", status_code=307)


@app.get("/customer", include_in_schema=False)
@app.get("/customer/", include_in_schema=False)
async def customer_storefront() -> FileResponse:
    return FileResponse(STATIC_DIR / "customer.html")


@app.get("/admin", include_in_schema=False)
@app.get("/admin/", include_in_schema=False)
async def admin_dashboard() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/transforms", include_in_schema=False)
@app.get("/transforms/", include_in_schema=False)
async def transform_dashboard() -> FileResponse:
    return FileResponse(STATIC_DIR / "transforms.html")


# Static assets remain available at the root for backwards compatibility.
app.mount("/", StaticFiles(directory=STATIC_DIR, html=True), name="static")
