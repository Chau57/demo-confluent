from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse
from fastapi.encoders import jsonable_encoder
from fastapi.staticfiles import StaticFiles

import logging
import time
import uuid

from app.services.metrics import metrics
from app.services.retail import RetailError
from database import dispose_all_engines
from routers import (
    customers, demo, inventory, metrics as metrics_router, orders, products,
    replenishment, restocks, serving, stores, transfers,
)

logger = logging.getLogger("retailsync.api")

STATIC_DIR = Path(__file__).resolve().parents[1] / "static"


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    await dispose_all_engines()


def create_app() -> FastAPI:
    app = FastAPI(title="RetailSync API", version="2.0.0", lifespan=lifespan)
    app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

    @app.middleware("http")
    async def observability_middleware(request: Request, call_next):
        corr_id = request.headers.get("X-Correlation-ID") or request.headers.get("X-Request-ID") or str(uuid.uuid4())
        request.state.correlation_id = corr_id
        start = time.perf_counter()
        try:
            response = await call_next(request)
            duration_ms = (time.perf_counter() - start) * 1000.0
            metrics.record_http(request.method, request.url.path, response.status_code, duration_ms)
            response.headers["X-Correlation-ID"] = corr_id
            return response
        except Exception as exc:
            duration_ms = (time.perf_counter() - start) * 1000.0
            metrics.record_http(request.method, request.url.path, 500, duration_ms)
            logger.error("Unhandled exception for %s %s [corr=%s]: %s", request.method, request.url.path, corr_id, exc, exc_info=True)
            raise

    @app.exception_handler(RetailError)
    async def retail_error(_: Request, exc: RetailError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={"code": exc.code, "message": exc.message, "details": exc.details},
        )

    @app.exception_handler(RequestValidationError)
    async def validation_error(_: Request, exc: RequestValidationError) -> JSONResponse:
        return JSONResponse(
            status_code=422,
            content=jsonable_encoder({"code": "VALIDATION_ERROR", "message": "Request validation failed", "details": {"errors": exc.errors()}}),
        )

    for router in (
        products.router, stores.router, customers.router, inventory.router,
        orders.router, restocks.router, transfers.router, replenishment.router, serving.router, demo.router,
        metrics_router.router,
    ):
        app.include_router(router, prefix="/api")

    app.include_router(metrics_router.router)

    @app.get("/health", tags=["Health"])
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/", include_in_schema=False)
    async def home() -> RedirectResponse:
        return RedirectResponse(url="/customer", status_code=307)

    @app.get("/customer", include_in_schema=False)
    @app.get("/customer/", include_in_schema=False)
    async def customer() -> FileResponse:
        return FileResponse(STATIC_DIR / "customer.html")

    @app.get("/admin", include_in_schema=False)
    @app.get("/admin/", include_in_schema=False)
    async def admin() -> FileResponse:
        return FileResponse(STATIC_DIR / "admin.html")

    @app.get("/dashboard", include_in_schema=False)
    @app.get("/dashboard/", include_in_schema=False)
    @app.get("/transforms", include_in_schema=False)
    @app.get("/transforms/", include_in_schema=False)
    async def dashboard_alias() -> RedirectResponse:
        return RedirectResponse(url="/admin", status_code=307)

    app.mount("/", StaticFiles(directory=STATIC_DIR, html=True), name="static")
    return app


app = create_app()
