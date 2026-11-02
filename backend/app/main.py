"""FastAPI application factory for the RetailSync backend."""

from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

from database import dispose_all_engines
from routers import inventory, operations, products, stores

STATIC_DIR = Path(__file__).resolve().parents[1] / "static"


@asynccontextmanager
async def lifespan(app: FastAPI):  # type: ignore[type-arg]
    """Release the source database pool during graceful shutdown."""
    yield
    await dispose_all_engines()


def _register_api_routes(app: FastAPI) -> None:
    app.include_router(products.router, prefix="/api")
    app.include_router(stores.router, prefix="/api")
    app.include_router(inventory.router, prefix="/api")
    app.include_router(operations.router, prefix="/api")


def _register_static_routes(app: FastAPI) -> None:
    @app.get("/", include_in_schema=False)
    async def home() -> RedirectResponse:
        return RedirectResponse(url="/customer", status_code=307)

    @app.get("/customer", include_in_schema=False)
    @app.get("/customer/", include_in_schema=False)
    async def customer_storefront() -> FileResponse:
        return FileResponse(STATIC_DIR / "customer.html")

    # Keep this catch-all last so it cannot shadow API or page routes.
    app.mount("/", StaticFiles(directory=STATIC_DIR, html=True), name="static")


def create_app() -> FastAPI:
    app = FastAPI(
        title="RetailSync API",
        description=(
            "Source-of-truth inventory API for RetailSync. Exposes catalog reads "
            "and atomic checkout, sell, restock, transfer, and return operations."
        ),
        version="1.0.0",
        lifespan=lifespan,
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.get("/health", tags=["Health"])
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    _register_api_routes(app)
    _register_static_routes(app)
    return app


app = create_app()
