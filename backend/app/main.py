from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse
from fastapi.encoders import jsonable_encoder
from fastapi.staticfiles import StaticFiles

from app.services.retail import RetailError
from database import dispose_all_engines
from routers import customers, demo, inventory, orders, products, restocks, serving, stores, transfers

STATIC_DIR = Path(__file__).resolve().parents[1] / "static"


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    await dispose_all_engines()


def create_app() -> FastAPI:
    app = FastAPI(title="RetailSync API", version="2.0.0", lifespan=lifespan)
    app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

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
        orders.router, restocks.router, transfers.router, serving.router, demo.router,
    ):
        app.include_router(router, prefix="/api")

    @app.get("/health", tags=["Health"])
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/", include_in_schema=False)
    async def home() -> RedirectResponse:
        return RedirectResponse(url="/customer", status_code=307)

    @app.get("/customer", include_in_schema=False)
    @app.get("/customer/", include_in_schema=False)
    async def customer() -> FileResponse:
        entry = STATIC_DIR / "index.html"
        return FileResponse(entry if entry.exists() else STATIC_DIR / "customer.html")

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
