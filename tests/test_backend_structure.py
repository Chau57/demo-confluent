from __future__ import annotations
import ast
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
def source(path: str) -> str:
    return (ROOT / path).read_text(encoding="utf-8")
def test_retail_service_has_no_fastapi_or_kafka_dependency() -> None:
    tree = ast.parse(source("backend/app/services/retail.py"))
    modules = {node.module or "" for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)}
    assert not any(name.startswith(("fastapi", "aiokafka", "confluent_kafka")) for name in modules)
def test_app_registers_business_routes_and_retires_transfer() -> None:
    main = source("backend/app/main.py")
    assert all(name in main for name in ("customers.router", "orders.router", "restocks.router", "serving.router"))
    assert "operations.router" not in main
    assert not (ROOT / "backend/routers/operations.py").exists()
def test_order_service_locks_inventory_in_product_order() -> None:
    retail = source("backend/app/services/retail.py")
    assert ".order_by(InventoryBalance.product_id).with_for_update()" in retail
    assert "unit_price_vnd=product.unit_price" in retail
    assert "ReturnExceedsPurchasedError" in retail
def test_backend_exposes_factory_and_compatibility_shim() -> None:
    assert "def create_app()" in source("backend/app/main.py")
    assert "from app.main import app, create_app" in source("backend/main.py")
