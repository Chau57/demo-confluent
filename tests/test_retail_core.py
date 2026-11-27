from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
def source(path: str) -> str:
    return (ROOT / path).read_text(encoding="utf-8")
def test_schema_contains_complete_retail_aggregates() -> None:
    sql = source("db/migrations/001_schema.sql")
    for table in ("categories", "customers", "loyalty_tiers", "restocks", "sales_orders", "sales_order_items", "sales_returns", "sales_return_items", "idempotency_keys"):
        assert f"CREATE TABLE IF NOT EXISTS {table}" in sql
    assert "inventory_movements" not in sql
    assert "enforce_return_quantity" in sql
    assert "NUMERIC(14,0)" in sql
    legacy = source("db/migrations/000_legacy_to_retail_core.sql")
    assert "ALTER COLUMN category_id SET NOT NULL" in legacy
def test_api_contract_routes_exist() -> None:
    orders = source("backend/routers/orders.py")
    assert '@router.post("",' in orders
    assert '@router.post("/{order_id}/complete",' in orders
    assert '@router.post("/{order_id}/receive",' in orders
    assert '@router.post("/{order_id}/returns",' in orders
    assert '@router.get("/{order_id}",' in orders
    assert 'prefix="/inventory/restocks"' in source("backend/routers/restocks.py")
def test_repeatable_seed_cardinality() -> None:
    seed = source("db/seeds/seed.py")
    assert "range(1, 201)" in seed
    assert "range(1, 101)" in seed
    assert "random.seed(42)" in seed
def test_static_ui_exposes_business_areas() -> None:
    admin = source("backend/static/admin.html")
    for area in ("Operate", "data-op=\"sell\"", "data-op=\"restock\"", "data-op=\"return\"", "Replenishment orchestration", "Real-Time Low-Stock Alerts"):
        assert area in admin, area
    customer = source("backend/static/customer.html")
    for area in ("Products", "Shopping cart", "Order placed", "My orders", "Sign in"):
        assert area in customer, area
