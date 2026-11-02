from __future__ import annotations

import ast
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def _source(relative_path: str) -> str:
    return (ROOT / relative_path).read_text(encoding="utf-8")


def test_inventory_service_is_framework_and_kafka_independent() -> None:
    source = _source("backend/app/services/inventory.py")
    tree = ast.parse(source)
    imports = {
        alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    }
    imports.update(
        node.module or ""
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom)
    )

    assert not any(name.startswith("fastapi") for name in imports)
    assert not any(name.startswith("aiokafka") for name in imports)
    assert "HTTPException" not in source


def test_inventory_router_delegates_each_mutation_to_service() -> None:
    source = _source("backend/routers/operations.py")
    tree = ast.parse(source)
    expected_calls = {
        "checkout": "checkout_inventory",
        "sell": "sell_inventory",
        "restock": "restock_inventory",
        "return_products": "return_inventory",
        "transfer": "transfer_inventory",
    }
    functions = {
        node.name: node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }

    for endpoint, service_function in expected_calls.items():
        attributes = {
            node.attr
            for node in ast.walk(functions[endpoint])
            if isinstance(node, ast.Attribute)
        }
        assert service_function in attributes


def test_backend_exposes_application_factory_and_compatibility_shim() -> None:
    app_source = _source("backend/app/main.py")
    app_tree = ast.parse(app_source)
    functions = {
        node.name
        for node in app_tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }

    assert "create_app" in functions
    assert "app = create_app()" in app_source
    assert "from app.main import app, create_app" in _source("backend/main.py")


def test_backend_does_not_register_retired_demo_routes() -> None:
    source = _source("backend/app/main.py")

    for retired_route in (
        "comparison",
        "load_test",
        "demo",
        "transforms",
        "inventory_events",
    ):
        assert retired_route not in source
