from __future__ import annotations

import ast
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def _source(relative_path: str) -> str:
    return (ROOT / relative_path).read_text(encoding="utf-8")


def test_inventory_mutations_do_not_use_kafka_command_bus() -> None:
    source = _source("backend/routers/operations.py")
    tree = ast.parse(source)
    mutation_names = {"checkout", "sell", "restock", "return_products", "transfer"}
    functions = {
        node.name: node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }

    assert mutation_names <= functions.keys()
    assert "inventory_command_bus" not in source
    assert "_submit" not in source
    for name in mutation_names:
        calls = [node for node in ast.walk(functions[name]) if isinstance(node, ast.Call)]
        assert not any(
            isinstance(call.func, ast.Attribute)
            and call.func.attr in {"produce", "send", "send_and_wait"}
            for call in calls
        )


def test_fastapi_lifespan_does_not_start_command_processor() -> None:
    source = _source("backend/main.py")

    assert "inventory_command_bus" not in source
    assert "process_inventory_command" not in source


def test_backend_compose_requires_only_source_database() -> None:
    compose = _source("docker-compose.yml")
    backend = compose.split("  backend:", maxsplit=1)[1].split("\nvolumes:", maxsplit=1)[0]
    depends_on = backend.split("    depends_on:", maxsplit=1)[1].split(
        "    volumes:", maxsplit=1
    )[0]

    assert "postgres-source:" in depends_on
    assert "kafka:" not in depends_on
    assert "postgres-confluent-target:" not in depends_on
