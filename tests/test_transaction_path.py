from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
def source(path: str) -> str:
    return (ROOT / path).read_text(encoding="utf-8")
def test_http_write_path_has_no_kafka_dependency() -> None:
    combined = source("backend/app/services/retail.py") + source("backend/routers/orders.py")
    assert "kafka" not in combined.lower()
def test_backend_compose_requires_only_source_database() -> None:
    compose = source("docker-compose.yml")
    backend = compose.split("  backend:", 1)[1].split("\nvolumes:", 1)[0]
    depends = backend.split("    depends_on:", 1)[1].split("    volumes:", 1)[0]
    assert "postgres-source:" in depends
    assert "kafka:" not in depends
    assert "postgres-confluent-target:" not in depends
