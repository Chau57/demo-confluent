from __future__ import annotations

import re
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def _source(relative_path: str) -> str:
    return (ROOT / relative_path).read_text(encoding="utf-8")


def test_flink_dependencies_are_version_and_checksum_pinned() -> None:
    acquisition = _source("infrastructure/scripts/acquire-flink-jars.sh")
    assert "flink-sql-connector-kafka-3.1.0-1.18.jar" in acquisition
    assert "flink-sql-avro-confluent-registry-1.18.1.jar" in acquisition
    assert len(re.findall(r"[0-9a-f]{64}\|https://", acquisition)) == 2
    assert "curl --fail --location" in acquisition
    assert 'actual="$(sha256 "${temporary_file}")"' in acquisition


def test_provision_acquires_dependencies_before_compose_validation() -> None:
    provision = _source("infrastructure/scripts/provision.sh")
    acquisition = provision.index('bash "${SCRIPT_DIR}/acquire-flink-jars.sh"')
    assert acquisition < provision.index("compose config")


def test_volume_deletion_requires_explicit_flag_and_phrase() -> None:
    destroy = _source("infrastructure/scripts/destroy.sh")
    assert '--volumes) REMOVE_VOLUMES=true' in destroy
    assert '--confirm-volumes=*)' in destroy
    assert 'VOLUME_CONFIRMATION}" != "delete-retailsync-volumes"' in destroy


def test_status_fails_when_component_inspection_is_unknown() -> None:
    status = _source("infrastructure/scripts/status.sh")
    assert 'echo "Docker: UNKNOWN (command missing)"; exit 1' in status
    assert 'exit "${result}"' in status
