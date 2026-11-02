from __future__ import annotations

import pytest

from scripts.kafka_smoke import build_client_config


def test_build_local_client_config() -> None:
    config = build_client_config({"KAFKA_BOOTSTRAP": "localhost:19092"})

    assert config == {
        "bootstrap.servers": "localhost:19092",
        "client.id": "retailsync-python-smoke",
        "security.protocol": "PLAINTEXT",
    }


def test_build_sasl_ssl_client_config() -> None:
    config = build_client_config(
        {
            "KAFKA_BOOTSTRAP": "cluster.example:9092",
            "KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
            "KAFKA_SASL_MECHANISM": "PLAIN",
            "KAFKA_SASL_USERNAME": "api-key",
            "KAFKA_SASL_PASSWORD": "api-secret",
        }
    )

    assert config["security.protocol"] == "SASL_SSL"
    assert config["sasl.mechanisms"] == "PLAIN"
    assert config["sasl.username"] == "api-key"
    assert config["sasl.password"] == "api-secret"


def test_sasl_credentials_are_required() -> None:
    with pytest.raises(ValueError, match="KAFKA_SASL_USERNAME"):
        build_client_config({"KAFKA_SECURITY_PROTOCOL": "SASL_SSL"})
