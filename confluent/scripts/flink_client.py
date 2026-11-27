#!/usr/bin/env python3
"""Minimal Confluent Cloud for Apache Flink REST client used by deploy_flink_cloud.py.

Reads the root .env (git-ignored). Required variables:
  CONFLUENT_ORG_ID, CONFLUENT_ENVIRONMENT_ID, CONFLUENT_CLUSTER_NAME,
  CONFLUENT_FLINK_COMPUTE_POOL_ID, FLINK_API_KEY, FLINK_API_SECRET
and either CONFLUENT_FLINK_REST_ENDPOINT or CONFLUENT_CLOUD_PROVIDER + CONFLUENT_CLOUD_REGION.
Secrets are never printed.
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import requests
from dotenv import load_dotenv
from requests.auth import HTTPBasicAuth


ROOT_DIR = Path(__file__).resolve().parents[2]
load_dotenv(ROOT_DIR / ".env")

REQUEST_TIMEOUT_SECONDS = 30
POLL_INTERVAL_SECONDS = 3
STATEMENT_TIMEOUT_SECONDS = 300
FAILED_PHASES = {"FAILED", "FAILING", "DELETING"}


class FlinkApiError(RuntimeError):
    """Raised when a Flink REST API operation cannot be completed."""


def required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise FlinkApiError(f"Required environment variable {name} is not set")
    return value


def first_env(*names: str) -> str:
    for name in names:
        value = os.getenv(name, "").strip()
        if value:
            return value
    return ""


def build_flink_endpoint() -> str:
    explicit_endpoint = first_env(
        "CONFLUENT_FLINK_REST_ENDPOINT",
        "FLINK_REST_ENDPOINT",
    )
    if explicit_endpoint:
        return explicit_endpoint.rstrip("/")

    cloud = first_env("CONFLUENT_CLOUD_PROVIDER", "CONFLUENT_CLOUD", "CLOUD_PROVIDER")
    region = first_env("CONFLUENT_CLOUD_REGION", "CONFLUENT_REGION", "CLOUD_REGION")
    if not cloud or not region:
        raise FlinkApiError(
            "Set CONFLUENT_FLINK_REST_ENDPOINT, or set both "
            "CONFLUENT_CLOUD_PROVIDER and CONFLUENT_CLOUD_REGION"
        )
    return f"https://flink.{region.lower()}.{cloud.lower()}.confluent.cloud"


@dataclass(frozen=True)
class FlinkConfig:
    endpoint: str
    organization_id: str
    environment_id: str
    cluster_name: str
    compute_pool_id: str
    api_key: str
    api_secret: str

    @classmethod
    def from_environment(cls) -> "FlinkConfig":
        return cls(
            endpoint=build_flink_endpoint(),
            organization_id=required_env("CONFLUENT_ORG_ID"),
            environment_id=required_env("CONFLUENT_ENVIRONMENT_ID"),
            cluster_name=required_env("CONFLUENT_CLUSTER_NAME"),
            compute_pool_id=required_env("CONFLUENT_FLINK_COMPUTE_POOL_ID"),
            api_key=required_env("FLINK_API_KEY"),
            api_secret=required_env("FLINK_API_SECRET"),
        )


class FlinkStatementsClient:
    def __init__(self, config: FlinkConfig) -> None:
        self.config = config
        self.statements_url = (
            f"{config.endpoint}/sql/v1/organizations/{config.organization_id}"
            f"/environments/{config.environment_id}/statements"
        )
        self.session = requests.Session()
        self.session.auth = HTTPBasicAuth(config.api_key, config.api_secret)
        self.session.headers.update({"Accept": "application/json"})

    def _request(self, method: str, url: str, **kwargs: Any) -> requests.Response:
        try:
            response = self.session.request(
                method,
                url,
                timeout=REQUEST_TIMEOUT_SECONDS,
                **kwargs,
            )
        except requests.RequestException as exc:
            raise FlinkApiError(f"Flink API request failed: {exc}") from exc

        if not response.ok:
            try:
                detail = response.json()
            except ValueError:
                detail = response.text.strip() or "no response body"
            raise FlinkApiError(
                f"Flink API {method} {url} returned HTTP {response.status_code}: {detail}"
            )
        return response

    def get_statement(self, name: str, *, allow_missing: bool = False) -> dict[str, Any] | None:
        url = f"{self.statements_url}/{name}"
        try:
            response = self.session.get(url, timeout=REQUEST_TIMEOUT_SECONDS)
        except requests.RequestException as exc:
            raise FlinkApiError(f"Flink API request failed: {exc}") from exc

        if allow_missing and response.status_code == 404:
            return None
        if not response.ok:
            try:
                detail = response.json()
            except ValueError:
                detail = response.text.strip() or "no response body"
            raise FlinkApiError(
                f"Flink API GET {url} returned HTTP {response.status_code}: {detail}"
            )
        return response.json()

    def submit_statement(self, name: str, sql: str) -> dict[str, Any]:
        payload = {
            "name": name,
            "organization_id": self.config.organization_id,
            "environment_id": self.config.environment_id,
            "spec": {
                "statement": sql,
                "compute_pool_id": self.config.compute_pool_id,
                "properties": {
                    "sql.current-catalog": self.config.environment_id,
                    "sql.current-database": self.config.cluster_name,
                },
                "stopped": False,
            },
        }
        return self._request("POST", self.statements_url, json=payload).json()

    def wait_for_phase(
        self,
        name: str,
        target_phase: str,
        timeout_seconds: int = STATEMENT_TIMEOUT_SECONDS,
    ) -> dict[str, Any]:
        deadline = time.monotonic() + timeout_seconds
        last_phase = ""

        while time.monotonic() < deadline:
            statement = self.get_statement(name)
            assert statement is not None
            status = statement.get("status", {})
            phase = status.get("phase", "UNKNOWN")
            if phase != last_phase:
                print(f"  {name}: {phase}")
                last_phase = phase
            if phase == target_phase:
                return statement
            if phase in FAILED_PHASES:
                detail = status.get("detail", "No failure detail was returned")
                raise FlinkApiError(f"Statement {name} entered {phase}: {detail}")
            time.sleep(POLL_INTERVAL_SECONDS)

        raise FlinkApiError(
            f"Timed out after {timeout_seconds}s waiting for statement {name} "
            f"to reach {target_phase} (last phase: {last_phase or 'UNKNOWN'})"
        )
