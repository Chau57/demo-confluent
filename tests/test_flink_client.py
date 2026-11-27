import importlib.util
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location(
    "flink_client", ROOT / "confluent" / "scripts" / "flink_client.py"
)
flink_client = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = flink_client
_spec.loader.exec_module(flink_client)


def config() -> flink_client.FlinkConfig:
    return flink_client.FlinkConfig(
        endpoint="https://flink.us-east-1.aws.confluent.cloud",
        organization_id="org-1",
        environment_id="env-1",
        cluster_name="cluster-1",
        compute_pool_id="lfcp-1",
        api_key="key",
        api_secret="secret",
    )


class FlinkConfigTests(unittest.TestCase):
    def test_endpoint_can_be_derived_from_cloud_and_region(self) -> None:
        env = {
            "CONFLUENT_FLINK_REST_ENDPOINT": "",
            "FLINK_REST_ENDPOINT": "",
            "CONFLUENT_CLOUD_PROVIDER": "AWS",
            "CONFLUENT_CLOUD_REGION": "us-east-1",
        }
        with patch.dict(os.environ, env, clear=False):
            self.assertEqual(
                flink_client.build_flink_endpoint(),
                "https://flink.us-east-1.aws.confluent.cloud",
            )


class FlinkStatementsClientTests(unittest.TestCase):
    @patch.object(flink_client.requests, "Session")
    def test_submit_statement_sets_catalog_database_and_compute_pool(self, session_cls: Mock) -> None:
        response = Mock(ok=True)
        response.json.return_value = {"status": {"phase": "PENDING"}}
        session_cls.return_value.request.return_value = response

        client = flink_client.FlinkStatementsClient(config())
        client.submit_statement("statement-name", "SELECT 1")

        _, kwargs = session_cls.return_value.request.call_args
        payload = kwargs["json"]
        self.assertEqual(payload["spec"]["compute_pool_id"], "lfcp-1")
        self.assertEqual(payload["spec"]["properties"]["sql.current-catalog"], "env-1")
        self.assertEqual(payload["spec"]["properties"]["sql.current-database"], "cluster-1")


if __name__ == "__main__":
    unittest.main()
