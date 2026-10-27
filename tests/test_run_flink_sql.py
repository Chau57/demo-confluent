import os
import unittest
from unittest.mock import Mock, patch

import run_flink_sql


def config() -> run_flink_sql.FlinkConfig:
    return run_flink_sql.FlinkConfig(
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
                run_flink_sql.build_flink_endpoint(),
                "https://flink.us-east-1.aws.confluent.cloud",
            )


class FlinkStatementsClientTests(unittest.TestCase):
    @patch("run_flink_sql.requests.Session")
    def test_submit_statement_sets_catalog_database_and_compute_pool(self, session_cls: Mock) -> None:
        response = Mock(ok=True)
        response.json.return_value = {"status": {"phase": "PENDING"}}
        session_cls.return_value.request.return_value = response

        client = run_flink_sql.FlinkStatementsClient(config())
        client.submit_statement("statement-name", "SELECT 1")

        _, kwargs = session_cls.return_value.request.call_args
        payload = kwargs["json"]
        self.assertEqual(payload["spec"]["compute_pool_id"], "lfcp-1")
        self.assertEqual(payload["spec"]["properties"]["sql.current-catalog"], "env-1")
        self.assertEqual(payload["spec"]["properties"]["sql.current-database"], "cluster-1")

    def test_running_pipeline_is_reused(self) -> None:
        client = Mock()
        client.get_statement.return_value = {
            "spec": {"stopped": False},
            "status": {"phase": "RUNNING"},
        }

        run_flink_sql.ensure_pipeline_running(client)

        client.submit_statement.assert_not_called()
        client.wait_for_phase.assert_not_called()


class SqlDefinitionTests(unittest.TestCase):
    def test_literal_dotted_table_names_are_quoted(self) -> None:
        self.assertIn("`inventory.transactions`", run_flink_sql.SOURCE_TABLE_SQL)
        self.assertIn("`inventory.availability`", run_flink_sql.SINK_TABLE_SQL)
        self.assertIn("`inventory.transactions`", run_flink_sql.PIPELINE_SQL)
        self.assertIn("`inventory.availability`", run_flink_sql.PIPELINE_SQL)

    def test_pipeline_uses_signed_transaction_sum(self) -> None:
        self.assertIn("WHEN transaction_type = 'ADDITION' THEN quantity", run_flink_sql.PIPELINE_SQL)
        self.assertIn("WHEN transaction_type = 'SALE' THEN -quantity", run_flink_sql.PIPELINE_SQL)
        self.assertIn("GROUP BY sku, branch", run_flink_sql.PIPELINE_SQL)


if __name__ == "__main__":
    unittest.main()
