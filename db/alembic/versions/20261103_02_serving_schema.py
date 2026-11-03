"""Serving schema for Flink materialization."""
from pathlib import Path

from alembic import op

revision = "20261103_02"
down_revision = "20261102_01"
branch_labels = None
depends_on = None


def upgrade() -> None:
    migrations = Path(__file__).resolve().parents[2] / "migrations"
    op.execute((migrations / "004_serving_schema.sql").read_text(encoding="utf-8"))


def downgrade() -> None:
    op.execute(
        """
        DROP TABLE IF EXISTS loyalty_order_points, low_stock_alerts,
          customer_loyalty_accounts, inventory_availability CASCADE;
        """
    )
