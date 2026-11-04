"""Retail core baseline."""
from pathlib import Path

from alembic import op

revision = "20261102_01"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    migrations = Path(__file__).resolve().parents[2] / "migrations"
    for filename in (
        "000_legacy_to_retail_core.sql",
        "001_schema.sql",
        "001_legacy_post_schema.sql",
    ):
        op.execute((migrations / filename).read_text(encoding="utf-8"))


def downgrade() -> None:
    op.execute(
        """
        DROP TABLE IF EXISTS idempotency_keys, restocks, inventory_movements,
          sales_return_items, sales_returns, sales_order_items, sales_orders,
          inventory_balances, loyalty_tiers, customers, products, stores,
          categories CASCADE;
        DROP TYPE IF EXISTS order_status_enum;
        DROP TYPE IF EXISTS movement_type_enum;
        """
    )
