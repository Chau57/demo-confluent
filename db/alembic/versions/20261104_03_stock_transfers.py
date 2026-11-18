"""Distribution center to store stock transfers."""
from pathlib import Path

from alembic import op

revision = "20261104_03"
down_revision = "20261103_02"
branch_labels = None
depends_on = None


def upgrade() -> None:
    migrations = Path(__file__).resolve().parents[2] / "migrations"
    op.execute((migrations / "005_stock_transfers.sql").read_text(encoding="utf-8"))


def downgrade() -> None:
    op.execute(
        """
        DROP TABLE IF EXISTS stock_transfers CASCADE;
        ALTER TABLE stores DROP CONSTRAINT IF EXISTS ck_stores_node_type;
        ALTER TABLE stores DROP COLUMN IF EXISTS node_type;
        """
    )
