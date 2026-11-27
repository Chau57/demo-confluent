"""Drop loyalty serving tables (loyalty removed from the demo)."""
from alembic import op

revision = "20261105_04"
down_revision = "20261104_03"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("DROP TABLE IF EXISTS loyalty_order_points, customer_loyalty_accounts CASCADE;")


def downgrade() -> None:
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS customer_loyalty_accounts (
            customer_id UUID PRIMARY KEY,
            total_points BIGINT NOT NULL DEFAULT 0,
            tier VARCHAR(50) NOT NULL DEFAULT 'BRONZE',
            as_of TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        CREATE TABLE IF NOT EXISTS loyalty_order_points (
            order_id UUID PRIMARY KEY,
            customer_id UUID NOT NULL,
            net_eligible_vnd NUMERIC(14,0) NOT NULL DEFAULT 0,
            points BIGINT NOT NULL DEFAULT 0,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        CREATE INDEX IF NOT EXISTS idx_loyalty_order_points_customer ON loyalty_order_points(customer_id);
        """
    )
