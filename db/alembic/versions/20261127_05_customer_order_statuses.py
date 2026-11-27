"""Add customer delivery and return order statuses."""
from alembic import op

revision = "20261127_05"
down_revision = "20261105_04"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute("ALTER TYPE order_status_enum ADD VALUE IF NOT EXISTS 'SHIPPING'")
        op.execute("ALTER TYPE order_status_enum ADD VALUE IF NOT EXISTS 'DELIVERED'")
        op.execute("ALTER TYPE order_status_enum ADD VALUE IF NOT EXISTS 'RECEIVED'")
        op.execute("ALTER TYPE order_status_enum ADD VALUE IF NOT EXISTS 'RETURNED'")
    op.execute("ALTER TABLE sales_orders DROP CONSTRAINT IF EXISTS sales_orders_check")
    op.execute("ALTER TABLE sales_orders DROP CONSTRAINT IF EXISTS ck_sales_orders_status")
    op.execute(
        "ALTER TABLE sales_orders ADD CONSTRAINT ck_sales_orders_status CHECK "
        "(status IN ('PENDING', 'SHIPPING', 'DELIVERED', 'COMPLETED', 'RETURNED', 'CANCELLED'))"
    )


def downgrade() -> None:
    # PostgreSQL cannot safely remove enum values while rows may still use them.
    pass
