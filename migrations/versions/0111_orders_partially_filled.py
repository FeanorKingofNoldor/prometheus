"""Allow PARTIALLY_FILLED order status (written by fill reconciliation)."""

from alembic import op

revision = "0111_orders_partially_filled"
down_revision = "0110_paper_handover"
branch_labels = depends_on = None


def upgrade():
    op.drop_constraint("ck_orders_status_allowed", "orders", type_="check")
    op.create_check_constraint(
        "ck_orders_status_allowed",
        "orders",
        "status IN ('PENDING', 'SUBMITTED', 'PARTIALLY_FILLED', 'FILLED', 'CANCELLED', 'REJECTED')",
    )


def downgrade():
    op.execute("UPDATE orders SET status='SUBMITTED' WHERE status='PARTIALLY_FILLED'")
    op.drop_constraint("ck_orders_status_allowed", "orders", type_="check")
    op.create_check_constraint(
        "ck_orders_status_allowed",
        "orders",
        "status IN ('PENDING', 'SUBMITTED', 'FILLED', 'CANCELLED', 'REJECTED')",
    )
