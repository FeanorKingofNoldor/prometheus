"""Persist paper account handover and current broker snapshots."""

from alembic import op

revision = "0110_paper_handover"
down_revision = "0109_event_desk"
branch_labels = depends_on = None


def upgrade():
    op.execute("""CREATE TABLE event_desk_account (
        key text PRIMARY KEY, updated_at timestamptz NOT NULL, payload jsonb NOT NULL)""")


def downgrade():
    op.execute("DROP TABLE event_desk_account")
