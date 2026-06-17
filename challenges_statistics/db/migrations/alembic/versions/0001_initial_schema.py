"""Initial schema — challenge_events hypertable

Revision ID: 0001
Revises:
Create Date: 2026-06-11

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

# revision identifiers, used by Alembic.
revision: str = "0001"
down_revision: Union[str, Sequence[str], None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.execute("CREATE SCHEMA IF NOT EXISTS challenges")
    op.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")

    op.execute("CREATE TYPE challenges.user_level_enum AS ENUM ('beginner', 'intermediate', 'advanced')")
    op.execute("CREATE TYPE challenges.user_stage_enum AS ENUM ('warmup', 'core', 'stretch')")

    op.execute("""
        CREATE TABLE challenges.challenge_events (
            id          UUID DEFAULT gen_random_uuid(),
            user_id     VARCHAR(255) NOT NULL,
            user_level  challenges.user_level_enum NOT NULL,
            user_stage  challenges.user_stage_enum NOT NULL,
            challenge_id VARCHAR(255) NOT NULL,
            business_id VARCHAR(255),
            detected    BOOLEAN NOT NULL,
            timestamp   TIMESTAMPTZ NOT NULL,
            lesson_id   VARCHAR(255) NOT NULL,
            PRIMARY KEY (id, timestamp)
        )
    """)

    op.execute("SELECT create_hypertable('challenges.challenge_events', 'timestamp', migrate_data => true)")

    op.execute("""
        CREATE INDEX idx_challenge_events_user_level_stage
            ON challenges.challenge_events (user_id, user_level, user_stage)
    """)
    op.execute("""
        CREATE INDEX idx_challenge_events_challenge_id
            ON challenges.challenge_events (challenge_id)
    """)


def downgrade() -> None:
    """Downgrade schema."""
    op.execute("DROP TABLE IF EXISTS challenges.challenge_events")
    op.execute("DROP TYPE IF EXISTS challenges.user_stage_enum")
    op.execute("DROP TYPE IF EXISTS challenges.user_level_enum")
    op.execute("DROP SCHEMA IF EXISTS challenges")
