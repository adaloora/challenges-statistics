import pytest_asyncio
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import create_async_engine

from challenges_statistics.db.codegen.sqlalchemy.models.challenge_events import Base, ChallengeEvent

DB_URL = "postgresql+asyncpg://postgres:postgres@localhost:5433/test_challenges"


@pytest_asyncio.fixture
async def test_engine():
    engine = create_async_engine(DB_URL, pool_pre_ping=True)
    yield engine
    await engine.dispose()


@pytest_asyncio.fixture(autouse=True)
async def cleanup_database(test_engine):
    async with test_engine.begin() as conn:
        for table in reversed(Base.metadata.sorted_tables):
            await conn.execute(delete(table))
