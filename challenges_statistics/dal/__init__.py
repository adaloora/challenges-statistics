import functools
import logging
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Any

from contexttimer import Timer
from sqlalchemy import Executable, Row, Select
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.sql.selectable import TypedReturnsRows

logger = logging.getLogger(__name__)


def track_db_operation(dao_name: str, operation: str):
    def decorator(func):
        @functools.wraps(func)
        async def wrapper(*args, **kwargs):
            with Timer() as timer:
                result = await func(*args, **kwargs)

            logger.info(f"DB Operation: {dao_name}.{operation} completed in {timer.elapsed:.3f}s")
            return result

        return wrapper

    return decorator


class SqlAlchemyDAO:
    def __init__(self, engine: AsyncEngine):
        self.engine = engine
        self.sessions = async_sessionmaker(bind=engine, expire_on_commit=False)

    @asynccontextmanager
    async def transaction_handle(self) -> AsyncIterator[AsyncConnection]:
        async with self.engine.begin() as conn:
            yield conn

    @asynccontextmanager
    async def _ensure_handle(
        self,
        handle: AsyncConnection | AsyncSession | None,
    ) -> AsyncIterator[AsyncConnection | AsyncSession]:
        if handle is None:
            async with self.engine.begin() as connection:
                yield connection
        else:
            yield handle

    @asynccontextmanager
    async def _ensure_session(
        self,
        session: AsyncConnection | AsyncSession | None,
    ) -> AsyncGenerator[AsyncSession | AsyncConnection, Any]:
        if session is None:
            async with self.sessions() as session:
                yield session
        else:
            yield session

    async def select_one_or_none[T](
        self,
        statement: Select[tuple[T]],
        handle: AsyncConnection | AsyncSession | None = None,
    ) -> T | None:
        async with self._ensure_handle(handle) as h:
            result = await h.execute(statement)
            row = result.one_or_none()
            return row[0] if row else None

    async def select_value_or_none[T](
        self,
        statement: Select[tuple[T]],
        handle: AsyncConnection | AsyncSession | None = None,
    ) -> T | None:
        async with self._ensure_handle(handle) as h:
            result = await h.execute(statement)
            return result.scalar_one_or_none()

    async def select_one[T](
        self,
        statement: Select[tuple[T]],
        handle: AsyncConnection | AsyncSession | None = None,
    ) -> T:
        async with self._ensure_handle(handle) as h:
            result = await h.execute(statement)
            row = result.one()
            return row[0]

    async def select_value[T](
        self,
        statement: Select[tuple[T]],
        handle: AsyncConnection | AsyncSession | None = None,
    ) -> T:
        async with self._ensure_handle(handle) as h:
            result = await h.execute(statement)
            return result.scalar_one()

    async def select_rows[T](
        self,
        statement: Select[T],
        transformer: Callable[[Row[...]], T],
        handle: AsyncConnection | AsyncSession | None = None,
    ) -> list[T]:
        async with self._ensure_handle(handle) as h:
            result = await h.execute(statement)
            return [transformer(row) for row in result.all()]

    async def select_all[T](
        self,
        statement: Select[tuple[T]],
        handle: AsyncConnection | AsyncSession | None = None,
    ) -> list[T]:
        async with self._ensure_handle(handle) as h:
            result = await h.execute(statement)
            return [row[0] for row in result.all()]

    async def select_all_values[T](
        self,
        statement: Select[tuple[T]],
        handle: AsyncConnection | AsyncSession | None = None,
    ) -> list[T]:
        async with self._ensure_handle(handle) as h:
            result = await h.execute(statement)
            return list(result.scalars().all())

    async def execute_returning[T](
        self,
        statement: TypedReturnsRows[tuple[T]],
        handle: AsyncConnection | AsyncSession | None = None,
    ) -> T:
        async with self._ensure_handle(handle) as h:
            result = await h.execute(statement)
            row = result.one()
            return row[0]

    async def execute(
        self,
        statement: Executable,
        handle: AsyncConnection | AsyncSession | None = None,
    ) -> int:
        async with self._ensure_handle(handle) as h:
            result = await h.execute(statement)
            return result.rowcount
