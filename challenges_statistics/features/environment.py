"""Behave environment for challenge-statistics E2E tests.

Starts the real application (Kafka consumer + gRPC server + HTTP),
a test Kafka producer for sending events, and cleans the DB between scenarios.
"""

import asyncio
import contextlib
import logging
import sys

from behave.runner import Context
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import create_async_engine

from challenges_statistics.db.codegen.sqlalchemy.models.challenge_events import ChallengeEvent
from challenges_statistics.features import DB_URL, KAFKA_BOOTSTRAP_SERVERS
from challenges_statistics.features.support.kafka_producer import TestKafkaProducer

logger = logging.getLogger(__name__)

__loop = asyncio.new_event_loop()


def before_all(context: Context) -> None:
    asyncio.set_event_loop(__loop)

    # Database engine for cleanup
    context.db_engine = create_async_engine(DB_URL, pool_pre_ping=True)

    # Kafka test producer
    context.kafka_producer = TestKafkaProducer(KAFKA_BOOTSTRAP_SERVERS)
    __loop.run_until_complete(context.kafka_producer.start())

    # Start the real application (consumer + gRPC + HTTP)
    sys.argv = ["behave", "--environment", "behave"]

    import challenges_statistics.__main__ as app_module

    context.app_module = app_module

    async def _start_app():
        context.app_task = asyncio.create_task(app_module.main())
        # Wait for consumer + gRPC to initialize (consumer needs Kafka group coordination)
        await asyncio.sleep(8.0)

    __loop.run_until_complete(_start_app())
    logger.info("Application started for behave tests")


def before_scenario(context: Context, _scenario) -> None:
    """Clean challenge_events table before each scenario."""

    async def _cleanup():
        async with context.db_engine.begin() as conn:
            await conn.execute(delete(ChallengeEvent))

    __loop.run_until_complete(_cleanup())
    context.expected_event_count = 0


def after_all(context: Context) -> None:
    # Stop the application
    if hasattr(context, "app_task") and context.app_task:
        context.app_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            __loop.run_until_complete(context.app_task)

    # Stop Kafka producer
    if hasattr(context, "kafka_producer"):
        __loop.run_until_complete(context.kafka_producer.stop())

    # Dispose DB engine
    if hasattr(context, "db_engine"):
        __loop.run_until_complete(context.db_engine.dispose())

    logger.info("Behave test environment shut down")
