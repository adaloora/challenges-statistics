"""When steps: send events to Kafka and wait for processing."""

import asyncio
import logging

from behave import when
from behave.api.async_step import async_run_until_complete
from behave.runner import Context
from sqlalchemy import func, select

from challenges_statistics.db.codegen.sqlalchemy.models.challenge_events import ChallengeEvent
from challenges_statistics.features import KAFKA_TOPIC

logger = logging.getLogger(__name__)


def _build_event(row) -> dict:
    return {
        "event_type": "CHALLENGE_STATISTICS",
        "user_id": row["user_id"],
        "lesson_id": row["lesson_id"],
        "business_id": "loora_general_english",
        "event_ts": row["event_ts"],
        "challenge_statistics_data": {
            "challenge_id": row["challenge_id"],
            "user_level": row["user_level"],
            "user_stage": row["user_stage"],
            "detected": row["detected"].lower() == "true",
        },
    }


@when("a CHALLENGE_STATISTICS event is sent to Kafka")
@async_run_until_complete()
async def step_send_single_event(context: Context):
    row = context.table[0]
    await context.kafka_producer.send_message(KAFKA_TOPIC, _build_event(row))
    context.expected_event_count = 1


@when("CHALLENGE_STATISTICS events are sent to Kafka")
@async_run_until_complete()
async def step_send_multiple_events(context: Context):
    messages = [_build_event(row) for row in context.table]
    await context.kafka_producer.send_messages(KAFKA_TOPIC, messages)
    context.expected_event_count = len(messages)


@when('a raw Kafka message is sent with event_type "{event_type}"')
@async_run_until_complete()
async def step_send_raw_message(context: Context, event_type: str):
    await context.kafka_producer.send_message(
        KAFKA_TOPIC,
        {
            "event_type": event_type,
            "user_id": "user-1",
            "lesson_id": "lesson-1",
            "event_ts": "2026-06-09T16:00:00Z",
        },
    )
    context.expected_event_count = 0


@when("the event is processed within {seconds:f} seconds")
@when("the events are processed within {seconds:f} seconds")
@async_run_until_complete()
async def step_wait_for_processing(context: Context, seconds: float):
    """Poll DB until expected row count appears, or timeout."""
    expected = context.expected_event_count
    if expected == 0:
        await asyncio.sleep(seconds)
        return

    deadline = asyncio.get_event_loop().time() + seconds
    while asyncio.get_event_loop().time() < deadline:
        async with context.db_engine.begin() as conn:
            result = await conn.execute(select(func.count()).select_from(ChallengeEvent))
            count = result.scalar()
        if count >= expected:
            return
        await asyncio.sleep(0.3)

    raise AssertionError(f"Expected {expected} rows in DB within {seconds}s, found {count}")


@when("{seconds:f} seconds have passed")
@async_run_until_complete()
async def step_wait(_context: Context, seconds: float):
    await asyncio.sleep(seconds)
