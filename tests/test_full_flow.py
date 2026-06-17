"""
End-to-end flow test: simulates Kafka events → DB → stats query.

The selection logic (comparing stats against MongoDB catalog) lives in loora_backend.
This service only returns per-user stats.
"""

import pytest
import pytest_asyncio

from challenges_statistics.core.event_processor import ChallengeStatisticsEvent, EventProcessor
from challenges_statistics.dal.challenge_events_dao import ChallengeEventsDAO
from challenges_statistics.db.codegen.sqlalchemy.models.challenge_events import UserLevel, UserStage


@pytest_asyncio.fixture
async def dao(test_engine):
    return ChallengeEventsDAO(test_engine)


@pytest_asyncio.fixture
async def processor(dao):
    return EventProcessor(dao)


def simulate_kafka_filter(raw: dict) -> ChallengeStatisticsEvent | None:
    """Same logic as consumer._process_record: skip non-CHALLENGE_STATISTICS events."""
    if raw.get("event_type") != "CHALLENGE_STATISTICS":
        return None
    return ChallengeStatisticsEvent.model_validate(raw)


# ─── Mock Kafka messages ────────────────────────────────────────────

LESSON_COMPLETION_EVENT = {
    "event_type": "LESSON_COMPLETION",
    "user_id": "user_1",
    "lesson_id": "lesson_1",
    "business_id": "biz_1",
    "event_ts": "2026-06-09T16:00:00Z",
}

CHALLENGE_EVENT_1 = {
    "event_type": "CHALLENGE_STATISTICS",
    "user_id": "user_1",
    "lesson_id": "lesson_1",
    "business_id": "biz_1",
    "event_ts": "2026-06-09T16:00:00Z",
    "challenge_statistics_data": {
        "challenge_id": "ch_speak_01",
        "user_level": "CHALLENGE_LEVEL_BEGINNER",
        "user_stage": "CHALLENGE_STAGE_WARMUP",
        "detected": True,
    },
}

CHALLENGE_EVENT_2 = {
    "event_type": "CHALLENGE_STATISTICS",
    "user_id": "user_1",
    "lesson_id": "lesson_2",
    "business_id": "biz_1",
    "event_ts": "2026-06-09T17:00:00Z",
    "challenge_statistics_data": {
        "challenge_id": "ch_speak_02",
        "user_level": "CHALLENGE_LEVEL_BEGINNER",
        "user_stage": "CHALLENGE_STAGE_WARMUP",
        "detected": False,
    },
}

CHALLENGE_EVENT_3 = {
    "event_type": "CHALLENGE_STATISTICS",
    "user_id": "user_1",
    "lesson_id": "lesson_3",
    "business_id": "biz_1",
    "event_ts": "2026-06-09T18:00:00Z",
    "challenge_statistics_data": {
        "challenge_id": "ch_speak_01",
        "user_level": "CHALLENGE_LEVEL_BEGINNER",
        "user_stage": "CHALLENGE_STAGE_WARMUP",
        "detected": False,
    },
}


# ─── Tests ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_non_challenge_event_is_skipped():
    result = simulate_kafka_filter(LESSON_COMPLETION_EVENT)
    assert result is None


@pytest.mark.asyncio
async def test_single_event_flow(processor: EventProcessor, dao: ChallengeEventsDAO):
    event = simulate_kafka_filter(CHALLENGE_EVENT_1)
    await processor.process(event)

    stats = await dao.get_user_challenge_stats("user_1", UserLevel.beginner, UserStage.warmup)
    assert len(stats) == 1
    assert stats[0].challenge_id == "ch_speak_01"
    assert stats[0].times_shown == 1
    assert stats[0].times_detected == 1
    assert stats[0].detection_rate == 1.0


@pytest.mark.asyncio
async def test_full_stats_flow(processor: EventProcessor, dao: ChallengeEventsDAO):
    """
    Simulate 3 events for user_1, then query stats.

    ch_speak_01: shown 2 times (detected once, missed once) → rate 0.5
    ch_speak_02: shown 1 time (missed) → rate 0.0

    loora_backend would then:
    1. Get all challenges at beginner/warmup from MongoDB catalog
    2. Compare against these stats
    3. Pick unshown challenges randomly, or lowest detection_rate if all shown
    """
    for raw in [CHALLENGE_EVENT_1, CHALLENGE_EVENT_2, CHALLENGE_EVENT_3]:
        await processor.process(simulate_kafka_filter(raw))

    stats = await dao.get_user_challenge_stats("user_1", UserLevel.beginner, UserStage.warmup)
    stats_by_id = {s.challenge_id: s for s in stats}

    assert stats_by_id["ch_speak_01"].times_shown == 2
    assert stats_by_id["ch_speak_01"].times_detected == 1
    assert abs(stats_by_id["ch_speak_01"].detection_rate - 0.5) < 0.001

    assert stats_by_id["ch_speak_02"].times_shown == 1
    assert stats_by_id["ch_speak_02"].times_detected == 0
    assert stats_by_id["ch_speak_02"].detection_rate == 0.0


@pytest.mark.asyncio
async def test_empty_stats_for_new_user(dao: ChallengeEventsDAO):
    """New user with no events → empty list → loora_backend picks randomly from catalog."""
    stats = await dao.get_user_challenge_stats("new_user", UserLevel.beginner, UserStage.warmup)
    assert stats == []
