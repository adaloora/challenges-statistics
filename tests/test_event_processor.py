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


@pytest.mark.asyncio
async def test_process_event(processor: EventProcessor, dao: ChallengeEventsDAO):
    event = ChallengeStatisticsEvent(
        event_type="CHALLENGE_STATISTICS",
        user_id="user_1",
        lesson_id="lesson_1",
        business_id="biz_1",
        event_ts="2026-06-09T16:00:00Z",
        challenge_statistics_data={
            "challenge_id": "ch_speak_01",
            "user_level": "CHALLENGE_LEVEL_BEGINNER",
            "user_stage": "CHALLENGE_STAGE_WARMUP",
            "detected": True,
        },
    )

    await processor.process(event)

    stats = await dao.get_user_challenge_stats("user_1", UserLevel.beginner, UserStage.warmup)
    assert len(stats) == 1
    assert stats[0].challenge_id == "ch_speak_01"
    assert stats[0].times_detected == 1


@pytest.mark.asyncio
async def test_process_event_detected_false(processor: EventProcessor, dao: ChallengeEventsDAO):
    event = ChallengeStatisticsEvent(
        event_type="CHALLENGE_STATISTICS",
        user_id="user_1",
        lesson_id="lesson_1",
        business_id="biz_1",
        event_ts="2026-06-09T16:00:00Z",
        challenge_statistics_data={
            "challenge_id": "ch_speak_02",
            "user_level": "CHALLENGE_LEVEL_INTERMEDIATE",
            "user_stage": "CHALLENGE_STAGE_CORE",
            "detected": False,
        },
    )

    await processor.process(event)

    stats = await dao.get_user_challenge_stats("user_1", UserLevel.intermediate, UserStage.core)
    assert len(stats) == 1
    assert stats[0].times_shown == 1
    assert stats[0].times_detected == 0
    assert stats[0].detection_rate == 0.0


@pytest.mark.asyncio
async def test_process_unknown_level_skips(processor: EventProcessor, dao: ChallengeEventsDAO):
    event = ChallengeStatisticsEvent(
        event_type="CHALLENGE_STATISTICS",
        user_id="user_1",
        lesson_id="lesson_1",
        business_id="biz_1",
        event_ts="2026-06-09T16:00:00Z",
        challenge_statistics_data={
            "challenge_id": "ch_01",
            "user_level": "CHALLENGE_LEVEL_UNKNOWN",
            "user_stage": "CHALLENGE_STAGE_WARMUP",
            "detected": True,
        },
    )

    await processor.process(event)

    stats = await dao.get_user_challenge_stats("user_1", UserLevel.beginner, UserStage.warmup)
    assert stats == []
