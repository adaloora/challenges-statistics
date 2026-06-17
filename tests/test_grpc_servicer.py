"""
gRPC servicer tests: exercises ChallengeStatisticsServicer.GetUserChallengeStats
through the proto request/response types (no network — calls the servicer directly).
"""

from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from grpc import StatusCode
from loora.challenges_statistics.api.protobuf.challenge_selection_pb2 import ChallengeStatisticsApi
from loora.common.types.protobuf.challenges_pb2 import ChallengeLevel, ChallengeStage

from challenges_statistics.api.challenge_selection import ChallengeStatisticsServicer
from challenges_statistics.core.event_processor import ChallengeStatisticsEvent, EventProcessor
from challenges_statistics.dal.challenge_events_dao import ChallengeEventsDAO


@pytest_asyncio.fixture
async def dao(test_engine):
    return ChallengeEventsDAO(test_engine)


@pytest_asyncio.fixture
async def processor(dao):
    return EventProcessor(dao)


@pytest_asyncio.fixture
async def servicer(dao):
    return ChallengeStatisticsServicer(dao)


def _mock_context():
    ctx = AsyncMock()
    ctx.abort = AsyncMock(side_effect=Exception("aborted"))
    return ctx


# ─── Happy path ──────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_stats_after_events(
    servicer: ChallengeStatisticsServicer,
    processor: EventProcessor,
):
    """Insert events via processor, then retrieve stats through gRPC servicer."""
    events = [
        ("ch_01", True, "lesson_1", "2026-06-09T16:00:00Z"),
        ("ch_01", False, "lesson_2", "2026-06-09T17:00:00Z"),
        ("ch_01", True, "lesson_3", "2026-06-09T18:00:00Z"),
        ("ch_02", False, "lesson_4", "2026-06-09T19:00:00Z"),
    ]
    for challenge_id, detected, lesson_id, ts in events:
        await processor.process(
            ChallengeStatisticsEvent(
                event_type="CHALLENGE_STATISTICS",
                user_id="user_1",
                lesson_id=lesson_id,
                business_id="biz_1",
                event_ts=ts,
                challenge_statistics_data={
                    "challenge_id": challenge_id,
                    "user_level": "CHALLENGE_LEVEL_BEGINNER",
                    "user_stage": "CHALLENGE_STAGE_WARMUP",
                    "detected": detected,
                },
            )
        )

    response = await servicer.GetUserChallengeStats(
        ChallengeStatisticsApi.GetUserChallengeStats.Request(
            user_id="user_1",
            user_level=ChallengeLevel.CHALLENGE_LEVEL_BEGINNER,
            user_stage=ChallengeStage.CHALLENGE_STAGE_WARMUP,
        ),
        _mock_context(),
    )

    stats_by_id = {s.challenge_id: s for s in response.challenges}

    assert stats_by_id["ch_01"].times_shown == 3
    assert stats_by_id["ch_01"].times_detected == 2
    assert abs(stats_by_id["ch_01"].detection_rate - 2 / 3) < 0.001

    assert stats_by_id["ch_02"].times_shown == 1
    assert stats_by_id["ch_02"].times_detected == 0
    assert stats_by_id["ch_02"].detection_rate == 0.0


@pytest.mark.asyncio
async def test_empty_stats_for_new_user(servicer: ChallengeStatisticsServicer):
    """New user → empty challenges list."""
    response = await servicer.GetUserChallengeStats(
        ChallengeStatisticsApi.GetUserChallengeStats.Request(
            user_id="new_user",
            user_level=ChallengeLevel.CHALLENGE_LEVEL_BEGINNER,
            user_stage=ChallengeStage.CHALLENGE_STAGE_WARMUP,
        ),
        _mock_context(),
    )
    assert len(response.challenges) == 0


# ─── Level/stage isolation ───────────────────────────────────────────


@pytest.mark.asyncio
async def test_level_stage_isolation(
    servicer: ChallengeStatisticsServicer,
    processor: EventProcessor,
):
    """Events at different level/stage don't leak into each other's stats."""
    await processor.process(
        ChallengeStatisticsEvent(
            event_type="CHALLENGE_STATISTICS",
            user_id="user_1",
            lesson_id="lesson_1",
            business_id="biz_1",
            event_ts="2026-06-09T16:00:00Z",
            challenge_statistics_data={
                "challenge_id": "ch_beginner",
                "user_level": "CHALLENGE_LEVEL_BEGINNER",
                "user_stage": "CHALLENGE_STAGE_WARMUP",
                "detected": True,
            },
        )
    )
    await processor.process(
        ChallengeStatisticsEvent(
            event_type="CHALLENGE_STATISTICS",
            user_id="user_1",
            lesson_id="lesson_2",
            business_id="biz_1",
            event_ts="2026-06-09T17:00:00Z",
            challenge_statistics_data={
                "challenge_id": "ch_intermediate",
                "user_level": "CHALLENGE_LEVEL_INTERMEDIATE",
                "user_stage": "CHALLENGE_STAGE_CORE",
                "detected": True,
            },
        )
    )

    beginner_resp = await servicer.GetUserChallengeStats(
        ChallengeStatisticsApi.GetUserChallengeStats.Request(
            user_id="user_1",
            user_level=ChallengeLevel.CHALLENGE_LEVEL_BEGINNER,
            user_stage=ChallengeStage.CHALLENGE_STAGE_WARMUP,
        ),
        _mock_context(),
    )
    assert len(beginner_resp.challenges) == 1
    assert beginner_resp.challenges[0].challenge_id == "ch_beginner"

    intermediate_resp = await servicer.GetUserChallengeStats(
        ChallengeStatisticsApi.GetUserChallengeStats.Request(
            user_id="user_1",
            user_level=ChallengeLevel.CHALLENGE_LEVEL_INTERMEDIATE,
            user_stage=ChallengeStage.CHALLENGE_STAGE_CORE,
        ),
        _mock_context(),
    )
    assert len(intermediate_resp.challenges) == 1
    assert intermediate_resp.challenges[0].challenge_id == "ch_intermediate"


# ─── Invalid enum handling ───────────────────────────────────────────


@pytest.mark.asyncio
async def test_invalid_level_aborts(servicer: ChallengeStatisticsServicer):
    """UNSPECIFIED level → abort with INVALID_ARGUMENT."""
    ctx = _mock_context()
    with pytest.raises(Exception, match="aborted"):
        await servicer.GetUserChallengeStats(
            ChallengeStatisticsApi.GetUserChallengeStats.Request(
                user_id="user_1",
                user_level=ChallengeLevel.CHALLENGE_LEVEL_UNSPECIFIED,
                user_stage=ChallengeStage.CHALLENGE_STAGE_WARMUP,
            ),
            ctx,
        )
    ctx.abort.assert_called_once_with(StatusCode.INVALID_ARGUMENT, "Unknown user_level: 0")


@pytest.mark.asyncio
async def test_invalid_stage_aborts(servicer: ChallengeStatisticsServicer):
    """UNSPECIFIED stage → abort with INVALID_ARGUMENT."""
    ctx = _mock_context()
    with pytest.raises(Exception, match="aborted"):
        await servicer.GetUserChallengeStats(
            ChallengeStatisticsApi.GetUserChallengeStats.Request(
                user_id="user_1",
                user_level=ChallengeLevel.CHALLENGE_LEVEL_BEGINNER,
                user_stage=ChallengeStage.CHALLENGE_STAGE_UNSPECIFIED,
            ),
            ctx,
        )
    ctx.abort.assert_called_once_with(StatusCode.INVALID_ARGUMENT, "Unknown user_stage: 0")
