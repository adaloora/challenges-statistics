from datetime import datetime, timezone

import pytest
import pytest_asyncio

from challenges_statistics.dal.challenge_events_dao import ChallengeEventsDAO
from challenges_statistics.db.codegen.sqlalchemy.models.challenge_events import UserLevel, UserStage


@pytest_asyncio.fixture
async def dao(test_engine):
    return ChallengeEventsDAO(test_engine)


@pytest.mark.asyncio
async def test_insert_event(dao: ChallengeEventsDAO):
    await dao.insert_event(
        user_id="user_1",
        user_level=UserLevel.beginner,
        user_stage=UserStage.warmup,
        challenge_id="ch_01",
        business_id="biz_1",
        detected=True,
        timestamp=datetime.now(timezone.utc),
        lesson_id="lesson_1",
    )

    stats = await dao.get_user_challenge_stats("user_1", UserLevel.beginner, UserStage.warmup)
    assert len(stats) == 1
    assert stats[0].challenge_id == "ch_01"


@pytest.mark.asyncio
async def test_user_challenge_stats(dao: ChallengeEventsDAO):
    """Per-user aggregation: times_shown, times_detected, detection_rate."""
    # user_1 sees ch_01 three times, detects twice
    for detected in [True, True, False]:
        await dao.insert_event(
            user_id="user_1",
            user_level=UserLevel.beginner,
            user_stage=UserStage.warmup,
            challenge_id="ch_01",
            business_id="biz_1",
            detected=detected,
            timestamp=datetime.now(timezone.utc),
            lesson_id="lesson_1",
        )

    # user_1 sees ch_02 twice, never detects
    for _ in range(2):
        await dao.insert_event(
            user_id="user_1",
            user_level=UserLevel.beginner,
            user_stage=UserStage.warmup,
            challenge_id="ch_02",
            business_id="biz_1",
            detected=False,
            timestamp=datetime.now(timezone.utc),
            lesson_id="lesson_2",
        )

    stats = await dao.get_user_challenge_stats("user_1", UserLevel.beginner, UserStage.warmup)
    stats_by_id = {s.challenge_id: s for s in stats}

    assert stats_by_id["ch_01"].times_shown == 3
    assert stats_by_id["ch_01"].times_detected == 2
    assert abs(stats_by_id["ch_01"].detection_rate - 2 / 3) < 0.001

    assert stats_by_id["ch_02"].times_shown == 2
    assert stats_by_id["ch_02"].times_detected == 0
    assert stats_by_id["ch_02"].detection_rate == 0.0


@pytest.mark.asyncio
async def test_user_isolation(dao: ChallengeEventsDAO):
    """Stats are per-user — user_2's events don't appear in user_1's stats."""
    await dao.insert_event(
        user_id="user_1",
        user_level=UserLevel.beginner,
        user_stage=UserStage.warmup,
        challenge_id="ch_01",
        business_id="biz_1",
        detected=True,
        timestamp=datetime.now(timezone.utc),
        lesson_id="lesson_1",
    )
    await dao.insert_event(
        user_id="user_2",
        user_level=UserLevel.beginner,
        user_stage=UserStage.warmup,
        challenge_id="ch_02",
        business_id="biz_1",
        detected=True,
        timestamp=datetime.now(timezone.utc),
        lesson_id="lesson_2",
    )

    user_1_stats = await dao.get_user_challenge_stats("user_1", UserLevel.beginner, UserStage.warmup)
    assert len(user_1_stats) == 1
    assert user_1_stats[0].challenge_id == "ch_01"


@pytest.mark.asyncio
async def test_level_stage_isolation(dao: ChallengeEventsDAO):
    """Stats at different level/stage combos don't leak."""
    await dao.insert_event(
        user_id="user_1",
        user_level=UserLevel.beginner,
        user_stage=UserStage.warmup,
        challenge_id="ch_beginner_warmup",
        business_id="biz_1",
        detected=True,
        timestamp=datetime.now(timezone.utc),
        lesson_id="lesson_1",
    )
    await dao.insert_event(
        user_id="user_1",
        user_level=UserLevel.intermediate,
        user_stage=UserStage.core,
        challenge_id="ch_intermediate_core",
        business_id="biz_1",
        detected=True,
        timestamp=datetime.now(timezone.utc),
        lesson_id="lesson_2",
    )

    beginner = await dao.get_user_challenge_stats("user_1", UserLevel.beginner, UserStage.warmup)
    assert len(beginner) == 1
    assert beginner[0].challenge_id == "ch_beginner_warmup"

    intermediate = await dao.get_user_challenge_stats("user_1", UserLevel.intermediate, UserStage.core)
    assert len(intermediate) == 1
    assert intermediate[0].challenge_id == "ch_intermediate_core"


@pytest.mark.asyncio
async def test_empty_stats(dao: ChallengeEventsDAO):
    stats = await dao.get_user_challenge_stats("user_1", UserLevel.advanced, UserStage.stretch)
    assert stats == []
