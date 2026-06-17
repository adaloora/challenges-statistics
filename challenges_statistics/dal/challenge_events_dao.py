import logging
from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import case, cast, func, insert, select
from sqlalchemy.types import Float

from challenges_statistics.dal import SqlAlchemyDAO, track_db_operation
from challenges_statistics.db.codegen.sqlalchemy.models.challenge_events import (
    ChallengeEvent,
    UserLevel,
    UserStage,
)

logger = logging.getLogger(__name__)


class ChallengeEventsDAO(SqlAlchemyDAO):

    @track_db_operation("ChallengeEventsDAO", "insert_event")
    async def insert_event(
        self,
        *,
        user_id: str,
        user_level: UserLevel,
        user_stage: UserStage,
        challenge_id: str,
        business_id: str | None,
        detected: bool,
        timestamp: datetime,
        lesson_id: str,
    ) -> None:
        stmt = insert(ChallengeEvent).values(
            user_id=user_id,
            user_level=user_level,
            user_stage=user_stage,
            challenge_id=challenge_id,
            business_id=business_id,
            detected=detected,
            timestamp=timestamp,
            lesson_id=lesson_id,
        )
        await self.execute(stmt)

    @track_db_operation("ChallengeEventsDAO", "get_user_challenge_stats")
    async def get_user_challenge_stats(
        self, user_id: str, level: UserLevel, stage: UserStage
    ) -> list["ChallengeStats"]:
        """
        Per-user aggregation: for each challenge this user has seen at the given level+stage,
        return times_shown, times_detected, detection_rate.
        """
        times_detected = func.count(case((ChallengeEvent.detected.is_(True), 1)))
        stmt = (
            select(
                ChallengeEvent.challenge_id,
                func.count().label("times_shown"),
                times_detected.label("times_detected"),
                (cast(times_detected, Float) / func.count()).label("detection_rate"),
            )
            .where(
                ChallengeEvent.user_id == user_id,
                ChallengeEvent.user_level == level,
                ChallengeEvent.user_stage == stage,
            )
            .group_by(ChallengeEvent.challenge_id)
        )
        async with self._ensure_handle(None) as h:
            result = await h.execute(stmt)
            return [
                ChallengeStats(
                    challenge_id=row.challenge_id,
                    times_shown=row.times_shown,
                    times_detected=row.times_detected,
                    detection_rate=row.detection_rate,
                )
                for row in result.all()
            ]


@dataclass(frozen=True)
class ChallengeStats:
    challenge_id: str
    times_shown: int
    times_detected: int
    detection_rate: float
