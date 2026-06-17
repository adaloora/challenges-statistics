import logging
from datetime import datetime

from pydantic import BaseModel

from challenges_statistics.dal.challenge_events_dao import ChallengeEventsDAO
from challenges_statistics.db.codegen.sqlalchemy.models.challenge_events import resolve_level, resolve_stage

logger = logging.getLogger(__name__)


class ChallengeStatisticsData(BaseModel):
    challenge_id: str
    user_level: str
    user_stage: str
    detected: bool


class ChallengeStatisticsEvent(BaseModel):
    event_type: str
    user_id: str
    lesson_id: str
    business_id: str | None = None
    event_ts: str
    challenge_statistics_data: ChallengeStatisticsData


class EventProcessor:
    def __init__(self, dao: ChallengeEventsDAO):
        self._dao = dao

    async def process(self, event: ChallengeStatisticsEvent) -> None:
        if (user_level := resolve_level(event.challenge_statistics_data.user_level)) is None:
            logger.warning(f"Unknown user_level '{event.challenge_statistics_data.user_level}', skipping event")
            return

        if (user_stage := resolve_stage(event.challenge_statistics_data.user_stage)) is None:
            logger.warning(f"Unknown user_stage '{event.challenge_statistics_data.user_stage}', skipping event")
            return

        await self._dao.insert_event(
            user_id=event.user_id,
            user_level=user_level,
            user_stage=user_stage,
            challenge_id=event.challenge_statistics_data.challenge_id,
            business_id=event.business_id,
            detected=event.challenge_statistics_data.detected,
            timestamp=datetime.fromisoformat(event.event_ts),
            lesson_id=event.lesson_id,
        )
        logger.info(
            f"Inserted challenge event for user={event.user_id}, "
            f"challenge={event.challenge_statistics_data.challenge_id}"
        )
