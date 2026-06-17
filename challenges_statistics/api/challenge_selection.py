import logging

import grpc
from grpc.aio import ServicerContext
from loora.challenges_statistics.api.protobuf.challenge_selection_pb2 import ChallengeStatisticsApi
from loora.challenges_statistics.api.protobuf.challenges_statistics_api_pb2_grpc import (
    ChallengeStatisticsEndpointsServicer,
)

from challenges_statistics.dal.challenge_events_dao import ChallengeEventsDAO
from challenges_statistics.db.codegen.sqlalchemy.models.challenge_events import resolve_level, resolve_stage

logger = logging.getLogger(__name__)


class ChallengeStatisticsServicer(ChallengeStatisticsEndpointsServicer):
    def __init__(self, events_dao: ChallengeEventsDAO):
        self._events_dao = events_dao

    async def GetUserChallengeStats(
        self,
        request: ChallengeStatisticsApi.GetUserChallengeStats.Request,
        context: ServicerContext,
    ) -> ChallengeStatisticsApi.GetUserChallengeStats.Response:
        if (user_level := resolve_level(request.user_level)) is None:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"Unknown user_level: {request.user_level}")
            return

        if (user_stage := resolve_stage(request.user_stage)) is None:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"Unknown user_stage: {request.user_stage}")
            return

        stats = await self._events_dao.get_user_challenge_stats(request.user_id, user_level, user_stage)

        logger.info(
            f"Returning {len(stats)} challenge stats for user={request.user_id} "
            f"level={user_level} stage={user_stage}"
        )
        return ChallengeStatisticsApi.GetUserChallengeStats.Response(
            challenges=[
                ChallengeStatisticsApi.ChallengeStats(
                    challenge_id=s.challenge_id,
                    times_shown=s.times_shown,
                    times_detected=s.times_detected,
                    detection_rate=s.detection_rate,
                )
                for s in stats
            ]
        )
