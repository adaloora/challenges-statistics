"""Then steps: query gRPC GetUserChallengeStats and assert response."""

import logging

import grpc
from behave import then
from behave.api.async_step import async_run_until_complete
from behave.runner import Context
from loora.challenges_statistics.api.protobuf.challenge_selection_pb2 import ChallengeStatisticsApi
from loora.challenges_statistics.api.protobuf.challenges_statistics_api_pb2_grpc import (
    ChallengeStatisticsEndpointsStub,
)

from challenges_statistics.features import GRPC_TARGET

logger = logging.getLogger(__name__)


@then("a stats request {request:StatsRequest} returns challenges with")
@async_run_until_complete()
async def step_stats_returns_challenges(
    context: Context,
    request: ChallengeStatisticsApi.GetUserChallengeStats.Request,
):
    async with grpc.aio.insecure_channel(GRPC_TARGET) as channel:
        stub = ChallengeStatisticsEndpointsStub(channel)
        response = await stub.GetUserChallengeStats(request)

    actual = {s.challenge_id: s for s in response.challenges}
    for row in context.table:
        cid = row["challenge_id"]
        assert cid in actual, f"Challenge {cid} not in response. Got: {list(actual.keys())}"
        s = actual[cid]
        assert s.times_shown == int(row["times_shown"]), (
            f"{cid}: times_shown expected {row['times_shown']}, got {s.times_shown}"
        )
        assert s.times_detected == int(row["times_detected"]), (
            f"{cid}: times_detected expected {row['times_detected']}, got {s.times_detected}"
        )
        assert abs(s.detection_rate - float(row["detection_rate"])) < 0.001, (
            f"{cid}: detection_rate expected {row['detection_rate']}, got {s.detection_rate}"
        )

    expected_count = len(context.table.rows)
    assert len(response.challenges) == expected_count, (
        f"Expected {expected_count} challenges, got {len(response.challenges)}"
    )


@then("a stats request {request:StatsRequest} returns no challenges")
@async_run_until_complete()
async def step_stats_returns_empty(
    _context: Context,
    request: ChallengeStatisticsApi.GetUserChallengeStats.Request,
):
    async with grpc.aio.insecure_channel(GRPC_TARGET) as channel:
        stub = ChallengeStatisticsEndpointsStub(channel)
        response = await stub.GetUserChallengeStats(request)

    assert len(response.challenges) == 0, f"Expected no challenges, got {len(response.challenges)}"


@then("a stats request {request:StatsRequest} fails with {expected:GRpcStatus}")
@async_run_until_complete()
async def step_stats_fails(
    _context: Context,
    request: ChallengeStatisticsApi.GetUserChallengeStats.Request,
    expected: grpc.StatusCode,
):
    async with grpc.aio.insecure_channel(GRPC_TARGET) as channel:
        stub = ChallengeStatisticsEndpointsStub(channel)
        try:
            response = await stub.GetUserChallengeStats(request)
        except grpc.aio.AioRpcError as error:
            assert error.code() == expected, f"Expected {expected}, got {error.code()}"
        else:
            raise AssertionError(f"Expected {expected}, got response: {response}")
