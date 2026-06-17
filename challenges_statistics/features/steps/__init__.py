import parse
from behave import register_type
from google.protobuf import json_format
from grpc import StatusCode
from loora.challenges_statistics.api.protobuf.challenge_selection_pb2 import ChallengeStatisticsApi


@parse.with_pattern(r"\{.*\}")
def parse_stats_request(text: str) -> ChallengeStatisticsApi.GetUserChallengeStats.Request:
    return json_format.Parse(text, ChallengeStatisticsApi.GetUserChallengeStats.Request())


@parse.with_pattern(r"INVALID_ARGUMENT|INTERNAL|NOT_FOUND|UNKNOWN")
def parse_grpc_status(status: str) -> StatusCode:
    return StatusCode[status]


@parse.with_pattern(r"\d+\.?\d*")
def parse_number(text: str) -> float:
    return float(text)


register_type(StatsRequest=parse_stats_request)
register_type(GRpcStatus=parse_grpc_status)
register_type(f=parse_number)
