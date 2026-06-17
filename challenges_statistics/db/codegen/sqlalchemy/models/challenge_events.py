import enum
import uuid

from loora.common.types.protobuf.challenges_pb2 import ChallengeLevel, ChallengeStage
from sqlalchemy import Boolean, Column, DateTime, Enum, String, text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    pass


class UserLevel(str, enum.Enum):
    beginner = "beginner"
    intermediate = "intermediate"
    advanced = "advanced"


class UserStage(str, enum.Enum):
    warmup = "warmup"
    core = "core"
    stretch = "stretch"


user_level_enum = Enum(UserLevel, name="user_level_enum", schema="challenges", create_constraint=True)
user_stage_enum = Enum(UserStage, name="user_stage_enum", schema="challenges", create_constraint=True)


PROTO_LEVEL_MAP: dict[int, UserLevel] = {
    ChallengeLevel.CHALLENGE_LEVEL_BEGINNER: UserLevel.beginner,
    ChallengeLevel.CHALLENGE_LEVEL_INTERMEDIATE: UserLevel.intermediate,
    ChallengeLevel.CHALLENGE_LEVEL_ADVANCED: UserLevel.advanced,
}

PROTO_STAGE_MAP: dict[int, UserStage] = {
    ChallengeStage.CHALLENGE_STAGE_WARMUP: UserStage.warmup,
    ChallengeStage.CHALLENGE_STAGE_CORE: UserStage.core,
    ChallengeStage.CHALLENGE_STAGE_STRETCH: UserStage.stretch,
}

STR_LEVEL_MAP: dict[str, UserLevel] = {
    "CHALLENGE_LEVEL_BEGINNER": UserLevel.beginner,
    "CHALLENGE_LEVEL_INTERMEDIATE": UserLevel.intermediate,
    "CHALLENGE_LEVEL_ADVANCED": UserLevel.advanced,
}

STR_STAGE_MAP: dict[str, UserStage] = {
    "CHALLENGE_STAGE_WARMUP": UserStage.warmup,
    "CHALLENGE_STAGE_CORE": UserStage.core,
    "CHALLENGE_STAGE_STRETCH": UserStage.stretch,
}


def resolve_level(raw_level: int | str) -> UserLevel | None:
    if isinstance(raw_level, int):
        return PROTO_LEVEL_MAP.get(raw_level)
    return STR_LEVEL_MAP.get(raw_level)


def resolve_stage(raw_stage: int | str) -> UserStage | None:
    if isinstance(raw_stage, int):
        return PROTO_STAGE_MAP.get(raw_stage)
    return STR_STAGE_MAP.get(raw_stage)


class ChallengeEvent(Base):
    __tablename__ = "challenge_events"
    __table_args__ = {"schema": "challenges"}

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4, server_default=text("gen_random_uuid()"))
    user_id = Column(String(255), nullable=False)
    user_level = Column(user_level_enum, nullable=False)
    user_stage = Column(user_stage_enum, nullable=False)
    challenge_id = Column(String(255), nullable=False)
    business_id = Column(String(255), nullable=True)
    detected = Column(Boolean, nullable=False)
    timestamp = Column(DateTime(timezone=True), nullable=False, primary_key=True)
    lesson_id = Column(String(255), nullable=False)
