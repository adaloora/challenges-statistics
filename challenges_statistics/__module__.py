import logging
from collections.abc import AsyncGenerator

from aiokafka import AIOKafkaConsumer
from grpc_health.v1.health_pb2_grpc import add_HealthServicer_to_server
from injector import Binder, Module, multiprovider, provider, singleton
from loora.challenges_statistics.api.protobuf.challenges_statistics_api_pb2_grpc import (
    add_ChallengeStatisticsEndpointsServicer_to_server,
)
from loora_grpc import GRpcApiAssociationFunction, GRpcServer, Health
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from challenges_statistics.api.challenge_selection import ChallengeStatisticsServicer
from challenges_statistics.configuration import ApplicationConfiguration, load_configuration
from challenges_statistics.core.consumer import ChallengeStatisticsConsumer
from challenges_statistics.core.event_processor import EventProcessor
from challenges_statistics.dal.challenge_events_dao import ChallengeEventsDAO
from challenges_statistics.environment import Environment
from challenges_statistics.utils.kafka import VALUE_DESERIALIZER

_logger = logging.getLogger(__name__)


class ServiceModule(Module):
    def __init__(self, environment: Environment):
        self._environment = environment

    def configure(self, binder: Binder) -> None:
        super().configure(binder)

    @singleton
    @provider
    def configuration(self) -> ApplicationConfiguration:
        return load_configuration(self._environment)

    @singleton
    @provider
    def kafka_settings(self, configuration: ApplicationConfiguration) -> ApplicationConfiguration.Kafka:
        return configuration.kafka

    @singleton
    @provider
    def postgres_engine(self, settings: ApplicationConfiguration) -> AsyncEngine:
        postgres_config = settings.database.postgres
        return create_async_engine(
            url=postgres_config.sqlalchemy_url,
            pool_size=postgres_config.connection_pool.size,
            max_overflow=postgres_config.connection_pool.overflow,
            pool_pre_ping=postgres_config.connection_pool.validation,
            echo=postgres_config.echo_queries,
        )

    @singleton
    @provider
    def challenge_events_dao(self, engine: AsyncEngine) -> ChallengeEventsDAO:
        return ChallengeEventsDAO(engine)

    @singleton
    @provider
    def event_processor(self, dao: ChallengeEventsDAO) -> EventProcessor:
        return EventProcessor(dao)

    @singleton
    @multiprovider
    def api_association_fn(
        self,
        events_dao: ChallengeEventsDAO,
    ) -> list[GRpcApiAssociationFunction]:
        challenge_statistics = ChallengeStatisticsServicer(events_dao)
        health = Health()
        return [
            lambda server: add_ChallengeStatisticsEndpointsServicer_to_server(challenge_statistics, server),
            lambda server: add_HealthServicer_to_server(health, server),
        ]

    @provider
    @singleton
    async def grpc_server(
        self,
        configuration: ApplicationConfiguration,
        api_association_fn: list[GRpcApiAssociationFunction],
    ) -> AsyncGenerator[GRpcServer]:
        grpc_config = configuration.server.grpc
        binding_target = f"{grpc_config.host}:{grpc_config.port}"
        _logger.info(f"Creating gRPC server on {binding_target}")
        async with GRpcServer(binding_target, api_association_fn) as server:
            yield server

    @singleton
    @provider
    def aio_kafka_consumer(
        self,
        configuration: ApplicationConfiguration.Kafka,
    ) -> AIOKafkaConsumer:
        return AIOKafkaConsumer(
            *configuration.topics,
            bootstrap_servers=configuration.bootstrap_servers,
            value_deserializer=VALUE_DESERIALIZER,
            group_id=configuration.group_id,
            auto_offset_reset=configuration.auto_offset_reset,
            enable_auto_commit=False,
            max_poll_records=configuration.max_poll_records,
            max_poll_interval_ms=configuration.max_poll_interval_ms,
            fetch_min_bytes=configuration.fetch_min_bytes,
        )

    @provider
    async def challenge_statistics_consumer(
        self,
        configuration: ApplicationConfiguration.Kafka,
        aiokafka_consumer: AIOKafkaConsumer,
        event_processor: EventProcessor,
    ) -> AsyncGenerator[ChallengeStatisticsConsumer]:
        async with (
            ChallengeStatisticsConsumer(
                topics=configuration.topics,
                max_poll_records=configuration.max_poll_records,
                timeout_ms=configuration.timeout_ms,
                aiokafka_consumer=aiokafka_consumer,
                event_processor=event_processor,
            ) as consumer,
        ):
            yield consumer
