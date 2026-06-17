import asyncio
import contextlib
import logging

from aiokafka import AIOKafkaConsumer
from aiokafka.errors import (
    CommitFailedError,
    IllegalGenerationError,
    RebalanceInProgressError,
    UnknownMemberIdError,
)
from aiokafka.structs import ConsumerRecord
from pydantic import PositiveInt
from tenacity import (
    AsyncRetrying,
    before_sleep_log,
    retry_if_not_exception_type,
    stop_never,
    wait_exponential,
)

from challenges_statistics.core.event_processor import ChallengeStatisticsEvent, EventProcessor
from challenges_statistics.utils.context_logger import create_context_logger

logger = logging.getLogger(__name__)

RETRY_BACKOFF_MULTIPLIER = 2
RETRY_MIN_WAIT_SECONDS = 1
RETRY_MAX_WAIT_SECONDS = 300

CHALLENGE_STATISTICS_EVENT_TYPE = "CHALLENGE_STATISTICS"

NON_RETRIABLE_ERRORS = (
    CommitFailedError,
    RebalanceInProgressError,
    IllegalGenerationError,
    UnknownMemberIdError,
)


class ChallengeStatisticsConsumer:
    def __init__(
        self,
        topics: list[str],
        max_poll_records: PositiveInt,
        timeout_ms: PositiveInt,
        aiokafka_consumer: AIOKafkaConsumer,
        event_processor: EventProcessor,
    ):
        self._event_processor = event_processor
        self._aiokafka_consumer = aiokafka_consumer
        self._consumer_task: asyncio.Task | None = None
        self._topics = topics
        self._max_poll_records = max_poll_records
        self._timeout_ms = timeout_ms

    async def __aenter__(self):
        logger.info(f"KafkaConsumer initialized for topics: {self._topics}")
        self._aiokafka_consumer.subscribe(self._topics)
        await self._aiokafka_consumer.start()
        self._consumer_task = asyncio.create_task(self._consume())
        logger.info("Successfully started consumer")
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        logger.info("Shutting down consumer task")
        if self._consumer_task is not None:
            self._consumer_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._consumer_task

        logger.info("Stopping consumer...")
        await self._aiokafka_consumer.stop()
        logger.info("Consumer stopped")
        logger.info("Kafka consumer shutdown complete")

    async def wait_for_consumer_task(self):
        if self._consumer_task is None:
            raise RuntimeError("Consumer not started. Use within async context manager.")

        try:
            await self._consumer_task
        except asyncio.CancelledError:
            logger.info("Consumer task was cancelled")

    async def _consume(self):
        async for record in self._aiokafka_consumer:
            logger.info(f"Received message at offset {record.offset}, partition {record.partition}")
            try:
                async for attempt in AsyncRetrying(
                    stop=stop_never,
                    wait=wait_exponential(
                        multiplier=RETRY_BACKOFF_MULTIPLIER,
                        min=RETRY_MIN_WAIT_SECONDS,
                        max=RETRY_MAX_WAIT_SECONDS,
                    ),
                    retry=retry_if_not_exception_type(NON_RETRIABLE_ERRORS),
                    before_sleep=before_sleep_log(logger, logging.WARNING),
                ):
                    with attempt:
                        await self._process_record(record)
                        await self._aiokafka_consumer.commit()
                        logger.info(
                            f"Successfully processed and committed message at offset {record.offset} "
                            f"of partition {record.partition}"
                        )
            except NON_RETRIABLE_ERRORS:
                logger.warning(
                    f"Partition rebalanced while processing message at offset {record.offset} "
                    f"of partition {record.partition}, skipping — new owner will reprocess"
                )

    async def _process_record(self, record: ConsumerRecord):
        if record.value is None:
            logger.warning("Message could not be decoded, skipping")
            return

        raw: dict = record.value

        event_type = raw.get("event_type")
        if event_type != CHALLENGE_STATISTICS_EVENT_TYPE:
            logger.debug(f"Skipping non-challenge event: {event_type}")
            return

        record_logger = create_context_logger(
            logger,
            user_id=raw.get("user_id"),
            lesson_id=raw.get("lesson_id"),
        )

        try:
            event = ChallengeStatisticsEvent.model_validate(raw)
            await self._event_processor.process(event)
            record_logger.info("Challenge statistics event processed successfully")
        except Exception:
            record_logger.exception("Challenge statistics event processing failed")
            raise
