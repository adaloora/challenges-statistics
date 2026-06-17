import json
import logging

from aiokafka import AIOKafkaProducer

logger = logging.getLogger(__name__)


class TestKafkaProducer:
    def __init__(self, bootstrap_servers: str):
        self._bootstrap_servers = bootstrap_servers
        self._producer: AIOKafkaProducer | None = None

    async def start(self):
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
        )
        await self._producer.start()
        logger.info("Test Kafka producer started")

    async def stop(self):
        if self._producer:
            await self._producer.stop()
            logger.info("Test Kafka producer stopped")

    async def send_message(self, topic: str, message: dict, key: str | None = None) -> None:
        await self._producer.send(topic, value=message, key=key)
        await self._producer.flush()

    async def send_messages(self, topic: str, messages: list[dict]) -> None:
        for message in messages:
            await self._producer.send(topic, value=message)
        await self._producer.flush()
