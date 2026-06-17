import json
import logging

logger = logging.getLogger(__name__)


class JsonValueDeserializer:
    def __call__(self, value: bytes) -> dict | None:
        try:
            return json.loads(value)
        except Exception as e:
            logger.warning(f"Failed to deserialize message, skipping. Error={e}")
            return None


VALUE_DESERIALIZER = JsonValueDeserializer()
