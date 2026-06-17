import logging


class ContextLogger(logging.LoggerAdapter):
    def __init__(self, logger: logging.Logger, user_id: str | None = None, lesson_id: str | None = None):
        extra = {}
        if user_id:
            extra["user_id"] = user_id
        if lesson_id:
            extra["lesson_id"] = lesson_id
        super().__init__(logger, extra)


def create_context_logger(
    base_logger: logging.Logger, user_id: str | None = None, lesson_id: str | None = None
) -> ContextLogger:
    return ContextLogger(base_logger, user_id, lesson_id)
