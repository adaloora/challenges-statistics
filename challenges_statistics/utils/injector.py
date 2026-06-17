import logging
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager

from injector import Injector

logger = logging.getLogger(__name__)


@asynccontextmanager
async def async_resource[T](self, fn: Callable[..., AsyncGenerator[T, None]]) -> AsyncGenerator[T, None]:
    generator: AsyncGenerator[T, None] = self.call_with_injection(fn)
    try:
        yield await anext(generator)
    finally:
        await generator.aclose()


Injector.async_resource = async_resource
