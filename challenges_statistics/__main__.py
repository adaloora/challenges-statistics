import argparse
import asyncio
import logging
from argparse import Namespace

import uvicorn
from fastapi import FastAPI
from injector import Injector

from challenges_statistics import PROJECT_ROOT
from challenges_statistics.__module__ import ServiceModule
from challenges_statistics.configuration import ApplicationConfiguration
from challenges_statistics.environment import load_environment
from challenges_statistics.routers.healthz import router as healthz_router
from challenges_statistics.routers.metrics import router as metrics_router
from challenges_statistics.utils.injector import async_resource

__logger = logging.getLogger(__name__)


def __parse_arguments() -> Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--environment", help=".env environment file pointer", required=True)
    return parser.parse_args()


args = __parse_arguments()
environment = load_environment(PROJECT_ROOT, args.environment)
module = ServiceModule(environment)
injector = Injector([module])
configuration = injector.get(ApplicationConfiguration)


async def __message_consumer():
    async with (
        async_resource(injector, module.challenge_statistics_consumer) as consumer,
    ):
        __logger.info("Challenge statistics event consumer bootstrapped successfully")
        await consumer.wait_for_consumer_task()


async def __grpc_server():
    async with (
        async_resource(injector, module.grpc_server) as server,
    ):
        __logger.info("gRPC server bootstrapped successfully")
        await server.wait()


app = FastAPI()
app.include_router(healthz_router)
app.include_router(metrics_router)


async def main():
    uvicorn_config = uvicorn.Config(
        app=app,
        host=str(configuration.server.uvicorn.host),
        port=int(configuration.server.uvicorn.port),
        log_config=None,
        access_log=False,
        loop="asyncio",
        workers=1,
    )

    uvicorn_server = uvicorn.Server(config=uvicorn_config)

    tasks = [
        asyncio.create_task(__message_consumer()),
        asyncio.create_task(__grpc_server()),
        asyncio.create_task(uvicorn_server.serve()),
    ]

    try:
        done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            if task.exception() is not None:
                raise task.exception()
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


if __name__ == "__main__":
    asyncio.run(main())
