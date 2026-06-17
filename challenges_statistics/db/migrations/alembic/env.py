import asyncio
import os
from logging.config import fileConfig

from alembic import context
from sqlalchemy import pool
from sqlalchemy.ext.asyncio import create_async_engine

from challenges_statistics import PROJECT_ROOT
from challenges_statistics.configuration import load_configuration
from challenges_statistics.db.codegen.sqlalchemy.models.challenge_events import Base
from challenges_statistics.environment import load_environment

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata


def get_configuration():
    if not (loora_application_environment := os.getenv("LOORA__ENV")):
        raise ValueError("LOORA__ENV environment variable is not set, cannot run migrations")
    environment = load_environment(PROJECT_ROOT, loora_application_environment)
    return load_configuration(environment)


config.set_main_option(
    "sqlalchemy.url",
    get_configuration().database.postgres.sqlalchemy_url,
)


def run_migrations_offline() -> None:
    url = config.get_main_option("sqlalchemy.url")
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        include_schemas=True,
    )

    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    async def run_async_migrations():
        connectable = create_async_engine(
            get_configuration().database.postgres.sqlalchemy_url,
            poolclass=pool.NullPool,
        )

        async with connectable.connect() as connection:
            await connection.run_sync(do_run_migrations)

        await connectable.dispose()

    def do_run_migrations(connection):
        context.configure(connection=connection, target_metadata=target_metadata, include_schemas=True)

        with context.begin_transaction():
            context.run_migrations()

    asyncio.run(run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
