import logging
from enum import StrEnum
from pathlib import Path

import dotenv
from pydantic_settings import BaseSettings, SettingsConfigDict

logger = logging.getLogger(__name__)


class ConfigurationProvider(StrEnum):
    LOCAL = "LOCAL"
    AWS_SECRETS_MANAGER = "AWS_SECRETS_MANAGER"


class Environment(BaseSettings):
    configuration_provider: ConfigurationProvider
    aws_secrets_manager_secret_key: str | None = None
    aws_secrets_manager_region: str | None = None
    configuration_file: str | None = None
    model_config = SettingsConfigDict(env_prefix="LOORA__")


def load_environment(
    project_root: Path,
    name: str,
) -> Environment:
    dotenv_file = project_root / f".env.{name}"
    logger.info(f"Loading environment file '{dotenv_file}'")
    dotenv.load_dotenv(dotenv_file)
    return Environment()
