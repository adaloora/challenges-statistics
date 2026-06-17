import boto3
import yaml
from pydantic import BaseModel, PositiveInt

from challenges_statistics import PROJECT_ROOT
from challenges_statistics.environment import ConfigurationProvider, Environment


class ApplicationConfiguration(BaseModel):
    class Server(BaseModel):
        class Uvicorn(BaseModel):
            host: str
            port: PositiveInt

        class Grpc(BaseModel):
            host: str
            port: PositiveInt

        uvicorn: Uvicorn
        grpc: Grpc

    class Kafka(BaseModel):
        bootstrap_servers: str
        group_id: str
        topics: list[str]
        max_poll_records: PositiveInt
        timeout_ms: PositiveInt
        poll_interval_ms: PositiveInt
        max_poll_interval_ms: PositiveInt
        auto_offset_reset: str
        fetch_min_bytes: PositiveInt

    class Database(BaseModel):
        class Postgres(BaseModel):
            class ConnectionPool(BaseModel):
                size: PositiveInt
                overflow: PositiveInt
                validation: bool

            sqlalchemy_url: str
            connection_pool: ConnectionPool
            echo_queries: bool = False

        postgres: Postgres

    server: Server
    kafka: Kafka
    database: Database


def load_configuration(environment: Environment) -> ApplicationConfiguration:
    match provider := environment.configuration_provider:
        case ConfigurationProvider.LOCAL:
            return __load_configuration_from_yaml_file(environment)
        case ConfigurationProvider.AWS_SECRETS_MANAGER:
            return __load_configuration_from_secrets_manager(environment)
        case _:
            raise ValueError(f"Unknown configuration provider: {provider}")


def __load_configuration_from_secrets_manager(environment: Environment) -> ApplicationConfiguration:
    session = boto3.session.Session()
    client = session.client(service_name="secretsmanager", region_name=environment.aws_secrets_manager_region)
    response = client.get_secret_value(SecretId=environment.aws_secrets_manager_secret_key)
    return ApplicationConfiguration.model_validate_json(response["SecretString"])


def __load_configuration_from_yaml_file(environment: Environment) -> ApplicationConfiguration:
    if not environment.configuration_file:
        raise ValueError("configuration_file is required when using ConfigurationProvider.LOCAL")
    with open(PROJECT_ROOT / environment.configuration_file) as f:
        return ApplicationConfiguration.model_validate(yaml.safe_load(f))
