from pathlib import Path

import yaml

PROJECT_ROOT = Path(__file__).parent.parent.parent

with open(PROJECT_ROOT / "configuration-behave.yaml") as f:
    _config = yaml.safe_load(f)

GRPC_TARGET = f"localhost:{_config['server']['grpc']['port']}"
KAFKA_BOOTSTRAP_SERVERS = _config["kafka"]["bootstrap_servers"]
KAFKA_TOPIC = _config["kafka"]["topics"][0]
DB_URL = _config["database"]["postgres"]["sqlalchemy_url"]
