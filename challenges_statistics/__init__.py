import logging.config
import os
from os.path import exists
from pathlib import Path

from ruamel.yaml import YAML
from toolz import first

__PARENTS = Path(__file__).parents
__PACKAGES = filter(lambda p: exists(p / "pyproject.toml"), __PARENTS)
PROJECT_ROOT = first(__PACKAGES)

__log_config_file = os.environ.get("LOORA__LOG_CONFIG_FILE", "logging.yaml")
LOG_CONFIG = YAML(typ="safe", pure=True).load((PROJECT_ROOT / __log_config_file).read_text())

logging.config.dictConfig(LOG_CONFIG)
