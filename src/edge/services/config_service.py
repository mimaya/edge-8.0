import logging
import tomllib
from pathlib import Path
from typing import Any
import tomli_w

logger = logging.getLogger(__name__)

class ConfigService:
    def __init__(self):
        self.config_path: Path | None = None
        self._config: dict = {}

    def load(self, file_path: str = "var/config/edge.toml") -> None:
        self.config_path = Path(file_path)
        # Ensure the directory path exists before trying to read/write
        self.config_path.parent.mkdir(parents=True, exist_ok=True)
        
        if not self.config_path.exists():
            logger.warning("Configuration file not found, initializing empty config: %s", self.config_path)
            self._config = {}
            return

        with self.config_path.open("rb") as file:
            self._config = tomllib.load(file)
        logger.info("Configuration loaded: %s", self.config_path)

    def get(self, key: str, default: Any = None) -> Any:
        """
        Retrieves a nested configuration value using a dot-notated string key.
        Returns the specified default value if the key does not exist.
        """
        value = self._config
        for part in key.split("."):
            if not isinstance(value, dict) or part not in value:
                return default
            value = value[part]
        return value

    def set(self, key: str, value: Any) -> None:
        if not key:
            raise ValueError("Configuration key cannot be empty")

        parts = key.split(".")
        config = self._config

        for part in parts[:-1]:
            if part not in config:
                config[part] = {}
            elif not isinstance(config[part], dict):
                raise ValueError(f"'{part}' is not a configuration group")
            config = config[part]

        config[parts[-1]] = value
        self._save()

    def _save(self) -> None:
        if self.config_path is None:
            raise RuntimeError("Configuration has not been loaded. Call load() before modification.")
        with self.config_path.open("wb") as file:
            tomli_w.dump(self._config, file)

    def all(self) -> dict:
        return self._config
