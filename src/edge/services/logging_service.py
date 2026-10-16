import logging
import sys
from logging.handlers import RotatingFileHandler
from pathlib import Path


class LoggingService:
    def __init__(self, settings: dict = {}):
        self.settings = settings

    def configure(self):
        log_level = self.settings.get("log_level", "INFO").upper()
        log_file = self.settings.get("log_file", "var/log/edge.log")
        max_bytes = self.settings.get("max_bytes", 10 * 1024 * 1024)
        backup_count = self.settings.get("backup_count", 5)

        log_path = Path(log_file)
        log_path.parent.mkdir(parents=True, exist_ok=True)

        formatter = logging.Formatter(
            "%(asctime)s - %(name)s - %(levelname)s - %(message)s",
            "%Y-%m-%d %H:%M:%S",
        )

        console = logging.StreamHandler(sys.stdout)
        console.setFormatter(formatter)

        file = RotatingFileHandler(
            log_path,
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding="utf-8",
        )
        file.setFormatter(formatter)

        root = logging.getLogger()
        root.setLevel(log_level)
        root.handlers.clear()
        root.addHandler(console)
        root.addHandler(file)

    def get_logger(self, name: str) -> logging.Logger:
        return logging.getLogger(name)