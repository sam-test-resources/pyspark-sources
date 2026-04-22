from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timezone


class JsonFormatter(logging.Formatter):
    """Formats log records as single-line JSON including any extra fields."""

    def __init__(self, job_name: str, run_id: str) -> None:
        super().__init__()
        self._job_name = job_name
        self._run_id = run_id
        # Fields that are standard LogRecord attributes — skip them when
        # collecting extra keys so we don't double-emit them.
        self._reserved = frozenset(logging.LogRecord(
            "", 0, "", 0, "", (), None
        ).__dict__.keys()) | {"message", "asctime"}

    def format(self, record: logging.LogRecord) -> str:
        record.message = record.getMessage()
        payload: dict = {
            "timestamp": datetime.fromtimestamp(
                record.created, tz=timezone.utc
            ).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "job_name": self._job_name,
            "run_id": self._run_id,
            "message": record.message,
        }
        # Merge any extra={} fields the caller passed in.
        for key, value in record.__dict__.items():
            if key not in self._reserved and not key.startswith("_"):
                payload[key] = value
        if record.exc_info:
            payload["exc_info"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def get_logger(name: str, *, job_name: str, run_id: str) -> logging.Logger:
    """Return a logger that emits structured JSON to stdout."""
    logger = logging.getLogger(name)
    # Avoid adding duplicate handlers if called multiple times in the same process.
    if not any(isinstance(h, logging.StreamHandler) for h in logger.handlers):
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonFormatter(job_name=job_name, run_id=run_id))
        logger.addHandler(handler)
    logger.setLevel(logging.DEBUG)
    # Prevent double-logging when a root logger is also configured.
    logger.propagate = False
    return logger
