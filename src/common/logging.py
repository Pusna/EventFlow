from __future__ import annotations

import logging
from typing import Any

import structlog


def get_logger(name: str) -> Any:
    if not structlog.is_configured():
        logging.basicConfig(level=logging.INFO, format="%(message)s")
        logging.getLogger("botocore").setLevel(logging.WARNING)
        structlog.configure(
            processors=[
                structlog.processors.add_log_level,
                structlog.processors.TimeStamper(fmt="iso", utc=True),
                structlog.processors.format_exc_info,
                structlog.processors.JSONRenderer(),
            ],
            logger_factory=structlog.PrintLoggerFactory(),
        )
    return structlog.get_logger(name)
