"""Where the application's own log lines go (fix-notification-trust D8)."""
from __future__ import annotations

import logging

APPLICATION_LOGGERS = ("app", "api")
LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"


def configure_logging() -> None:
    """Send INFO and above from the application's loggers to stderr, once.

    Uvicorn configures only its own loggers, so without this every application INFO line is dropped. The root
    logger stays as it is, because third-party INFO lines can hold request URLs.
    """
    for name in APPLICATION_LOGGERS:
        logger = logging.getLogger(name)
        logger.setLevel(logging.INFO)
        if logger.hasHandlers():
            continue
        handler = logging.StreamHandler()
        handler.setFormatter(logging.Formatter(LOG_FORMAT))
        logger.addHandler(handler)
