"""настройка логирования сервиса

пишем в stdout в простом текстовом формате, чтобы логи удобно собирались через
systemd/journald в продакшене
"""

from __future__ import annotations

import logging
import sys


def setup_logging(level: str = "INFO") -> None:
    """настраивает корневой логгер. level, строка вида "INFO"/"DEBUG"."""
    numeric = getattr(logging, level.upper(), logging.INFO)
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(
        logging.Formatter(
            fmt="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
    )
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(numeric)

    # httpx/httpcore по умолчанию пишут в лог каждый запрос на уровне INFO, это лишние записи, поэтому понижаем их до предупреждений (WARNING)
    # оставляем только их предупреждения и ошибки
    for noisy in ("httpx", "httpcore"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
