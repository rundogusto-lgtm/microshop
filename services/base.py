"""Общие настройки и вспомогательные функции для всех микросервисов."""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path
from typing import Any

import uvicorn

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.environ.get("MICROSHOP_DATA_DIR", ROOT / "data"))

# Порты сервисов
BROKER_PORT = 8100
CATALOG_PORT = 8101
ORDERS_PORT = 8102
WAREHOUSE_PORT = 8103
NOTIFICATIONS_PORT = 8104
PANEL_PORT = 8080

# Адреса сервисов
BROKER_URL = os.environ.get("BROKER_URL", f"http://127.0.0.1:{BROKER_PORT}")
CATALOG_URL = os.environ.get("CATALOG_URL", f"http://127.0.0.1:{CATALOG_PORT}")
ORDERS_URL = os.environ.get("ORDERS_URL", f"http://127.0.0.1:{ORDERS_PORT}")
WAREHOUSE_URL = os.environ.get("WAREHOUSE_URL", f"http://127.0.0.1:{WAREHOUSE_PORT}")
NOTIFICATIONS_URL = os.environ.get("NOTIFICATIONS_URL", f"http://127.0.0.1:{NOTIFICATIONS_PORT}")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    datefmt="%H:%M:%S",
    stream=sys.stdout,
)
# httpx пишет каждый HTTP-запрос на уровне INFO — приглушаем, чтобы не засорять логи опросом брокера
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)


def data_path(filename: str) -> Path:
    """Путь к файлу базы данных сервиса (у каждого сервиса своя БД)."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    return DATA_DIR / filename


def serve(app, port: int) -> None:
    """Запуск ASGI-приложения на локальном порту (логи сервиса пишутся в общий root-logger)."""
    uvicorn.run(app, host="127.0.0.1", port=port, log_config=None, access_log=False)


def health_payload(service: str, port: int, consumer=None, **extra: Any) -> dict[str, Any]:
    return {
        "service": service,
        "status": "ok",
        "port": port,
        "consumer": consumer.status if consumer is not None else None,
        **extra,
    }
