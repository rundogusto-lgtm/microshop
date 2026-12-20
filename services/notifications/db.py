"""Хранилище сервиса уведомлений (собственная БД notifications.db)."""

from __future__ import annotations

import sqlite3
import threading
import time
from typing import Any

from services.base import data_path

SCHEMA = """
CREATE TABLE IF NOT EXISTS notifications (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id   INTEGER NOT NULL,
    customer   TEXT NOT NULL,
    event      TEXT NOT NULL,
    message    TEXT NOT NULL,
    created_at REAL NOT NULL,
    UNIQUE(order_id, event)
);
"""


class NotificationsDB:
    def __init__(self, path: str | None = None):
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(path or data_path("notifications.db")), check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.executescript(SCHEMA)

    def add(self, order_id: int, customer: str, event: str, message: str) -> bool:
        """Добавляет уведомление; повторная доставка того же события игнорируется."""
        with self._lock:
            cur = self._conn.execute(
                "INSERT OR IGNORE INTO notifications (order_id, customer, event, message, created_at) VALUES (?, ?, ?, ?, ?)",
                (order_id, customer, event, message, time.time()),
            )
            return cur.rowcount > 0

    def list(self, limit: int = 200) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM notifications ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(r) for r in rows]
