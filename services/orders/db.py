"""Хранилище сервиса заказов (собственная БД orders.db)."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from typing import Any

from services.base import data_path

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    customer   TEXT NOT NULL,
    items      TEXT NOT NULL,
    total      REAL NOT NULL,
    status     TEXT NOT NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    history    TEXT NOT NULL
);
"""


def _row_to_order(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": row["id"],
        "customer": row["customer"],
        "items": json.loads(row["items"]),
        "total": row["total"],
        "status": row["status"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
        "history": json.loads(row["history"]),
    }


class OrdersDB:
    def __init__(self, path: str | None = None):
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(path or data_path("orders.db")), check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.executescript(SCHEMA)

    def create(self, customer: str, items: list[dict[str, Any]], total: float) -> dict[str, Any]:
        now = time.time()
        history = [{"status": "new", "ts": now, "comment": "Заказ создан и передан в обработку"}]
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO orders (customer, items, total, status, created_at, updated_at, history) "
                "VALUES (?, ?, ?, 'new', ?, ?, ?)",
                (customer, json.dumps(items, ensure_ascii=False), total, now, now, json.dumps(history, ensure_ascii=False)),
            )
            return self.get(int(cur.lastrowid))  # type: ignore[return-value]

    def get(self, order_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
            return _row_to_order(row) if row else None

    def list(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM orders ORDER BY id DESC").fetchall()
            return [_row_to_order(r) for r in rows]

    def delete(self, order_id: int) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM orders WHERE id = ?", (order_id,))

    def update_status(
        self,
        order_id: int,
        new_status: str,
        comment: str,
        allowed_from: set[str],
    ) -> tuple[str, dict[str, Any] | None]:
        """Меняет статус заказа по событию.

        Возвращает:
            ("not_found", None)  — заказа нет;
            ("duplicate", order) — статус уже такой (повторная доставка) — ничего не меняем;
            ("ignored", order)   — переход недопустим из текущего статуса;
            ("updated", order)   — статус изменён.
        """
        now = time.time()
        with self._lock:
            order = self.get(order_id)
            if order is None:
                return "not_found", None
            if order["status"] == new_status:
                return "duplicate", order
            if order["status"] not in allowed_from:
                return "ignored", order
            history = order["history"]
            history.append({"status": new_status, "ts": now, "comment": comment})
            self._conn.execute(
                "UPDATE orders SET status = ?, updated_at = ?, history = ? WHERE id = ?",
                (new_status, now, json.dumps(history, ensure_ascii=False), order_id),
            )
            return "updated", self.get(order_id)
