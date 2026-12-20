"""Хранилище сервиса каталога (собственная БД catalog.db)."""

from __future__ import annotations

import sqlite3
import threading
import time
from typing import Any

from services.base import data_path

SCHEMA = """
CREATE TABLE IF NOT EXISTS products (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    name        TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    price       REAL NOT NULL,
    category    TEXT NOT NULL DEFAULT 'Прочее',
    icon        TEXT NOT NULL DEFAULT '📦',
    created_at  REAL NOT NULL
);
"""


def _row_to_product(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": row["id"],
        "name": row["name"],
        "description": row["description"],
        "price": row["price"],
        "category": row["category"],
        "icon": row["icon"],
        "created_at": row["created_at"],
    }


class CatalogDB:
    def __init__(self, path: str | None = None):
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(path or data_path("catalog.db")), check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.executescript(SCHEMA)

    def count(self) -> int:
        with self._lock:
            return self._conn.execute("SELECT COUNT(*) AS c FROM products").fetchone()["c"]

    def list_products(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM products ORDER BY id").fetchall()
            return [_row_to_product(r) for r in rows]

    def get(self, product_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM products WHERE id = ?", (product_id,)).fetchone()
            return _row_to_product(row) if row else None

    def create(self, name: str, description: str, price: float, category: str, icon: str) -> dict[str, Any]:
        now = time.time()
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO products (name, description, price, category, icon, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                (name, description, price, category, icon, now),
            )
            return self.get(int(cur.lastrowid))  # type: ignore[return-value]

    def update(self, product_id: int, fields: dict[str, Any]) -> dict[str, Any] | None:
        allowed = ("name", "description", "price", "category", "icon")
        changes = {k: v for k, v in fields.items() if k in allowed and v is not None}
        with self._lock:
            if not self.get(product_id):
                return None
            if changes:
                assignments = ", ".join(f"{k} = ?" for k in changes)
                self._conn.execute(
                    f"UPDATE products SET {assignments} WHERE id = ?", (*changes.values(), product_id)
                )
            return self.get(product_id)
