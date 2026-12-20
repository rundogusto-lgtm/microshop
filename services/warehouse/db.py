"""Хранилище сервиса склада (собственная БД warehouse.db)."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from typing import Any

from services.base import data_path

SCHEMA = """
CREATE TABLE IF NOT EXISTS stock (
    product_id     INTEGER PRIMARY KEY,
    name           TEXT NOT NULL,
    available      INTEGER NOT NULL DEFAULT 0,
    reserved       INTEGER NOT NULL DEFAULT 0,
    total_received INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS tasks (
    order_id   INTEGER PRIMARY KEY,
    customer   TEXT NOT NULL,
    items      TEXT NOT NULL,
    total      REAL NOT NULL DEFAULT 0,
    status     TEXT NOT NULL,
    created_at REAL NOT NULL,
    shipped_at REAL
);
"""


class WarehouseError(Exception):
    def __init__(self, message: str, status_code: int = 409):
        super().__init__(message)
        self.status_code = status_code


def _row_to_task(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "order_id": row["order_id"],
        "customer": row["customer"],
        "items": json.loads(row["items"]),
        "total": row["total"],
        "status": row["status"],
        "created_at": row["created_at"],
        "shipped_at": row["shipped_at"],
    }


class WarehouseDB:
    def __init__(self, path: str | None = None):
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(path or data_path("warehouse.db")), check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.executescript(SCHEMA)

    # ------------------------------------------------------------- остатки
    def ensure_product(self, product_id: int, name: str, initial_stock: int) -> bool:
        """Создаёт карточку остатка по событию product.created. Повтор игнорируется (идемпотентность)."""
        with self._lock:
            cur = self._conn.execute(
                "INSERT OR IGNORE INTO stock (product_id, name, available, reserved, total_received) VALUES (?, ?, ?, 0, ?)",
                (product_id, name, initial_stock, initial_stock),
            )
            return cur.rowcount > 0

    def update_name(self, product_id: int, name: str) -> None:
        with self._lock:
            self._conn.execute("UPDATE stock SET name = ? WHERE product_id = ?", (name, product_id))

    def restock(self, product_id: int, qty: int) -> None:
        with self._lock:
            cur = self._conn.execute(
                "UPDATE stock SET available = available + ?, total_received = total_received + ? WHERE product_id = ?",
                (qty, qty, product_id),
            )
            if cur.rowcount == 0:
                raise WarehouseError(f"Товар {product_id} отсутствует на складе — пополнение невозможно", 404)

    def list_stock(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM stock ORDER BY product_id").fetchall()
            return [dict(r) for r in rows]

    # ------------------------------------------------------------- заказы
    def reserve(self, order_id: int, customer: str, items: list[dict[str, Any]], total: float):
        """Пытается зарезервировать товары под заказ.

        Возвращает кортеж:
            ("duplicate", None)            — заказ уже обрабатывался (повторная доставка);
            ("rejected", unavailable)      — не хватает товара, список позиций;
            ("reserved", None)             — товар зарезервирован, создана задача на сборку.
        """
        with self._lock:
            existing = self._conn.execute("SELECT 1 FROM tasks WHERE order_id = ?", (order_id,)).fetchone()
            if existing:
                return "duplicate", None

            self._conn.execute("BEGIN IMMEDIATE")
            try:
                unavailable: list[dict[str, Any]] = []
                rows: list[tuple[int, int]] = []
                for item in items:
                    product_id = int(item["product_id"])
                    qty = int(item["qty"])
                    row = self._conn.execute("SELECT name, available FROM stock WHERE product_id = ?", (product_id,)).fetchone()
                    if row is None:
                        raise WarehouseError(f"Товар {product_id} отсутствует на складе", 422)
                    rows.append((product_id, qty))
                    if row["available"] < qty:
                        unavailable.append({
                            "product_id": product_id,
                            "name": row["name"],
                            "need": qty,
                            "available": row["available"],
                        })

                if unavailable:
                    self._conn.execute("COMMIT")
                    return "rejected", unavailable

                for product_id, qty in rows:
                    self._conn.execute(
                        "UPDATE stock SET available = available - ?, reserved = reserved + ? WHERE product_id = ?",
                        (qty, qty, product_id),
                    )
                self._conn.execute(
                    "INSERT INTO tasks (order_id, customer, items, total, status, created_at) VALUES (?, ?, ?, ?, 'awaiting', ?)",
                    (order_id, customer, json.dumps(items, ensure_ascii=False), total, time.time()),
                )
                self._conn.execute("COMMIT")
                return "reserved", None
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def list_tasks(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM tasks ORDER BY created_at DESC").fetchall()
            return [_row_to_task(r) for r in rows]

    def get_task(self, order_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM tasks WHERE order_id = ?", (order_id,)).fetchone()
            return _row_to_task(row) if row else None

    def ship(self, order_id: int) -> dict[str, Any]:
        """Передаёт собранный заказ в доставку и списывает зарезервированный товар."""
        now = time.time()
        with self._lock:
            task = self.get_task(order_id)
            if task is None:
                raise WarehouseError(f"Заказ №{order_id} не найден на складе", 404)
            if task["status"] != "awaiting":
                raise WarehouseError(f"Заказ №{order_id} уже передан в доставку", 409)
            for item in task["items"]:
                self._conn.execute(
                    "UPDATE stock SET reserved = MAX(reserved - ?, 0) WHERE product_id = ?",
                    (int(item["qty"]), int(item["product_id"])),
                )
            self._conn.execute("UPDATE tasks SET status = 'shipped', shipped_at = ? WHERE order_id = ?", (now, order_id))
            return self.get_task(order_id)  # type: ignore[return-value]
