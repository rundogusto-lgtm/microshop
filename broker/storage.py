"""Хранилище брокера сообщений (SQLite).

Реализует семантику очередей с подтверждениями (ack/nack), повторной
доставкой с экспоненциальной задержкой, возвратом просроченных сообщений
(visibility timeout) и мёртвой очередью (dead-letter queue).

Гарантия доставки: at-least-once (минимум один раз).
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from typing import Any

from .router import match_any

# Статусы сообщения
READY = "ready"          # ждёт доставки потребителю
UNACKED = "unacked"      # доставлено потребителю, ждём подтверждения
ACKED = "acked"          # успешно обработано
DEAD = "dead"            # исчерпаны попытки, лежит в мёртвой очереди

DLQ = "dead-letter"      # имя мёртвой очереди
DEFAULT_EXCHANGE = "shop.events"

SCHEMA = """
CREATE TABLE IF NOT EXISTS queues (
    name        TEXT PRIMARY KEY,
    bindings    TEXT NOT NULL,
    declared_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS messages (
    id             TEXT PRIMARY KEY,
    correlation_id TEXT NOT NULL,
    exchange       TEXT NOT NULL,
    routing_key    TEXT NOT NULL,
    payload        TEXT NOT NULL,
    headers        TEXT,
    publisher      TEXT,
    queue          TEXT NOT NULL,
    origin_queue   TEXT,
    status         TEXT NOT NULL,
    attempts       INTEGER NOT NULL DEFAULT 0,
    max_attempts   INTEGER NOT NULL DEFAULT 5,
    created_at     REAL NOT NULL,
    visible_at     REAL NOT NULL DEFAULT 0,
    consumer       TEXT,
    acked_at       REAL,
    error          TEXT
);
CREATE INDEX IF NOT EXISTS idx_messages_queue_status
    ON messages(queue, status, visible_at);

CREATE TABLE IF NOT EXISTS events (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    ts             REAL NOT NULL,
    event          TEXT NOT NULL,
    correlation_id TEXT,
    routing_key    TEXT,
    queue          TEXT,
    publisher      TEXT,
    consumer       TEXT,
    detail         TEXT
);
"""


class BrokerError(Exception):
    """Ошибка протокола брокера (неверный запрос или состояние сообщения)."""

    def __init__(self, message: str, status_code: int = 409):
        super().__init__(message)
        self.status_code = status_code


def _row_to_message(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": row["id"],
        "correlation_id": row["correlation_id"],
        "exchange": row["exchange"],
        "routing_key": row["routing_key"],
        "payload": json.loads(row["payload"]),
        "headers": json.loads(row["headers"]) if row["headers"] else {},
        "publisher": row["publisher"],
        "queue": row["queue"],
        "status": row["status"],
        "attempt": row["attempts"],
        "max_attempts": row["max_attempts"],
        "created_at": row["created_at"],
        "error": row["error"],
    }


class BrokerStorage:
    """Потокобезопасное хранилище брокера."""

    def __init__(self, db_path: str):
        self.db_path = str(db_path)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        # Последняя активность потребителей (только в памяти)
        self._consumers: dict[str, dict[str, float]] = {}
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.executescript(SCHEMA)

    # ------------------------------------------------------------------ утилиты
    @staticmethod
    def _now() -> float:
        return time.time()

    def _log(
        self,
        event: str,
        *,
        correlation_id: str | None = None,
        routing_key: str | None = None,
        queue: str | None = None,
        publisher: str | None = None,
        consumer: str | None = None,
        detail: str | None = None,
        ts: float | None = None,
    ) -> None:
        self._conn.execute(
            "INSERT INTO events (ts, event, correlation_id, routing_key, queue, publisher, consumer, detail) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (ts or self._now(), event, correlation_id, routing_key, queue, publisher, consumer, detail),
        )

    # ------------------------------------------------------------------ очереди
    def declare_queue(self, name: str, bindings: list[str]) -> dict[str, Any]:
        """Создаёт очередь или обновляет её привязки к обмену shop.events."""
        bindings = list(dict.fromkeys(bindings))  # убираем дубли, сохраняя порядок
        with self._lock:
            self._conn.execute(
                "INSERT INTO queues (name, bindings, declared_at) VALUES (?, ?, ?) "
                "ON CONFLICT(name) DO UPDATE SET bindings = excluded.bindings, declared_at = excluded.declared_at",
                (name, json.dumps(bindings, ensure_ascii=False), self._now()),
            )
            return {"name": name, "bindings": bindings}

    def _matching_queues(self, routing_key: str) -> list[str]:
        rows = self._conn.execute("SELECT name, bindings FROM queues ORDER BY name").fetchall()
        result = []
        for row in rows:
            if row["name"] == DLQ:
                continue
            if match_any(json.loads(row["bindings"]), routing_key):
                result.append(row["name"])
        return result

    # ------------------------------------------------------------------ публикация
    def publish(
        self,
        routing_key: str,
        payload: dict[str, Any],
        publisher: str = "unknown",
        exchange: str = DEFAULT_EXCHANGE,
        headers: dict[str, Any] | None = None,
        max_attempts: int = 5,
    ) -> dict[str, Any]:
        """Публикует событие в обмен: сообщение получает копию в каждой подходящей очереди."""
        now = self._now()
        correlation_id = uuid.uuid4().hex
        with self._lock:
            queues = self._matching_queues(routing_key)
            payload_json = json.dumps(payload, ensure_ascii=False)
            headers_json = json.dumps(headers or {}, ensure_ascii=False)
            for q in queues:
                self._conn.execute(
                    "INSERT INTO messages (id, correlation_id, exchange, routing_key, payload, headers, publisher, "
                    "queue, origin_queue, status, attempts, max_attempts, created_at, visible_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, 0)",
                    (
                        uuid.uuid4().hex, correlation_id, exchange, routing_key, payload_json,
                        headers_json, publisher, q, q, READY, max(1, int(max_attempts)), now,
                    ),
                )
            detail = (
                f"маршрутизация → {', '.join(queues)}" if queues
                else "нет подходящих очередей (сообщение не сохранено)"
            )
            self._log(
                "published",
                correlation_id=correlation_id,
                routing_key=routing_key,
                publisher=publisher,
                detail=detail,
                ts=now,
            )
            return {"correlation_id": correlation_id, "routed_to": queues}

    # ------------------------------------------------------------------ получение
    def consume(
        self,
        queue: str,
        consumer: str,
        max_messages: int = 1,
        visibility_timeout: float = 30.0,
    ) -> list[dict[str, Any]]:
        """Выдаёт потребителю до max_messages готовых сообщений и блокирует их на время обработки."""
        now = self._now()
        with self._lock:
            exists = self._conn.execute("SELECT 1 FROM queues WHERE name = ?", (queue,)).fetchone()
            if not exists and queue != DLQ:
                raise BrokerError(f"Очередь '{queue}' не объявлена", status_code=404)

            self._consumers.setdefault(queue, {})[consumer] = now
            rows = self._conn.execute(
                "SELECT * FROM messages WHERE queue = ? AND status = ? AND visible_at <= ? "
                "ORDER BY created_at, rowid LIMIT ?",
                (queue, READY, now, max(1, int(max_messages))),
            ).fetchall()
            result = []
            for row in rows:
                attempts = row["attempts"] + 1
                self._conn.execute(
                    "UPDATE messages SET status = ?, consumer = ?, visible_at = ?, attempts = ? WHERE id = ?",
                    (UNACKED, consumer, now + float(visibility_timeout), attempts, row["id"]),
                )
                self._log(
                    "delivered",
                    correlation_id=row["correlation_id"],
                    routing_key=row["routing_key"],
                    queue=queue,
                    publisher=row["publisher"],
                    consumer=consumer,
                    detail=f"попытка {attempts}/{row['max_attempts']}",
                    ts=now,
                )
                updated = self._conn.execute("SELECT * FROM messages WHERE id = ?", (row["id"],)).fetchone()
                result.append(_row_to_message(updated))
            return result

    # ------------------------------------------------------------------ подтверждение
    def ack(self, message_id: str, consumer: str) -> dict[str, Any]:
        """Подтверждает успешную обработку сообщения."""
        now = self._now()
        with self._lock:
            row = self._conn.execute("SELECT * FROM messages WHERE id = ?", (message_id,)).fetchone()
            if row is None:
                raise BrokerError("Сообщение не найдено", status_code=404)
            if row["status"] != UNACKED:
                raise BrokerError(f"Сообщение в статусе '{row['status']}', подтверждение невозможно")
            latency = max(0.0, now - row["created_at"])
            self._conn.execute(
                "UPDATE messages SET status = ?, acked_at = ?, visible_at = 0 WHERE id = ?",
                (ACKED, now, message_id),
            )
            self._log(
                "acked",
                correlation_id=row["correlation_id"],
                routing_key=row["routing_key"],
                queue=row["queue"],
                publisher=row["publisher"],
                consumer=consumer,
                detail=f"обработано за {latency:.2f} с",
                ts=now,
            )
            return {"id": message_id, "status": ACKED, "latency": round(latency, 4)}

    def nack(
        self,
        message_id: str,
        consumer: str,
        requeue: bool = True,
        error: str | None = None,
    ) -> dict[str, Any]:
        """Сообщает об ошибке обработки: повтор с задержкой или отправка в мёртвую очередь."""
        now = self._now()
        with self._lock:
            row = self._conn.execute("SELECT * FROM messages WHERE id = ?", (message_id,)).fetchone()
            if row is None:
                raise BrokerError("Сообщение не найдено", status_code=404)
            if row["status"] != UNACKED:
                raise BrokerError(f"Сообщение в статусе '{row['status']}', отклонение невозможно")

            exhausted = row["attempts"] >= row["max_attempts"] or not requeue
            if exhausted:
                attempts = row["attempts"]
                self._conn.execute(
                    "UPDATE messages SET status = ?, queue = ?, consumer = NULL, visible_at = 0, error = ? WHERE id = ?",
                    (DEAD, DLQ, error, message_id),
                )
                self._log(
                    "dead",
                    correlation_id=row["correlation_id"],
                    routing_key=row["routing_key"],
                    queue=DLQ,
                    publisher=row["publisher"],
                    consumer=consumer,
                    detail=f"попыток: {attempts}, причина: {error or 'не указана'} → в очередь {DLQ}",
                    ts=now,
                )
                return {"id": message_id, "status": DEAD, "queue": DLQ, "next_attempt_in": None}

            # Экспоненциальная задержка: 1, 2, 4, 8 ... секунд (не больше 30)
            delay = min(2 ** (row["attempts"] - 1), 30)
            self._conn.execute(
                "UPDATE messages SET status = ?, consumer = NULL, visible_at = ?, error = ? WHERE id = ?",
                (READY, now + delay, error, message_id),
            )
            self._log(
                "retried",
                correlation_id=row["correlation_id"],
                routing_key=row["routing_key"],
                queue=row["queue"],
                publisher=row["publisher"],
                consumer=consumer,
                detail=f"повтор через {delay} с (попытка {row['attempts']}/{row['max_attempts']}): {error or 'ошибка обработки'}",
                ts=now,
            )
            return {"id": message_id, "status": READY, "queue": row["queue"], "next_attempt_in": delay}

    # ------------------------------------------------------------------ обслуживание
    def reclaim_expired(self) -> int:
        """Возвращает в очередь сообщения, обработчик которых не подтвердил их вовремя."""
        now = self._now()
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM messages WHERE status = ? AND visible_at <= ?", (UNACKED, now)
            ).fetchall()
            for row in rows:
                self._conn.execute(
                    "UPDATE messages SET status = ?, consumer = NULL, visible_at = ? WHERE id = ?",
                    (READY, now, row["id"]),
                )
                self._log(
                    "redelivered",
                    correlation_id=row["correlation_id"],
                    routing_key=row["routing_key"],
                    queue=row["queue"],
                    publisher=row["publisher"],
                    consumer=row["consumer"],
                    detail="истёк таймаут обработки — сообщение возвращено в очередь",
                    ts=now,
                )
            return len(rows)

    def replay_dead(self, message_ids: list[str] | None = None) -> dict[str, Any]:
        """Возвращает сообщения из мёртвой очереди обратно в исходные очереди (сброс попыток)."""
        now = self._now()
        with self._lock:
            rows = self._conn.execute("SELECT * FROM messages WHERE status = ?", (DEAD,)).fetchall()
            replayed = []
            for row in rows:
                if message_ids is not None and row["id"] not in message_ids:
                    continue
                origin = row["origin_queue"] or row["queue"]
                self._conn.execute(
                    "UPDATE messages SET status = ?, queue = ?, attempts = 0, consumer = NULL, "
                    "visible_at = ?, error = NULL, acked_at = NULL WHERE id = ?",
                    (READY, origin, now, row["id"]),
                )
                self._log(
                    "requeued",
                    correlation_id=row["correlation_id"],
                    routing_key=row["routing_key"],
                    queue=origin,
                    publisher=row["publisher"],
                    detail=f"возвращено из {DLQ} в {origin}, счётчик попыток сброшен",
                    ts=now,
                )
                replayed.append(row["id"])
            return {"replayed": len(replayed), "message_ids": replayed}

    # ------------------------------------------------------------------ мониторинг
    def stats(self) -> dict[str, Any]:
        now = self._now()
        with self._lock:
            queues = []
            for qrow in self._conn.execute("SELECT name, bindings FROM queues ORDER BY name").fetchall():
                name = qrow["name"]
                counts = {READY: 0, UNACKED: 0, ACKED: 0, DEAD: 0}
                for r in self._conn.execute(
                    "SELECT status, COUNT(*) AS c FROM messages WHERE queue = ? GROUP BY status", (name,)
                ).fetchall():
                    counts[r["status"]] = r["c"]
                consumers = [
                    {"name": cname, "last_seen": ts, "online": (now - ts) < 5.0}
                    for cname, ts in self._consumers.get(name, {}).items()
                ]
                queues.append({
                    "name": name,
                    "bindings": json.loads(qrow["bindings"]),
                    "ready": counts[READY],
                    "unacked": counts[UNACKED],
                    "acked": counts[ACKED],
                    "dead": counts[DEAD],
                    "consumers": consumers,
                })

            totals = {k: 0 for k in ("published", "delivered", "acked", "retried", "dead", "requeued", "redelivered")}
            for r in self._conn.execute("SELECT event, COUNT(*) AS c FROM events GROUP BY event").fetchall():
                totals[r["event"]] = r["c"]

            dead_letter = []
            for row in self._conn.execute(
                "SELECT * FROM messages WHERE status = ? ORDER BY created_at DESC", (DEAD,)
            ).fetchall():
                m = _row_to_message(row)
                dead_letter.append({
                    "id": m["id"],
                    "correlation_id": m["correlation_id"],
                    "routing_key": m["routing_key"],
                    "publisher": m["publisher"],
                    "origin_queue": row["origin_queue"],
                    "attempt": m["attempt"],
                    "max_attempts": m["max_attempts"],
                    "error": m["error"],
                    "payload": m["payload"],
                    "created_at": m["created_at"],
                })
            return {"queues": queues, "totals": totals, "dead_letter": dead_letter, "ts": now}

    def events(self, after: int | None = None, limit: int = 100) -> dict[str, Any]:
        limit = max(1, min(int(limit), 500))
        with self._lock:
            if after is None:
                rows = self._conn.execute(
                    "SELECT * FROM events ORDER BY id DESC LIMIT ?", (limit,)
                ).fetchall()[::-1]
                max_id = self._conn.execute("SELECT COALESCE(MAX(id), 0) AS m FROM events").fetchone()["m"]
            else:
                rows = self._conn.execute(
                    "SELECT * FROM events WHERE id > ? ORDER BY id ASC LIMIT ?", (int(after), limit)
                ).fetchall()
                max_id = rows[-1]["id"] if rows else int(after)
            items = [
                {
                    "id": r["id"],
                    "ts": r["ts"],
                    "event": r["event"],
                    "correlation_id": r["correlation_id"],
                    "routing_key": r["routing_key"],
                    "queue": r["queue"],
                    "publisher": r["publisher"],
                    "consumer": r["consumer"],
                    "detail": r["detail"],
                }
                for r in rows
            ]
            return {"events": items, "last_id": max_id}
