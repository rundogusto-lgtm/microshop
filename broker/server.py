"""HTTP API брокера сообщений (модуль обмена данными).

Запуск:  python -m broker.server      (порт 8100)

Основные операции:
    POST /api/v1/queues                      — объявить очередь и её привязки (bindings)
    POST /api/v1/publish                     — опубликовать событие в обмен shop.events
    POST /api/v1/queues/{queue}/consume      — получить сообщения из очереди
    POST /api/v1/messages/{id}/ack           — подтвердить успешную обработку
    POST /api/v1/messages/{id}/nack          — сообщить об ошибке (повтор / DLQ)
    POST /api/v1/dead-letter/replay          — вернуть сообщения из мёртвой очереди
    GET  /api/v1/stats                       — состояние очередей и счётчики
    GET  /api/v1/events                      — журнал событий (для мониторинга)
    GET  /health                             — проверка доступности
"""

from __future__ import annotations

import os
import threading
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from .storage import BrokerError, BrokerStorage

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.environ.get("MICROSHOP_DATA_DIR", ROOT / "data"))
DATA_DIR.mkdir(parents=True, exist_ok=True)

storage = BrokerStorage(str(DATA_DIR / "broker.db"))


class QueueDeclare(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    bindings: list[str] = Field(min_length=1)


class PublishRequest(BaseModel):
    routing_key: str = Field(min_length=1, max_length=200)
    payload: dict[str, Any] = Field(default_factory=dict)
    publisher: str = "unknown"
    headers: dict[str, Any] | None = None
    max_attempts: int = Field(default=5, ge=1, le=20)


class ConsumeRequest(BaseModel):
    consumer: str = Field(min_length=1)
    max_messages: int = Field(default=1, ge=1, le=50)
    visibility_timeout: float = Field(default=30.0, gt=0)


class AckRequest(BaseModel):
    consumer: str


class NackRequest(BaseModel):
    consumer: str
    requeue: bool = True
    error: str | None = None


class ReplayRequest(BaseModel):
    message_ids: list[str] | None = None


@asynccontextmanager
async def lifespan(_: FastAPI):
    # Фоновый поток возвращает в очередь сообщения с истёкшим таймаутом обработки
    stop = threading.Event()

    def reclaimer() -> None:
        while not stop.is_set():
            try:
                storage.reclaim_expired()
            except Exception:  # noqa: BLE001 — фоновый поток не должен падать
                pass
            time.sleep(1.0)

    thread = threading.Thread(target=reclaimer, name="broker-reclaimer", daemon=True)
    thread.start()
    yield
    stop.set()


app = FastAPI(title="MicroShop Message Broker", version="1.0.0", lifespan=lifespan)


def _call(fn, *args, **kwargs):
    """Вызывает операцию хранилища и превращает ошибки протокола в HTTP-ответы."""
    try:
        return fn(*args, **kwargs)
    except BrokerError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc


@app.get("/health")
def health() -> dict[str, Any]:
    return {"service": "broker", "status": "ok", "exchange": "shop.events"}


@app.post("/api/v1/queues")
def declare_queue(req: QueueDeclare) -> dict[str, Any]:
    return storage.declare_queue(req.name, req.bindings)


@app.post("/api/v1/publish")
def publish(req: PublishRequest) -> dict[str, Any]:
    return storage.publish(
        routing_key=req.routing_key,
        payload=req.payload,
        publisher=req.publisher,
        headers=req.headers,
        max_attempts=req.max_attempts,
    )


@app.post("/api/v1/queues/{queue}/consume")
def consume(queue: str, req: ConsumeRequest) -> dict[str, Any]:
    messages = _call(storage.consume, queue, req.consumer, req.max_messages, req.visibility_timeout)
    return {"messages": messages}


@app.post("/api/v1/messages/{message_id}/ack")
def ack(message_id: str, req: AckRequest) -> dict[str, Any]:
    return _call(storage.ack, message_id, req.consumer)


@app.post("/api/v1/messages/{message_id}/nack")
def nack(message_id: str, req: NackRequest) -> dict[str, Any]:
    return _call(storage.nack, message_id, req.consumer, req.requeue, req.error)


@app.post("/api/v1/dead-letter/replay")
def replay(req: ReplayRequest) -> dict[str, Any]:
    return storage.replay_dead(req.message_ids)


@app.get("/api/v1/stats")
def stats() -> dict[str, Any]:
    return storage.stats()


@app.get("/api/v1/events")
def events(
    after: int | None = Query(default=None, ge=0),
    limit: int = Query(default=100, ge=1, le=500),
) -> dict[str, Any]:
    return storage.events(after, limit)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="127.0.0.1", port=8100, log_config=None, access_log=False)
