"""Сервис склада (порт 8103).

Потребляет события (очередь warehouse.inbox):
    product.created   — создаёт карточку остатка товара
    product.updated   — обновляет название товара
    product.restocked — пополняет остаток
    order.created     — резервирует товар и создаёт задачу на сборку

Публикует события:
    stock.reserved — товар зарезервирован, заказ готов к сборке
    stock.rejected — не удалось зарезервировать (нехватка товара)
    order.shipped  — заказ собран и передан в доставку

Запуск:  python -m services.warehouse.main
"""

from __future__ import annotations

import logging
import time
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from sdk.client import BrokerClient, BrokerConsumer
from services.base import WAREHOUSE_PORT, health_payload, serve
from services.warehouse.db import WarehouseDB, WarehouseError

log = logging.getLogger("warehouse")
db = WarehouseDB()
broker = BrokerClient()

QUEUE = "warehouse.inbox"
BINDINGS = ["order.created", "product.created", "product.restocked", "product.updated"]


def emit(routing_key: str, payload: dict[str, Any]) -> None:
    broker.publish(routing_key, payload, publisher="warehouse")


def handle(payload: dict[str, Any], routing_key: str, meta: dict[str, Any]) -> None:
    """Обработчик событий склада. Исключение → nack → повтор → dead-letter."""
    if routing_key == "product.created":
        created = db.ensure_product(int(payload["product_id"]), str(payload.get("name", "")), int(payload.get("initial_stock", 0)))
        if not created:
            log.info("Повторная доставка product.created для товара %s — пропущено", payload.get("product_id"))
    elif routing_key == "product.updated":
        db.update_name(int(payload["product_id"]), str(payload.get("name", "")))
    elif routing_key == "product.restocked":
        db.restock(int(payload["product_id"]), int(payload["qty"]))
        log.info("Склад пополнен: товар %s +%s шт.", payload["product_id"], payload["qty"])
    elif routing_key == "order.created":
        _handle_order_created(payload)
    else:
        raise ValueError(f"Неизвестный тип события: {routing_key}")


def _handle_order_created(payload: dict[str, Any]) -> None:
    # Специальная метка для демонстрации сбоя обработки (повторы → мёртвая очередь)
    if payload.get("simulate_crash"):
        raise RuntimeError("Смоделированный сбой обработки на складе")

    order_id = int(payload["order_id"])
    customer = str(payload.get("customer", ""))
    items = payload.get("items")
    total = float(payload.get("total", 0))
    if not isinstance(items, list) or not items:
        raise ValueError("В событии order.created отсутствует список товаров items")

    status, info = db.reserve(order_id, customer, items, total)
    if status == "duplicate":
        log.info("Заказ №%s уже обработан складом — повторная доставка проигнорирована", order_id)
        return
    if status == "rejected":
        reason = "Недостаточно товара на складе: " + ", ".join(
            f"{u['name']} (нужно {u['need']}, есть {u['available']})" for u in info
        )
        log.info("Заказ №%s отклонён: %s", order_id, reason)
        emit("stock.rejected", {"order_id": order_id, "customer": customer, "reason": reason, "unavailable": info})
        return

    log.info("Заказ №%s зарезервирован, создана задача на сборку", order_id)
    emit("stock.reserved", {
        "order_id": order_id,
        "customer": customer,
        "items": items,
        "total": total,
        "reserved_at": time.time(),
    })


consumer = BrokerConsumer(queue=QUEUE, bindings=BINDINGS, handler=handle, consumer_name="warehouse", client=broker)


@asynccontextmanager
async def lifespan(_: FastAPI):
    consumer.start()
    yield
    consumer.stop()


app = FastAPI(title="MicroShop Warehouse Service", version="1.0.0", lifespan=lifespan)


class ShipResponse(BaseModel):
    ok: bool = True
    order: dict[str, Any]


@app.get("/health")
def health() -> dict[str, Any]:
    return health_payload("warehouse", WAREHOUSE_PORT, consumer)


@app.get("/stock")
def get_stock() -> list[dict[str, Any]]:
    return db.list_stock()


@app.get("/tasks")
def get_tasks() -> list[dict[str, Any]]:
    return db.list_tasks()


@app.post("/tasks/{order_id}/ship")
def ship_order(order_id: int) -> dict[str, Any]:
    try:
        task = db.ship(order_id)
    except WarehouseError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc
    emit("order.shipped", {
        "order_id": order_id,
        "customer": task["customer"],
        "items": task["items"],
        "shipped_at": task["shipped_at"],
    })
    log.info("Заказ №%s передан в доставку", order_id)
    return {"ok": True, "order": task}


if __name__ == "__main__":
    serve(app, WAREHOUSE_PORT)
