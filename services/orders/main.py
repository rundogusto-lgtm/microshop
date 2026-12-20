"""Сервис заказов (порт 8102).

Принимает заказы от витрины (синхронный вызов каталога для получения цен),
сохраняет заказ и публикует событие order.created.

Потребляет события (очередь orders.inbox), обновляя статус заказа:
    stock.reserved — заказ готов к отправке
    stock.rejected — заказ отменён (нет товара)
    order.shipped  — заказ передан в доставку

Запуск:  python -m services.orders.main
"""

from __future__ import annotations

import logging
import time
from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, Field

from sdk.client import BrokerClient, BrokerConsumer
from services.base import CATALOG_URL, ORDERS_PORT, health_payload, serve
from services.orders.db import OrdersDB

log = logging.getLogger("orders")
db = OrdersDB()
broker = BrokerClient()

QUEUE = "orders.inbox"
BINDINGS = ["stock.reserved", "stock.rejected", "order.shipped"]

# Допустимые переходы статусов заказа
TRANSITIONS: dict[str, dict[str, Any]] = {
    "stock.reserved": {
        "status": "ready",
        "from": {"new"},
        "comment": "Товар зарезервирован на складе — заказ готов к отправке",
    },
    "stock.rejected": {
        "status": "cancelled",
        "from": {"new"},
        "comment": "Заказ отменён",
    },
    "order.shipped": {
        "status": "shipped",
        "from": {"new", "ready"},
        "comment": "Заказ передан в доставку",
    },
}


def handle(payload: dict[str, Any], routing_key: str, meta: dict[str, Any]) -> None:
    """Обработчик событий: меняет статус заказа согласно событию."""
    rule = TRANSITIONS.get(routing_key)
    if rule is None:
        raise ValueError(f"Неизвестный тип события: {routing_key}")
    order_id = int(payload["order_id"])

    comment = rule["comment"]
    if routing_key == "stock.rejected":
        reason = payload.get("reason")
        comment = f"Заказ отменён: {reason}" if reason else comment

    result, order = db.update_status(order_id, rule["status"], comment, set(rule["from"]))
    if result == "not_found":
        raise ValueError(f"Заказ №{order_id} не найден")
    if result == "updated":
        log.info("Заказ №%s → статус %s (%s)", order_id, rule["status"], routing_key)
    else:
        log.info("Заказ №%s: событие %s не изменило статус (%s)", order_id, routing_key, result)


consumer = BrokerConsumer(queue=QUEUE, bindings=BINDINGS, handler=handle, consumer_name="orders", client=broker)


@asynccontextmanager
async def lifespan(_: FastAPI):
    consumer.start()
    yield
    consumer.stop()


app = FastAPI(title="MicroShop Orders Service", version="1.0.0", lifespan=lifespan)


class OrderItemIn(BaseModel):
    product_id: int
    qty: int = Field(ge=1, le=1000)


class OrderCreate(BaseModel):
    customer: str = Field(min_length=1, max_length=120)
    items: list[OrderItemIn] = Field(min_length=1)


@app.get("/health")
def health() -> dict[str, Any]:
    return health_payload("orders", ORDERS_PORT, consumer)


@app.get("/orders")
def list_orders() -> list[dict[str, Any]]:
    return db.list()


@app.get("/orders/{order_id}")
def get_order(order_id: int) -> dict[str, Any]:
    order = db.get(order_id)
    if order is None:
        raise HTTPException(status_code=404, detail=f"Заказ №{order_id} не найден")
    return order


@app.post("/orders", status_code=status.HTTP_201_CREATED)
def create_order(req: OrderCreate) -> dict[str, Any]:
    customer = req.customer.strip()
    if not customer:
        raise HTTPException(status_code=422, detail="Не указано имя клиента")

    # Объединяем повторяющиеся позиции
    merged: dict[int, int] = {}
    for item in req.items:
        merged[item.product_id] = merged.get(item.product_id, 0) + item.qty

    # Синхронный запрос в сервис каталога за актуальными ценами и названиями
    items: list[dict[str, Any]] = []
    try:
        with httpx.Client(timeout=3.0) as http:
            for product_id, qty in merged.items():
                r = http.get(f"{CATALOG_URL}/products/{product_id}")
                if r.status_code == 404:
                    raise HTTPException(status_code=404, detail=f"Товар с ID {product_id} не найден в каталоге")
                r.raise_for_status()
                product = r.json()
                price = float(product["price"])
                items.append({
                    "product_id": product_id,
                    "name": product["name"],
                    "icon": product.get("icon", "📦"),
                    "qty": qty,
                    "price": price,
                    "subtotal": round(price * qty, 2),
                })
    except HTTPException:
        raise
    except Exception as exc:  # noqa: BLE001
        log.error("Сервис каталога недоступен: %s", exc)
        raise HTTPException(status_code=503, detail="Сервис каталога недоступен — не удалось получить цены") from exc

    total = round(sum(i["subtotal"] for i in items), 2)
    order = db.create(customer, items, total)

    # Публикуем событие в модуль обмена данными; при сбое откатываем заказ
    try:
        broker.publish("order.created", {
            "order_id": order["id"],
            "customer": customer,
            "items": items,
            "total": total,
            "created_at": order["created_at"],
        }, publisher="orders")
    except Exception as exc:  # noqa: BLE001
        db.delete(order["id"])
        log.error("Брокер недоступен, заказ отменён: %s", exc)
        raise HTTPException(status_code=503, detail="Модуль обмена данными (брокер) недоступен — заказ не оформлен") from exc

    log.info("Оформлен заказ №%s на сумму %.2f ₽, событие order.created опубликовано", order["id"], total)
    return order


if __name__ == "__main__":
    serve(app, ORDERS_PORT)
