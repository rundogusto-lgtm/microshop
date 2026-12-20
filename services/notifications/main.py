"""Сервис уведомлений (порт 8104).

Потребляет все ключевые события магазина (очередь notifications.inbox)
и формирует текстовые уведомления клиенту.

Запуск:  python -m services.notifications.main
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI

from sdk.client import BrokerClient, BrokerConsumer
from services.base import NOTIFICATIONS_PORT, health_payload, serve
from services.notifications.db import NotificationsDB

log = logging.getLogger("notifications")
db = NotificationsDB()
broker = BrokerClient()

QUEUE = "notifications.inbox"
BINDINGS = ["order.created", "stock.reserved", "stock.rejected", "order.shipped"]


def _fmt_money(value: float) -> str:
    return f"{value:,.0f}".replace(",", " ") + " ₽"


def handle(payload: dict[str, Any], routing_key: str, meta: dict[str, Any]) -> None:
    order_id = int(payload["order_id"])
    customer = str(payload.get("customer", "Клиент"))

    if routing_key == "order.created":
        message = f"Заказ №{order_id} принят. Сумма заказа: {_fmt_money(float(payload.get('total', 0)))}. Мы уже собираем его для вас."
    elif routing_key == "stock.reserved":
        message = f"Заказ №{order_id} собран и готов к отправке."
    elif routing_key == "stock.rejected":
        reason = payload.get("reason", "недостаточно товара на складе")
        message = f"Заказ №{order_id} отменён. {reason}."
    elif routing_key == "order.shipped":
        message = f"Заказ №{order_id} передан в доставку. Ожидайте курьера!"
    else:
        raise ValueError(f"Неизвестный тип события: {routing_key}")

    created = db.add(order_id, customer, routing_key, message)
    if created:
        log.info("Уведомление [заказ №%s, %s]: %s", order_id, routing_key, message)
    else:
        log.info("Уведомление по заказу №%s (%s) уже существует — повтор игнорирован", order_id, routing_key)


consumer = BrokerConsumer(queue=QUEUE, bindings=BINDINGS, handler=handle, consumer_name="notifications", client=broker)


@asynccontextmanager
async def lifespan(_: FastAPI):
    consumer.start()
    yield
    consumer.stop()


app = FastAPI(title="MicroShop Notifications Service", version="1.0.0", lifespan=lifespan)


@app.get("/health")
def health() -> dict[str, Any]:
    return health_payload("notifications", NOTIFICATIONS_PORT, consumer)


@app.get("/notifications")
def list_notifications() -> list[dict[str, Any]]:
    return db.list()


if __name__ == "__main__":
    serve(app, NOTIFICATIONS_PORT)
