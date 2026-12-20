"""Сервис каталога товаров (порт 8101).

Владеет информацией о товарах: название, описание, цена, категория.
Публикует события в модуль обмена данными:
    product.created   — создан новый товар (в т.ч. начальный остаток для склада)
    product.updated   — изменены данные товара
    product.restocked — пополнение запаса на складе

Запуск:  python -m services.catalog.main
"""

from __future__ import annotations

import logging
import time
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, Field

from sdk.client import BrokerClient
from services.base import CATALOG_PORT, health_payload, serve
from services.catalog.db import CatalogDB
from services.catalog.seed import SEED_PRODUCTS

log = logging.getLogger("catalog")
db = CatalogDB()
broker = BrokerClient()


def emit(routing_key: str, payload: dict[str, Any]) -> None:
    """Публикует событие каталога в брокер. Ошибка публикации не роняет сервис."""
    try:
        broker.publish(routing_key, payload, publisher="catalog")
    except Exception as exc:  # noqa: BLE001
        log.error("Не удалось опубликовать %s: %s", routing_key, exc)


def _seed_if_empty() -> None:
    """При первом запуске наполняет каталог демонстрационными товарами."""
    if db.count() > 0:
        return
    broker.wait_ready(timeout=20)
    for item in SEED_PRODUCTS:
        product = db.create(
            name=item["name"],
            description=item["description"],
            price=item["price"],
            category=item["category"],
            icon=item["icon"],
        )
        emit("product.created", {**product, "product_id": product["id"], "initial_stock": item["initial_stock"]})
    log.info("Каталог заполнен начальными товарами: %d шт.", db.count())


@asynccontextmanager
async def lifespan(_: FastAPI):
    _seed_if_empty()
    yield


app = FastAPI(title="MicroShop Catalog Service", version="1.0.0", lifespan=lifespan)


class ProductCreate(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    description: str = Field(default="", max_length=500)
    price: float = Field(ge=0)
    category: str = Field(default="Прочее", max_length=60)
    icon: str = Field(default="📦", max_length=8)
    initial_stock: int = Field(default=0, ge=0, le=100000)


class ProductUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=120)
    description: str | None = Field(default=None, max_length=500)
    price: float | None = Field(default=None, ge=0)
    category: str | None = Field(default=None, max_length=60)
    icon: str | None = Field(default=None, max_length=8)


class RestockRequest(BaseModel):
    qty: int = Field(gt=0, le=100000)


@app.get("/health")
def health() -> dict[str, Any]:
    return health_payload("catalog", CATALOG_PORT, products=db.count())


@app.get("/products")
def list_products() -> list[dict[str, Any]]:
    return db.list_products()


@app.get("/products/{product_id}")
def get_product(product_id: int) -> dict[str, Any]:
    product = db.get(product_id)
    if product is None:
        raise HTTPException(status_code=404, detail=f"Товар с ID {product_id} не найден")
    return product


@app.post("/products", status_code=status.HTTP_201_CREATED)
def create_product(req: ProductCreate) -> dict[str, Any]:
    product = db.create(req.name.strip(), req.description.strip(), req.price, req.category.strip(), req.icon.strip() or "📦")
    emit("product.created", {**product, "product_id": product["id"], "initial_stock": req.initial_stock})
    return product


@app.put("/products/{product_id}")
def update_product(product_id: int, req: ProductUpdate) -> dict[str, Any]:
    product = db.update(product_id, req.model_dump(exclude_none=True))
    if product is None:
        raise HTTPException(status_code=404, detail=f"Товар с ID {product_id} не найден")
    emit("product.updated", {**product, "product_id": product["id"]})
    return product


@app.post("/products/{product_id}/restock")
def restock(product_id: int, req: RestockRequest) -> dict[str, Any]:
    product = db.get(product_id)
    if product is None:
        raise HTTPException(status_code=404, detail=f"Товар с ID {product_id} не найден")
    emit("product.restocked", {"product_id": product_id, "name": product["name"], "qty": req.qty, "ts": time.time()})
    return {"ok": True, "product_id": product_id, "qty": req.qty, "message": "Событие пополнения отправлено на склад"}


if __name__ == "__main__":
    serve(app, CATALOG_PORT)
