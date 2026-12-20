"""Веб-панель MicroShop (порт 8080).

Выполняет две роли:
    1. Отдаёт одностраничный интерфейс (panel/static).
    2. Работает обратным прокси: запросы /api/{service}/... перенаправляет
       к соответствующему микросервису, а /api/health собирает статусы всех
       сервисов. Благодаря этому браузеру не нужно знать порты сервисов.

Запуск:  python -m panel.main
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from services.base import (
    BROKER_PORT,
    CATALOG_PORT,
    NOTIFICATIONS_PORT,
    ORDERS_PORT,
    PANEL_PORT,
    WAREHOUSE_PORT,
    serve,
)

STATIC_DIR = Path(__file__).resolve().parent / "static"

SERVICES: dict[str, int] = {
    "broker": BROKER_PORT,
    "catalog": CATALOG_PORT,
    "orders": ORDERS_PORT,
    "warehouse": WAREHOUSE_PORT,
    "notifications": NOTIFICATIONS_PORT,
}


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.http = httpx.AsyncClient(timeout=httpx.Timeout(5.0, connect=2.0))
    yield
    await app.state.http.aclose()


app = FastAPI(title="MicroShop Panel", version="1.0.0", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/favicon.ico")
async def favicon() -> Response:
    return Response(status_code=204)


@app.get("/health")
async def health_check() -> dict:
    return {"service": "panel", "status": "ok"}


@app.get("/api/health")
async def health() -> dict:
    http: httpx.AsyncClient = app.state.http

    async def probe(name: str, port: int):
        try:
            r = await http.get(f"http://127.0.0.1:{port}/health", timeout=1.0)
            if r.status_code == 200:
                data = r.json()
                data["online"] = True
                return name, data
        except Exception:  # noqa: BLE001
            pass
        return name, {"service": name, "status": "offline", "online": False, "port": port}

    results = await asyncio.gather(*[probe(name, port) for name, port in SERVICES.items()])
    services = dict(results)
    services["panel"] = {"service": "panel", "status": "ok", "online": True, "port": PANEL_PORT}
    online = sum(1 for v in services.values() if v.get("online"))
    return {"services": services, "online": online, "total": len(services)}


@app.api_route("/api/{service}/{path:path}", methods=["GET", "POST", "PUT", "DELETE", "PATCH"])
async def proxy(service: str, path: str, request: Request) -> Response:
    port = SERVICES.get(service)
    if port is None:
        return JSONResponse({"detail": f"Неизвестный сервис: {service}"}, status_code=404)

    url = f"http://127.0.0.1:{port}/{path}"
    body = await request.body()
    headers = {}
    if request.headers.get("content-type"):
        headers["content-type"] = request.headers["content-type"]

    http: httpx.AsyncClient = app.state.http
    try:
        upstream = await http.request(
            request.method, url, params=request.query_params, content=body, headers=headers
        )
    except httpx.HTTPError as exc:
        return JSONResponse(
            {"detail": f"Сервис '{service}' недоступен ({type(exc).__name__})"},
            status_code=503,
        )
    return Response(
        content=upstream.content,
        status_code=upstream.status_code,
        media_type=upstream.headers.get("content-type", "application/json"),
    )


if __name__ == "__main__":
    serve(app, PANEL_PORT)
