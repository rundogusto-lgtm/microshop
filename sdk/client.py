"""Клиентская библиотека (SDK) для взаимодействия микросервисов с брокером.

Содержит два класса:
    BrokerClient   — низкоуровневые HTTP-вызовы к брокеру;
    BrokerConsumer — фоновый поток-потребитель: получает сообщения из очереди,
                     вызывает обработчик, подтверждает (ack) успех или сообщает
                     об ошибке (nack), после чего брокер планирует повтор.

Гарантия доставки: at-least-once — обработчик должен быть идемпотентным.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from typing import Any, Callable

import httpx

log = logging.getLogger("sdk.broker")

Handler = Callable[[dict[str, Any], str, dict[str, Any]], None]


class BrokerClient:
    def __init__(self, base_url: str | None = None, timeout: float = 5.0):
        self.base_url = (base_url or os.environ.get("BROKER_URL", "http://127.0.0.1:8100")).rstrip("/")
        self._http = httpx.Client(base_url=self.base_url, timeout=timeout)

    # -- служебные ---------------------------------------------------------
    def health(self) -> dict[str, Any]:
        r = self._http.get("/health")
        r.raise_for_status()
        return r.json()

    def wait_ready(self, timeout: float = 15.0) -> None:
        """Ждёт, пока брокер станет доступен."""
        deadline = time.time() + timeout
        last_error: Exception | None = None
        while time.time() < deadline:
            try:
                self.health()
                return
            except Exception as exc:  # noqa: BLE001
                last_error = exc
                time.sleep(0.2)
        raise RuntimeError(f"Брокер {self.base_url} недоступен: {last_error}")

    # -- операции протокола ------------------------------------------------
    def declare_queue(self, name: str, bindings: list[str]) -> dict[str, Any]:
        r = self._http.post("/api/v1/queues", json={"name": name, "bindings": bindings})
        r.raise_for_status()
        return r.json()

    def publish(
        self,
        routing_key: str,
        payload: dict[str, Any],
        publisher: str = "unknown",
        headers: dict[str, Any] | None = None,
        max_attempts: int = 5,
    ) -> dict[str, Any]:
        r = self._http.post(
            "/api/v1/publish",
            json={
                "routing_key": routing_key,
                "payload": payload,
                "publisher": publisher,
                "headers": headers,
                "max_attempts": max_attempts,
            },
        )
        r.raise_for_status()
        return r.json()

    def consume(
        self,
        queue: str,
        consumer: str,
        max_messages: int = 1,
        visibility_timeout: float = 30.0,
    ) -> list[dict[str, Any]]:
        r = self._http.post(
            f"/api/v1/queues/{queue}/consume",
            json={"consumer": consumer, "max_messages": max_messages, "visibility_timeout": visibility_timeout},
        )
        r.raise_for_status()
        return r.json()["messages"]

    def ack(self, message_id: str, consumer: str) -> dict[str, Any]:
        r = self._http.post(f"/api/v1/messages/{message_id}/ack", json={"consumer": consumer})
        r.raise_for_status()
        return r.json()

    def nack(self, message_id: str, consumer: str, requeue: bool = True, error: str | None = None) -> dict[str, Any]:
        r = self._http.post(
            f"/api/v1/messages/{message_id}/nack",
            json={"consumer": consumer, "requeue": requeue, "error": error},
        )
        r.raise_for_status()
        return r.json()

    def stats(self) -> dict[str, Any]:
        r = self._http.get("/api/v1/stats")
        r.raise_for_status()
        return r.json()

    def events(self, after: int | None = None, limit: int = 100) -> dict[str, Any]:
        params: dict[str, Any] = {"limit": limit}
        if after is not None:
            params["after"] = after
        r = self._http.get("/api/v1/events", params=params)
        r.raise_for_status()
        return r.json()


class BrokerConsumer(threading.Thread):
    """Фоновый потребитель очереди.

    Каждый микросервис объявляет свою очередь с привязками (bindings) и
    запускает потребителя. Поток получает сообщения из очереди, вызывает
    handler(payload, routing_key, meta) и:
        * при успехе      → ack (сообщение помечается обработанным);
        * при исключении  → nack (брокер повторяет доставку с задержкой,
                                    после исчерпания попыток — в dead-letter).
    При недоступности брокера поток не падает, а переподключается.
    """

    def __init__(
        self,
        queue: str,
        bindings: list[str],
        handler: Handler,
        consumer_name: str,
        client: BrokerClient | None = None,
        poll_interval: float = 0.25,
        visibility_timeout: float = 30.0,
        batch_size: int = 1,
    ):
        super().__init__(daemon=True, name=f"consumer-{consumer_name}")
        self.client = client or BrokerClient()
        self.queue = queue
        self.bindings = bindings
        self.handler = handler
        self.consumer_name = consumer_name
        self.poll_interval = poll_interval
        self.visibility_timeout = visibility_timeout
        self.batch_size = batch_size
        self._stop = threading.Event()
        self.status: dict[str, Any] = {
            "queue": queue,
            "bindings": bindings,
            "running": False,
            "connected": False,
            "processed": 0,
            "failed": 0,
            "last_error": None,
            "last_event_at": None,
        }

    # -- управление ----------------------------------------------------------
    def stop(self) -> None:
        self._stop.set()

    def _declare(self) -> bool:
        """Объявляет очередь в брокере (повторяет попытки, пока брокер недоступен)."""
        while not self._stop.is_set():
            try:
                self.client.declare_queue(self.queue, self.bindings)
                self.status["connected"] = True
                return True
            except Exception as exc:  # noqa: BLE001
                self.status["connected"] = False
                self.status["last_error"] = f"брокер недоступен: {exc}"
                self._stop.wait(0.5)
        return False

    # -- основной цикл -------------------------------------------------------
    def run(self) -> None:
        if not self._declare():
            return
        self.status["running"] = True
        log.info("Потребитель %s слушает очередь %s (%s)", self.consumer_name, self.queue, ", ".join(self.bindings))

        while not self._stop.is_set():
            try:
                messages = self.client.consume(
                    self.queue, self.consumer_name, self.batch_size, self.visibility_timeout
                )
                self.status["connected"] = True
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code == 404:
                    # Очередь пропала (например, брокер перезапущен с чистой БД) — объявляем заново
                    self._declare()
                    continue
                self.status["last_error"] = f"ошибка брокера: {exc}"
                self._stop.wait(0.8)
                continue
            except Exception as exc:  # noqa: BLE001
                self.status["connected"] = False
                self.status["last_error"] = f"брокер недоступен: {exc}"
                self._stop.wait(0.8)
                continue

            if not messages:
                self._stop.wait(self.poll_interval)
                continue

            for message in messages:
                self._process(message)

        self.status["running"] = False

    def _process(self, message: dict[str, Any]) -> None:
        message_id = message["id"]
        routing_key = message["routing_key"]
        try:
            self.handler(message["payload"], routing_key, message)
        except Exception as exc:  # noqa: BLE001 — любая ошибка обработчика ведёт к повтору
            error_text = f"{type(exc).__name__}: {exc}"
            self.status["last_error"] = error_text
            log.warning("[%s] Ошибка обработки %s (%s): %s", self.consumer_name, routing_key, message_id[:8], error_text)
            try:
                result = self.client.nack(message_id, self.consumer_name, requeue=True, error=error_text)
                log.warning("[%s] nack → %s", self.consumer_name, result)
            except Exception as nack_exc:  # noqa: BLE001
                log.error("[%s] Не удалось отправить nack: %s", self.consumer_name, nack_exc)
            self.status["failed"] += 1
            return

        # Обработчик отработал успешно — подтверждаем сообщение
        try:
            self.client.ack(message_id, self.consumer_name)
            self.status["processed"] += 1
            self.status["last_event_at"] = time.time()
        except Exception as ack_exc:  # noqa: BLE001
            # Если ack не дошёл, брокер передоставит сообщение по таймауту (at-least-once)
            log.error("[%s] Не удалось отправить ack для %s: %s", self.consumer_name, message_id[:8], ack_exc)
