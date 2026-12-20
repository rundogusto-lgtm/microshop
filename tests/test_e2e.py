"""Сквозной (end-to-end) тест MicroShop.

Запускает весь проект одной командой (run.py) с чистыми базами во временной
папке и проверяет через API веб-панели:
    1) запуск всех сервисов и начальное наполнение каталога/склада;
    2) успешный заказ: order.created → stock.reserved → сборка → order.shipped;
    3) отмену заказа при нехватке товара: stock.rejected;
    4) валидацию и обработку ошибочных запросов;
    5) добавление товара, пополнение остатка, изменение цены;
    6) сбой обработки: повторы → мёртвая очередь (DLQ) → возврат из DLQ.

Запуск (из корня проекта, при остановленном MicroShop):
    .venv\\Scripts\\python.exe -m unittest tests.test_e2e -v
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
BASE = "http://127.0.0.1:8080"
PORTS = (8100, 8101, 8102, 8103, 8104, 8080)


def port_busy(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(0.3)
        return s.connect_ex(("127.0.0.1", port)) == 0


class TestEndToEnd(unittest.TestCase):
    proc: subprocess.Popen | None = None
    tmpdir: str | None = None
    client: httpx.Client
    log_file = None

    # ------------------------------------------------------------------ запуск/остановка
    @classmethod
    def setUpClass(cls):
        busy = [p for p in PORTS if port_busy(p)]
        if busy:
            raise unittest.SkipTest(
                f"Порты заняты ({busy}) — остановите запущенный MicroShop (Ctrl+C) перед запуском тестов"
            )
        cls.tmpdir = tempfile.mkdtemp(prefix="microshop_e2e_")
        env = os.environ.copy()
        env["MICROSHOP_DATA_DIR"] = cls.tmpdir
        env["PYTHONIOENCODING"] = "utf-8"
        cls.log_file = open(os.path.join(cls.tmpdir, "run.log"), "w", encoding="utf-8", errors="replace")
        cls.proc = subprocess.Popen(
            [sys.executable, "-u", str(ROOT / "run.py"), "--no-browser", "--fresh"],
            cwd=str(ROOT),
            env=env,
            stdout=cls.log_file,
            stderr=subprocess.STDOUT,
        )
        cls.client = httpx.Client(base_url=BASE, timeout=8.0)
        try:
            cls._wait_ready(timeout=50)
        except Exception:
            cls.tearDownClass()
            raise

    @classmethod
    def tearDownClass(cls):
        try:
            cls.client.close()
        except Exception:  # noqa: BLE001
            pass
        if cls.proc is not None and cls.proc.poll() is None:
            if os.name == "nt":
                subprocess.run(["taskkill", "/F", "/T", "/PID", str(cls.proc.pid)], capture_output=True)
            else:
                cls.proc.terminate()
            try:
                cls.proc.wait(timeout=8)
            except Exception:  # noqa: BLE001
                cls.proc.kill()
        if cls.log_file is not None:
            cls.log_file.close()
        time.sleep(0.5)
        if cls.tmpdir:
            shutil.rmtree(cls.tmpdir, ignore_errors=True)

    @classmethod
    def _wait_ready(cls, timeout: float = 50.0) -> None:
        """Ждёт, пока все сервисы поднимутся, а склад обработает начальные события каталога."""
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            if cls.proc.poll() is not None:
                raise RuntimeError(f"run.py завершился с кодом {cls.proc.returncode}")
            try:
                health = cls.client.get("/api/health").json()
                stock = cls.client.get("/api/warehouse/stock").json()
                stats = cls.client.get("/api/broker/api/v1/stats").json()
                last = (health.get("online"), len(stock), stats["totals"]["acked"])
                if health.get("online") == health.get("total") == 6 and len(stock) == 8 and stats["totals"]["acked"] >= 8:
                    return
            except Exception as exc:  # noqa: BLE001
                last = repr(exc)
            time.sleep(0.25)
        raise TimeoutError(f"MicroShop не готов за {timeout} с (последнее состояние: {last})")

    # ------------------------------------------------------------------ вспомогательные методы
    def wait_until(self, predicate, timeout: float = 10.0, interval: float = 0.2, message: str = ""):
        deadline = time.time() + timeout
        value = None
        while time.time() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(interval)
        self.fail(f"Условие не выполнено за {timeout} с: {message} (последнее значение: {value!r})")

    def get_order(self, order_id: int) -> dict:
        return self.client.get(f"/api/orders/orders/{order_id}").json()

    def wait_order_status(self, order_id: int, status: str, timeout: float = 10.0) -> dict:
        return self.wait_until(
            lambda: (o := self.get_order(order_id)) and o["status"] == status and o,
            timeout=timeout,
            message=f"заказ №{order_id} должен перейти в статус '{status}'",
        )

    def stock_by_product(self) -> dict[int, dict]:
        return {s["product_id"]: s for s in self.client.get("/api/warehouse/stock").json()}

    def notifications_for(self, order_id: int) -> list[dict]:
        return [n for n in self.client.get("/api/notifications/notifications").json() if n["order_id"] == order_id]

    def stats(self) -> dict:
        return self.client.get("/api/broker/api/v1/stats").json()

    # ------------------------------------------------------------------ тесты (выполняются по порядку)
    def test_01_services_and_seed(self):
        health = self.client.get("/api/health").json()
        self.assertEqual(health["online"], 6)
        self.assertEqual(health["total"], 6)
        for name, info in health["services"].items():
            self.assertTrue(info["online"], f"сервис {name} недоступен")

        # Интерфейс панели отдаётся
        page = self.client.get("/")
        self.assertEqual(page.status_code, 200)
        self.assertIn("MicroShop", page.text)
        self.assertEqual(self.client.get("/static/app.js").status_code, 200)

        products = self.client.get("/api/catalog/products").json()
        self.assertEqual(len(products), 8)
        self.assertEqual(products[0]["name"], "Наушники TWS Air")
        self.assertEqual(products[0]["price"], 4990.0)

        stock = self.stock_by_product()
        self.assertEqual(len(stock), 8)
        self.assertEqual((stock[1]["available"], stock[1]["reserved"]), (8, 0))
        self.assertEqual(stock[2]["available"], 5)

        stats = self.stats()
        names = {q["name"]: q for q in stats["queues"]}
        for q in ("warehouse.inbox", "orders.inbox", "notifications.inbox"):
            self.assertIn(q, names)
            self.assertTrue(names[q]["consumers"] and names[q]["consumers"][0]["online"], f"нет потребителя у {q}")
        self.assertEqual(names["warehouse.inbox"]["bindings"], ["order.created", "product.created", "product.restocked", "product.updated"])
        self.assertEqual(names["orders.inbox"]["bindings"], ["stock.reserved", "stock.rejected", "order.shipped"])
        self.assertGreaterEqual(stats["totals"]["acked"], 8)
        self.assertEqual(len(stats["dead_letter"]), 0)

    def test_02_order_happy_path(self):
        r = self.client.post("/api/orders/orders", json={
            "customer": "Иван Петров",
            "items": [{"product_id": 1, "qty": 2}, {"product_id": 8, "qty": 1}],
        })
        self.assertEqual(r.status_code, 201)
        order = r.json()
        order_id = order["id"]
        self.assertEqual(order["status"], "new")
        self.assertEqual(order["total"], 10430.0)
        self.assertEqual(order["items"][0]["name"], "Наушники TWS Air")
        self.assertEqual(order["items"][0]["subtotal"], 9980.0)

        # Склад получает order.created, резервирует товар и публикует stock.reserved
        ready = self.wait_order_status(order_id, "ready")
        self.assertEqual([h["status"] for h in ready["history"]], ["new", "ready"])

        tasks = {t["order_id"]: t for t in self.client.get("/api/warehouse/tasks").json()}
        self.assertIn(order_id, tasks)
        self.assertEqual(tasks[order_id]["status"], "awaiting")
        self.assertEqual(tasks[order_id]["customer"], "Иван Петров")

        stock = self.stock_by_product()
        self.assertEqual((stock[1]["available"], stock[1]["reserved"]), (6, 2))
        self.assertEqual((stock[8]["available"], stock[8]["reserved"]), (19, 1))

        events = {n["event"] for n in self.notifications_for(order_id)}
        self.assertEqual(events, {"order.created", "stock.reserved"})
        self.assertIn("10 430 ₽", [n["message"] for n in self.notifications_for(order_id) if n["event"] == "order.created"][0])

        # Сборщик передаёт заказ в доставку → order.shipped
        ship = self.client.post(f"/api/warehouse/tasks/{order_id}/ship")
        self.assertEqual(ship.status_code, 200)
        self.assertTrue(ship.json()["ok"])
        self.assertEqual(ship.json()["order"]["status"], "shipped")

        shipped = self.wait_order_status(order_id, "shipped")
        self.assertEqual([h["status"] for h in shipped["history"]], ["new", "ready", "shipped"])

        # Повторная отгрузка запрещена
        self.assertEqual(self.client.post(f"/api/warehouse/tasks/{order_id}/ship").status_code, 409)

        events = {n["event"] for n in self.notifications_for(order_id)}
        self.assertEqual(events, {"order.created", "stock.reserved", "order.shipped"})

        stock = self.stock_by_product()
        self.assertEqual((stock[1]["available"], stock[1]["reserved"]), (6, 0))

    def test_03_order_rejected_when_not_enough_stock(self):
        r = self.client.post("/api/orders/orders", json={
            "customer": "Мария Смирнова",
            "items": [{"product_id": 2, "qty": 99}],
        })
        self.assertEqual(r.status_code, 201)
        order_id = r.json()["id"]

        cancelled = self.wait_order_status(order_id, "cancelled")
        comment = cancelled["history"][-1]["comment"]
        self.assertIn("Недостаточно товара", comment)
        self.assertIn("Клавиатура Mech 65", comment)
        self.assertEqual([h["status"] for h in cancelled["history"]], ["new", "cancelled"])

        # Задача на сборку не создана, остаток не изменился
        tasks = {t["order_id"] for t in self.client.get("/api/warehouse/tasks").json()}
        self.assertNotIn(order_id, tasks)
        stock = self.stock_by_product()
        self.assertEqual((stock[2]["available"], stock[2]["reserved"]), (5, 0))

        events = {n["event"] for n in self.notifications_for(order_id)}
        self.assertEqual(events, {"order.created", "stock.rejected"})
        rejected = [n for n in self.notifications_for(order_id) if n["event"] == "stock.rejected"][0]
        self.assertIn("отменён", rejected["message"])
        self.assertEqual(self.client.post(f"/api/warehouse/tasks/{order_id}/ship").status_code, 404)

    def test_04_validation_and_errors(self):
        # Несуществующий товар
        r = self.client.post("/api/orders/orders", json={"customer": "Тест", "items": [{"product_id": 9999, "qty": 1}]})
        self.assertEqual(r.status_code, 404)
        # Некорректное количество / пустое имя / пустая корзина
        self.assertEqual(self.client.post("/api/orders/orders", json={"customer": "Тест", "items": [{"product_id": 1, "qty": 0}]}).status_code, 422)
        self.assertEqual(self.client.post("/api/orders/orders", json={"customer": "", "items": [{"product_id": 1, "qty": 1}]}).status_code, 422)
        self.assertEqual(self.client.post("/api/orders/orders", json={"customer": "Тест", "items": []}).status_code, 422)
        # Несуществующие заказ и задача
        self.assertEqual(self.client.get("/api/orders/orders/999999").status_code, 404)
        self.assertEqual(self.client.post("/api/warehouse/tasks/999999/ship").status_code, 404)
        # Событие без подписчиков никому не доставляется
        pub = self.client.post("/api/broker/api/v1/publish", json={"routing_key": "no.such.event", "payload": {}, "publisher": "test"})
        self.assertEqual(pub.status_code, 200)
        self.assertEqual(pub.json()["routed_to"], [])

    def test_05_new_product_restock_and_update(self):
        r = self.client.post("/api/catalog/products", json={
            "name": "Смарт-часы Pulse", "description": "AMOLED, пульсометр", "price": 7990,
            "category": "Электроника", "icon": "⌚", "initial_stock": 2,
        })
        self.assertEqual(r.status_code, 201)
        product_id = r.json()["id"]
        self.assertEqual(product_id, 9)

        # Склад узнал о товаре из события product.created
        self.wait_until(lambda: (s := self.stock_by_product().get(product_id)) and s["available"] == 2 and s,
                        message="склад должен создать остаток нового товара")
        self.assertEqual(self.stock_by_product()[product_id]["total_received"], 2)

        # Пополнение остатка событием product.restocked
        self.assertEqual(self.client.post(f"/api/catalog/products/{product_id}/restock", json={"qty": 5}).status_code, 200)
        self.wait_until(lambda: self.stock_by_product()[product_id]["available"] == 7, message="остаток должен вырасти до 7")
        self.assertEqual(self.stock_by_product()[product_id]["total_received"], 7)
        self.assertEqual(self.client.post(f"/api/catalog/products/{product_id}/restock", json={"qty": 0}).status_code, 422)

        # Изменение цены
        upd = self.client.put(f"/api/catalog/products/{product_id}", json={"price": 7490.0})
        self.assertEqual(upd.status_code, 200)
        self.assertEqual(upd.json()["price"], 7490.0)

        # Покупаем весь остаток по новой цене
        order = self.client.post("/api/orders/orders", json={
            "customer": "Алексей Иванов", "items": [{"product_id": product_id, "qty": 7}],
        }).json()
        self.assertEqual(order["total"], 52430.0)
        self.wait_order_status(order["id"], "ready")
        self.assertEqual(self.client.post(f"/api/warehouse/tasks/{order['id']}/ship").status_code, 200)
        self.wait_order_status(order["id"], "shipped")
        s = self.stock_by_product()[product_id]
        self.assertEqual((s["available"], s["reserved"]), (0, 0))

    def test_06_failure_retry_dead_letter_and_replay(self):
        pub = self.client.post("/api/broker/api/v1/publish", json={
            "routing_key": "order.created", "publisher": "panel",
            "payload": {"simulate_crash": True}, "max_attempts": 2,
        })
        self.assertEqual(pub.status_code, 200)
        corr = pub.json()["correlation_id"]
        self.assertEqual(sorted(pub.json()["routed_to"]), ["notifications.inbox", "warehouse.inbox"])

        # Сообщение попадает в DLQ двух очередей после исчерпания попыток (2 попытки, задержка 1 с)
        dead = self.wait_until(
            lambda: (d := self.stats()["dead_letter"]) and len(d) == 2 and d, timeout=15, message="2 сообщения должны попасть в DLQ"
        )
        wh = [m for m in dead if m["origin_queue"] == "warehouse.inbox"][0]
        self.assertEqual(wh["attempt"], 2)
        self.assertIn("Смоделированный сбой обработки на складе", wh["error"])
        self.assertEqual(wh["publisher"], "panel")
        self.assertIn("notifications.inbox", {m["origin_queue"] for m in dead})

        # В журнале виден повтор с экспоненциальной задержкой
        events = self.client.get("/api/broker/api/v1/events?after=0&limit=500").json()["events"]
        retried = [e for e in events if e["correlation_id"] == corr and e["event"] == "retried" and e["queue"] == "warehouse.inbox"]
        self.assertEqual(len(retried), 1)
        self.assertIn("повтор через 1 с", retried[0]["detail"])

        # Возврат из мёртвой очереди
        replay = self.client.post("/api/broker/api/v1/dead-letter/replay", json={"message_ids": None})
        self.assertEqual(replay.status_code, 200)
        self.assertEqual(replay.json()["replayed"], 2)
        self.assertEqual(len(self.stats()["dead_letter"]), 0)

        # «Ядовитое» сообщение снова не обрабатывается и опять попадает в DLQ
        self.wait_until(lambda: len(self.stats()["dead_letter"]) == 2, timeout=15, message="сообщения должны снова попасть в DLQ")

        events = self.client.get("/api/broker/api/v1/events?after=0&limit=500").json()["events"]
        requeued = [e for e in events if e["correlation_id"] == corr and e["event"] == "requeued"]
        self.assertEqual(len(requeued), 2)

    def test_07_monitoring_endpoints_and_health(self):
        stats = self.stats()
        totals = stats["totals"]
        self.assertGreater(totals["published"], 15)
        self.assertEqual(totals["delivered"], totals["acked"] + totals["retried"] + totals["dead"] + totals["redelivered"])
        self.assertGreaterEqual(totals["dead"], 2)
        self.assertGreaterEqual(totals["requeued"], 2)
        self.assertGreaterEqual(totals["retried"], 4)

        page = self.client.get("/api/broker/api/v1/events?after=0&limit=5").json()
        self.assertEqual(len(page["events"]), 5)
        ids = [e["id"] for e in page["events"]]
        self.assertEqual(ids, sorted(ids))
        nxt = self.client.get(f"/api/broker/api/v1/events?after={page['last_id']}&limit=5").json()
        self.assertTrue(all(e["id"] > page["last_id"] for e in nxt["events"]))

        health = self.client.get("/api/health").json()
        self.assertEqual(health["online"], 6)
        for key in ("orders", "warehouse", "notifications"):
            consumer = health["services"][key]["consumer"]
            self.assertTrue(consumer["running"] and consumer["connected"])
            self.assertGreater(consumer["processed"], 0, f"потребитель {key} не обработал ни одного события")
        self.assertEqual(health["services"]["warehouse"]["consumer"]["last_error"], "RuntimeError: Смоделированный сбой обработки на складе")


if __name__ == "__main__":
    unittest.main(verbosity=2)
