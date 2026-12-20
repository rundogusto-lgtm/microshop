"""Модульные тесты ядра модуля обмена данными (брокера сообщений).

Запуск:  python -m unittest tests.test_broker -v
Не требует запущенных сервисов: проверяются маршрутизатор и хранилище напрямую.
"""

from __future__ import annotations

import os
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from broker.router import match_any, match_topic  # noqa: E402
from broker.storage import (  # noqa: E402
    ACKED,
    DEAD,
    DLQ,
    READY,
    UNACKED,
    BrokerError,
    BrokerStorage,
)


class TestTopicRouter(unittest.TestCase):
    def test_exact(self):
        self.assertTrue(match_topic("order.created", "order.created"))
        self.assertFalse(match_topic("order.created", "order.shipped"))

    def test_star(self):
        self.assertTrue(match_topic("order.*", "order.created"))
        self.assertFalse(match_topic("order.*", "order.item.created"))
        self.assertFalse(match_topic("order.*", "order"))

    def test_hash(self):
        self.assertTrue(match_topic("#", "order.created"))
        self.assertTrue(match_topic("order.#", "order.created"))
        self.assertTrue(match_topic("order.#", "order.item.created"))
        self.assertFalse(match_topic("order.#", "stock.reserved"))
        self.assertTrue(match_topic("#.created", "order.created"))

    def test_match_any(self):
        bindings = ["order.created", "product.*"]
        self.assertTrue(match_any(bindings, "product.restocked"))
        self.assertFalse(match_any(bindings, "stock.reserved"))


class TestBrokerStorage(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "test_broker.db")
        self.s = BrokerStorage(self.db_path)
        self.s.declare_queue("warehouse.inbox", ["order.created", "product.*"])
        self.s.declare_queue("notifications.inbox", ["order.created", "stock.reserved"])
        self.s.declare_queue("orders.inbox", ["stock.reserved", "order.shipped"])

    def tearDown(self):
        try:
            self.s._conn.close()
        finally:
            self.tmp.cleanup()

    def _make_visible_now(self, message_id: str) -> None:
        """Сдвигает время видимости в прошлое, чтобы не ждать задержку повтора."""
        self.s._conn.execute("UPDATE messages SET visible_at = 0 WHERE id = ?", (message_id,))

    # ------------------------------------------------------------------ маршрутизация
    def test_publish_fanout(self):
        res = self.s.publish("order.created", {"order_id": 1}, publisher="orders")
        self.assertEqual(sorted(res["routed_to"]), ["notifications.inbox", "warehouse.inbox"])
        stats = self.s.stats()
        depths = {q["name"]: q["ready"] for q in stats["queues"]}
        self.assertEqual(depths["warehouse.inbox"], 1)
        self.assertEqual(depths["notifications.inbox"], 1)
        self.assertEqual(depths["orders.inbox"], 0)

    def test_publish_without_subscribers(self):
        res = self.s.publish("unknown.event", {}, publisher="test")
        self.assertEqual(res["routed_to"], [])

    # ------------------------------------------------------------------ consume / ack
    def test_consume_and_ack(self):
        self.s.publish("order.created", {"order_id": 5}, publisher="orders")
        msgs = self.s.consume("warehouse.inbox", "warehouse")
        self.assertEqual(len(msgs), 1)
        m = msgs[0]
        self.assertEqual(m["payload"], {"order_id": 5})
        self.assertEqual(m["status"], UNACKED)
        self.assertEqual(m["attempt"], 1)
        self.assertEqual(m["routing_key"], "order.created")

        # Повторный consume не отдаёт сообщение, пока оно не подтверждено
        self.assertEqual(self.s.consume("warehouse.inbox", "warehouse"), [])

        result = self.s.ack(m["id"], "warehouse")
        self.assertEqual(result["status"], ACKED)
        stats = self.s.stats()
        q = {x["name"]: x for x in stats["queues"]}["warehouse.inbox"]
        self.assertEqual((q["ready"], q["unacked"], q["acked"]), (0, 0, 1))
        self.assertEqual(stats["totals"]["published"], 1)
        self.assertEqual(stats["totals"]["delivered"], 1)
        self.assertEqual(stats["totals"]["acked"], 1)

    def test_ack_twice_is_error(self):
        self.s.publish("order.created", {}, publisher="orders")
        m = self.s.consume("warehouse.inbox", "warehouse")[0]
        self.s.ack(m["id"], "warehouse")
        with self.assertRaises(BrokerError):
            self.s.ack(m["id"], "warehouse")

    def test_consume_unknown_queue(self):
        with self.assertRaises(BrokerError) as ctx:
            self.s.consume("no.such.queue", "x")
        self.assertEqual(ctx.exception.status_code, 404)

    # ------------------------------------------------------------------ nack / повторы
    def test_nack_requeues_with_backoff_then_dead(self):
        self.s.publish("order.created", {"x": 1}, publisher="orders")
        m = self.s.consume("warehouse.inbox", "warehouse")[0]
        self.assertEqual(m["attempt"], 1)

        # Попытки 1..4 завершаются ошибкой → повтор с задержкой 1, 2, 4, 8 секунд
        for expected_attempt, expected_delay in [(1, 1), (2, 2), (3, 4), (4, 8)]:
            r = self.s.nack(m["id"], "warehouse", requeue=True, error="boom")
            self.assertEqual(r["status"], READY)
            self.assertEqual(r["next_attempt_in"], expected_delay)
            # Сразу после nack сообщение ещё не готово к доставке
            self.assertEqual(self.s.consume("warehouse.inbox", "warehouse"), [])
            self._make_visible_now(m["id"])
            m = self.s.consume("warehouse.inbox", "warehouse")[0]
            self.assertEqual(m["attempt"], expected_attempt + 1)

        # 5-я попытка исчерпывает лимит → мёртвая очередь
        self.assertEqual(m["attempt"], 5)
        r5 = self.s.nack(m["id"], "warehouse", requeue=True, error="boom")
        self.assertEqual(r5["status"], DEAD)
        self.assertEqual(r5["queue"], DLQ)

        stats = self.s.stats()
        self.assertEqual(stats["totals"]["retried"], 4)
        self.assertEqual(stats["totals"]["dead"], 1)
        self.assertEqual(len(stats["dead_letter"]), 1)
        dead = stats["dead_letter"][0]
        self.assertEqual(dead["origin_queue"], "warehouse.inbox")
        self.assertEqual(dead["attempt"], 5)
        self.assertEqual(dead["error"], "boom")

    def test_nack_without_requeue_goes_dead_immediately(self):
        self.s.publish("order.created", {}, publisher="orders")
        m = self.s.consume("warehouse.inbox", "warehouse")[0]
        r = self.s.nack(m["id"], "warehouse", requeue=False, error="неисправимая ошибка")
        self.assertEqual(r["status"], DEAD)

    def test_replay_dead(self):
        self.s.publish("order.created", {"order_id": 7}, publisher="orders")
        m = self.s.consume("warehouse.inbox", "warehouse")[0]
        self.s.nack(m["id"], "warehouse", requeue=False, error="error")
        self.assertEqual(len(self.s.stats()["dead_letter"]), 1)

        rep = self.s.replay_dead(None)
        self.assertEqual(rep["replayed"], 1)
        self.assertEqual(self.s.stats()["dead_letter"], [])

        # Сообщение вернулось в исходную очередь со сброшенным счётчиком попыток
        m2 = self.s.consume("warehouse.inbox", "warehouse")[0]
        self.assertEqual(m2["id"], m["id"])
        self.assertEqual(m2["attempt"], 1)
        self.assertEqual(m2["payload"], {"order_id": 7})

    def test_reclaim_expired(self):
        self.s.publish("order.created", {}, publisher="orders")
        m = self.s.consume("warehouse.inbox", "warehouse", visibility_timeout=30)[0]
        # Имитируем истечение таймаута обработки (потребитель «упал» и не подтвердил)
        self.s._conn.execute("UPDATE messages SET visible_at = ? WHERE id = ?", (time.time() - 1, m["id"]))
        reclaimed = self.s.reclaim_expired()
        self.assertEqual(reclaimed, 1)
        stats = self.s.stats()
        q = {x["name"]: x for x in stats["queues"]}["warehouse.inbox"]
        self.assertEqual((q["ready"], q["unacked"]), (1, 0))
        self.assertEqual(stats["totals"]["redelivered"], 1)

        again = self.s.consume("warehouse.inbox", "warehouse2")[0]
        self.assertEqual(again["id"], m["id"])
        self.assertEqual(again["attempt"], 2)

    def test_max_attempts_one_dead_on_first_failure(self):
        self.s.publish("order.created", {}, publisher="orders", max_attempts=1)
        m = self.s.consume("warehouse.inbox", "warehouse")[0]
        r = self.s.nack(m["id"], "warehouse", error="fail")
        self.assertEqual(r["status"], DEAD)

    # ------------------------------------------------------------------ журнал событий
    def test_events_pagination(self):
        self.s.publish("order.created", {}, publisher="orders")   # событие published
        self.s.consume("warehouse.inbox", "warehouse")             # событие delivered
        self.s.consume("notifications.inbox", "notifications")     # ещё одно delivered → всего 3 события
        full = self.s.events(after=0, limit=100)
        self.assertEqual([e["event"] for e in full["events"]], ["published", "delivered", "delivered"])
        self.assertEqual(full["last_id"], full["events"][-1]["id"])

        # Читаем только новые события после первого
        first_id = full["events"][0]["id"]
        rest = self.s.events(after=first_id, limit=100)
        self.assertEqual(len(rest["events"]), 2)
        self.assertTrue(all(e["id"] > first_id for e in rest["events"]))
        self.assertEqual(rest["last_id"], full["last_id"])

        # Без after возвращаются последние limit событий
        latest = self.s.events(after=None, limit=2)
        self.assertEqual([e["event"] for e in latest["events"]], ["delivered", "delivered"])
        self.assertEqual(latest["last_id"], full["last_id"])

        # После last_id новых событий нет
        empty = self.s.events(after=full["last_id"], limit=100)
        self.assertEqual(empty["events"], [])

    def test_queue_redeclare_updates_bindings(self):
        self.s.declare_queue("warehouse.inbox", ["order.created"])
        res = self.s.publish("product.created", {}, publisher="catalog")
        self.assertEqual(res["routed_to"], [])
        self.s.declare_queue("warehouse.inbox", ["order.created", "product.created"])
        res = self.s.publish("product.created", {}, publisher="catalog")
        self.assertEqual(res["routed_to"], ["warehouse.inbox"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
