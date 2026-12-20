"""Маршрутизация сообщений по шаблонам (аналог topic exchange в AMQP).

Правила сопоставления шаблона привязки очереди и ключа маршрутизации:
    *  — ровно одно слово
    #  — ноль или более слов
Слова разделяются точкой. Примеры:
    order.created   совпадает с order.created, order.*, #, order.#
    order.*         НЕ совпадает с order.item.created
"""

from functools import lru_cache


def match_topic(pattern: str, routing_key: str) -> bool:
    """Проверяет, подходит ли ключ маршрутизации под шаблон привязки."""
    p = tuple(pattern.split("."))
    k = tuple(routing_key.split("."))

    @lru_cache(maxsize=None)
    def go(i: int, j: int) -> bool:
        if i == len(p):
            return j == len(k)
        if p[i] == "#":
            # '#' может поглотить 0, 1, ... слов
            return go(i + 1, j) or (j < len(k) and go(i, j + 1))
        if j == len(k):
            return False
        if p[i] == "*" or p[i] == k[j]:
            return go(i + 1, j + 1)
        return False

    return go(0, 0)


def match_any(patterns, routing_key: str) -> bool:
    """True, если ключ подходит хотя бы под один шаблон из списка."""
    return any(match_topic(p, routing_key) for p in patterns)
