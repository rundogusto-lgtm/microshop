"""Запуск всего проекта MicroShop одной командой.

    python run.py            — запустить брокер, сервисы и панель
    python run.py --fresh    — предварительно очистить базы данных (сброс к началу)
    python run.py --no-browser — не открывать браузер автоматически

Порядок запуска важен:
    1. Брокер сообщений (модуль обмена данными).
    2. Потребители (склад, заказы, уведомления) — объявляют свои очереди.
    3. Каталог — наполняет витрину и публикует product.created (склад уже слушает).
    4. Веб-панель.

Остановка: Ctrl+C (или закройте окно терминала).
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.request
import webbrowser
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA_DIR = Path(os.environ.get("MICROSHOP_DATA_DIR", ROOT / "data"))
LOG_DIR = DATA_DIR / "logs"
PY = sys.executable

BROKER_PORT = 8100
CATALOG_PORT = 8101
ORDERS_PORT = 8102
WAREHOUSE_PORT = 8103
NOTIFICATIONS_PORT = 8104
PANEL_PORT = 8080

# (ключ, человекочитаемое имя, модуль Python, порт)
SERVICES = [
    ("broker", "Брокер сообщений", "broker.server", BROKER_PORT),
    ("warehouse", "Склад", "services.warehouse.main", WAREHOUSE_PORT),
    ("orders", "Заказы", "services.orders.main", ORDERS_PORT),
    ("notifications", "Уведомления", "services.notifications.main", NOTIFICATIONS_PORT),
    ("catalog", "Каталог", "services.catalog.main", CATALOG_PORT),
    ("panel", "Веб-панель", "panel.main", PANEL_PORT),
]
PORTS = {key: port for key, _, _, port in SERVICES}
NAMES = {key: name for key, name, _, _ in SERVICES}
REQUIRED_QUEUES = {"warehouse.inbox", "orders.inbox", "notifications.inbox"}


def http_get_json(url: str, timeout: float = 1.0):
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def wait_http(url: str, timeout: float = 20.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            http_get_json(url, timeout=1.0)
            return True
        except Exception:  # noqa: BLE001
            time.sleep(0.2)
    return False


def wait_queues(timeout: float = 15.0) -> bool:
    """Ждёт, пока сервисы-потребители объявят свои очереди в брокере."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            stats = http_get_json(f"http://127.0.0.1:{BROKER_PORT}/api/v1/stats")
            names = {q["name"] for q in stats.get("queues", [])}
            if REQUIRED_QUEUES.issubset(names):
                return True
        except Exception:  # noqa: BLE001
            pass
        time.sleep(0.2)
    return False


def port_in_use(port: int) -> bool:
    import socket

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(0.3)
        return s.connect_ex(("127.0.0.1", port)) == 0


def clean_data() -> None:
    if not DATA_DIR.exists():
        return
    for pattern in ("*.db", "*.db-wal", "*.db-shm"):
        for f in DATA_DIR.glob(pattern):
            try:
                f.unlink()
            except OSError:
                pass


def main() -> int:
    # При перенаправлении вывода (файл/пайп) используем UTF-8, в консоли — её кодировку
    for stream in (sys.stdout, sys.stderr):
        try:
            if stream.isatty():
                stream.reconfigure(errors="replace", line_buffering=True)
            else:
                stream.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
        except Exception:  # noqa: BLE001
            pass

    parser = argparse.ArgumentParser(description="Запуск MicroShop")
    parser.add_argument("--fresh", action="store_true", help="очистить базы данных перед запуском")
    parser.add_argument("--no-browser", action="store_true", help="не открывать браузер")
    args = parser.parse_args()

    for port in PORTS.values():
        if port_in_use(port):
            print(f"[!] Порт {port} уже занят. Возможно, MicroShop уже запущен. Закройте другой экземпляр и повторите.")
            return 1

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    if args.fresh:
        clean_data()
        print("- Базы данных очищены (режим --fresh)")

    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    env["PYTHONUNBUFFERED"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"

    procs: dict[str, subprocess.Popen] = {}
    log_files = {}

    def start(key: str) -> None:
        module = next(m for k, _, m, _ in SERVICES if k == key)
        log_path = LOG_DIR / f"{key}.log"
        log_file = open(log_path, "w", encoding="utf-8", errors="replace")
        log_files[key] = log_file
        creation = 0
        if os.name == "nt":
            creation = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        procs[key] = subprocess.Popen(
            [PY, "-m", module],
            cwd=str(ROOT),
            env=env,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            creationflags=creation,
        )

    def stop_all() -> None:
        for p in procs.values():
            if p.poll() is None:
                try:
                    p.terminate()
                except Exception:  # noqa: BLE001
                    pass
        deadline = time.time() + 4
        for p in procs.values():
            remaining = max(0.0, deadline - time.time())
            try:
                p.wait(timeout=remaining)
            except Exception:  # noqa: BLE001
                try:
                    p.kill()
                except Exception:  # noqa: BLE001
                    pass
        for f in log_files.values():
            try:
                f.close()
            except Exception:  # noqa: BLE001
                pass

    print("Запуск MicroShop...")
    try:
        # 1. Брокер
        start("broker")
        if not wait_http(f"http://127.0.0.1:{BROKER_PORT}/health", 20):
            raise RuntimeError("Брокер не запустился — смотрите data/logs/broker.log")
        print(f"  [OK] Брокер сообщений  http://127.0.0.1:{BROKER_PORT}")

        # 2. Потребители объявляют очереди
        for key in ("warehouse", "orders", "notifications"):
            start(key)
        for key in ("warehouse", "orders", "notifications"):
            if not wait_http(f"http://127.0.0.1:{PORTS[key]}/health", 20):
                raise RuntimeError(f"Сервис '{NAMES[key]}' не запустился — смотрите data/logs/{key}.log")
            print(f"  [OK] {NAMES[key]:<16} http://127.0.0.1:{PORTS[key]}")
        if not wait_queues(15):
            raise RuntimeError("Сервисы не объявили очереди в брокере — смотрите логи в data/logs")

        # 3. Каталог (после объявления очередей, чтобы события попали на склад)
        start("catalog")
        if not wait_http(f"http://127.0.0.1:{CATALOG_PORT}/health", 30):
            raise RuntimeError("Каталог не запустился — смотрите data/logs/catalog.log")
        print(f"  [OK] Каталог           http://127.0.0.1:{CATALOG_PORT}")

        # 4. Панель
        start("panel")
        if not wait_http(f"http://127.0.0.1:{PANEL_PORT}/health", 20):
            raise RuntimeError("Веб-панель не запустилась — смотрите data/logs/panel.log")
        print(f"  [OK] Веб-панель        http://127.0.0.1:{PANEL_PORT}")

        # Небольшая пауза, чтобы склад успел обработать начальные события каталога
        time.sleep(1.0)

        print()
        print("=" * 64)
        print("  MicroShop запущен!  Откройте в браузере:  http://127.0.0.1:8080")
        print("  Остановка: Ctrl+C.  Логи сервисов: data/logs/*.log")
        print("=" * 64)

        if not args.no_browser:
            try:
                webbrowser.open(f"http://127.0.0.1:{PANEL_PORT}")
            except Exception:  # noqa: BLE001
                pass

        reported_down: set[str] = set()
        while True:
            time.sleep(0.5)
            for key, p in procs.items():
                if p.poll() is not None and key not in reported_down:
                    reported_down.add(key)
                    print(f"[!] Сервис '{NAMES[key]}' остановился (код {p.returncode}). Остальные продолжают работу.")
                    print(f"    Подробности: data/logs/{key}.log")
    except KeyboardInterrupt:
        print("\nОстановка MicroShop...")
    except RuntimeError as exc:
        print(f"\n[ОШИБКА] {exc}")
        return 1
    finally:
        stop_all()
    print("Готово.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
