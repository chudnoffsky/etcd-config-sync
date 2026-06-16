"""тесты исполнителя reload-команды (debounce)"""

from __future__ import annotations

import threading
import time

from etcd_config_sync.reloader import Reloader


class _CountingReloader(Reloader):
    """Reloader, который вместо запуска команды считает число вызовов"""
    def __init__(self, debounce_seconds):
        super().__init__(command="dummy", debounce_seconds=debounce_seconds)
        self.calls = 0
        self._event = threading.Event()

    def _execute(self):  # перекрываем реальный запуск команды
        self.calls += 1
        self._event.set()

    def wait_executed(self, timeout):
        return self._event.wait(timeout)


def test_debounce_collapses_many_requests_into_one():
    r = _CountingReloader(debounce_seconds=0.3)
    r.start()
    try:
        # десять запросов подряд должны схлопнуться в один запуск команды
        for _ in range(10):
            r.request_reload()
            time.sleep(0.02)
        assert r.wait_executed(timeout=2.0)
        time.sleep(0.4)  # дать время на возможный лишний запуск
        assert r.calls == 1
    finally:
        r.stop()


def test_no_command_means_no_thread():
    # если команда не задана, reloader ничего не запускает и не падает
    r = Reloader(command=None)
    r.start()
    r.request_reload()
    r.stop()
