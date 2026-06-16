"""запуск reload-команды с дебаунсом: пачка изменений сводится к одному вызову

команда запускается не на каждое изменение, а один раз после короткой паузы
без новых изменений. Выполняется в фоновом потоке, чтобы не блокировать watch
"""

from __future__ import annotations

import logging
import shlex
import subprocess
import threading
import time
from typing import Optional

log = logging.getLogger(__name__)


class Reloader:
    """фоновый исполнитель reload-команды с debounce"""
    def __init__(self, command: Optional[str], debounce_seconds: float = 2.0) -> None:
        self._command = command
        self._debounce = debounce_seconds

        self._cond = threading.Condition()
        self._pending = False          # есть невыполненный запрос на reload
        self._deadline = 0.0           # время, когда можно запускать
        self._stop = False
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        """запускает фоновый поток. Если команда не задана, ничего не делает"""
        if not self._command:
            log.info("reload команда не задана - перезагрузка отключена")
            return
        self._thread = threading.Thread(target=self._run_loop, name="reloader", daemon=True)
        self._thread.start()

    def request_reload(self) -> None:
        """сообщает, что файлы изменились и нужно (с задержкой) выполнить команду"""
        if not self._command:
            return
        with self._cond:
            self._pending = True
            self._deadline = time.monotonic() + self._debounce
            self._cond.notify_all()

    def stop(self) -> None:
        """останавливает фоновый поток"""
        with self._cond:
            self._stop = True
            self._cond.notify_all()
        if self._thread:
            self._thread.join(timeout=self._debounce + 5)

    def _run_loop(self) -> None:
        while True:
            with self._cond:
                # ждем, пока появится запрос или поступит команда на остановку
                while not self._pending and not self._stop:
                    self._cond.wait()
                if self._stop and not self._pending:
                    return
                # ждем тишины: если в это время прилетит новый request_reload,
                # deadline сдвинется и мы подождем еще
                now = time.monotonic()
                while not self._stop and now < self._deadline:
                    self._cond.wait(timeout=self._deadline - now)
                    now = time.monotonic()
                if self._stop and not self._pending:
                    return
                self._pending = False

            self._execute()

    def _execute(self) -> None:
        """синхронно выполняет команду и логирует результат. Не роняет сервис при ошибке"""
        assert self._command is not None
        log.info("выполняю reload-команду: %s", self._command)
        try:
            result = subprocess.run(
                shlex.split(self._command),
                capture_output=True,
                text=True,
                timeout=60,
            )
            if result.returncode == 0:
                log.info("reload команда успешно выполнена")
            else:
                log.error(
                    "reload команда завершилась с кодом %d: %s",
                    result.returncode,
                    (result.stderr or result.stdout).strip(),
                )
        except FileNotFoundError:
            log.error("reload команда не найдена: %s", self._command)
        except subprocess.TimeoutExpired:
            log.error("reload команда превысила таймаут")
        except Exception as exc:  # на всякий случай, сервис не должен падать из-за релоада
            log.error("ошибка при выполнении reload-команды: %s", exc)
