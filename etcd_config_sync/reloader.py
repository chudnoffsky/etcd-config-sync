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
    def __init__(self, command: Optional[str], debounce_seconds: float = 2.0,
                 validate_command: Optional[str] = None, retries: int = 0,
                 retry_backoff_seconds: float = 2.0) -> None:
        self._command = command
        self._debounce = debounce_seconds
        self._validate_command = validate_command
        self._retries = max(0, retries)
        self._retry_backoff = retry_backoff_seconds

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
        """проверяет конфиг (если задано) и выполняет reload-команду с ретраями.

        логика:

        * если задан validate_command (например nginx -t) и он завершился
          неуспешно, reload НЕ выполняем (чтобы не уронить живой сервис битым
          конфигом), а лишь логируем ошибку. Запрос остается висеть, чтобы повтор
          произошел на следующем цикле изменений;
        * саму reload-команду при ненулевом коде повторяем до retries раз с
          нарастающей паузой.

        никогда не роняет сервис: все ошибки только логируются
        """
        assert self._command is not None

        # 1. предварительная проверка конфигурации
        if self._validate_command:
            code, err = self._run(self._validate_command)
            if code != 0:
                log.error(
                    "проверка конфигурации не пройдена (%s, код %s): %s - reload пропущен",
                    self._validate_command, code, err,
                )
                # оставляем грязный флаг: при следующем изменении проверим снова
                with self._cond:
                    self._pending = True
                    self._deadline = time.monotonic() + max(self._debounce, 5.0)
                return

        # 2. выполнение reload с ограниченным числом повторов
        attempts = self._retries + 1
        for attempt in range(1, attempts + 1):
            log.info("выполняю reload-команду (попытка %d/%d): %s", attempt, attempts, self._command)
            code, err = self._run(self._command)
            if code == 0:
                log.info("reload команда успешно выполнена")
                return
            log.error("reload команда завершилась с кодом %s: %s", code, err)
            if attempt < attempts and not self._stop:
                # нарастающая пауза; прерываемся, если сервис останавливают
                with self._cond:
                    self._cond.wait(timeout=self._retry_backoff * attempt)
        log.error("reload команда не удалась после %d попыток", attempts)

    def _run(self, command: str) -> tuple:
        """запускает команду без shell. Возвращает (код возврата, текст ошибки).

        код возврата None означает, что команду не удалось даже запустить
        (не найдена, таймаут и т.п.)
        """
        try:
            result = subprocess.run(
                shlex.split(command),
                capture_output=True,
                text=True,
                timeout=60,
            )
            return result.returncode, (result.stderr or result.stdout).strip()
        except FileNotFoundError:
            return None, f"команда не найдена: {command}"
        except subprocess.TimeoutExpired:
            return None, "превышен таймаут выполнения"
        except Exception as exc:  # сервис не должен падать из-за релоада
            return None, str(exc)
