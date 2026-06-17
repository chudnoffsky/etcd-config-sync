"""блокировка единственного экземпляра сервиса.

два экземпляра, синхронизирующих одни и те же директории, мешали бы друг другу
(гонки записи, повторные reload). Чтобы это исключить, на старте берем
эксклюзивную файловую блокировку (flock). Если она уже занята другим
процессом, стартовать нельзя.

используется как контекстный менеджер:

    with InstanceLock(path):
        run_service(...)
"""

from __future__ import annotations

import errno
import fcntl
import logging
import os
from typing import Optional

log = logging.getLogger(__name__)


class AlreadyRunning(Exception):
    """другой экземпляр сервиса уже держит блокировку"""


class InstanceLock:
    """эксклюзивная неблокирующая блокировка на lock-файле"""
    def __init__(self, path: str) -> None:
        self._path = path
        self._fd: Optional[int] = None

    def acquire(self) -> None:
        """берет блокировку. Бросает AlreadyRunning, если она занята"""
        directory = os.path.dirname(self._path) or "."
        os.makedirs(directory, exist_ok=True)
        fd = os.open(self._path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            # LOCK_EX, эксклюзивно, LOCK_NB, не ждать, а сразу падать, если занято
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            os.close(fd)
            if exc.errno in (errno.EWOULDBLOCK, errno.EACCES, errno.EAGAIN):
                raise AlreadyRunning(
                    f"другой экземпляр уже запущен (lock занят: {self._path})"
                ) from exc
            raise
        # записываем PID для удобства диагностики
        os.ftruncate(fd, 0)
        os.write(fd, f"{os.getpid()}\n".encode("ascii"))
        self._fd = fd
        log.info("блокировка экземпляра получена: %s", self._path)

    def release(self) -> None:
        """снимает блокировку"""
        if self._fd is not None:
            try:
                fcntl.flock(self._fd, fcntl.LOCK_UN)
            finally:
                os.close(self._fd)
                self._fd = None

    def __enter__(self) -> "InstanceLock":
        self.acquire()
        return self

    def __exit__(self, *exc: object) -> None:
        self.release()
