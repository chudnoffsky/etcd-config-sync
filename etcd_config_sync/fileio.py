"""безопасная работа с файлами на диске.

запись делаем атомарно: пишем во временный файл рядом с целевым, сбрасываем на
диск (fsync) и атомарно переименовываем (os.replace). Так в целевом файле
никогда не окажется половины содержимого, даже если сервис убьют в момент
записи. Это важно: nginx/haproxy могут перечитать файл в любой момент
"""

from __future__ import annotations

import hashlib
import logging
import os
import tempfile

log = logging.getLogger(__name__)


def sha256_bytes(data: bytes) -> str:
    """хэш содержимого. По нему сравниваем нужно ли вообще перезаписывать файл"""
    return hashlib.sha256(data).hexdigest()


def atomic_write(path: str, content: bytes, mode: int = 0o644) -> None:
    """атомарно записывает content в файл path с правами mode.

    создает родительские директории при необходимости
    """
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)

    # временный файл создаем в той же директории, иначе os.replace может не быть
    # атомарным (перенос между разными ФС)
    fd, tmp_path = tempfile.mkstemp(prefix=".tmp-", dir=directory)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(content)
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp_path, mode)
        os.replace(tmp_path, path)
        log.debug("записан файл %s (%d байт)", path, len(content))
    except Exception:
        # подчищаем временный файл, если что-то пошло не так
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


def remove_file(path: str) -> bool:
    """удаляет файл. Возвращает True, если файл существовал и был удален"""
    try:
        os.unlink(path)
        log.debug("удален файл %s", path)
        return True
    except FileNotFoundError:
        return False
