"""состояние синхронизации (revision + хеши файлов) в JSON-файле

нужно, чтобы после перезапуска досинхронизировать только изменившееся и знать,
какие файлы наши, чтобы удалять их при удалении ключей. Пишется атомарно
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
from dataclasses import dataclass, field
from typing import Dict

log = logging.getLogger(__name__)


@dataclass
class FileRecord:
    """запись об одном синхронизированном файле"""
    key: str            # исходный ключ etcd
    sha256: str         # хэш содержимого (чтобы не перезаписывать без необходимости)
    mod_revision: int   # mod_revision ключа на момент записи (для диагностики)


@dataclass
class SyncState:
    """полное состояние синхронизации, сериализуемое в JSON"""
    revision: int = 0
    # ключ словаря, абсолютный путь файла на диске
    files: Dict[str, FileRecord] = field(default_factory=dict)


class StateStore:
    """загрузка/сохранение SyncState из файла на диске"""
    def __init__(self, path: str) -> None:
        self._path = path

    def load(self) -> SyncState:
        """читает состояние. Если файла нет или он поврежден, возвращает пустое"""
        if not os.path.exists(self._path):
            return SyncState()
        try:
            with open(self._path, "r", encoding="utf-8") as fh:
                raw = json.load(fh)
        except (json.JSONDecodeError, OSError) as exc:
            log.warning("не удалось прочитать состояние %s (%s) - начинаю с чистого", self._path, exc)
            return SyncState()

        files = {
            path: FileRecord(
                key=rec.get("key", ""),
                sha256=rec.get("sha256", ""),
                mod_revision=int(rec.get("mod_revision", 0)),
            )
            for path, rec in (raw.get("files") or {}).items()
        }
        return SyncState(revision=int(raw.get("revision", 0)), files=files)

    def save(self, state: SyncState) -> None:
        """атомарно сохраняет состояние на диск"""
        directory = os.path.dirname(self._path) or "."
        os.makedirs(directory, exist_ok=True)

        payload = {
            "revision": state.revision,
            "files": {
                path: {"key": rec.key, "sha256": rec.sha256, "mod_revision": rec.mod_revision}
                for path, rec in state.files.items()
            },
        }

        fd, tmp_path = tempfile.mkstemp(prefix=".state-", dir=directory)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(payload, fh, ensure_ascii=False, indent=2)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, self._path)
        except Exception:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            raise
