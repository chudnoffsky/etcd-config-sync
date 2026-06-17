"""ядро синхронизации: приведение файлов на диске в соответствие с etcd.

здесь две основные операции:

* Syncer.reconcile, полная сверка. Читает все ключи под нашими
  префиксами (согласованным снимком на одном revision), записывает новые/измененные
  файлы, удаляет файлы, чьи ключи исчезли. Используется на старте и после
  обрыва сети.

* Syncer.apply_batch, применяет пачку watch-событий (PUT/DELETE) в
  процессе нормальной работы. Это дешевый инкрементальный путь.

обе операции возвращают признак что-то реально изменилось, по нему сервис
решает, дергать ли reload-команду
"""

from __future__ import annotations

import logging
from typing import List

from . import fileio, mapping
from .config import Config
from .etcd_client import EtcdClient, WatchEvent
from .metrics import Metrics
from .state import FileRecord, StateStore, SyncState

log = logging.getLogger(__name__)


class Syncer:
    """связывает etcd, файловую систему и состояние синхронизации"""
    def __init__(self, cfg: Config, client: EtcdClient, store: StateStore,
                 metrics: "Metrics | None" = None) -> None:
        self._cfg = cfg
        self._client = client
        self._store = store
        self._metrics = metrics or Metrics()
        self.state: SyncState = store.load()


    def reconcile(self) -> bool:
        """полностью сверяет диск с etcd. Возвращает True, если были изменения.

        алгоритм:

        1. читаем все ключи под всеми префиксами на ОДНОМ revision (согласованный
           снимок). Строим карту путь файла -> (содержимое, ключ, mod_revision).
        2. файлы, которые есть в нашем состоянии, но отсутствуют в снимке -
           удаляем (ключ убрали из etcd).
        3. файлы из снимка, которых нет в состоянии или у которых поменялся хэш -
           перезаписываем.
        4. сохраняем новое состояние с актуальным revision
        """
        desired: dict = {}   # path -> (content, key, mod_revision)
        snapshot_rev = 0

        for m in self._cfg.mappings:
            kvs, snapshot_rev = self._client.get_prefix(m.prefix.encode("utf-8"), snapshot_rev)
            for kv in kvs:
                key = kv.key.decode("utf-8")
                path = mapping.key_to_path(m, key)
                if path:
                    desired[path] = (kv.value, key, kv.mod_revision)

        changed = False
        new_files: dict = {}

        # 2. удаляем файлы, чьих ключей больше нет в etcd
        for path in list(self.state.files.keys()):
            if path not in desired:
                # changed (и, как следствие, reload) взводим ТОЛЬКО если файл реально
                # был на диске и мы его удалили, если файла уже не было (остался лишь
                # хвост в состоянии), просто выкидываем запись, без лишнего reload
                if fileio.remove_file(path):
                    log.info("удален файл (ключ исчез из etcd): %s", path)
                    changed = True
                    self._metrics.incr("files_deleted")

        # 3. записываем новые/измененные файлы
        for path, (content, key, mod_rev) in desired.items():
            digest = fileio.sha256_bytes(content)
            old = self.state.files.get(path)
            if old is None or old.sha256 != digest:
                file_mode = self._mode_for_path(path)
                fileio.atomic_write(path, content, file_mode)
                log.info("синхронизирован файл: %s", path)
                changed = True
                self._metrics.incr("files_written")
            new_files[path] = FileRecord(key=key, sha256=digest, mod_revision=mod_rev)

        # 4. фиксируем состояние
        self.state = SyncState(revision=snapshot_rev, files=new_files)
        self._store.save(self.state)
        self._metrics.incr("reconciles")
        self._metrics.mark_sync_ok(snapshot_rev)

        if changed:
            log.info("полная синхронизация завершена, есть изменения (revision=%d)", snapshot_rev)
        else:
            log.info("полная синхронизация завершена, изменений нет (revision=%d)", snapshot_rev)
        return changed


    def apply_batch(self, events: List[WatchEvent], header_revision: int) -> bool:
        """применяет пачку watch-событий. Возвращает True, если что-то изменилось"""
        changed = False
        for ev in events:
            key = ev.key.decode("utf-8")
            if ev.type == "DELETE":
                if self._apply_delete(key):
                    changed = True
                    self._metrics.incr("files_deleted")
            else:  # PUT
                if self._apply_put(key, ev.value, ev.mod_revision):
                    changed = True
                    self._metrics.incr("files_written")
        if events:
            self._metrics.incr("watch_events", len(events))

        # продвигаем revision даже если событий не было (heartbeat от etcd) -
        # это удешевляет возможный последующий ресинк
        revision_advanced = header_revision > self.state.revision
        if revision_advanced:
            self.state.revision = header_revision

        # на диск пишем ТОЛЬКО при реальных изменениях (файлы поменялись или
        # продвинулся revision), иначе пустые heartbeat'ы дергали бы fsync впустую
        if changed or revision_advanced:
            self._store.save(self.state)
            self._metrics.mark_sync_ok(self.state.revision)
        return changed

    def _apply_put(self, key: str, content: bytes, mod_rev: int) -> bool:
        changed = False
        for m in self._cfg.mappings:
            path = mapping.key_to_path(m, key)
            if not path:
                continue
            digest = fileio.sha256_bytes(content)
            old = self.state.files.get(path)
            if old is None or old.sha256 != digest:
                fileio.atomic_write(path, content, m.file_mode)
                self.state.files[path] = FileRecord(key=key, sha256=digest, mod_revision=mod_rev)
                log.info("обновлен файл: %s", path)
                changed = True
        return changed

    def _apply_delete(self, key: str) -> bool:
        changed = False
        for path in mapping.resolve_paths(self._cfg.mappings, key):
            if fileio.remove_file(path):
                log.info("удален файл (ключ удален из etcd): %s", path)
                changed = True
            self.state.files.pop(path, None)
        return changed


    def _mode_for_path(self, path: str) -> int:
        """определяет права на файл по тому правилу, в чью директорию он попадает"""
        for m in self._cfg.mappings:
            root = m.target_dir.rstrip("/")
            if path == root or path.startswith(root + "/"):
                return m.file_mode
        return 0o644
