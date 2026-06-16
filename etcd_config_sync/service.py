"""сборка компонентов (этап 6: полная синхронизация + reload команда)"""

from __future__ import annotations

import logging

from .config import Config
from .etcd_client import EtcdClient
from .reloader import Reloader
from .state import StateStore
from .syncer import Syncer

log = logging.getLogger(__name__)


def run_once(cfg: Config) -> bool:
    """полная синхронизация + reload при изменениях. Возвращает True, если менялось"""
    store = StateStore(cfg.state.path)
    with EtcdClient(cfg.etcd) as client:
        syncer = Syncer(cfg, client, store)
        changed = syncer.reconcile()

    if changed and cfg.reload.command:
        reloader = Reloader(cfg.reload.command, cfg.reload.debounce_seconds)
        # в разовом режиме debounce не нужен, выполняем сразу и синхронно
        reloader._execute()  # noqa: SLF001
    return changed
