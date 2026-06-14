"""сборка компонентов (этап 5: одноразовая полная синхронизация).

на этом этапе доступен только режим полной сверки: читаем актуальное состояние
из etcd и приводим к нему файлы на диске
"""

from __future__ import annotations

import logging

from .config import Config
from .etcd_client import EtcdClient
from .state import StateStore
from .syncer import Syncer

log = logging.getLogger(__name__)


def run_once(cfg: Config) -> bool:
    """делает одну полную синхронизацию. Возвращает True, если файлы менялись"""
    store = StateStore(cfg.state.path)
    with EtcdClient(cfg.etcd) as client:
        syncer = Syncer(cfg, client, store)
        return syncer.reconcile()
