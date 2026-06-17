"""тесты инкрементального применения watch-событий (apply_batch)"""

from __future__ import annotations

from etcd_config_sync.config import Mapping
from etcd_config_sync.etcd_client import WatchEvent
from etcd_config_sync.state import StateStore, SyncState
from etcd_config_sync.syncer import Syncer


class _CountingStore(StateStore):
    """StateStore, считающий число фактических записей на диск"""
    def __init__(self, path):
        super().__init__(path)
        self.saves = 0

    def save(self, state):
        self.saves += 1
        super().save(state)


def _cfg(make_config, endpoints, tmp_path):
    return make_config(endpoints, [
        Mapping(prefix="/app/nginx/conf/", target_dir=str(tmp_path / "conf") + "/"),
    ])


def test_apply_batch_no_save_on_empty_heartbeat(etcd_endpoints, make_config, tmp_path):
    """A3: пустые batch без роста revision не пишут состояние на диск"""
    endpoints, _ = etcd_endpoints
    cfg = _cfg(make_config, endpoints, tmp_path)
    store = _CountingStore(cfg.state.path)
    # стартовое состояние с revision=100, чтобы heartbeat'ы с revision<=100 не двигали его
    store.save(SyncState(revision=100))
    base_saves = store.saves

    from etcd_config_sync.etcd_client import EtcdClient
    with EtcdClient(cfg.etcd) as client:
        syncer = Syncer(cfg, client, store)
        # 5 пустых heartbeat'ов со старым revision -> ни одной новой записи
        for _ in range(5):
            assert syncer.apply_batch([], header_revision=50) is False
        assert store.saves == base_saves


def test_apply_batch_saves_on_change(etcd_endpoints, make_config, tmp_path):
    """A3: событие PUT или рост revision -> состояние пишется"""
    endpoints, _ = etcd_endpoints
    cfg = _cfg(make_config, endpoints, tmp_path)
    store = _CountingStore(cfg.state.path)

    from etcd_config_sync.etcd_client import EtcdClient
    with EtcdClient(cfg.etcd) as client:
        syncer = Syncer(cfg, client, store)
        before = store.saves
        ev = WatchEvent(type="PUT", key=b"/app/nginx/conf/a.conf", value=b"data", mod_revision=5)
        assert syncer.apply_batch([ev], header_revision=5) is True
        assert store.saves == before + 1
        assert (tmp_path / "conf" / "a.conf").read_bytes() == b"data"

        # чистый рост revision без событий, тоже запись (продвинули позицию)
        before = store.saves
        assert syncer.apply_batch([], header_revision=10) is False
        assert store.saves == before + 1
