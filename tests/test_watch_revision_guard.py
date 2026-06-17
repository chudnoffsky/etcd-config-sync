"""A2: устойчивость watch к сохраненному revision из будущего"""

from __future__ import annotations

import threading
import time

import pytest

from etcd_config_sync.config import Mapping
from etcd_config_sync.etcd_client import EtcdClient
from etcd_config_sync.reloader import Reloader
from etcd_config_sync.state import StateStore, SyncState
from etcd_config_sync.syncer import Syncer
from etcd_config_sync.watcher import WatchManager

pytestmark = pytest.mark.integration


def _wait_for(predicate, timeout=5.0, interval=0.05):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


def test_watch_recovers_from_future_revision(etcd_endpoints, make_config, tmp_path):
    endpoints, fake = etcd_endpoints
    cfg = make_config(endpoints, [
        Mapping(prefix="/app/nginx/conf/", target_dir=str(tmp_path / "conf") + "/"),
    ])

    # сохраняем состояние с заведомо будущим revision
    StateStore(cfg.state.path).save(SyncState(revision=10**9))

    def _put(key, value):
        if fake is not None:
            fake.put(key, value)
        else:
            with EtcdClient(cfg.etcd) as c:
                c.put(key.encode(), value)

    with EtcdClient(cfg.etcd) as client:
        syncer = Syncer(cfg, client, StateStore(cfg.state.path))
        assert syncer.state.revision == 10**9  # действительно из будущего

        manager = WatchManager(syncer, client, Reloader(command=None),
                               [m.prefix for m in cfg.mappings])
        t = threading.Thread(target=manager.run, daemon=True)
        t.start()
        try:
            # сервис не должен зависнуть: после ресинка новые события доходят
            _put("/app/nginx/conf/new.conf", b"hello")
            assert _wait_for(lambda: (tmp_path / "conf" / "new.conf").exists())
        finally:
            manager.stop()
            t.join(timeout=3)
