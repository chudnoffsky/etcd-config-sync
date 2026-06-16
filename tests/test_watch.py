"""интеграционные тесты слежения за изменениями (watch)"""

from __future__ import annotations

import threading
import time

import pytest

from etcd_config_sync.config import Mapping
from etcd_config_sync.etcd_client import EtcdClient
from etcd_config_sync.reloader import Reloader
from etcd_config_sync.state import StateStore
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


def _mappings(tmp_path):
    return [Mapping(prefix="/app/nginx/conf/", target_dir=str(tmp_path / "conf") + "/")]


def _put(client, fake, key, value):
    if fake is not None:
        fake.put(key, value)
    else:
        client.put(key.encode("utf-8"), value)


def _del(client, fake, key):
    if fake is not None:
        fake.delete(key)
    else:
        client.delete_prefix(key.encode("utf-8"))


def test_watch_put_and_delete(etcd_endpoints, make_config, tmp_path):
    endpoints, fake = etcd_endpoints
    cfg = make_config(endpoints, _mappings(tmp_path))

    with EtcdClient(cfg.etcd) as client:
        syncer = Syncer(cfg, client, StateStore(cfg.state.path))
        syncer.reconcile()  # зафиксировать стартовый revision

        manager = WatchManager(syncer, client, Reloader(command=None),
                               [m.prefix for m in cfg.mappings])
        t = threading.Thread(target=manager.run, daemon=True)
        t.start()
        try:
            # PUT -> файл появляется
            _put(client, fake, "/app/nginx/conf/new.conf", b"hello")
            assert _wait_for(lambda: (tmp_path / "conf" / "new.conf").exists())
            assert (tmp_path / "conf" / "new.conf").read_bytes() == b"hello"

            # DELETE -> файл исчезает (требование №5)
            _del(client, fake, "/app/nginx/conf/new.conf")
            assert _wait_for(lambda: not (tmp_path / "conf" / "new.conf").exists())
        finally:
            manager.stop()
            t.join(timeout=3)


def test_watch_triggers_reload(etcd_endpoints, make_config, tmp_path):
    endpoints, fake = etcd_endpoints
    cfg = make_config(endpoints, _mappings(tmp_path))

    # считаем, сколько раз вызвался reload
    reload_calls = {"n": 0}

    class CountingReloader(Reloader):
        def request_reload(self):
            reload_calls["n"] += 1

    with EtcdClient(cfg.etcd) as client:
        syncer = Syncer(cfg, client, StateStore(cfg.state.path))
        syncer.reconcile()
        manager = WatchManager(syncer, client, CountingReloader(command="x"),
                               [m.prefix for m in cfg.mappings])
        t = threading.Thread(target=manager.run, daemon=True)
        t.start()
        try:
            _put(client, fake, "/app/nginx/conf/r.conf", b"v")
            assert _wait_for(lambda: reload_calls["n"] >= 1)
        finally:
            manager.stop()
            t.join(timeout=3)
