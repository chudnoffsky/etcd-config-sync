"""C1: jitter в backoff watcher"""

from __future__ import annotations

from etcd_config_sync.reloader import Reloader
from etcd_config_sync.syncer import Syncer
from etcd_config_sync.watcher import WatchManager


def test_jitter_within_range():
    m = WatchManager(syncer=object.__new__(Syncer), client=None,
                     reloader=Reloader(command=None), prefixes=[], max_backoff=30.0)
    for backoff in (1.0, 2.0, 8.0):
        for _ in range(200):
            d = m._jittered(backoff)
            assert 0.5 * backoff <= d <= 1.5 * backoff


def test_jitter_capped_at_max():
    m = WatchManager(syncer=object.__new__(Syncer), client=None,
                     reloader=Reloader(command=None), prefixes=[], max_backoff=10.0)
    for _ in range(200):
        d = m._jittered(100.0)   # 0.5..1.5 * 100 = 50..150, но ограничено max_backoff=10
        assert d <= 10.0
