"""тесты клиента etcd (против тест дабла или реального кластера)"""

from __future__ import annotations

import pytest

from etcd_config_sync.config import EtcdConfig
from etcd_config_sync.etcd_client import EtcdClient, prefix_range_end

pytestmark = pytest.mark.integration


def test_prefix_range_end():
    # стандартный случай: последний байт увеличивается на 1
    assert prefix_range_end(b"/app/") == b"/app0"  # '/' + 'app' + chr(ord('/')+1)
    # все байты 0xFF -> спецзначение "до конца"
    assert prefix_range_end(b"\xff\xff") == b"\x00"


def _put(client, fake, key, value):
    if fake is not None:
        fake.put(key, value)
    else:
        client.put(key.encode("utf-8"), value)


def test_get_prefix_and_paging(etcd_endpoints):
    endpoints, fake = etcd_endpoints
    cfg = EtcdConfig(endpoints=endpoints, timeout_seconds=3.0)
    # page_limit=2, чтобы проверить постраничное чтение
    with EtcdClient(cfg, page_limit=2) as client:
        for i in range(5):
            _put(client, fake, f"/app/k/{i}", f"v{i}".encode())
        # лишний ключ вне префикса, не должен попасть в выборку
        _put(client, fake, "/other/x", b"nope")

        kvs, rev = client.get_prefix(b"/app/k/")
        keys = sorted(kv.key.decode() for kv in kvs)
        assert keys == [f"/app/k/{i}" for i in range(5)]
        assert rev > 0


def test_delete_prefix(etcd_endpoints):
    endpoints, fake = etcd_endpoints
    cfg = EtcdConfig(endpoints=endpoints, timeout_seconds=3.0)
    with EtcdClient(cfg) as client:
        _put(client, fake, "/del/a", b"1")
        _put(client, fake, "/del/b", b"2")
        client.delete_prefix(b"/del/")
        kvs, _ = client.get_prefix(b"/del/")
        assert kvs == []


def test_failover_to_alive_node(etcd_endpoints):
    endpoints, fake = etcd_endpoints
    # первый адрес заведомо мертвый, клиент должен перейти к живому
    cfg = EtcdConfig(endpoints=["http://127.0.0.1:1"] + endpoints, timeout_seconds=3.0)
    with EtcdClient(cfg) as client:
        _put(client, fake, "/fo/a", b"ok")
        kvs, _ = client.get_prefix(b"/fo/")
        assert len(kvs) == 1 and kvs[0].value == b"ok"
