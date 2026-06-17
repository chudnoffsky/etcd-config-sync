"""интеграционные тесты полной сверки (reconcile)"""

from __future__ import annotations

import pytest

from etcd_config_sync.config import Mapping
from etcd_config_sync.etcd_client import EtcdClient
from etcd_config_sync.state import StateStore
from etcd_config_sync.syncer import Syncer

pytestmark = pytest.mark.integration


def _mappings(tmp_path):
    return [
        Mapping(prefix="/app/nginx/conf/", target_dir=str(tmp_path / "conf") + "/"),
        Mapping(prefix="/app/nginx/ssl/", target_dir=str(tmp_path / "ssl") + "/"),
    ]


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


def test_reconcile_writes_files(etcd_endpoints, make_config, tmp_path):
    endpoints, fake = etcd_endpoints
    cfg = make_config(endpoints, _mappings(tmp_path))
    with EtcdClient(cfg.etcd) as client:
        _put(client, fake, "/app/nginx/conf/site.conf", b"server {}\n")
        _put(client, fake, "/app/nginx/ssl/server.crt", b"CERT")

        syncer = Syncer(cfg, client, StateStore(cfg.state.path))
        assert syncer.reconcile() is True
        assert (tmp_path / "conf" / "site.conf").read_bytes() == b"server {}\n"
        assert (tmp_path / "ssl" / "server.crt").read_bytes() == b"CERT"


def test_reconcile_no_change_is_idempotent(etcd_endpoints, make_config, tmp_path):
    endpoints, fake = etcd_endpoints
    cfg = make_config(endpoints, _mappings(tmp_path))
    with EtcdClient(cfg.etcd) as client:
        _put(client, fake, "/app/nginx/conf/site.conf", b"data")
        syncer = Syncer(cfg, client, StateStore(cfg.state.path))
        assert syncer.reconcile() is True   # первый раз, записали
        assert syncer.reconcile() is False  # второй раз, без изменений


def test_reconcile_deletes_orphan_file(etcd_endpoints, make_config, tmp_path):
    endpoints, fake = etcd_endpoints
    cfg = make_config(endpoints, _mappings(tmp_path))
    with EtcdClient(cfg.etcd) as client:
        _put(client, fake, "/app/nginx/conf/a.conf", b"A")
        _put(client, fake, "/app/nginx/conf/b.conf", b"B")
        syncer = Syncer(cfg, client, StateStore(cfg.state.path))
        syncer.reconcile()

        # удаляем ключ -> файл должен исчезнуть (требование №5)
        _del(client, fake, "/app/nginx/conf/b.conf")
        assert syncer.reconcile() is True
        assert (tmp_path / "conf" / "a.conf").exists()
        assert not (tmp_path / "conf" / "b.conf").exists()


def test_reconcile_state_persists_revision(etcd_endpoints, make_config, tmp_path):
    endpoints, fake = etcd_endpoints
    cfg = make_config(endpoints, _mappings(tmp_path))
    with EtcdClient(cfg.etcd) as client:
        _put(client, fake, "/app/nginx/conf/a.conf", b"A")
        syncer = Syncer(cfg, client, StateStore(cfg.state.path))
        syncer.reconcile()
        # состояние перечитываем с диска, revision и список файлов сохранились
        reloaded = StateStore(cfg.state.path).load()
        assert reloaded.revision > 0
        assert any("a.conf" in p for p in reloaded.files)


def test_reconcile_no_reload_when_file_already_absent(etcd_endpoints, make_config, tmp_path):
    """A1: ключ исчез И файла на диске уже нет -> запись чистится, но reload не нужен"""
    endpoints, fake = etcd_endpoints
    cfg = make_config(endpoints, _mappings(tmp_path))
    with EtcdClient(cfg.etcd) as client:
        _put(client, fake, "/app/nginx/conf/a.conf", b"A")
        syncer = Syncer(cfg, client, StateStore(cfg.state.path))
        syncer.reconcile()

        # ключ удаляем из etcd И вручную удаляем файл с диска (имитируем,
        # что его уже нет, например, кто-то почистил каталог)
        _del(client, fake, "/app/nginx/conf/a.conf")
        (tmp_path / "conf" / "a.conf").unlink()

        # запись из состояния должна уйти, но изменений на диске нет -> reload не нужен
        assert syncer.reconcile() is False
        reloaded = StateStore(cfg.state.path).load()
        assert not any("a.conf" in p for p in reloaded.files)


def test_reconcile_resets_revision_to_cluster_snapshot(etcd_endpoints, make_config, tmp_path):
    """A4: reconcile приводит revision к текущему снимку кластера (опора инварианта).

    именно это делает безопасным хранение единого revision на все префиксы:
    после полной сверки watch стартует с корректной, не протухшей позиции
    """
    endpoints, fake = etcd_endpoints
    cfg = make_config(endpoints, _mappings(tmp_path))
    with EtcdClient(cfg.etcd) as client:
        _put(client, fake, "/app/nginx/conf/a.conf", b"A")
        syncer = Syncer(cfg, client, StateStore(cfg.state.path))
        syncer.reconcile()
        assert syncer.state.revision == client.get_status_revision()
