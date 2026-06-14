"""тесты загрузки и валидации конфигурации"""

from __future__ import annotations

import pytest

from etcd_config_sync.config import ConfigError, load_config


def _write(tmp_path, text):
    p = tmp_path / "config.yaml"
    p.write_text(text, encoding="utf-8")
    return str(p)


def test_valid_config(tmp_path):
    path = _write(tmp_path, """
etcd:
  endpoints:
    - http://a:2379
    - http://b:2379/
mappings:
  - prefix: /app/nginx/ssl/*
    target_dir: /etc/nginx/ssl
    file_mode: "0600"
  - prefix: /app/nginx/conf/
    target_dir: /etc/nginx/conf.d/
reload:
  command: nginx -s reload
""")
    cfg = load_config(path)
    # хвостовой "/" у endpoint убирается
    assert cfg.etcd.endpoints == ["http://a:2379", "http://b:2379"]
    # звездочка убрана, добавлен завершающий "/"
    assert cfg.mappings[0].prefix == "/app/nginx/ssl/"
    # у target_dir гарантирован завершающий "/"
    assert cfg.mappings[0].target_dir == "/etc/nginx/ssl/"
    assert cfg.mappings[0].file_mode == 0o600
    assert cfg.reload.command == "nginx -s reload"


def test_missing_etcd(tmp_path):
    path = _write(tmp_path, "mappings: []\n")
    with pytest.raises(ConfigError):
        load_config(path)


def test_empty_mappings(tmp_path):
    path = _write(tmp_path, """
etcd:
  endpoints: [http://a:2379]
mappings: []
""")
    with pytest.raises(ConfigError):
        load_config(path)


def test_mapping_requires_fields(tmp_path):
    path = _write(tmp_path, """
etcd:
  endpoints: [http://a:2379]
mappings:
  - prefix: /app/
""")
    with pytest.raises(ConfigError):
        load_config(path)


def test_missing_file(tmp_path):
    with pytest.raises(ConfigError):
        load_config(str(tmp_path / "нет-такого.yaml"))
