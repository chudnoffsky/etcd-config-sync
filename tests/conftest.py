"""общие фикстуры для тестов"""

from __future__ import annotations

import os
import sys

import pytest

# делаем пакет импортируемым при запуске pytest из корня репозитория
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from etcd_config_sync.config import (  # noqa: E402
    Config, EtcdConfig, LogConfig, Mapping, ReloadConfig, StateConfig,
)
from tests.fake_etcd import FakeEtcd  # noqa: E402


@pytest.fixture()
def etcd_endpoints():
    """список endpoints etcd.

    если задана переменная окружения ETCD_ENDPOINTS (например, при прогоне против
    реального кластера из docker-compose), используем ее. Иначе поднимаем
    встроенный тест дабл
    """
    real = os.environ.get("ETCD_ENDPOINTS")
    if real:
        yield [e.strip() for e in real.split(",") if e.strip()], None
        return

    fake = FakeEtcd().start()
    try:
        yield [fake.endpoint], fake
    finally:
        fake.stop()


@pytest.fixture()
def make_config(tmp_path):
    """фабрика конфигов под временные директории теста"""
    def _make(endpoints, mappings):
        return Config(
            etcd=EtcdConfig(endpoints=endpoints, timeout_seconds=3.0),
            mappings=mappings,
            reload=ReloadConfig(command=None),
            state=StateConfig(path=str(tmp_path / "state.json")),
            log=LogConfig(level="WARNING"),
        )

    return _make
