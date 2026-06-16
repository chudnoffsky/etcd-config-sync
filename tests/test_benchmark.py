"""бенчмарк полной синхронизации.

заполняет etcd N конфигурационными файлами заданного размера и измеряет:

* wall-time полной синхронизации,
* потребление CPU (по времени процесса),
* пиковое потребление RAM (RSS).

параметры регулируются переменными окружения:

* BENCH_KEYS     , сколько ключей создать (по умолчанию 1000),
* BENCH_VALUE_SIZE- размер значения в байтах (по умолчанию 2048).

запуск на встроенном тест дабле:

    pytest -m benchmark -s

запуск против реального кластера (показательнее):

    ETCD_ENDPOINTS=http://127.0.0.1:2379 BENCH_KEYS=5000 pytest -m benchmark -s
"""

from __future__ import annotations

import os
import time

import pytest

from etcd_config_sync.config import Mapping
from etcd_config_sync.etcd_client import EtcdClient
from etcd_config_sync.state import StateStore
from etcd_config_sync.syncer import Syncer

psutil = pytest.importorskip("psutil")

pytestmark = pytest.mark.benchmark


def test_full_sync_benchmark(etcd_endpoints, make_config, tmp_path, capsys):
    endpoints, fake = etcd_endpoints
    n_keys = int(os.environ.get("BENCH_KEYS", "1000"))
    value_size = int(os.environ.get("BENCH_VALUE_SIZE", "2048"))
    value = b"x" * value_size

    cfg = make_config(
        endpoints,
        [Mapping(prefix="/app/bench/", target_dir=str(tmp_path / "out") + "/")],
    )

    with EtcdClient(cfg.etcd) as client:
        fill_start = time.monotonic()
        for i in range(n_keys):
            key = f"/app/bench/file_{i:06d}.conf"
            if fake is not None:
                fake.put(key, value)
            else:
                client.put(key.encode("utf-8"), value)
        fill_elapsed = time.monotonic() - fill_start

        process = psutil.Process()
        process.cpu_percent(None)          # сброс счетчика
        cpu_before = process.cpu_times()
        rss_before = process.memory_info().rss

        syncer = Syncer(cfg, client, StateStore(cfg.state.path))
        sync_start = time.monotonic()
        changed = syncer.reconcile()
        sync_elapsed = time.monotonic() - sync_start

        cpu_after = process.cpu_times()
        rss_after = process.memory_info().rss

    cpu_used = (cpu_after.user - cpu_before.user) + (cpu_after.system - cpu_before.system)
    rss_delta_mb = (rss_after - rss_before) / (1024 * 1024)
    rss_total_mb = rss_after / (1024 * 1024)
    throughput = n_keys / sync_elapsed if sync_elapsed > 0 else 0

    report = (
        "\n===== БЕНЧМАРК ПОЛНОЙ СИНХРОНИЗАЦИИ =====\n"
        f"backend:            {'реальный etcd' if fake is None else 'тест дабл (in-process)'}\n"
        f"ключей:             {n_keys}\n"
        f"размер значения:    {value_size} байт\n"
        f"наполнение etcd:    {fill_elapsed:.2f} c\n"
        f"полная синхронизация: {sync_elapsed:.2f} c\n"
        f"пропускная способность: {throughput:.0f} файлов/с\n"
        f"CPU (user+sys):     {cpu_used:.2f} c\n"
        f"RAM RSS дельта:     {rss_delta_mb:.1f} МБ\n"
        f"RAM RSS всего:      {rss_total_mb:.1f} МБ\n"
        "=========================================\n"
    )
    # -s покажет это в консоли; иначе попадет в отчет об ошибке
    with capsys.disabled():
        print(report)

    # минимальные проверки корректности: все файлы записаны
    assert changed is True
    written = list((tmp_path / "out").glob("file_*.conf"))
    assert len(written) == n_keys
