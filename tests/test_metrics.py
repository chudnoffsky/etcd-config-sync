"""B2: метрики, файл статуса и HTTP-эндпоинт /healthz"""

from __future__ import annotations

import json
import urllib.request

from etcd_config_sync.metrics import Metrics, StatusFileWriter, StatusServer


def test_metrics_snapshot_counts():
    m = Metrics()
    snap0 = m.snapshot()
    assert snap0["healthy"] is False           # еще не было успешной синхронизации
    assert snap0["counters"]["files_written"] == 0

    m.incr("files_written")
    m.incr("files_written")
    m.incr("files_deleted")
    m.mark_sync_ok(revision=42)

    snap = m.snapshot()
    assert snap["healthy"] is True
    assert snap["current_revision"] == 42
    assert snap["counters"]["files_written"] == 2
    assert snap["counters"]["files_deleted"] == 1
    assert snap["seconds_since_last_sync"] is not None


def test_status_file_writer(tmp_path):
    m = Metrics()
    m.mark_sync_ok(revision=7)
    path = str(tmp_path / "sub" / "status.json")
    writer = StatusFileWriter(m, path, interval_seconds=999)
    writer.write_once()  # пишем один раз синхронно
    data = json.loads((tmp_path / "sub" / "status.json").read_text(encoding="utf-8"))
    assert data["current_revision"] == 7
    assert data["healthy"] is True


def test_status_http_healthz():
    m = Metrics()
    server = StatusServer(m, host="127.0.0.1", port=0)
    server.start()
    try:
        host, port = server.address
        base = f"http://{host}:{port}"

        # пока не было синхронизации, /healthz отвечает 503
        try:
            urllib.request.urlopen(f"{base}/healthz", timeout=3)
            code = 200
        except urllib.error.HTTPError as exc:
            code = exc.code
        assert code == 503

        # после успешной синхронизации, 200 и корректный JSON
        m.mark_sync_ok(revision=5)
        with urllib.request.urlopen(f"{base}/healthz", timeout=3) as resp:
            assert resp.status == 200
            body = json.loads(resp.read().decode("utf-8"))
        assert body["healthy"] is True
        assert body["current_revision"] == 5
    finally:
        server.stop()
