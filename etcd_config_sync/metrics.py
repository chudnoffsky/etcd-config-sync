"""наблюдаемость: счетчики, статус и их экспорт.

чтобы снаружи было видно, что сервис здоров, ведем набор счетчиков и отметок
времени (Metrics) и экспонируем их двумя необязательными способами:

* StatusServer, крошечный HTTP-сервер (только stdlib) с ручками
  /healthz и /metrics;
* StatusFileWriter, фоновый поток, периодически пишущий статус в JSON-файл.

оба способа необязательны и включаются через секцию status в конфиге
"""

from __future__ import annotations

import json
import logging
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Dict, Optional

log = logging.getLogger(__name__)


class Metrics:
    """потокобезопасный набор счетчиков и отметок времени"""
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._started_at = time.time()
        self._last_sync_ok_at: Optional[float] = None
        self._counters: Dict[str, int] = {
            "reconciles": 0,
            "files_written": 0,
            "files_deleted": 0,
            "watch_events": 0,
            "watch_reconnects": 0,
            "watch_errors": 0,
            "reload_requests": 0,
        }
        self._current_revision = 0

    def incr(self, name: str, by: int = 1) -> None:
        with self._lock:
            self._counters[name] = self._counters.get(name, 0) + by

    def mark_sync_ok(self, revision: int) -> None:
        """отмечает успешную синхронизацию: полную или инкрементальную"""
        with self._lock:
            self._last_sync_ok_at = time.time()
            self._current_revision = revision

    def set_revision(self, revision: int) -> None:
        with self._lock:
            self._current_revision = revision

    def snapshot(self) -> dict:
        """возвращает текущее состояние метрик как обычный словарь"""
        with self._lock:
            now = time.time()
            return {
                "healthy": self._last_sync_ok_at is not None,
                "uptime_seconds": round(now - self._started_at, 1),
                "last_sync_ok_at": self._last_sync_ok_at,
                "seconds_since_last_sync": (
                    round(now - self._last_sync_ok_at, 1) if self._last_sync_ok_at else None
                ),
                "current_revision": self._current_revision,
                "counters": dict(self._counters),
            }


class _StatusHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args) -> None:  # глушим стандартный лог http.server
        pass

    def _metrics(self) -> Metrics:
        return self.server.metrics  # type: ignore[attr-defined]

    def _write(self, code: int, body: bytes, content_type: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802 (имя задано BaseHTTPRequestHandler)
        snap = self._metrics().snapshot()
        if self.path.startswith("/healthz"):
            code = 200 if snap["healthy"] else 503
            self._write(code, json.dumps(snap).encode("utf-8"), "application/json")
        elif self.path.startswith("/metrics"):
            self._write(200, json.dumps(snap, indent=2).encode("utf-8"), "application/json")
        else:
            self._write(404, b"not found", "text/plain")


class StatusServer:
    """необязательный HTTP-сервер со статусом сервиса"""
    def __init__(self, metrics: Metrics, host: str = "127.0.0.1", port: int = 0) -> None:
        self._server = ThreadingHTTPServer((host, port), _StatusHandler)
        self._server.metrics = metrics  # type: ignore[attr-defined]
        self._thread = threading.Thread(target=self._server.serve_forever,
                                         name="status-http", daemon=True)

    @property
    def address(self) -> tuple:
        return self._server.server_address

    def start(self) -> None:
        self._thread.start()
        host, port = self._server.server_address
        log.info("HTTP-статус доступен на http://%s:%d/healthz", host, port)

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()


class StatusFileWriter:
    """фоновый поток, периодически сохраняющий статус в JSON-файл"""
    def __init__(self, metrics: Metrics, path: str, interval_seconds: float = 15.0) -> None:
        self._metrics = metrics
        self._path = path
        self._interval = interval_seconds
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, name="status-file", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=self._interval + 2)

    def write_once(self) -> None:
        """записывает статус один раз (атомарно)"""
        import os
        import tempfile

        directory = os.path.dirname(self._path) or "."
        os.makedirs(directory, exist_ok=True)
        body = json.dumps(self._metrics.snapshot(), ensure_ascii=False, indent=2)
        fd, tmp = tempfile.mkstemp(prefix=".status-", dir=directory)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(body)
            os.replace(tmp, self._path)
        except Exception:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self.write_once()
            except Exception as exc:  # запись статуса не должна ронять сервис
                log.warning("не удалось записать файл статуса %s: %s", self._path, exc)
            self._stop.wait(timeout=self._interval)
