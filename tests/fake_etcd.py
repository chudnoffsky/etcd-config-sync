"""In-process тест дабл etcd поверх стандартного http.server.

это тест дабл (test double) для быстрых герметичных тестов, а не замена,
потому что не было настоящего etcd. Он реализует ровно те ручки v3 HTTP gateway,
которые использует наш клиент (/v3/maintenance/status, /v3/kv/range с
постраничностью, /v3/kv/put, /v3/kv/deleterange и стримовый /v3/watch),
и поднимается прямо в процессе теста, поэтому весь набор тестов гоняется за
секунды, где угодно и в CI, без Docker и без поднятия кластера.

это сознательная стратегия тестирования: вся логика сервиса проверяется на
тест дабле (быстро), а интеграция и бенчмарк, на реальном 3 нодовом кластере из
docker-compose (см. README и переменную ETCD_ENDPOINTS). Полноценным etcd дабл не
является (нет MVCC-снимков по revision, кластера, реального Raft), для этого и
существует прогон против настоящего кластера
"""

from __future__ import annotations

import base64
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Dict, List, Optional, Tuple


def _b64e(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def _b64d(data: Optional[str]) -> bytes:
    if not data:
        return b""
    return base64.b64decode(data)


class _Store:
    """In-memory хранилище ключей с глобальным revision и журналом событий"""
    def __init__(self) -> None:
        self.revision = 1
        self.kv: Dict[bytes, Tuple[bytes, int]] = {}     # key -> (value, mod_revision)
        self.history: List[dict] = []                    # события для watch
        self.cond = threading.Condition()
        self.stopped = False

    def put(self, key: bytes, value: bytes) -> None:
        with self.cond:
            self.revision += 1
            self.kv[key] = (value, self.revision)
            self.history.append({"rev": self.revision, "type": "PUT", "key": key, "value": value})
            self.cond.notify_all()

    def delete_range(self, start: bytes, end: bytes) -> None:
        with self.cond:
            victims = [k for k in self.kv if _in_range(k, start, end)]
            if not victims:
                return
            self.revision += 1
            for k in victims:
                del self.kv[k]
                self.history.append({"rev": self.revision, "type": "DELETE", "key": k, "value": b""})
            self.cond.notify_all()

    def range(self, start: bytes, end: bytes, limit: int) -> Tuple[List[Tuple[bytes, bytes, int]], bool, int]:
        with self.cond:
            keys = sorted(k for k in self.kv if _in_range(k, start, end))
            more = False
            if limit and len(keys) > limit:
                keys = keys[:limit]
                more = True
            rows = [(k, self.kv[k][0], self.kv[k][1]) for k in keys]
            return rows, more, self.revision

    def stop(self) -> None:
        with self.cond:
            self.stopped = True
            self.cond.notify_all()


def _in_range(key: bytes, start: bytes, end: bytes) -> bool:
    """проверка попадания ключа в диапазон [start, end) с учетом спецзначения \\x00"""
    if end == b"\x00":  # до конца пространства ключей
        return key >= start
    return start <= key < end


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args) -> None:  # глушим стандартный лог http.server
        pass

    @property
    def store(self) -> _Store:
        return self.server.store  # type: ignore[attr-defined]

    def _read_body(self) -> dict:
        length = int(self.headers.get("Content-Length", 0))
        raw = self.rfile.read(length) if length else b"{}"
        return json.loads(raw or b"{}")

    def _send_json(self, payload: dict) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self) -> None:  # noqa: N802 (имя задано BaseHTTPRequestHandler)
        if self.path == "/v3/maintenance/status":
            # важно вычитать тело даже здесь: иначе на keep-alive соединении
            # остаток тела собьет разбор следующего запроса (приведет к 501)
            self._read_body()
            self._send_json({"header": {"revision": str(self.store.revision)}})
        elif self.path == "/v3/kv/range":
            self._handle_range()
        elif self.path == "/v3/kv/put":
            body = self._read_body()
            self.store.put(_b64d(body["key"]), _b64d(body.get("value")))
            self._send_json({"header": {"revision": str(self.store.revision)}})
        elif self.path == "/v3/kv/deleterange":
            body = self._read_body()
            self.store.delete_range(_b64d(body["key"]), _b64d(body.get("range_end")))
            self._send_json({"header": {"revision": str(self.store.revision)}})
        elif self.path == "/v3/watch":
            self._handle_watch()
        else:
            self.send_error(404)

    def _handle_range(self) -> None:
        body = self._read_body()
        start = _b64d(body["key"])
        end = _b64d(body.get("range_end"))
        limit = int(body.get("limit", 0))
        rows, more, revision = self.store.range(start, end, limit)
        kvs = [
            {"key": _b64e(k), "value": _b64e(v), "mod_revision": str(mr)}
            for (k, v, mr) in rows
        ]
        self._send_json({"header": {"revision": str(revision)}, "kvs": kvs, "more": more,
                         "count": str(len(rows))})

    def _send_chunk(self, payload: dict) -> None:
        data = (json.dumps(payload) + "\n").encode("utf-8")
        self.wfile.write(f"{len(data):X}\r\n".encode("ascii"))
        self.wfile.write(data)
        self.wfile.write(b"\r\n")
        self.wfile.flush()

    def _handle_watch(self) -> None:
        body = self._read_body()
        create = body.get("create_request", {})
        start = _b64d(create["key"])
        end = _b64d(create.get("range_end"))
        start_rev = int(create.get("start_revision", 0)) or 1

        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()

        store = self.store
        try:
            # подтверждение создания watch
            self._send_chunk({"result": {"created": True, "header": {"revision": str(store.revision)}}})

            sent_index = 0
            with store.cond:
                while not store.stopped:
                    # отправляем все накопившиеся подходящие события из журнала
                    while sent_index < len(store.history):
                        ev = store.history[sent_index]
                        sent_index += 1
                        if ev["rev"] < start_rev:
                            continue
                        if not _in_range(ev["key"], start, end):
                            continue
                        kv = {"key": _b64e(ev["key"]), "value": _b64e(ev["value"]),
                              "mod_revision": str(ev["rev"])}
                        result = {"header": {"revision": str(ev["rev"])}, "events": [
                            {"type": ev["type"], "kv": kv}
                        ]}
                        # пишем вне лока нельзя (история может измениться), но запись
                        # короткая, оставляем под локом ради простоты теста
                        self._send_chunk({"result": result})
                    # ждем новых событий
                    store.cond.wait(timeout=0.5)
        except (BrokenPipeError, ConnectionError, OSError):
            # клиент отключился, это нормально
            return


class FakeEtcd:
    """управляет жизненным циклом тест дабла-сервера в тесте"""
    def __init__(self) -> None:
        self._store = _Store()
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self._server.store = self._store  # type: ignore[attr-defined]
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    @property
    def endpoint(self) -> str:
        host, port = self._server.server_address
        return f"http://{host}:{port}"

    def start(self) -> "FakeEtcd":
        self._thread.start()
        return self

    def put(self, key: str, value: bytes) -> None:
        self._store.put(key.encode("utf-8"), value)

    def delete(self, key: str) -> None:
        kb = key.encode("utf-8")
        self._store.delete_range(kb, kb + b"\x00")

    def stop(self) -> None:
        self._store.stop()
        self._server.shutdown()
        self._server.server_close()
