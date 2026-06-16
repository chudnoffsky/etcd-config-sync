"""клиент etcd поверх v3 HTTP/JSON gateway.

почему HTTP gateway, а не gRPC-библиотека:

* etcd по умолчанию отдает на клиентском порту (2379) и gRPC, и эквивалентный
  JSON-API (/v3/kv/...). Нам этого полностью достаточно.
* HTTP-клиент (httpx) ставится без боли и не тянет за собой grpcio/protobuf,
  у которых на разных версиях бывают конфликты, для junior-friendly проекта,
  который должен просто собираться, это важно.
* отказоустойчивость кластера (требование первое) реализуется тривиально: держим
  список адресов нод и при сетевой ошибке переключаемся на следующую.

особенности JSON-gateway, которые надо помнить:

* ключи и значения передаются в base64.
* числа (revision и т.п.) приходят строками, приводим к int.
* watch, это длинный стрим: на один POST сервер построчно присылает JSON
  с событиями, пока соединение живо
"""

from __future__ import annotations

import base64
import json
import logging
from dataclasses import dataclass
from typing import Iterator, List, Optional, Tuple

import httpx

from .config import EtcdConfig

log = logging.getLogger(__name__)


class EtcdError(Exception):
    """базовая ошибка работы с etcd"""


class EtcdUnavailable(EtcdError):
    """не удалось достучаться ни до одной ноды кластера"""


class WatchCompacted(EtcdError):
    """etcd удалил (compaction) историю с запрошенного revision, нужен полный ресинк"""
    def __init__(self, compact_revision: int) -> None:
        super().__init__(f"watch с этого revision невозможен, compact_revision={compact_revision}")
        self.compact_revision = compact_revision


@dataclass
class KeyValue:
    """пара ключ/значение из etcd. Значение храним в байтах (безопасно для бинарных данных)"""
    key: bytes
    value: bytes
    mod_revision: int


@dataclass
class WatchEvent:
    """событие watch: PUT (создание/изменение) или DELETE (удаление ключа)"""
    type: str          # "PUT" или "DELETE"
    key: bytes
    value: bytes       # для DELETE пустой
    mod_revision: int


def _b64e(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def _b64d(data: Optional[str]) -> bytes:
    if not data:
        return b""
    return base64.b64decode(data)


def prefix_range_end(prefix: bytes) -> bytes:
    """вычисляет range_end для выборки всех ключей с данным префиксом.

    алгоритм стандартный для etcd: берем последний байт, который меньше 0xFF, и
    увеличиваем его на 1, отбрасывая хвост. Так получается верхняя граница
    диапазона. Если все байты 0xFF (или префикс пустой), возвращаем b"\\x00",
    что в etcd означает чтение до конца диапазона ключей
    """
    end = bytearray(prefix)
    for i in range(len(end) - 1, -1, -1):
        if end[i] < 0xFF:
            end[i] += 1
            return bytes(end[: i + 1])
    return b"\x00"


class EtcdClient:
    """минимальный клиент etcd v3 с перебором нод кластера при сбоях.

    используется как контекстный менеджер:

        with EtcdClient(cfg) as client:
            kvs, rev = client.get_prefix(b"/app/nginx/")
    """
    def __init__(self, cfg: EtcdConfig, page_limit: int = 1000) -> None:
        self._endpoints = list(cfg.endpoints)
        self._idx = 0
        self._cfg = cfg
        self._page_limit = page_limit
        self._token: Optional[str] = None

        # для TLS-соединений (если адреса начинаются с https://)
        verify: object = True
        if cfg.ca_cert:
            verify = cfg.ca_cert
        cert = None
        if cfg.cert and cfg.key:
            cert = (cfg.cert, cfg.key)

        # обычные запросы имеют таймаут; для watch таймаут на чтение снимаем отдельно
        self._client = httpx.Client(
            timeout=httpx.Timeout(cfg.timeout_seconds),
            verify=verify,
            cert=cert,
        )


    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> "EtcdClient":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


    def _rotate(self) -> None:
        """переключаемся на следующую ноду кластера (round-robin)"""
        self._idx = (self._idx + 1) % len(self._endpoints)

    def _current(self) -> str:
        return self._endpoints[self._idx]

    def _auth_headers(self) -> dict:
        return {"Authorization": self._token} if self._token else {}

    def _authenticate(self, endpoint: str) -> None:
        """получает токен, если в кластере включена аутентификация по логину/паролю"""
        if not self._cfg.username:
            return
        resp = self._client.post(
            f"{endpoint}/v3/auth/authenticate",
            json={"name": self._cfg.username, "password": self._cfg.password or ""},
        )
        resp.raise_for_status()
        self._token = resp.json().get("token")

    def _post(self, path: str, body: dict) -> dict:
        """POST-запрос с перебором нод при сетевых ошибках и 5xx.

        перебираем все ноды по кругу. Если ни одна не ответила, бросаем
        EtcdUnavailable (это сигнал верхним слоям уйти в реконнект)
        """
        last_error: Optional[Exception] = None
        for _ in range(len(self._endpoints)):
            endpoint = self._current()
            try:
                if self._cfg.username and not self._token:
                    self._authenticate(endpoint)
                resp = self._client.post(
                    f"{endpoint}{path}", json=body, headers=self._auth_headers()
                )
                if resp.status_code == 401:
                    # токен протух, перелогиниваемся и повторяем один раз
                    self._token = None
                    self._authenticate(endpoint)
                    resp = self._client.post(
                        f"{endpoint}{path}", json=body, headers=self._auth_headers()
                    )
                if resp.status_code >= 500:
                    raise EtcdError(f"{endpoint} ответил {resp.status_code}")
                resp.raise_for_status()
                return resp.json()
            except (httpx.TransportError, EtcdError) as exc:
                # нода недоступна/ошиблась, запоминаем и пробуем следующую
                last_error = exc
                log.warning("нода etcd %s недоступна: %s - переключаюсь", endpoint, exc)
                self._rotate()
        raise EtcdUnavailable(f"ни одна нода etcd не ответила: {last_error}")


    def get_status_revision(self) -> int:
        """возвращает текущий revision кластера (через /v3/maintenance/status)"""
        data = self._post("/v3/maintenance/status", {})
        return int(data["header"]["revision"])

    def get_prefix(self, prefix: bytes, revision: int = 0) -> Tuple[List[KeyValue], int]:
        """считывает все ключи с заданным префиксом.

        если revision == 0, читаем актуальный снимок и фиксируем его revision
        (возвращаем его вторым элементом). Если revision задан, читаем строго
        на этом revision (нужно для согласованного снимка по нескольким префиксам).

        большие выборки читаются постранично (по page_limit ключей), чтобы не
        упереться в лимит размера ответа и не держать все в памяти разом
        """
        range_end = prefix_range_end(prefix)
        results: List[KeyValue] = []
        snapshot_rev = revision
        start_key = prefix

        while True:
            body = {
                "key": _b64e(start_key),
                "range_end": _b64e(range_end),
                "limit": str(self._page_limit),
            }
            if snapshot_rev:
                body["revision"] = str(snapshot_rev)
            data = self._post("/v3/kv/range", body)

            # фиксируем revision снимка по первому ответу
            if not snapshot_rev:
                snapshot_rev = int(data["header"]["revision"])

            for kv in data.get("kvs", []):
                results.append(
                    KeyValue(
                        key=_b64d(kv["key"]),
                        value=_b64d(kv.get("value")),
                        mod_revision=int(kv.get("mod_revision", 0)),
                    )
                )

            if not data.get("more"):
                break
            # следующая страница начинается сразу за последним прочитанным ключом
            last_key = _b64d(data["kvs"][-1]["key"])
            start_key = last_key + b"\x00"

        return results, snapshot_rev

    def put(self, key: bytes, value: bytes) -> None:
        """записывает ключ (используется в тестах/бенчмарке)"""
        self._post("/v3/kv/put", {"key": _b64e(key), "value": _b64e(value)})

    def delete_prefix(self, prefix: bytes) -> None:
        """удаляет все ключи с префиксом (используется в тестах/бенчмарке)"""
        self._post(
            "/v3/kv/deleterange",
            {"key": _b64e(prefix), "range_end": _b64e(prefix_range_end(prefix))},
        )

    def watch_prefix(self, prefix: bytes, start_revision: int) -> Iterator["_Batch"]:
        """подписка на изменения ключей с префиксом, начиная с start_revision.

        это генератор: на каждое сообщение от etcd он отдает список событий
        (одно сообщение может содержать несколько событий). Соединение живет долго,
        поэтому таймаут на чтение здесь снят. При обрыве сети итератор просто
        завершится/бросит исключение, реконнектом занимается слой выше (watcher).

        если etcd сообщает, что запрошенный revision уже подчищен (compaction),
        бросаем WatchCompacted, это значит, что нужен полный ресинк
        """
        endpoint = self._current()
        range_end = prefix_range_end(prefix)
        body = {
            "create_request": {
                "key": _b64e(prefix),
                "range_end": _b64e(range_end),
                "start_revision": str(start_revision),
            }
        }
        # read=None, не обрывать долгое ожидание событий по таймауту
        timeout = httpx.Timeout(self._cfg.timeout_seconds, read=None)
        try:
            with self._client.stream(
                "POST",
                f"{endpoint}/v3/watch",
                json=body,
                headers=self._auth_headers(),
                timeout=timeout,
            ) as resp:
                resp.raise_for_status()
                for line in resp.iter_lines():
                    if not line:
                        continue
                    msg = json.loads(line)
                    result = msg.get("result", msg)

                    if result.get("canceled"):
                        compact = int(result.get("compact_revision", 0))
                        if compact:
                            raise WatchCompacted(compact)
                        raise EtcdError(f"watch отменен сервером: {result.get('cancel_reason')}")

                    events_raw = result.get("events") or []
                    events: List[WatchEvent] = []
                    for ev in events_raw:
                        kv = ev.get("kv", {})
                        events.append(
                            WatchEvent(
                                # в JSON-gateway type PUT приходит как отсутствие поля
                                type=ev.get("type", "PUT"),
                                key=_b64d(kv.get("key")),
                                value=_b64d(kv.get("value")),
                                mod_revision=int(kv.get("mod_revision", 0)),
                            )
                        )
                    # отдаем наверх даже пустые сообщения с header.revision,
                    # они позволяют продвигать сохраненный revision (см. watcher)
                    if events or result.get("header"):
                        header_rev = int(result.get("header", {}).get("revision", 0))
                        yield _Batch(events, header_rev)
        except httpx.HTTPError as exc:
            # любой сетевой обрыв стрима (в т.ч. закрытие соединения при остановке
            # сервиса) переводим в доменное исключение, так слой watcher не зависит
            # от httpx и обрабатывает обрыв своим обычным реконнектом
            raise EtcdUnavailable(f"watch-соединение прервано: {exc}") from exc


@dataclass
class _Batch:
    """внутренняя обертка: пачка событий watch + revision этого сообщения"""
    events: List[WatchEvent]
    header_revision: int

    def __iter__(self):  # чтобы можно было распаковывать как кортеж при желании
        return iter((self.events, self.header_revision))
