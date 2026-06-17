"""загрузка и валидация YAML-конфига в типизированные dataclass

пример конфига в config.example.yaml
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import List, Optional

import yaml


class ConfigError(Exception):
    """ошибка в конфигурационном файле: некорректный или неполный конфиг"""


@dataclass
class Mapping:
    """одно правило синхронизации: какому префиксу в etcd соответствует какая директория на сервере

    например, префиксу /app/nginx/ssl/ соответствует директория
    /etc/nginx/ssl/. Ключ etcd /app/nginx/ssl/server.crt тогда сохраняется в файл /etc/nginx/ssl/server.crt
    """
    prefix: str           # префикс ключей в etcd (нормализованный, заканчивается на "/")
    target_dir: str       # локальная директория, куда складываются файлы
    file_mode: int = 0o644  # права на создаваемые файлы (например, 0o600 для приватных ключей)


@dataclass
class EtcdConfig:
    """параметры подключения к кластеру etcd"""
    endpoints: List[str]                 # список адресов нод кластера для отказоустойчивости
    username: Optional[str] = None       # логин (если в кластере включена аутентификация)
    password: Optional[str] = None       # пароль
    ca_cert: Optional[str] = None        # путь к CA-сертификату для TLS
    cert: Optional[str] = None           # путь к клиентскому сертификату (mutual TLS)
    key: Optional[str] = None            # путь к ключу клиентского сертификата
    timeout_seconds: float = 5.0         # таймаут обычных запросов (не watch)


@dataclass
class ReloadConfig:
    """команда, выполняемая при изменении конфигурационных файлов"""
    command: Optional[str] = None    # например, "nginx -s reload", если None, ничего не запускаем
    debounce_seconds: float = 2.0    # сколько секунд ждать после последнего изменения перед запуском команды
    validate_command: Optional[str] = None  # проверка конфига ПЕРЕД reload (например, "nginx -t"), если падает, reload пропускаем
    retries: int = 2                 # сколько раз дополнительно повторить reload при ненулевом коде
    retry_backoff_seconds: float = 2.0  # базовая пауза между повторами reload


@dataclass
class StateConfig:
    """где хранить состояние синхронизации между перезапусками сервиса"""
    path: str = "/var/lib/etcd-config-sync/state.json"
    lock_path: Optional[str] = None  # файл блокировки экземпляра; по умолчанию рядом с state (path + ".lock")

    def resolved_lock_path(self) -> str:
        """возвращает путь lock-файла (по умолчанию, рядом с файлом состояния)"""
        return self.lock_path or (self.path + ".lock")


@dataclass
class LogConfig:
    """настройки логирования"""
    level: str = "INFO"


@dataclass
class StatusConfig:
    """необязательный экспорт статуса/метрик сервиса"""
    http_host: str = "127.0.0.1"
    http_port: Optional[int] = None   # если задан, поднимается HTTP /healthz и /metrics
    file_path: Optional[str] = None   # если задан, статус периодически пишется в этот JSON-файл
    interval_seconds: float = 15.0    # период обновления файла статуса


@dataclass
class Config:
    """полная конфигурация сервиса"""
    etcd: EtcdConfig
    mappings: List[Mapping]
    reload: ReloadConfig = field(default_factory=ReloadConfig)
    state: StateConfig = field(default_factory=StateConfig)
    log: LogConfig = field(default_factory=LogConfig)
    status: StatusConfig = field(default_factory=StatusConfig)


def _normalize_prefix(prefix: str) -> str:
    """приводим префикс к единому виду.

    в задании префиксы пишутся как /app/nginx/ssl/*. Звездочка для etcd
    смысла не имеет (etcd работает по префиксу ключа), поэтому убираем хвостовой
    * и гарантируем завершающий /, так относительный путь файла
    вычисляется однозначно
    """
    prefix = prefix.strip()
    if prefix.endswith("*"):
        prefix = prefix[:-1]
    if not prefix.endswith("/"):
        prefix += "/"
    return prefix


def _parse_file_mode(value: object) -> int:
    """разбираем права доступа к файлу. Допускаем строку ("0600", "0o600") и число"""
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        text = value.strip()
        try:
            # base=8: и "600", и "0600", и "0o600" трактуются как восьмеричные
            return int(text, 8)
        except ValueError as exc:
            raise ConfigError(f"некорректный file_mode: {value!r}") from exc
    raise ConfigError(f"некорректный file_mode: {value!r}")


def load_config(path: str) -> Config:
    """читает YAML-файл по пути path и возвращает провалидированный Config.

    бросает ConfigError, если файл отсутствует, не парсится или в нем
    не хватает обязательных полей
    """
    if not os.path.exists(path):
        raise ConfigError(f"файл конфигурации не найден: {path}")

    try:
        with open(path, "r", encoding="utf-8") as fh:
            raw = yaml.safe_load(fh) or {}
    except yaml.YAMLError as exc:
        raise ConfigError(f"не удалось разобрать YAML: {exc}") from exc

    if not isinstance(raw, dict):
        raise ConfigError("корень конфига должен быть объектом (ключ: значение)")

    return _build_config(raw)


def _build_config(raw: dict) -> Config:
    """собирает dataclass из сырого словаря и проверяет обязательные поля"""
    etcd_raw = raw.get("etcd")
    if not isinstance(etcd_raw, dict):
        raise ConfigError("отсутствует или некорректна секция 'etcd'")

    endpoints = etcd_raw.get("endpoints")
    if not isinstance(endpoints, list) or not endpoints:
        raise ConfigError("etcd.endpoints должен быть непустым списком адресов")
    endpoints = [str(e).rstrip("/") for e in endpoints]

    etcd = EtcdConfig(
        endpoints=endpoints,
        username=etcd_raw.get("username"),
        password=etcd_raw.get("password"),
        ca_cert=etcd_raw.get("ca_cert"),
        cert=etcd_raw.get("cert"),
        key=etcd_raw.get("key"),
        timeout_seconds=float(etcd_raw.get("timeout_seconds", 5.0)),
    )

    mappings_raw = raw.get("mappings")
    if not isinstance(mappings_raw, list) or not mappings_raw:
        raise ConfigError("mappings должен быть непустым списком правил синхронизации")

    mappings: List[Mapping] = []
    for i, item in enumerate(mappings_raw):
        if not isinstance(item, dict):
            raise ConfigError(f"mappings[{i}] должен быть объектом")
        prefix = item.get("prefix")
        target_dir = item.get("target_dir")
        if not prefix or not target_dir:
            raise ConfigError(f"mappings[{i}]: обязательны поля 'prefix' и 'target_dir'")
        file_mode = _parse_file_mode(item["file_mode"]) if "file_mode" in item else 0o644
        target = str(target_dir)
        if not target.endswith("/"):
            target += "/"
        mappings.append(
            Mapping(prefix=_normalize_prefix(str(prefix)), target_dir=target, file_mode=file_mode)
        )

    reload_raw = raw.get("reload") or {}
    if not isinstance(reload_raw, dict):
        raise ConfigError("секция 'reload' должна быть объектом")
    reload = ReloadConfig(
        command=reload_raw.get("command"),
        debounce_seconds=float(reload_raw.get("debounce_seconds", 2.0)),
        validate_command=reload_raw.get("validate_command"),
        retries=int(reload_raw.get("retries", 2)),
        retry_backoff_seconds=float(reload_raw.get("retry_backoff_seconds", 2.0)),
    )

    state_raw = raw.get("state") or {}
    if not isinstance(state_raw, dict):
        raise ConfigError("секция 'state' должна быть объектом")
    state = StateConfig(
        path=str(state_raw.get("path", StateConfig.path)),
        lock_path=state_raw.get("lock_path"),
    )

    log_raw = raw.get("log") or {}
    if not isinstance(log_raw, dict):
        raise ConfigError("секция 'log' должна быть объектом")
    log = LogConfig(level=str(log_raw.get("level", "INFO")).upper())

    status_raw = raw.get("status") or {}
    if not isinstance(status_raw, dict):
        raise ConfigError("секция 'status' должна быть объектом")
    http_port = status_raw.get("http_port")
    status = StatusConfig(
        http_host=str(status_raw.get("http_host", "127.0.0.1")),
        http_port=int(http_port) if http_port is not None else None,
        file_path=status_raw.get("file_path"),
        interval_seconds=float(status_raw.get("interval_seconds", 15.0)),
    )

    return Config(etcd=etcd, mappings=mappings, reload=reload, state=state, log=log, status=status)
