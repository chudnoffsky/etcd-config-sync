"""сборка всех компонентов в единый сервис.

сценарий работы:

1. на старте делаем полную сверку (Syncer.reconcile), приводим диск в
   соответствие с etcd. Это закрывает и первый запуск, и досинк после простоя.
2. если что-то изменилось, просим reloader выполнить команду перезагрузки.
3. запускаем watch-цикл и работаем, пока не придет сигнал остановки.

есть два режима:

* run_once, однократная полная синхронизация и выход (удобно для cron и
  для отладки).
* run_service, постоянный сервис со слежением за изменениями
"""

from __future__ import annotations

import logging
import signal

from .config import Config
from .etcd_client import EtcdClient
from .lock import InstanceLock
from .metrics import Metrics, StatusFileWriter, StatusServer
from .reloader import Reloader
from .state import StateStore
from .syncer import Syncer
from .watcher import WatchManager

log = logging.getLogger(__name__)


def run_once(cfg: Config) -> bool:
    """делает одну полную синхронизацию и выполняет reload при изменениях.

    возвращает True, если файлы менялись
    """
    store = StateStore(cfg.state.path)
    with EtcdClient(cfg.etcd) as client:
        syncer = Syncer(cfg, client, store)
        changed = syncer.reconcile()

    if changed and cfg.reload.command:
        reloader = Reloader(
        cfg.reload.command,
        cfg.reload.debounce_seconds,
        validate_command=cfg.reload.validate_command,
        retries=cfg.reload.retries,
        retry_backoff_seconds=cfg.reload.retry_backoff_seconds,
    )
        # в разовом режиме debounce не нужен, выполняем сразу и синхронно
        reloader._execute()  # noqa: SLF001 (намеренно зовем напрямую в one-shot режиме)
    return changed


def run_service(cfg: Config) -> None:
    """запускает постоянный сервис: стартовый ресинк + бесконечный watch"""
    # не даем запуститься второму экземпляру на те же директории
    lock = InstanceLock(cfg.state.resolved_lock_path())
    lock.acquire()
    try:
        _run_service_locked(cfg)
    finally:
        lock.release()


def _run_service_locked(cfg: Config) -> None:
    """тело сервиса; вызывается уже под блокировкой экземпляра"""
    store = StateStore(cfg.state.path)
    metrics = Metrics()
    reloader = Reloader(
        cfg.reload.command,
        cfg.reload.debounce_seconds,
        validate_command=cfg.reload.validate_command,
        retries=cfg.reload.retries,
        retry_backoff_seconds=cfg.reload.retry_backoff_seconds,
    )
    reloader.start()

    # необязательный экспорт статуса: HTTP-эндпоинт и/или файл статуса
    status_server = None
    status_file = None
    if cfg.status.http_port is not None:
        status_server = StatusServer(metrics, cfg.status.http_host, cfg.status.http_port)
        status_server.start()
    if cfg.status.file_path:
        status_file = StatusFileWriter(metrics, cfg.status.file_path, cfg.status.interval_seconds)
        status_file.start()

    with EtcdClient(cfg.etcd) as client:
        syncer = Syncer(cfg, client, store, metrics=metrics)

        # шаг 1: стартовая полная сверка
        changed = syncer.reconcile()
        if changed:
            reloader.request_reload()

        # шаг 2: бесконечное слежение
        prefixes = [m.prefix for m in cfg.mappings]
        manager = WatchManager(syncer, client, reloader, prefixes, metrics=metrics)

        # корректно останавливаемся по SIGINT/SIGTERM (systemd шлет SIGTERM)
        def _handle_stop(signum, _frame):
            log.info("получен сигнал %s - останавливаюсь", signum)
            manager.stop()

        signal.signal(signal.SIGINT, _handle_stop)
        signal.signal(signal.SIGTERM, _handle_stop)

        try:
            manager.run()
        finally:
            reloader.stop()
            if status_server is not None:
                status_server.stop()
            if status_file is not None:
                status_file.stop()
            log.info("сервис остановлен")
