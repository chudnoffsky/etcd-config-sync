"""слежение за изменениями в etcd (watch) с переподключением.

Watch по каждому префиксу идет в отдельном потоке. При фатальной ошибке любого
из них вся группа перезапускается через полную сверку, это проще и надежнее, чем
по-разному обрабатывать частичные сбои.

в состоянии хранится один общий revision на все префиксы. Это безопасно, потому
что сервис всегда стартует с полной сверки (run_service вызывает reconcile до
старта watch), и каждое переподключение тоже проходит через полную сверку, а
reconcile всегда сбрасывает revision к актуальному снимку кластера
"""

from __future__ import annotations

import logging
import random
import threading
import time
from typing import List

from .etcd_client import EtcdClient, EtcdError, WatchCompacted
from .metrics import Metrics
from .reloader import Reloader
from .syncer import Syncer

log = logging.getLogger(__name__)


class WatchManager:
    """управляет watch потоками по всем префиксам и их перезапуском"""
    def __init__(self, syncer: Syncer, client: EtcdClient, reloader: Reloader,
                 prefixes: List[str], max_backoff: float = 30.0,
                 metrics: "Metrics | None" = None) -> None:
        self._syncer = syncer
        self._client = client
        self._reloader = reloader
        self._prefixes = prefixes
        self._max_backoff = max_backoff
        self._metrics = metrics or Metrics()

        self._stop = threading.Event()
        # один общий лок на применение событий и сохранение состояния -
        # потоки watch разных префиксов не должны писать состояние одновременно
        self._apply_lock = threading.Lock()

    def stop(self) -> None:
        self._stop.set()

    def run(self) -> None:
        """запускает по потоку на префикс и блокируется до остановки сервиса"""
        threads = []
        for prefix in self._prefixes:
            t = threading.Thread(
                target=self._watch_one, args=(prefix,), name=f"watch:{prefix}", daemon=True
            )
            t.start()
            threads.append(t)

        # главный поток просто ждет сигнала остановки
        try:
            while not self._stop.is_set():
                self._stop.wait(timeout=1.0)
        finally:
            self._stop.set()
            for t in threads:
                t.join(timeout=2.0)

    def _watch_one(self, prefix: str) -> None:
        """бесконечно слушает один префикс, переживая обрывы соединения"""
        backoff = 1.0
        while not self._stop.is_set():
            try:
                # защита от revision из будущего: если сохраненное состояние новее,
                # чем текущий кластер (например, кластер восстановили из старого бэкапа
                # или файл состояния остался от другого кластера), подписка со start_rev
                # в будущем повисла бы навсегда, поэтому сверяемся с кластером и при
                # рассогласовании делаем полный ресинк, который перечитает актуальный
                # снимок и сбросит revision
                current = self._client.get_status_revision()
                if self._syncer.state.revision > current:
                    log.warning(
                        "сохраненный revision (%d) больше текущего в кластере (%d) - полный ресинк",
                        self._syncer.state.revision, current,
                    )
                    self._resync()

                # слушаем, начиная со следующего после уже обработанного revision
                start_rev = self._syncer.state.revision + 1
                log.info("watch запущен: префикс=%s, start_revision=%d", prefix, start_rev)
                for batch in self._client.watch_prefix(prefix.encode("utf-8"), start_rev):
                    if self._stop.is_set():
                        break
                    backoff = 1.0  # успешно получили данные, сбрасываем задержку
                    with self._apply_lock:
                        changed = self._syncer.apply_batch(batch.events, batch.header_revision)
                    if changed:
                        self._reloader.request_reload()
                        self._metrics.incr("reload_requests")
                # генератор завершился штатно (сервер закрыл стрим), переподключаемся
                log.warning("watch поток префикса %s закрыт сервером, переподключаюсь", prefix)
                self._metrics.incr("watch_reconnects")

            except WatchCompacted as exc:
                # история подчищена, нужен полный ресинк, watch с старого revision невозможен
                log.warning("compaction (compact_revision=%d) - делаю полный ресинк", exc.compact_revision)
                self._metrics.incr("watch_reconnects")
                self._resync()
                continue
            except (EtcdError, OSError) as exc:
                # если уже остановлены, обрыв соединения ожидаем, выходим без шума
                if self._stop.is_set():
                    break
                self._metrics.incr("watch_errors")
                log.warning("ошибка watch для %s: %s - переподключаюсь через %.0fс", prefix, exc, backoff)

            if self._stop.is_set():
                break

            # перед повторной подпиской, полная сверка, чтобы не потерять изменения
            self._resync()
            self._sleep_backoff(self._jittered(backoff))
            backoff = min(backoff * 2, self._max_backoff)

    def _jittered(self, backoff: float) -> float:
        """возвращает задержку с случайным разбросом (jitter), не превышая max_backoff.

        без jitter все серверы парка после общего обрыва сети пошли бы на
        переподключение одновременно и создали бы пик нагрузки на кластер.
        добавляем случайный множитель от 0.5 до 1.5, чтобы серверы не пошли на переподключение все одновременно
        """
        return min(backoff * (0.5 + random.random()), self._max_backoff)

    def _resync(self) -> None:
        """безопасная полная сверка под общим локом + reload при изменениях"""
        try:
            with self._apply_lock:
                changed = self._syncer.reconcile()
            if changed:
                self._reloader.request_reload()
        except Exception as exc:
            log.error("ошибка при полном ресинке: %s", exc)

    def _sleep_backoff(self, seconds: float) -> None:
        """спим, но просыпаемся сразу, если пришел сигнал остановки"""
        self._stop.wait(timeout=seconds)
