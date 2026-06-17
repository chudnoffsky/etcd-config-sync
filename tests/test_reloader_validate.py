"""B1: проверка конфига перед reload и ретраи при ошибке reload"""

from __future__ import annotations

from etcd_config_sync.reloader import Reloader


class _ScriptedReloader(Reloader):
    """Reloader с подмененным запуском команд по сценарию.

    results, словарь {команда: список (код, текст) по попыткам}
    """
    def __init__(self, results, **kw):
        super().__init__(**kw)
        self._results = {k: list(v) for k, v in results.items()}
        self.calls = []

    def _run(self, command):
        self.calls.append(command)
        seq = self._results.get(command, [(0, "")])
        return seq.pop(0) if seq else (0, "")


def test_validation_failure_skips_reload():
    r = _ScriptedReloader(
        results={"nginx -t": [(1, "bad config")]},
        command="nginx -s reload", validate_command="nginx -t",
    )
    r._execute()
    # проверка упала -> сама reload команда не вызывалась
    assert r.calls == ["nginx -t"]
    # запрос остался висеть для повтора на следующем цикле
    assert r._pending is True


def test_reload_retries_until_success():
    r = _ScriptedReloader(
        results={"nginx -s reload": [(1, "err"), (1, "err"), (0, "")]},
        command="nginx -s reload", retries=2, retry_backoff_seconds=0.0,
    )
    r._execute()
    # три попытки reload (2 неудачи + успех)
    assert r.calls == ["nginx -s reload"] * 3


def test_reload_gives_up_after_retries():
    r = _ScriptedReloader(
        results={"nginx -s reload": [(1, "err"), (1, "err"), (1, "err")]},
        command="nginx -s reload", retries=2, retry_backoff_seconds=0.0,
    )
    r._execute()
    assert len(r.calls) == 3  # retries=2 -> всего 3 попытки


def test_validation_ok_then_reload():
    r = _ScriptedReloader(
        results={"nginx -t": [(0, "")], "nginx -s reload": [(0, "")]},
        command="nginx -s reload", validate_command="nginx -t",
    )
    r._execute()
    assert r.calls == ["nginx -t", "nginx -s reload"]
