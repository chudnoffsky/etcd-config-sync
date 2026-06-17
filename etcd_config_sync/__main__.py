"""точка входа сервиса.

запуск:

    python -m etcd_config_sync --config /etc/etcd-config-sync/config.yaml

флаги:

* --config PATH   , путь к YAML-конфигу (обязателен).
* --print-config  , загрузить и распечатать конфиг, проверив его корректность.
* --dump-prefix P , прочитать все ключи под префиксом P из etcd (отладка).
* --once          , выполнить одну полную синхронизацию и выйти.
* (без флагов)        , запустить постоянный сервис со слежением
"""

from __future__ import annotations

import argparse
import sys

from .config import ConfigError, load_config
from .logging_setup import setup_logging


def _parse_args(argv):
    parser = argparse.ArgumentParser(
        prog="etcd-config-sync",
        description="Синхронизация конфигурационных файлов из кластера etcd.",
    )
    parser.add_argument("--config", "-c", required=True, help="путь к YAML-конфигу")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--print-config", action="store_true", help="проверить и распечатать конфиг")
    group.add_argument("--dump-prefix", metavar="PREFIX", help="распечатать ключи под префиксом (отладка)")
    group.add_argument("--once", action="store_true", help="одна полная синхронизация и выход")
    return parser.parse_args(argv)


def main(argv=None) -> int:
    args = _parse_args(argv if argv is not None else sys.argv[1:])

    try:
        cfg = load_config(args.config)
    except ConfigError as exc:
        print(f"Ошибка конфигурации: {exc}", file=sys.stderr)
        return 2

    setup_logging(cfg.log.level)

    if args.print_config:
        _print_config(cfg)
        return 0

    if args.dump_prefix:
        return _dump_prefix(cfg, args.dump_prefix)

    # импортируем сервисный слой лениво: для --print-config не нужен httpx/etcd
    from .lock import AlreadyRunning
    from .service import run_once, run_service

    if args.once:
        run_once(cfg)
        return 0

    try:
        run_service(cfg)
    except AlreadyRunning as exc:
        print(f"Не запускаюсь: {exc}", file=sys.stderr)
        return 3
    return 0


def _print_config(cfg) -> None:
    print("etcd endpoints:", ", ".join(cfg.etcd.endpoints))
    print("правила синхронизации:")
    for m in cfg.mappings:
        print(f"  {m.prefix}  ->  {m.target_dir}  (mode={oct(m.file_mode)})")
    print("reload команда:", cfg.reload.command or "(нет)")
    print("файл состояния:", cfg.state.path)
    print("уровень логирования:", cfg.log.level)


def _dump_prefix(cfg, prefix: str) -> int:
    from .etcd_client import EtcdClient

    with EtcdClient(cfg.etcd) as client:
        kvs, rev = client.get_prefix(prefix.encode("utf-8"))
    print(f"revision={rev}, найдено ключей: {len(kvs)}")
    for kv in kvs:
        print(f"  {kv.key.decode('utf-8', 'replace')}  ({len(kv.value)} байт, mod_rev={kv.mod_revision})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
