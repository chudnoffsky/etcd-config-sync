"""точка входа сервиса (этап 1: загрузка и проверка конфигурации)"""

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
    parser.add_argument("--print-config", action="store_true", help="проверить и распечатать конфиг")
    return parser.parse_args(argv)


def main(argv=None) -> int:
    args = _parse_args(argv if argv is not None else sys.argv[1:])
    try:
        cfg = load_config(args.config)
    except ConfigError as exc:
        print(f"Ошибка конфигурации: {exc}", file=sys.stderr)
        return 2
    setup_logging(cfg.log.level)
    _print_config(cfg)
    return 0


def _print_config(cfg) -> None:
    print("etcd endpoints:", ", ".join(cfg.etcd.endpoints))
    print("правила синхронизации:")
    for m in cfg.mappings:
        print(f"  {m.prefix}  ->  {m.target_dir}  (mode={oct(m.file_mode)})")
    print("reload команда:", cfg.reload.command or "(нет)")
    print("файл состояния:", cfg.state.path)
    print("уровень логирования:", cfg.log.level)


if __name__ == "__main__":
    sys.exit(main())
