"""сопоставление ключей etcd с путями файлов на диске.

задача модуля, по правилам синхронизации (~etcd_config_sync.config.Mapping)
превратить ключ вида /app/nginx/ssl/server.crt в путь
/etc/nginx/ssl/server.crt.

отдельное внимание уделяем безопасности: значение ключа приходит из etcd, и теоретически
ключ может содержать .. и пытаться вылезти за пределы целевой директории.
такие ключи мы отбрасываем
"""

from __future__ import annotations

import logging
import os
from typing import List, Optional

from .config import Mapping

log = logging.getLogger(__name__)


def key_to_path(mapping: Mapping, key: str) -> Optional[str]:
    """возвращает абсолютный путь файла для ключа key в рамках одного правила.

    если ключ не относится к префиксу правила, возвращает None.
    если вычисленный путь выходит за пределы целевой директории (попытка
    path traversal), логируем предупреждение и возвращаем None
    """
    if not key.startswith(mapping.prefix):
        return None

    relative = key[len(mapping.prefix):]
    if not relative:
        # сам префикс как ключ (без хвоста) файлу не соответствует
        return None

    target_root = os.path.normpath(mapping.target_dir)
    full = os.path.normpath(os.path.join(target_root, relative))

    # проверяем, что итоговый путь действительно внутри целевой директории
    if full != target_root and not full.startswith(target_root + os.sep):
        log.warning("ключ %r выходит за пределы %s - пропускаю", key, mapping.target_dir)
        return None

    return full


def resolve_paths(mappings: List[Mapping], key: str) -> List[str]:
    """возвращает все пути файлов для ключа по всем подходящим правилам.

    обычно правило одно, но если префиксы пересекаются, корректно вернем
    несколько путей
    """
    paths: List[str] = []
    for mapping in mappings:
        path = key_to_path(mapping, key)
        if path:
            paths.append(path)
    return paths
