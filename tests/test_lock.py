"""B4: блокировка единственного экземпляра"""

from __future__ import annotations

import pytest

from etcd_config_sync.lock import AlreadyRunning, InstanceLock


def test_second_instance_is_rejected(tmp_path):
    path = str(tmp_path / "svc.lock")
    first = InstanceLock(path)
    first.acquire()
    try:
        with pytest.raises(AlreadyRunning):
            InstanceLock(path).acquire()
    finally:
        first.release()


def test_lock_reusable_after_release(tmp_path):
    path = str(tmp_path / "svc.lock")
    a = InstanceLock(path)
    a.acquire()
    a.release()
    # после освобождения новый экземпляр спокойно берет блокировку
    b = InstanceLock(path)
    b.acquire()
    b.release()


def test_context_manager(tmp_path):
    path = str(tmp_path / "svc.lock")
    with InstanceLock(path):
        with pytest.raises(AlreadyRunning):
            InstanceLock(path).acquire()
