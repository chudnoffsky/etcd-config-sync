"""тесты сопоставления ключ→путь и атомарной записи файлов"""

from __future__ import annotations

from etcd_config_sync.config import Mapping
from etcd_config_sync.fileio import atomic_write, remove_file, sha256_bytes
from etcd_config_sync.mapping import key_to_path, resolve_paths


def _m(prefix="/app/nginx/ssl/", target="/etc/nginx/ssl/"):
    return Mapping(prefix=prefix, target_dir=target)


def test_simple_mapping():
    assert key_to_path(_m(), "/app/nginx/ssl/server.crt") == "/etc/nginx/ssl/server.crt"


def test_nested_mapping():
    assert key_to_path(_m(), "/app/nginx/ssl/sub/dir/file.pem") == "/etc/nginx/ssl/sub/dir/file.pem"


def test_prefix_mismatch_returns_none():
    assert key_to_path(_m(), "/app/other/key") is None


def test_bare_prefix_returns_none():
    assert key_to_path(_m(), "/app/nginx/ssl/") is None


def test_path_traversal_blocked():
    # попытка вылезти за пределы целевой директории должна отбрасываться
    assert key_to_path(_m(), "/app/nginx/ssl/../../etc/passwd") is None


def test_resolve_paths_multiple():
    mappings = [_m(), Mapping(prefix="/app/nginx/", target_dir="/etc/nginx/")]
    paths = resolve_paths(mappings, "/app/nginx/ssl/server.crt")
    assert len(paths) == 2


def test_atomic_write_creates_dirs_and_content(tmp_path):
    path = str(tmp_path / "a" / "b" / "file.conf")
    atomic_write(path, b"hello", mode=0o600)
    with open(path, "rb") as fh:
        assert fh.read() == b"hello"


def test_atomic_write_overwrites(tmp_path):
    path = str(tmp_path / "f")
    atomic_write(path, b"one")
    atomic_write(path, b"two")
    with open(path, "rb") as fh:
        assert fh.read() == b"two"


def test_remove_file(tmp_path):
    path = str(tmp_path / "f")
    atomic_write(path, b"x")
    assert remove_file(path) is True
    assert remove_file(path) is False  # повторное удаление, False


def test_sha256_stable():
    assert sha256_bytes(b"abc") == sha256_bytes(b"abc")
    assert sha256_bytes(b"abc") != sha256_bytes(b"abd")
