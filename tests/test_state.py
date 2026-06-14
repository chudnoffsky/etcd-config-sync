"""тесты хранилища состояния синхронизации"""

from __future__ import annotations

from etcd_config_sync.state import FileRecord, StateStore, SyncState


def test_state_roundtrip(tmp_path):
    path = str(tmp_path / "state.json")
    store = StateStore(path)
    state = SyncState(revision=42, files={
        "/etc/nginx/conf.d/a.conf": FileRecord(
            key="/app/nginx/conf/a.conf", sha256="abc", mod_revision=10
        ),
    })
    store.save(state)

    loaded = StateStore(path).load()
    assert loaded.revision == 42
    rec = loaded.files["/etc/nginx/conf.d/a.conf"]
    assert rec.key == "/app/nginx/conf/a.conf"
    assert rec.sha256 == "abc"
    assert rec.mod_revision == 10


def test_state_missing_file_returns_empty(tmp_path):
    loaded = StateStore(str(tmp_path / "нет.json")).load()
    assert loaded.revision == 0 and loaded.files == {}


def test_state_corrupt_file_returns_empty(tmp_path):
    path = tmp_path / "state.json"
    path.write_text("{ это не json", encoding="utf-8")
    loaded = StateStore(str(path)).load()
    assert loaded.revision == 0


def test_state_save_is_atomic_creates_dir(tmp_path):
    # директория еще не существует, save должен ее создать
    path = str(tmp_path / "sub" / "state.json")
    StateStore(path).save(SyncState(revision=1))
    assert StateStore(path).load().revision == 1
