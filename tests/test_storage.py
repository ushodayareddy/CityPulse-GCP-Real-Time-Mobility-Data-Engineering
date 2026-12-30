"""Private database files and audit coverage for connection failures."""
import json
import os
import stat

import duckdb
import pytest

from warehouse.storage import connect_private


@pytest.mark.skipif(os.name != "posix", reason="Unix permission bits")
def test_new_and_existing_database_are_private(tmp_path):
    db = tmp_path / "refined" / "warehouse.duckdb"
    with connect_private(db) as con:
        assert stat.S_IMODE(db.parent.stat().st_mode) == 0o700
        assert stat.S_IMODE(db.stat().st_mode) == 0o600
        con.execute("CREATE TABLE sample AS SELECT 42 AS value")
    db.chmod(0o644)
    db.parent.chmod(0o755)
    with connect_private(db) as con:
        assert stat.S_IMODE(db.parent.stat().st_mode) == 0o700
        assert stat.S_IMODE(db.stat().st_mode) == 0o600
        assert con.execute("SELECT value FROM sample").fetchone() == (42,)


@pytest.mark.skipif(os.name != "posix", reason="Unix permission bits")
def test_never_chmod_unrelated_folder_or_follow_links(tmp_path):
    folder = tmp_path / "shared"
    folder.mkdir()
    folder.chmod(0o755)
    other = folder / "other.txt"
    other.write_text("untouched")
    other.chmod(0o644)
    with pytest.raises(PermissionError):
        connect_private(folder / "warehouse.duckdb")
    assert stat.S_IMODE(folder.stat().st_mode) == 0o755
    link = tmp_path / "test.duckdb"
    link.symlink_to(other)
    with pytest.raises(PermissionError):
        connect_private(link)
    ancestor = tmp_path / "link"
    ancestor.symlink_to(folder, target_is_directory=True)
    with pytest.raises(PermissionError):
        connect_private(ancestor / "refined" / "test.duckdb")
    assert not (folder / "refined").exists()
    assert stat.S_IMODE(other.stat().st_mode) == 0o644
    assert other.read_text() == "untouched"


def test_temporary_reader_lock_retries_then_succeeds(tmp_path, monkeypatch):
    db = tmp_path / "warehouse.duckdb"
    with connect_private(db) as con:
        con.execute("CREATE TABLE sample AS SELECT 1")
    reader = duckdb.connect(str(db), read_only=True)
    delays = []

    def release_reader(delay):
        delays.append(delay)
        reader.close()

    monkeypatch.setattr("warehouse.storage.time.sleep", release_reader)
    try:
        with connect_private(db) as con:
            assert con.execute("SELECT count(*) FROM sample").fetchone() == (1,)
    finally:
        reader.close()
    assert len(delays) == 1
    assert not list(tmp_path.glob("*.log"))


def test_persistent_lock_has_bounded_retries_and_private_audit(tmp_path, monkeypatch):
    db = tmp_path / "warehouse.duckdb"
    delays = []
    monkeypatch.setattr("warehouse.storage.time.sleep", delays.append)

    def locked(*args, **kwargs):
        raise duckdb.IOException("Could not set lock on file")

    monkeypatch.setattr("warehouse.storage.duckdb.connect", locked)
    with pytest.raises(duckdb.IOException):
        connect_private(db, run_id="run-1", batch_id="batch-1")
    assert len(delays) == 5
    audit = tmp_path / "warehouse.duckdb.failures.log"
    record = json.loads(audit.read_text())
    assert (record["run_id"], record["batch_id"], record["status"]) == ("run-1", "batch-1", "FAILED")
    if os.name == "posix":
        assert stat.S_IMODE(audit.stat().st_mode) == 0o600
