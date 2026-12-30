"""Private local DuckDB files and bounded retries for a concurrent dashboard reader."""
import json
import os
import stat
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb


def prepare_directory(directory):
    """Restrict only a dedicated warehouse folder, never a shared project folder."""
    directory = Path(directory).absolute()
    if os.name != "posix":
        directory.mkdir(parents=True, exist_ok=True)
        return
    # macOS aliases /var and /tmp to /private via system-owned links.
    for parent in directory.parents:
        if parent.is_symlink() and (parent not in (Path("/tmp"), Path("/var")) or parent.lstat().st_uid != 0):
            raise PermissionError("Database directory must not traverse user-created symlinks")
    if directory.is_symlink() or directory.resolve() in (Path.home().resolve(), Path.cwd()):
        raise PermissionError("Choose a dedicated database directory")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o022:
        raise PermissionError("Database directory must be owned by you and not shared for writing")
    if info.st_mode & 0o077:
        if any(p.name not in (".gitkeep", ".DS_Store") and
               not p.name.endswith((".duckdb", ".duckdb.wal", ".duckdb.failures.log"))
               for p in directory.iterdir()):
            raise PermissionError("Use a private database directory separate from other files")
        directory.chmod(0o700)


def _secure_file(path):
    """Refuse links and special files before touching an existing local database."""
    try:
        info = path.lstat()
    except FileNotFoundError:
        return
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise PermissionError("Expected a regular database file with no additional links")
    if os.name == "posix":
        if info.st_uid != os.getuid():
            raise PermissionError("Database file must be owned by you")
        if stat.S_IMODE(info.st_mode) != 0o600:
            path.chmod(0o600)


def _record_failure(path, run_id, batch_id, error):
    # SQL audit tables are unavailable until a writer can connect.
    log = path.with_name(path.name + ".failures.log")
    _secure_file(log)
    flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND | getattr(os, "O_NOFOLLOW", 0)
    record = dict(timestamp=datetime.now(timezone.utc).isoformat(), status="FAILED",
                  phase="connect", run_id=run_id, batch_id=batch_id, error=type(error).__name__)
    with os.fdopen(os.open(log, flags, 0o600), "a", encoding="utf-8") as handle:
        handle.write(json.dumps(record) + "\n")


def connect_private(db_path, *, run_id=None, batch_id=None):
    """Return the DuckDB context manager. Never retry SQL after a run has begun."""
    path = Path(db_path).absolute()
    prepare_directory(path.parent)
    _secure_file(path)
    _secure_file(path.with_name(path.name + ".wal"))
    if path.with_name(path.name + ".tmp").is_symlink():
        raise PermissionError("Unsafe database temporary directory")
    retries = 5
    for attempt in range(retries + 1):
        try:
            connection = duckdb.connect(str(path))
        except duckdb.Error as error:
            message = str(error).lower()
            if attempt < retries and ("could not set lock" in message or "different configuration" in message):
                time.sleep(0.1 * (attempt + 1))
                continue
            _record_failure(path, run_id, batch_id, error)
            raise
        # DuckDB requires a nonexistent or valid file. The private parent protects
        # a newly created file until its mode is set, before any data is written.
        try:
            _secure_file(path)
        except OSError:
            connection.close()
            raise
        return connection
