"""A separate disk budget for full-resolution strips and their derived products."""
from contextlib import contextmanager
import os
from pathlib import Path
import shutil
import sqlite3

from ..errors import ImageryError
from .store import digest

_GIB = 1024**3


def free_bytes(root):
    """Allow up to 32 GiB in the strip workspace and reserve 2 GiB for the OS."""
    used = 0
    for folder, dirs, files in os.walk(root, followlinks=False):
        dirs[:] = [d for d in dirs if not (Path(folder) / d).is_symlink()]
        for name in files:
            try:
                used += (Path(folder) / name).lstat().st_size
            except FileNotFoundError:
                continue
    return max(0, min(32 * _GIB - used, shutil.disk_usage(root).free - 2 * _GIB))


def delivery_budget(root):
    # Downloaded ZIP and validated extracted data can coexist during publication.
    budget = min(8 * _GIB, free_bytes(root) // 2)
    if budget < 1024**2:
        raise ImageryError("Insufficient private L1C storage. Free disk space and resume checks.")
    return budget


def manifest_version(path):
    if path.is_symlink() or path.resolve() != path:
        raise ImageryError("Invalid L1C session location.")
    if not path.is_file():
        return None
    if path.stat().st_size > 32 * 1024**2:
        raise ImageryError("L1C session metadata exceeds the supported size.")
    return digest(path)


@contextmanager
def writer(root):
    """One writer for the strip workspace across the CLI and any Lab ports."""
    path = root / "worker.sqlite"
    if path.resolve() != path or path.is_symlink():
        raise ImageryError("Use a private local directory for L1C processing.")
    db = sqlite3.connect(path, timeout=.1)
    try:
        try:
            db.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError:
            raise ImageryError("Another Lab process is using the strip workspace. Retry when it finishes.") from None
        yield
    finally:
        db.close()
