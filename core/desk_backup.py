"""Layer 1: Automated verified 24h SQLite WAL snapshot backups for Paper + Shadow books."""

from __future__ import annotations

import logging
import os
import re
import shutil
import sqlite3
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

BACKUP_DIR_RE = re.compile(r"^desk-(\d{13})$")
BACKUP_FILES: tuple[str, str] = ("paper.db", "shadow.db")
DEFAULT_BACKUP_INTERVAL_MS: int = 24 * 60 * 60 * 1000
RETRY_BACKOFF_MS: int = 15 * 60 * 1000


class DeskBackup:
    """Online SQLite backup manager publishing verified Paper + Shadow pairs atomically.

    Uses Python's built-in ``sqlite3.Connection.backup()`` so the live WAL desk can
    keep processing orders uninterrupted. Both databases must pass ``PRAGMA quick_check``
    and core table probes before the pair is published. Retains the newest ``keep_count``
    verified pairs and retries after 15 minutes on failure.
    """

    def __init__(
        self,
        paper_db_path: Path | str,
        shadow_db_path: Path | str,
        *,
        interval_ms: int = DEFAULT_BACKUP_INTERVAL_MS,
        keep_count: int = 3,
    ) -> None:
        self.paper_db = Path(paper_db_path)
        self.shadow_db = Path(shadow_db_path)
        self.root = self.paper_db.parent / "automatic-backups"
        self.interval_ms = max(60_000, int(interval_ms))
        self.keep_count = max(1, int(keep_count))
        self._lock = threading.Lock()
        self._busy = False
        self._retry_at_ms = 0
        self._last_verified_ms = 0
        self._last_error = ""
        self._suspended = False

    def suspend(self, reason: str) -> None:
        """Suspend new backups (e.g. on recovery mismatch) to protect prior verified snapshots."""
        with self._lock:
            self._suspended = True
            self._last_error = str(reason)[:180]

    def resume(self) -> None:
        with self._lock:
            self._suspended = False
            self._last_error = ""
            self._retry_at_ms = 0

    def _list_verified_dirs(self) -> list[str]:
        if not self.root.is_dir():
            return []
        found: list[str] = []
        for entry in self.root.iterdir():
            if not entry.is_dir():
                continue
            if not BACKUP_DIR_RE.match(entry.name):
                continue
            if all((entry / fname).is_file() for fname in BACKUP_FILES):
                found.append(entry.name)
        found.sort(reverse=True)
        return found

    @staticmethod
    def _backup_and_verify_one(source: Path, destination: Path) -> None:
        if not source.is_file():
            raise FileNotFoundError(f"Source database missing: {source}")
        src_uri = f"file:{source.resolve()}?mode=ro"
        src_conn = sqlite3.connect(src_uri, uri=True, timeout=5.0)
        dst_conn = sqlite3.connect(destination, timeout=5.0)
        try:
            src_conn.backup(dst_conn, pages=256)
        finally:
            dst_conn.close()
            src_conn.close()

        chk_uri = f"file:{destination.resolve()}?mode=ro"
        chk = sqlite3.connect(chk_uri, uri=True, timeout=5.0)
        try:
            row = chk.execute("PRAGMA quick_check").fetchone()
            if not row or str(row[0]).lower() != "ok":
                raise RuntimeError(f"SQLite quick_check failed for {destination.name}: {row}")
            chk.execute("SELECT position_id FROM positions UNION ALL SELECT position_id FROM trades LIMIT 1").fetchone()
            chk.execute("SELECT order_id FROM orders LIMIT 1").fetchone()
        finally:
            chk.close()

    def _prune_old_backups(self) -> None:
        for old_name in self._list_verified_dirs()[self.keep_count :]:
            old_path = self.root / old_name
            if not old_path.is_dir() or old_path.is_symlink():
                continue
            children = list(old_path.iterdir())
            if not all(re.match(r"^(paper|shadow)\.db(-wal|-shm)?$", c.name) for c in children):
                continue
            shutil.rmtree(old_path, ignore_errors=True)

    def run(self, now_ts_ms: int | None = None, *, force: bool = False) -> bool:
        """Run one backup cycle if due. Returns True if a new verified pair was published."""
        now = int(now_ts_ms if now_ts_ms is not None else time.time() * 1000)
        if str(self.paper_db) == ":memory:" or str(self.shadow_db) == ":memory:":
            return False

        with self._lock:
            if self._busy or self._suspended or (not force and now < self._retry_at_ms):
                return False
            self._busy = True

        temp_dir: Path | None = None
        try:
            self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
            existing = self._list_verified_dirs()
            newest_ts = int(existing[0][5:]) if existing else 0
            with self._lock:
                self._last_verified_ms = max(self._last_verified_ms, newest_ts)
            if not force and newest_ts > 0 and (now - newest_ts) < self.interval_ms:
                return False

            temp_dir = Path(tempfile.mkdtemp(prefix=".pending-", dir=str(self.root)))
            self._backup_and_verify_one(self.paper_db, temp_dir / BACKUP_FILES[0])
            self._backup_and_verify_one(self.shadow_db, temp_dir / BACKUP_FILES[1])

            final_dir = self.root / f"desk-{now:013d}"
            if final_dir.exists():
                final_dir = self.root / f"desk-{now + 1:013d}"
            os.replace(temp_dir, final_dir)
            temp_dir = None

            with self._lock:
                self._last_verified_ms = now
                self._last_error = ""
                self._retry_at_ms = 0

            self._prune_old_backups()
            return True
        except Exception as exc:
            err_msg = str(exc)[:180]
            logger.warning("Automated SQLite backup failed: %s", err_msg)
            with self._lock:
                self._last_error = err_msg
                self._retry_at_ms = now + RETRY_BACKOFF_MS
            return False
        finally:
            with self._lock:
                self._busy = False
            if temp_dir is not None and temp_dir.exists():
                shutil.rmtree(temp_dir, ignore_errors=True)

    def status(self) -> dict[str, Any]:
        copies = self._list_verified_dirs()
        newest_ts = int(copies[0][5:]) if copies else self._last_verified_ms
        with self._lock:
            return {
                "last_verified_ms": max(self._last_verified_ms, newest_ts),
                "running": self._busy,
                "suspended": self._suspended,
                "error": self._last_error,
                "backup_count": len(copies),
                "latest_backup": copies[0] if copies else None,
            }
