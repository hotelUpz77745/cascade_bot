# ============================================================
# FILE: c_log.py
# ROLE: Windows-safe rotating logger (UnlockedRotatingFileHandler + UnifiedLogger)
# ============================================================

from __future__ import annotations

import logging
import os
import shutil
import sys
import threading
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Dict, Optional

import pytz

from consts import (
    LOG_BACKUP_COUNT,
    LOG_DEBUG,
    LOG_DIR,
    LOG_ERROR,
    LOG_INFO,
    LOG_TO_CONSOLE,
    LOG_TO_FILE,
    LOG_WARNING,
    MAX_LOG_LINES,
    TIME_ZONE,
)


class UnlockedRotatingFileHandler(RotatingFileHandler):
    """
    Windows-safe RotatingFileHandler adapted from HRON_3:
    - opens, writes, and closes the log file on every emit (no OS file lock on Windows);
    - rotates strictly by line count (max_lines) into all.log.1, all.log.2, ...
    """

    _line_counts: Dict[str, int] = {}
    _lock = threading.Lock()

    def __init__(
        self,
        filename: str,
        mode: str = "a",
        maxBytes: int = 0,
        max_lines: int = MAX_LOG_LINES,
        backupCount: int = LOG_BACKUP_COUNT,
        encoding: Optional[str] = "utf-8",
    ):
        super().__init__(filename, mode, maxBytes, backupCount, encoding, delay=True)
        self.stream = None
        self.max_lines = int(max_lines)

    def _open(self) -> Any:  # type: ignore[override]
        return None

    @classmethod
    def _get_line_count(cls, filename: str) -> int:
        with cls._lock:
            if filename not in cls._line_counts:
                count = 0
                if os.path.exists(filename):
                    try:
                        with open(filename, "r", encoding="utf-8", errors="replace") as fh:
                            count = sum(1 for _ in fh)
                    except OSError:
                        count = 0
                cls._line_counts[filename] = count
            return cls._line_counts[filename]

    def shouldRollover(self, record: logging.LogRecord) -> int:
        if self.max_lines > 0 and self._get_line_count(self.baseFilename) >= self.max_lines:
            return 1
        if self.maxBytes > 0:
            msg = f"{self.format(record)}\n"
            try:
                size = os.path.getsize(self.baseFilename)
            except OSError:
                size = 0
            if size + len(msg.encode(self.encoding or "utf-8")) >= self.maxBytes:
                return 1
        return 0

    def doRollover(self) -> None:
        with self._lock:
            for idx in range(self.backupCount - 1, 0, -1):
                src = f"{self.baseFilename}.{idx}"
                dst = f"{self.baseFilename}.{idx + 1}"
                if os.path.exists(src):
                    try:
                        if os.path.exists(dst):
                            os.remove(dst)
                        os.replace(src, dst)
                    except OSError:
                        pass

            first_backup = f"{self.baseFilename}.1"
            if os.path.exists(self.baseFilename):
                try:
                    if os.path.exists(first_backup):
                        os.remove(first_backup)
                    os.replace(self.baseFilename, first_backup)
                except OSError:
                    try:
                        shutil.copy2(self.baseFilename, first_backup)
                        with open(self.baseFilename, "w", encoding=self.encoding or "utf-8"):
                            pass
                    except OSError:
                        pass

            self._line_counts[self.baseFilename] = 0

    def emit(self, record: logging.LogRecord) -> None:
        try:
            if self.shouldRollover(record):
                self.doRollover()
            msg = self.format(record)
            lines_added = msg.count("\n") + 1
            os.makedirs(os.path.dirname(self.baseFilename), exist_ok=True)
            with open(self.baseFilename, self.mode, encoding=self.encoding or "utf-8") as fh:
                fh.write(msg + self.terminator)
            with self._lock:
                self._line_counts[self.baseFilename] = self._line_counts.get(self.baseFilename, 0) + lines_added
        except Exception:
            self.handleError(record)


class TzFormatter(logging.Formatter):
    """Formats timestamps consistently in the configured IANA timezone (default UTC)."""

    def __init__(self, fmt: str, tz_name: str = TIME_ZONE):
        super().__init__(fmt)
        try:
            self._tz = pytz.timezone(tz_name)
        except Exception:
            self._tz = pytz.UTC

    def formatTime(self, record: logging.LogRecord, datefmt: Optional[str] = None) -> str:
        dt = datetime.fromtimestamp(record.created, tz=timezone.utc).astimezone(self._tz)
        if datefmt:
            return dt.strftime(datefmt)
        return dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


class UnifiedLogger:
    """
    Portable thread-safe logger shared across all bot layers (API, CORE, ANALYTICS, TG).
    Respects CASCADE_SILENT_MODE=1 during unit tests to avoid noisy console output.
    """

    _shared_file_handlers: Dict[str, UnlockedRotatingFileHandler] = {}
    _init_lock = threading.Lock()

    def __init__(
        self,
        name: str,
        log_dir: Optional[Path] = None,
        max_lines: int = MAX_LOG_LINES,
        backup_count: int = LOG_BACKUP_COUNT,
    ):
        self.name = str(name)
        self._silent: bool = os.environ.get("CASCADE_SILENT_MODE") == "1"
        self._target_dir: Path = Path(log_dir) if log_dir is not None else LOG_DIR
        self._logger = logging.getLogger(f"cascade.{self.name}")
        self._logger.setLevel(logging.DEBUG)
        self._logger.propagate = False
        self._setup_handlers(max_lines=max_lines, backup_count=backup_count)

    def _setup_handlers(self, max_lines: int, backup_count: int) -> None:
        with self._init_lock:
            if self._logger.handlers:
                return
            fmt = TzFormatter("%(asctime)s | %(levelname)-7s | %(name)s | %(message)s", TIME_ZONE)

            if LOG_TO_CONSOLE and not self._silent:
                console = logging.StreamHandler(sys.stdout)
                console.setFormatter(fmt)
                self._logger.addHandler(console)

            if LOG_TO_FILE and not self._silent:
                log_file = str((self._target_dir / "all.log").resolve())
                handler = self._shared_file_handlers.get(log_file)
                if handler is None:
                    handler = UnlockedRotatingFileHandler(
                        filename=log_file,
                        max_lines=max_lines,
                        backupCount=backup_count,
                        encoding="utf-8",
                    )
                    handler.setFormatter(fmt)
                    self._shared_file_handlers[log_file] = handler
                self._logger.addHandler(handler)

    def debug(self, msg: str) -> None:
        if LOG_DEBUG and not self._silent:
            self._logger.debug(msg)

    def info(self, msg: str) -> None:
        if LOG_INFO and not self._silent:
            self._logger.info(msg)

    def warning(self, msg: str) -> None:
        if LOG_WARNING and not self._silent:
            self._logger.warning(msg)

    def error(self, msg: str, exc_info: bool = False) -> None:
        if LOG_ERROR and not self._silent:
            self._logger.error(msg, exc_info=exc_info)
