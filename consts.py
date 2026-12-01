# ============================================================
# FILE: consts.py
# ROLE: Global configuration loader (.env + CFG/app.json) and sandbox isolation
# ============================================================

from __future__ import annotations

import json
import os
import shutil
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

from dotenv import load_dotenv

BASE_DIR: Path = Path(__file__).resolve().parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))


def _prepare_sandbox(root: Path) -> None:
    """Copies read-only config templates into an isolated test sandbox directory."""
    root.mkdir(parents=True, exist_ok=True)
    src_cfg = BASE_DIR / "CFG"
    dst_cfg = root / "CFG"
    if src_cfg.exists() and not dst_cfg.exists():
        shutil.copytree(src_cfg, dst_cfg, ignore=shutil.ignore_patterns("runtime", "__pycache__"))


_SANDBOX_ENV: Optional[str] = os.environ.get("CASCADE_SANDBOX_DIR")
SANDBOX_DIR: Optional[Path] = Path(_SANDBOX_ENV).resolve() if _SANDBOX_ENV else None
if SANDBOX_DIR is not None:
    _prepare_sandbox(SANDBOX_DIR)
    STATE_ROOT: Path = SANDBOX_DIR
else:
    STATE_ROOT = BASE_DIR

load_dotenv(BASE_DIR / ".env")


def load_json_strict(path: Path) -> Dict[str, Any]:
    """Reads a required JSON configuration file strictly (fail-fast if missing/corrupt)."""
    if not path.exists():
        raise FileNotFoundError(f"Required configuration file not found: {path}")
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"Configuration root must be a JSON object: {path}")
    return data


CFG_DIR: Path = STATE_ROOT / "CFG"
APP_CFG_PATH: Path = CFG_DIR / "app.json"
APP_CFG: Dict[str, Any] = load_json_strict(APP_CFG_PATH)

# ============================================================
# PATHS (Strict direct dict access per Samsonov Protocol Rule 2)
# ============================================================
_PATHS_CFG: Dict[str, Any] = APP_CFG["paths"]
STRATEGIES_DIR: Path = STATE_ROOT / str(_PATHS_CFG["strategies_dir"])
RUNTIME_DIR: Path = STATE_ROOT / str(_PATHS_CFG["runtime_dir"])
LOG_DIR: Path = STATE_ROOT / str(_PATHS_CFG["logs_dir"])
ANALYTICS_DIR: Path = STATE_ROOT / str(_PATHS_CFG["analytics_dir"])
ANALYTICS_STATS_DIR: Path = ANALYTICS_DIR / "STATS"
ANALYTICS_LEDGERS_DIR: Path = ANALYTICS_DIR / "LEDGERS"
ANALYTICS_IMAGES_DIR: Path = ANALYTICS_DIR / "images"
CACHE_DIR: Path = STATE_ROOT / str(_PATHS_CFG["cache_dir"])

for _dir in (RUNTIME_DIR, LOG_DIR, ANALYTICS_STATS_DIR, ANALYTICS_LEDGERS_DIR, ANALYTICS_IMAGES_DIR, CACHE_DIR):
    _dir.mkdir(parents=True, exist_ok=True)

# ============================================================
# SECRETS (Strictly from .env; None if unset)
# ============================================================
BINANCE_API_KEY: Optional[str] = (os.getenv("BINANCE_API_KEY") or "").strip() or None
BINANCE_API_SECRET: Optional[str] = (os.getenv("BINANCE_API_SECRET") or "").strip() or None
TG_TOKEN_PAPER: Optional[str] = (os.getenv("TG_TOKEN_PAPER") or "").strip() or None
TG_TOKEN_PROD: Optional[str] = (os.getenv("TG_TOKEN_PROD") or "").strip() or None
TG_TOKEN_FALLBACK: Optional[str] = (os.getenv("TG_TOKEN") or "").strip() or None
TG_CHAT_ID_OVERRIDE: Optional[str] = (os.getenv("TG_CHAT_ID") or "").strip() or None

# ============================================================
# APP SETTINGS
# ============================================================
_APP_SECTION: Dict[str, Any] = APP_CFG["app"]
APP_NAME: str = str(_APP_SECTION["name"])
APP_MODE: str = str(_APP_SECTION["mode"]).upper().strip()
AUTO_START: bool = bool(_APP_SECTION["auto_start"])
GAME_LOOP_INTERVAL_SEC: float = float(_APP_SECTION["game_loop_interval_sec"])
STATE_SYNC_INTERVAL_SEC: float = float(_APP_SECTION["state_sync_interval_sec"])
WARMUP_TIMEOUT_SEC: float = float(_APP_SECTION["warmup_timeout_sec"])
TIME_ZONE: str = str(_APP_SECTION["time_zone"])

# ============================================================
# LOGGING SETTINGS
# ============================================================
_LOG_SECTION: Dict[str, Any] = APP_CFG["logging"]
LOG_DEBUG: bool = bool(_LOG_SECTION["debug"])
LOG_INFO: bool = bool(_LOG_SECTION["info"])
LOG_WARNING: bool = bool(_LOG_SECTION["warning"])
LOG_ERROR: bool = bool(_LOG_SECTION["error"])
MAX_LOG_LINES: int = int(_LOG_SECTION["max_log_lines"])
LOG_BACKUP_COUNT: int = int(_LOG_SECTION["backup_count"])
LOG_TO_CONSOLE: bool = bool(_LOG_SECTION["log_to_console"])
LOG_TO_FILE: bool = bool(_LOG_SECTION["log_to_file"])

# ============================================================
# BINANCE SETTINGS
# ============================================================
BINANCE_CFG: Dict[str, Any] = APP_CFG["binance"]
QTY_ZERO_EPSILON: float = float(BINANCE_CFG["qty_zero_epsilon"])

# ============================================================
# TELEGRAM & ANALYTICS SETTINGS
# ============================================================
TELEGRAM_CFG: Dict[str, Any] = APP_CFG["telegram"]
TG_ENABLED: bool = bool(TELEGRAM_CFG["enabled"])
TG_ALLOWED_USERS: List[int] = [int(uid) for uid in TELEGRAM_CFG["allowed_users"]]
ANALYTICS_CFG: Dict[str, Any] = APP_CFG["analytics"]
DISCOVERY_CFG: Dict[str, Any] = APP_CFG["discovery"]
DELISTING_CFG: Dict[str, Any] = APP_CFG["delisting_detector"]
ACTIVE_STRATEGIES_CFG: Dict[str, Any] = APP_CFG["active_strategies"]


def resolve_tg_token(mode: str) -> Optional[str]:
    """Resolves Telegram token strictly from environment variables for PAPER or PROD mode."""
    mode_u = mode.upper().strip()
    if mode_u == "PAPER":
        return (os.getenv("TG_TOKEN_PAPER") or "").strip() or (os.getenv("TG_TOKEN") or "").strip() or None
    return (os.getenv("TG_TOKEN_PROD") or "").strip() or (os.getenv("TG_TOKEN") or "").strip() or None
