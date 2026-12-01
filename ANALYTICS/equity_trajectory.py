# ============================================================
# FILE: ANALYTICS/equity_trajectory.py
# ROLE: Persistent equity snapshot store for equity curve rendering and ATH tracking
# ============================================================

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from CORE.EXECUTION.runtime_state_store import atomic_write_json


class EquitySnapshotStore:
    """
    Persistent RAM + disk cache of periodic equity points (STATS/equity_snapshots_cache.json).
    Adapted from HRON_3 / MarioBot with explicit config-driven interval and retention.
    """

    def __init__(self, cache_file: Path, interval_sec: int, retention_days: float):
        self.cache_file: Path = Path(cache_file)
        self.interval_sec: int = max(1, int(interval_sec))
        self.retention_days: float = max(0.01, float(retention_days))
        self._cache: Dict[str, List[List[Any]]] = {}
        self._disk_mtime: float = -1.0
        self._load_from_disk(force=True)

    def _load_from_disk(self, force: bool = False) -> None:
        if not self.cache_file.exists():
            if force:
                self._cache = {}
                self._disk_mtime = -1.0
            return
        try:
            stat_mtime = self.cache_file.stat().st_mtime
            if not force and stat_mtime == self._disk_mtime:
                return
            raw = json.loads(self.cache_file.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                parsed: Dict[str, List[List[Any]]] = {}
                for key, val in raw.items():
                    if not isinstance(val, list) or not val:
                        continue
                    ref_ts = max(
                        (int(it[0]) for it in val if isinstance(it, (list, tuple)) and len(it) >= 2),
                        default=int(time.time() * 1000),
                    )
                    parsed[str(key)] = self._normalize_and_trim(val, ref_now_ms=ref_ts)
                self._cache = parsed
                self._disk_mtime = stat_mtime
        except Exception:
            pass

    def _save_to_disk(self) -> None:
        try:
            self.cache_file.parent.mkdir(parents=True, exist_ok=True)
            atomic_write_json(self.cache_file, self._cache)
            if self.cache_file.exists():
                self._disk_mtime = self.cache_file.stat().st_mtime
        except Exception:
            pass

    def _normalize_and_trim(self, raw_items: List[Any], ref_now_ms: int) -> List[List[Any]]:
        step_ms = self.interval_sec * 1000
        retention_ms = max(step_ms * 2, int(self.retention_days * 86_400_000.0))
        max_len = max(16, int((self.retention_days * 86_400.0) / self.interval_sec) + 256)
        cutoff_ms = int(ref_now_ms) - retention_ms

        valid: List[List[Any]] = []
        for item in raw_items:
            if isinstance(item, (list, tuple)) and len(item) >= 2:
                try:
                    p_ts = int(item[0])
                    p_eq = round(float(item[1]), 4)
                    if p_ts >= cutoff_ms:
                        valid.append([p_ts, p_eq])
                except (ValueError, TypeError):
                    continue
        valid.sort(key=lambda pair: pair[0])
        if len(valid) > max_len:
            valid = valid[-max_len:]
        return valid

    def record_snapshot(
        self,
        scope_id: str,
        current_equity: float,
        now_ms: Optional[int] = None,
        force: bool = False,
    ) -> bool:
        key = (scope_id or "ALL").strip()
        ts = int(now_ms if now_ms is not None else time.time() * 1000)
        eq_val = round(max(0.0, float(current_equity)), 4)
        step_ms = self.interval_sec * 1000

        bucket = self._cache.get(key)
        if bucket and not force and (ts - int(bucket[-1][0])) < step_ms:
            return False

        updated = list(bucket) if bucket else []
        if updated and int(updated[-1][0]) == ts:
            updated[-1] = [ts, eq_val]
        else:
            updated.append([ts, eq_val])

        self._cache[key] = self._normalize_and_trim(updated, ref_now_ms=ts)
        self._save_to_disk()
        return True

    def get_snapshots(self, scope_id: str) -> List[List[Any]]:
        self._load_from_disk(force=False)
        key = (scope_id or "ALL").strip()
        return [list(pt) for pt in self._cache.get(key, [])]

    def get_max_recorded_equity(self, scope_id: str) -> Optional[float]:
        pts = self.get_snapshots(scope_id)
        equities = [float(p[1]) for p in pts if isinstance(p, (list, tuple)) and len(p) >= 2]
        return round(max(equities), 4) if equities else None

    def extract_series(
        self,
        scope_id: str,
        start_balance: float,
        current_equity: float,
        start_dt: Optional[datetime] = None,
        now_dt: Optional[datetime] = None,
        ledger_points: Optional[List[Tuple[int, float]]] = None,
    ) -> Tuple[List[datetime], List[float], List[float]]:
        now_u = now_dt if now_dt is not None else datetime.now(timezone.utc).replace(tzinfo=None)
        ts_now = int(now_u.replace(tzinfo=timezone.utc).timestamp() * 1000)
        retention_ms = max(60_000, int(self.retention_days * 86_400_000.0))
        cutoff_ms = ts_now - retention_ms
        start_ts_ms = int(start_dt.replace(tzinfo=timezone.utc).timestamp() * 1000) if start_dt is not None else None

        merged: Dict[int, float] = {}
        for pt in self._normalize_and_trim(self.get_snapshots(scope_id), ref_now_ms=ts_now):
            merged[int(pt[0])] = round(float(pt[1]), 4)
        for l_ts, l_eq in ledger_points or []:
            if int(l_ts) >= cutoff_ms:
                merged.setdefault(int(l_ts), round(float(l_eq), 4))

        pts = sorted(merged.items(), key=lambda x: x[0])
        cur_eq = round(max(0.0, float(current_equity)), 4)
        start_bal = round(float(start_balance), 4)

        if not pts:
            s_ts = max(start_ts_ms, cutoff_ms) if (start_ts_ms is not None and start_ts_ms < ts_now) else (ts_now - 60_000)
            pts = [(min(s_ts, ts_now - 60_000), start_bal), (ts_now, cur_eq)]
        else:
            first_ts, first_eq = pts[0]
            if start_ts_ms is not None and start_ts_ms < first_ts:
                anchor = max(start_ts_ms, cutoff_ms)
                if anchor < first_ts:
                    pts.insert(0, (anchor, start_bal))
            elif abs(first_eq - start_bal) > 1e-4:
                pts.insert(0, (max(first_ts - 60_000, cutoff_ms), start_bal))

            if ts_now > pts[-1][0]:
                pts.append((ts_now, cur_eq))
            else:
                pts[-1] = (pts[-1][0], cur_eq)

            if len(pts) == 1:
                pts.insert(0, (pts[0][0] - 60_000, start_bal))

        times = [datetime.fromtimestamp(t / 1000.0, tz=timezone.utc).replace(tzinfo=None) for t, _ in pts]
        balances = [round(v, 4) for _, v in pts]
        net_profits = [round(v - start_bal, 4) for v in balances]
        return times, net_profits, balances
