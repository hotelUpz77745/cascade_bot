# ============================================================
# FILE: CORE/EXECUTION/runtime_state_store.py
# ROLE: Atomic per-symbol JSON runtime persistence, restart recovery, and backup export
# ============================================================

from __future__ import annotations

import datetime
import json
import os
import time
from pathlib import Path
from typing import Any, Dict, Iterable, Optional

from c_log import UnifiedLogger
from CORE.models import OpenPosition


def atomic_write_json(path: Path, payload: Dict[str, Any]) -> None:
    """Atomically writes JSON via temp file + os.replace to prevent corruption on crash."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp_path, path)


def empty_symbol_runtime(symbol: str, slot_id: str) -> Dict[str, Any]:
    return {
        "symbol": symbol.upper().strip(),
        "slot_id": str(slot_id),
        "in_position": False,
        "side": None,
        "qty": None,
        "entry_price": None,
        "entry_ts_ms": None,
        "margin_usd": None,
        "leverage": None,
        "liquidation_price": None,
        "stop_loss": None,
        "take_profit": None,
        "breakeven_activated": False,
        "entry_fee_usd": None,
        "entry_order_type": None,
        "extreme_price": None,
        "spot_price_at_entry": None,
        "vwap_at_entry": None,
        "peak_favorable_price": None,
        "last_updated_ts_ms": int(time.time() * 1000),
    }


def position_to_runtime_dict(pos: OpenPosition, slot_id: str, now_ms: Optional[int] = None) -> Dict[str, Any]:
    ts = int(now_ms) if now_ms is not None else int(time.time() * 1000)
    return {
        "symbol": pos.symbol.upper().strip(),
        "slot_id": str(slot_id),
        "in_position": True,
        "side": pos.side,
        "qty": float(pos.qty),
        "entry_price": float(pos.entry_price),
        "entry_ts_ms": int(pos.entry_ts_ms),
        "margin_usd": float(pos.margin_usd),
        "leverage": int(pos.leverage),
        "liquidation_price": float(pos.liquidation_price),
        "stop_loss": float(pos.stop_loss) if pos.stop_loss is not None else None,
        "take_profit": float(pos.take_profit) if pos.take_profit is not None else None,
        "breakeven_activated": bool(pos.breakeven_activated),
        "entry_fee_usd": float(pos.entry_fee_usd),
        "entry_order_type": pos.entry_order_type,
        "extreme_price": float(pos.extreme_price),
        "spot_price_at_entry": float(pos.spot_price_at_entry),
        "vwap_at_entry": float(pos.vwap_at_entry),
        "peak_favorable_price": float(pos.peak_favorable_price),
        "last_updated_ts_ms": ts,
    }


class RuntimeStateStore:
    """
    Per-symbol atomic runtime state store (CFG/runtime/<slot_id>/<sym>.json + _slot_state.json).
    Adapted from HRON_3 / MarioBot for transparent inspection, restart survival, and TG backups.
    """

    def __init__(self, runtime_dir: Path):
        self.runtime_dir = Path(runtime_dir)
        self.runtime_dir.mkdir(parents=True, exist_ok=True)
        self.logger = UnifiedLogger("RuntimeStateStore")

    def slot_dir(self, slot_id: str) -> Path:
        return self.runtime_dir / str(slot_id)

    def symbol_path(self, slot_id: str, symbol: str) -> Path:
        return self.slot_dir(slot_id) / f"{symbol.lower().strip()}.json"

    def slot_meta_path(self, slot_id: str) -> Path:
        return self.slot_dir(slot_id) / "_slot_state.json"

    def load_slot_meta(self, slot_id: str, start_balance_usd: float) -> Dict[str, Any]:
        path = self.slot_meta_path(slot_id)
        initial = {
            "slot_id": str(slot_id),
            "start_balance_usd": float(start_balance_usd),
            "realized_balance_usd": float(start_balance_usd),
            "last_updated_ts_ms": int(time.time() * 1000),
        }
        if not path.exists():
            atomic_write_json(path, initial)
            return initial
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
            return {
                "slot_id": str(slot_id),
                "start_balance_usd": float(raw["start_balance_usd"]),
                "realized_balance_usd": float(raw["realized_balance_usd"]),
                "last_updated_ts_ms": int(raw["last_updated_ts_ms"]),
            }
        except Exception as exc:
            self.logger.warning(f"[{slot_id}] Corrupt _slot_state.json ({exc}); resetting")
            atomic_write_json(path, initial)
            return initial

    def save_slot_meta(self, slot_id: str, start_balance_usd: float, realized_balance_usd: float) -> None:
        payload = {
            "slot_id": str(slot_id),
            "start_balance_usd": round(float(start_balance_usd), 6),
            "realized_balance_usd": round(float(realized_balance_usd), 6),
            "last_updated_ts_ms": int(time.time() * 1000),
        }
        atomic_write_json(self.slot_meta_path(slot_id), payload)

    def load_slot_positions(self, slot_id: str, symbols: Iterable[str]) -> Dict[str, OpenPosition]:
        out: Dict[str, OpenPosition] = {}
        slot_path = self.slot_dir(slot_id)
        candidates = {s.upper().strip() for s in symbols}
        if slot_path.exists():
            for jf in slot_path.glob("*.json"):
                if not jf.stem.startswith("_"):
                    candidates.add(jf.stem.upper())

        for sym in sorted(candidates):
            path = self.symbol_path(slot_id, sym)
            if not path.exists():
                continue
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                if not bool(data["in_position"]):
                    continue
                qty = float(data["qty"])
                if qty <= 0.0:
                    continue
                side = str(data["side"]).upper()
                if side not in ("LONG", "SHORT"):
                    raise ValueError(f"Invalid side: {side}")
                out[sym] = OpenPosition(
                    symbol=sym,
                    side=side,  # type: ignore[arg-type]
                    qty=qty,
                    entry_price=float(data["entry_price"]),
                    entry_ts_ms=int(data["entry_ts_ms"]),
                    margin_usd=float(data["margin_usd"]),
                    leverage=int(data["leverage"]),
                    liquidation_price=float(data["liquidation_price"]),
                    stop_loss=float(data["stop_loss"]) if data["stop_loss"] is not None else None,
                    take_profit=float(data["take_profit"]) if data["take_profit"] is not None else None,
                    breakeven_activated=bool(data["breakeven_activated"]),
                    entry_fee_usd=float(data["entry_fee_usd"]),
                    entry_order_type=data["entry_order_type"],
                    extreme_price=float(data["extreme_price"]),
                    spot_price_at_entry=float(data["spot_price_at_entry"]),
                    vwap_at_entry=float(data["vwap_at_entry"]),
                    peak_favorable_price=float(data["peak_favorable_price"]),
                )
            except Exception as exc:
                self.logger.warning(f"[{slot_id}] Corrupt runtime file {path.name} ({exc}); resetting")
                atomic_write_json(path, empty_symbol_runtime(sym, slot_id))
        return out

    def save_symbol_position(self, slot_id: str, symbol: str, pos: Optional[OpenPosition]) -> None:
        sym = symbol.upper().strip()
        path = self.symbol_path(slot_id, sym)
        if pos is None:
            atomic_write_json(path, empty_symbol_runtime(sym, slot_id))
        else:
            atomic_write_json(path, position_to_runtime_dict(pos, slot_id))

    def export_backup(self, output_dir: Optional[Path] = None) -> Path:
        target_dir = Path(output_dir) if output_dir is not None else (self.runtime_dir / "_backups")
        target_dir.mkdir(parents=True, exist_ok=True)
        slots_payload: Dict[str, Dict[str, Any]] = {}
        total_files = 0
        if self.runtime_dir.exists():
            for item in sorted(self.runtime_dir.iterdir()):
                if not item.is_dir() or item.name.startswith("_"):
                    continue
                slot_data: Dict[str, Any] = {}
                for jf in sorted(item.glob("*.json")):
                    try:
                        slot_data[jf.stem] = json.loads(jf.read_text(encoding="utf-8"))
                        total_files += 1
                    except Exception as exc:
                        self.logger.warning(f"Backup skip unreadable {jf}: {exc}")
                slots_payload[item.name] = slot_data

        now = datetime.datetime.now(datetime.timezone.utc)
        payload = {
            "metadata": {
                "created_at_utc": now.isoformat(),
                "total_slots": len(slots_payload),
                "total_files": total_files,
            },
            "slots": slots_payload,
        }
        ts_str = now.strftime("%Y%m%d_%H%M%S")
        backup_file = target_dir / f"runtime_backup_{ts_str}.json"
        latest_file = target_dir / "runtime_backup_latest.json"
        atomic_write_json(backup_file, payload)
        atomic_write_json(latest_file, payload)
        return backup_file
