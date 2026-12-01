# ============================================================
# FILE: API/BINANCE/discovery.py
# ROLE: Cached Futures∩Spot universe discovery (volume_filter $20M, top100, or explicit) + active-trade retention
# ============================================================

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple

from API.BINANCE.public import BinancePublicClient
from c_log import UnifiedLogger
from CORE.models import SymbolSpec


class BinanceUniverseDiscovery:
    """
    Discovers tradable symbols present on BOTH Binance USD-M Futures and Binance Spot:
    - supports three slot-level sources: 'volume_filter' (24h quoteVolume >= $20M, cached 1-7d),
      'top100' (CFG/top100_symbols.json), and 'explicit' (non-empty custom list);
    - persists filtered universe into CACHE/filtered_symbols_cache.json for multi-restart reuse;
    - strictly retains any coin with active open positions/pending orders during cache rollover.
    """

    def __init__(
        self,
        public_client: BinancePublicClient,
        discovery_cfg: Dict[str, Any],
        binance_cfg: Dict[str, Any],
        cache_dir: Path,
        state_root: Path,
        now_fn: Callable[[], float] = time.time,
    ):
        self.public = public_client
        self.state_root = Path(state_root)
        self._now_fn = now_fn

        self.static_symbols_path: Path = self._resolve_path(str(discovery_cfg["static_symbols_file"]))
        self.quote_asset: str = str(discovery_cfg["quote_asset"]).upper().strip()
        self.top_n_symbols: int = int(discovery_cfg["top_n_symbols"])
        self.min_daily_volume_usdt: float = float(discovery_cfg["min_daily_volume_usdt"])
        raw_max_vol = discovery_cfg["max_daily_volume_usdt"]
        self.max_daily_volume_usdt: Optional[float] = float(raw_max_vol) if raw_max_vol is not None else None
        self.universe_cache_path: Path = self._resolve_path(str(discovery_cfg["universe_cache_file"]))
        self.universe_cache_ttl_sec: float = float(discovery_cfg["universe_cache_ttl_sec"])
        self.exclude_symbols: Set[str] = {str(s).upper().strip() for s in discovery_cfg["exclude_symbols"]}

        self.spec_ttl_sec: float = float(binance_cfg["spec_ttl_sec"])
        self.specs_cache_path: Path = Path(cache_dir) / "specifications.json"
        self.logger = UnifiedLogger("UniverseDiscovery")

    def _resolve_path(self, raw_path: str) -> Path:
        p = Path(raw_path)
        return p if p.is_absolute() else (self.state_root / p)

    @staticmethod
    def _atomic_write(path: Path, payload: Dict[str, Any]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, path)

    @staticmethod
    def parse_symbol_spec(raw: Dict[str, Any]) -> Optional[SymbolSpec]:
        sym = str(raw.get("symbol") or "").upper().strip()
        if not sym:
            return None
        tick_size: Optional[float] = None
        step_size: Optional[float] = None
        min_qty: Optional[float] = None
        min_notional: Optional[float] = None

        for flt in raw.get("filters", []):
            if not isinstance(flt, dict):
                continue
            ftype = flt.get("filterType")
            if ftype == "PRICE_FILTER" and flt.get("tickSize") is not None:
                tick_size = float(flt["tickSize"])
            elif ftype == "LOT_SIZE":
                if flt.get("stepSize") is not None:
                    step_size = float(flt["stepSize"])
                if flt.get("minQty") is not None:
                    min_qty = float(flt["minQty"])
            elif ftype in ("MIN_NOTIONAL", "NOTIONAL"):
                val = flt.get("notional") if flt.get("notional") is not None else flt.get("minNotional")
                if val is not None:
                    min_notional = float(val)

        if tick_size is None or step_size is None or min_qty is None or tick_size <= 0.0 or step_size <= 0.0:
            return None
        return SymbolSpec(
            symbol=sym,
            tick_size=tick_size,
            step_size=step_size,
            min_qty=min_qty,
            min_notional_usd=min_notional if min_notional is not None else 5.0,
            price_precision=int(raw["pricePrecision"]),
            qty_precision=int(raw["quantityPrecision"]),
        )

    def load_static_symbols(self) -> List[str]:
        if not self.static_symbols_path.exists():
            raise FileNotFoundError(f"Static symbols preset file not found: {self.static_symbols_path}")
        raw = json.loads(self.static_symbols_path.read_text(encoding="utf-8"))
        syms = raw["symbols"] if isinstance(raw, dict) else raw
        return [str(s).upper().strip() for s in syms if isinstance(s, str) and s.strip()]

    def load_cached_specs(self) -> Optional[Dict[str, SymbolSpec]]:
        if not self.specs_cache_path.exists():
            return None
        try:
            payload = json.loads(self.specs_cache_path.read_text(encoding="utf-8"))
            updated_ts = float(payload["updated_ts"])
            if (self._now_fn() - updated_ts) > self.spec_ttl_sec:
                return None
            specs_raw = payload["specs"]
            out: Dict[str, SymbolSpec] = {}
            for sym, item in specs_raw.items():
                out[sym.upper()] = SymbolSpec(
                    symbol=sym.upper(),
                    tick_size=float(item["tick_size"]),
                    step_size=float(item["step_size"]),
                    min_qty=float(item["min_qty"]),
                    min_notional_usd=float(item["min_notional_usd"]),
                    price_precision=int(item["price_precision"]),
                    qty_precision=int(item["qty_precision"]),
                )
            return out
        except Exception as exc:
            self.logger.warning(f"[DISCOVERY] Failed to load cached specs: {exc}")
            return None

    def save_cached_specs(self, specs: Dict[str, SymbolSpec]) -> None:
        self._atomic_write(
            self.specs_cache_path,
            {
                "updated_ts": self._now_fn(),
                "specs": {
                    sym: {
                        "tick_size": sp.tick_size,
                        "step_size": sp.step_size,
                        "min_qty": sp.min_qty,
                        "min_notional_usd": sp.min_notional_usd,
                        "price_precision": sp.price_precision,
                        "qty_precision": sp.qty_precision,
                    }
                    for sym, sp in sorted(specs.items())
                },
            },
        )

    def _cache_signature(self, source: str) -> Dict[str, Any]:
        return {
            "source": source,
            "quote_asset": self.quote_asset,
            "top_n_symbols": self.top_n_symbols,
            "min_daily_volume_usdt": self.min_daily_volume_usdt,
            "max_daily_volume_usdt": self.max_daily_volume_usdt,
        }

    def is_universe_cache_expired(self, source: str = "volume_filter") -> bool:
        if not self.universe_cache_path.exists():
            return True
        try:
            payload = json.loads(self.universe_cache_path.read_text(encoding="utf-8"))
            if payload.get("signature") != self._cache_signature(source):
                return True
            age_sec = self._now_fn() - float(payload["updated_ts"])
            return age_sec > self.universe_cache_ttl_sec
        except Exception:
            return True

    def load_cached_universe(
        self,
        source: str = "volume_filter",
        exclude_extra: Optional[Set[str]] = None,
    ) -> Optional[List[str]]:
        if self.is_universe_cache_expired(source=source):
            return None
        try:
            payload = json.loads(self.universe_cache_path.read_text(encoding="utf-8"))
            blocked = self.exclude_symbols | ({s.upper() for s in exclude_extra} if exclude_extra else set())
            syms = [str(s).upper().strip() for s in payload["symbols"] if str(s).upper().strip() not in blocked]
            return syms if syms else None
        except Exception as exc:
            self.logger.warning(f"[DISCOVERY] Failed to load cached universe: {exc}")
            return None

    def save_cached_universe(
        self,
        symbols: List[str],
        *,
        source: str = "volume_filter",
        volumes: Optional[Dict[str, float]] = None,
    ) -> None:
        self._atomic_write(
            self.universe_cache_path,
            {
                "updated_ts": self._now_fn(),
                "ttl_sec": self.universe_cache_ttl_sec,
                "signature": self._cache_signature(source),
                "count": len(symbols),
                "symbols": list(symbols),
                "volumes_24h_usdt": {s: round(float(volumes[s]), 2) for s in symbols if volumes and s in volumes},
            },
        )

    def remove_symbol_from_cache(self, symbol: str) -> bool:
        """Removes a delisted/blacklisted symbol from cached universe JSON immediately."""
        sym_u = symbol.upper().strip()
        if not self.universe_cache_path.exists():
            return False
        try:
            payload = json.loads(self.universe_cache_path.read_text(encoding="utf-8"))
            old_syms = [str(s).upper().strip() for s in payload.get("symbols", [])]
            if sym_u not in old_syms:
                return False
            new_syms = [s for s in old_syms if s != sym_u]
            payload["symbols"] = new_syms
            payload["count"] = len(new_syms)
            vols = payload.get("volumes_24h_usdt")
            if isinstance(vols, dict):
                vols.pop(sym_u, None)
            self._atomic_write(self.universe_cache_path, payload)
            return True
        except Exception as exc:
            self.logger.warning(f"[DISCOVERY] Could not prune {sym_u} from universe cache: {exc}")
            return False

    @staticmethod
    def merge_with_retained_active(
        eligible_symbols: Iterable[str],
        active_position_symbols: Iterable[str],
        hard_blocked_symbols: Optional[Iterable[str]] = None,
    ) -> Tuple[Set[str], List[str]]:
        """
        Active-Trade Protection:
        - entry_eligible_set: symbols allowed for NEW entries (never includes hard-blocked/delisted).
        - total_monitored_list: entry_eligible U active_position_symbols (retained until trade closes!).
        """
        blocked = {s.upper().strip() for s in (hard_blocked_symbols or ())}
        eligible_ordered = [s.upper().strip() for s in eligible_symbols if s.upper().strip() not in blocked]
        entry_eligible_set = set(eligible_ordered)

        monitored: List[str] = list(eligible_ordered)
        for sym in active_position_symbols:
            su = sym.upper().strip()
            if su not in blocked and su not in entry_eligible_set and su not in monitored:
                monitored.append(su)
        return entry_eligible_set, monitored

    async def discover(
        self,
        source: str = "volume_filter",
        *,
        explicit_symbols: Optional[List[str]] = None,
        exclude_extra: Optional[Set[str]] = None,
        force_refresh: bool = False,
    ) -> Tuple[List[str], Dict[str, SymbolSpec]]:
        src = str(source).lower().strip()
        if src not in ("volume_filter", "top100", "explicit"):
            raise ValueError(f"Unsupported discovery source: {source}")

        blocked = self.exclude_symbols | ({s.upper() for s in exclude_extra} if exclude_extra else set())
        cached_specs = self.load_cached_specs()

        # Fast path: reuse valid cached universe + specs without hitting Binance REST
        if src == "volume_filter" and not force_refresh and cached_specs is not None:
            cached_syms = self.load_cached_universe(source="volume_filter", exclude_extra=exclude_extra)
            if cached_syms:
                self.logger.info(
                    f"[DISCOVERY] Reused cached universe ({len(cached_syms)} symbols, source=volume_filter)"
                )
                return cached_syms, cached_specs

        futures_raw = await self.public.get_futures_exchange_info()
        spot_raw = await self.public.get_spot_exchange_info()
        if futures_raw is None or spot_raw is None:
            specs = cached_specs or {}
            fallback = explicit_symbols if src == "explicit" else (self.load_static_symbols() if src == "top100" else [])
            clean = [s.upper().strip() for s in (fallback or []) if s.upper().strip() not in blocked]
            self.logger.warning(f"[DISCOVERY] REST unavailable; fallback symbols={len(clean)}")
            return clean, specs

        spot_active = {
            str(s["symbol"]).upper()
            for s in spot_raw
            if s.get("status") == "TRADING" and str(s.get("quoteAsset") or "").upper() == self.quote_asset
        }
        specs: Dict[str, SymbolSpec] = {}
        futures_active: Set[str] = set()
        for item in futures_raw:
            if item.get("contractType") != "PERPETUAL" or item.get("status") != "TRADING":
                continue
            if str(item.get("quoteAsset") or "").upper() != self.quote_asset:
                continue
            sp = self.parse_symbol_spec(item)
            if sp is not None:
                specs[sp.symbol] = sp
                futures_active.add(sp.symbol)
        if specs:
            self.save_cached_specs(specs)

        eligible = futures_active.intersection(spot_active) - blocked

        if src == "explicit":
            selected = [s.upper().strip() for s in (explicit_symbols or []) if s.upper().strip() in eligible]
            self.logger.info(f"[DISCOVERY] Explicit symbols validated against Futures∩Spot: {len(selected)}")
            return selected, specs

        if src == "top100":
            preset = self.load_static_symbols()
            selected = [s for s in preset if s in eligible]
            self.logger.info(
                f"[DISCOVERY] Static top100 list validated against Futures∩Spot: {len(selected)}/{len(preset)}"
            )
            return selected, specs

        tickers_raw = await self.public.get_futures_24h_tickers()
        volumes: Dict[str, float] = {}
        for tk in tickers_raw or []:
            sym = str(tk.get("symbol") or "").upper()
            if sym in eligible:
                try:
                    volumes[sym] = float(tk.get("quoteVolume") or 0.0)
                except (TypeError, ValueError):
                    continue

        ranked: List[Tuple[str, float]] = []
        for sym, vol in volumes.items():
            if vol < self.min_daily_volume_usdt:
                continue
            if self.max_daily_volume_usdt is not None and vol > self.max_daily_volume_usdt:
                continue
            ranked.append((sym, vol))

        ranked.sort(key=lambda pair: pair[1], reverse=True)
        selected = [sym for sym, _ in ranked[: self.top_n_symbols]]
        self.save_cached_universe(selected, source="volume_filter", volumes=volumes)
        self.logger.info(
            f"[DISCOVERY] Filtered & cached universe: {len(selected)} symbols "
            f"(min_vol=${self.min_daily_volume_usdt:,.0f}, ttl={self.universe_cache_ttl_sec/86400.0:.1f}d)"
        )
        return selected, specs
