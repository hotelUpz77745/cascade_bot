# ============================================================
# FILE: API/BINANCE/discovery.py
# ROLE: Universe discovery (Futures ∩ Spot intersection) and specification caching
# ============================================================

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from API.BINANCE.public import BinancePublicClient
from c_log import UnifiedLogger
from CORE.models import SymbolSpec


class BinanceUniverseDiscovery:
    """
    Discovers tradable symbols present on BOTH Binance USD-M Futures and Binance Spot
    so every futures instrument has an active same-exchange Spot Oracle.
    Caches futures exchange specifications into CACHE/specifications.json.
    """

    def __init__(
        self,
        public_client: BinancePublicClient,
        discovery_cfg: Dict[str, Any],
        binance_cfg: Dict[str, Any],
        cache_dir: Path,
    ):
        self.public = public_client
        self.enabled: bool = bool(discovery_cfg["enabled"])
        self.quote_asset: str = str(discovery_cfg["quote_asset"]).upper().strip()
        self.top_n_symbols: int = int(discovery_cfg["top_n_symbols"])
        self.min_24h_volume_usd: float = float(discovery_cfg["min_24h_volume_usd"])
        raw_max_vol = discovery_cfg["max_24h_volume_usd"]
        self.max_24h_volume_usd: Optional[float] = float(raw_max_vol) if raw_max_vol is not None else None
        self.symbols_whitelist: List[str] = [str(s).upper().strip() for s in discovery_cfg["symbols_whitelist"]]
        self.exclude_symbols: set[str] = {str(s).upper().strip() for s in discovery_cfg["exclude_symbols"]}
        self.spec_ttl_sec: float = float(binance_cfg["spec_ttl_sec"])
        self.specs_cache_path: Path = Path(cache_dir) / "specifications.json"
        self.logger = UnifiedLogger("UniverseDiscovery")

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

    def load_cached_specs(self) -> Optional[Dict[str, SymbolSpec]]:
        if not self.specs_cache_path.exists():
            return None
        try:
            age_sec = time.time() - self.specs_cache_path.stat().st_mtime
            if age_sec > self.spec_ttl_sec:
                return None
            payload = json.loads(self.specs_cache_path.read_text(encoding="utf-8"))
            specs_raw = payload.get("specs")
            if not isinstance(specs_raw, dict):
                return None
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
        self.specs_cache_path.parent.mkdir(parents=True, exist_ok=True)
        serialized = {
            "updated_ts": time.time(),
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
        }
        tmp = self.specs_cache_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(serialized, indent=2, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, self.specs_cache_path)

    async def discover(self, explicit_symbols: Optional[List[str]] = None) -> Tuple[List[str], Dict[str, SymbolSpec]]:
        """
        Returns (ordered_symbols, symbol_specs_map).
        Every discovered symbol is guaranteed to exist on BOTH Binance Futures and Binance Spot.
        """
        futures_raw = await self.public.get_futures_exchange_info()
        spot_raw = await self.public.get_spot_exchange_info()
        tickers_raw = await self.public.get_futures_24h_tickers()

        if futures_raw is None or spot_raw is None:
            cached = self.load_cached_specs() or {}
            fallback_syms = [s.upper().strip() for s in (explicit_symbols or self.symbols_whitelist)]
            self.logger.warning(f"[DISCOVERY] REST unavailable; using fallback symbols ({len(fallback_syms)})")
            return fallback_syms, cached

        spot_active = {
            str(s["symbol"]).upper()
            for s in spot_raw
            if s.get("status") == "TRADING" and str(s.get("quoteAsset") or "").upper() == self.quote_asset
        }

        specs: Dict[str, SymbolSpec] = {}
        futures_active: set[str] = set()
        for item in futures_raw:
            if item.get("contractType") != "PERPETUAL":
                continue
            if item.get("status") != "TRADING":
                continue
            if str(item.get("quoteAsset") or "").upper() != self.quote_asset:
                continue
            sp = self.parse_symbol_spec(item)
            if sp is not None:
                specs[sp.symbol] = sp
                futures_active.add(sp.symbol)

        if specs:
            self.save_cached_specs(specs)

        eligible = futures_active.intersection(spot_active) - self.exclude_symbols
        if explicit_symbols:
            selected = [s.upper().strip() for s in explicit_symbols if s.upper().strip() in eligible]
            self.logger.info(f"[DISCOVERY] Explicit symbols validated against Futures∩Spot: {len(selected)}")
            return selected, specs

        if self.symbols_whitelist:
            selected = [s for s in self.symbols_whitelist if s in eligible]
            self.logger.info(f"[DISCOVERY] Whitelist validated against Futures∩Spot: {len(selected)}")
            return selected, specs

        if not self.enabled:
            return [], specs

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
            if vol < self.min_24h_volume_usd:
                continue
            if self.max_24h_volume_usd is not None and vol > self.max_24h_volume_usd:
                continue
            ranked.append((sym, vol))

        ranked.sort(key=lambda pair: pair[1], reverse=True)
        selected = [sym for sym, _ in ranked[: self.top_n_symbols]]
        self.logger.info(
            f"[DISCOVERY] Universe built: {len(selected)} symbols "
            f"(Futures={len(futures_active)}, Spot={len(spot_active)}, Eligible={len(eligible)})"
        )
        return selected, specs
