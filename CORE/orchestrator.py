# ============================================================
# FILE: CORE/orchestrator.py
# ROLE: Main BotOrchestrator wiring Hedge streams, ClimaxDetector, Anti-Delisting, Discovery cache, and TG
# ============================================================

from __future__ import annotations

import asyncio
import contextlib
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from ANALYTICS.calibration_radar import CalibrationRadar
from ANALYTICS.cascade_recorder import CascadeEventRecorder
from ANALYTICS.live_analytics import LiveAnalyticsManager
from API.BINANCE.cms_client import BinanceCmsNewsClient
from API.BINANCE.discovery import BinanceUniverseDiscovery
from API.BINANCE.public import BinancePublicClient
from API.BINANCE.rest_client import BinanceFuturesRestClient
from API.BINANCE.ws_depth_stream import FuturesDepthStream
from API.BINANCE.ws_flow_stream import FuturesAggTradeStream, FuturesLiquidationStream
from API.BINANCE.ws_spot_oracle import SpotOracleStream
from c_log import UnifiedLogger
from CORE.config_models import SlotConfig, StrategyPassport
from CORE.EXECUTION.base_broker import ExecutionBroker
from CORE.EXECUTION.exit_engine import CascadeExitEngine
from CORE.EXECUTION.paper_broker import PaperExecutionBroker
from CORE.EXECUTION.prod_broker import ProdExecutionBroker
from CORE.EXECUTION.runtime_state_store import RuntimeStateStore
from CORE.models import AggTrade, DepthSnapshot, LiquidationEvent, SpotTick, SymbolSpec
from CORE.SERVICES.delisting_detector import CascadeDelistingDetector, DelistingDetectorConfig
from CORE.SIGNAL.climax_detector import CascadeClimaxDetector
from CORE.SIGNAL.market_state import SymbolMarketState
from TG.tg_adapter import TelegramAdapter
from TG.tg_receiver import CascadeTelegramReceiver


@dataclass
class StrategySlot:
    """Self-contained execution slot binding one strategy passport, broker, detector, and analytics."""

    slot_cfg: SlotConfig
    passport: StrategyPassport
    detector: CascadeClimaxDetector
    exit_engine: CascadeExitEngine
    broker: ExecutionBroker
    analytics: LiveAnalyticsManager
    recorder: CascadeEventRecorder
    market_states: Dict[str, SymbolMarketState]
    eligible_symbols: Set[str] = field(default_factory=set)


class BotOrchestrator:
    """
    Top-level coordinator for CascadeClimaxBot (HEDGE-native, PAPER & PROD):
    - integrates cached Futures∩Spot discovery with Active-Trade Protection across cache rollovers;
    - runs dual-contour anti-delisting guard (exchangeInfo + Binance CMS News);
    - exposes deterministic handle_* methods for full offline integration testing.
    """

    def __init__(
        self,
        app_cfg: Dict[str, Any],
        *,
        state_root: Path,
        strategies_dir: Path,
        runtime_dir: Path,
        analytics_dir: Path,
        cache_dir: Path,
        logs_dir: Path,
        api_key: Optional[str],
        api_secret: Optional[str],
        tg_token: Optional[str],
        tg_chat_override: Optional[str] = None,
    ):
        self.app_cfg = app_cfg
        self.state_root = Path(state_root)
        self.strategies_dir = Path(strategies_dir)
        self.runtime_dir = Path(runtime_dir)
        self.analytics_dir = Path(analytics_dir)
        self.cache_dir = Path(cache_dir)
        self.logs_dir = Path(logs_dir)

        app_s = app_cfg["app"]
        self.bot_name: str = str(app_s["name"])
        self.mode: str = str(app_s["mode"]).upper().strip()
        self.is_paused: bool = not bool(app_s["auto_start"])
        self.game_loop_interval_sec: float = float(app_s["game_loop_interval_sec"])
        self.state_sync_interval_sec: float = float(app_s["state_sync_interval_sec"])

        self.binance_cfg: Dict[str, Any] = app_cfg["binance"]
        self.discovery_cfg: Dict[str, Any] = app_cfg["discovery"]
        self.delisting_cfg: DelistingDetectorConfig = DelistingDetectorConfig.from_dict(app_cfg["delisting_detector"])
        self.analytics_cfg: Dict[str, Any] = app_cfg["analytics"]
        self.tg_cfg: Dict[str, Any] = app_cfg["telegram"]

        self.logger = UnifiedLogger("BotOrchestrator")
        self.runtime_store = RuntimeStateStore(self.runtime_dir)
        self.public_client = BinancePublicClient(self.binance_cfg)
        self.discovery = BinanceUniverseDiscovery(
            self.public_client, self.discovery_cfg, self.binance_cfg, self.cache_dir, self.state_root
        )
        self.cms_client = BinanceCmsNewsClient(self.delisting_cfg.cms_base_url)
        self.delisting_detector = CascadeDelistingDetector(
            cfg=self.delisting_cfg,
            orchestrator=self,
            instruments_fetcher=self.public_client.get_futures_exchange_info,
            cms_client=self.cms_client,
        )
        self.rest_client: Optional[BinanceFuturesRestClient] = (
            BinanceFuturesRestClient(self.binance_cfg, api_key=api_key, api_secret=api_secret)
            if self.mode == "PROD" else None
        )

        tg_enabled = bool(self.tg_cfg["enabled"])
        allowed_users = [int(u) for u in self.tg_cfg["allowed_users"]]
        alert_chats: List[Any] = [tg_chat_override] if tg_chat_override else list(allowed_users)
        self.tg_adapter: Optional[TelegramAdapter] = (
            TelegramAdapter(tg_token, alert_chats, float(self.tg_cfg["http_timeout_sec"]))
            if tg_enabled and tg_token else None
        )
        self.tg_receiver: Optional[CascadeTelegramReceiver] = (
            CascadeTelegramReceiver(
                orchestrator=self,
                token=tg_token,
                allowed_users=allowed_users,
                logs_dir=self.logs_dir,
                log_tail_lines=int(self.tg_cfg["log_tail_lines"]),
                polling_timeout_sec=float(self.tg_cfg["polling_timeout_sec"]),
                conflict_retry_sec=float(self.tg_cfg["conflict_retry_sec"]),
            )
            if tg_enabled and tg_token else None
        )

        self.symbols: List[str] = []
        self.entry_eligible_symbols: Set[str] = set()
        self.delisting_warned_symbols: Set[str] = set()
        self.delisted_blacklist: Set[str] = set()
        self.specs: Dict[str, SymbolSpec] = {}
        self.slots: List[StrategySlot] = []
        self._bg_tasks: List[asyncio.Task[Any]] = []
        self._stop_event = asyncio.Event()
        self._stopped: bool = False
        self.radar = CalibrationRadar()
        self.radar_interval_sec: float = float(self.analytics_cfg["radar_interval_sec"])
        self.radar_notify_tg: bool = bool(self.analytics_cfg["radar_notify_tg"])

        self._depth_stream: Optional[FuturesDepthStream] = None
        self._agg_stream: Optional[FuturesAggTradeStream] = None
        self._liq_stream: Optional[FuturesLiquidationStream] = None
        self._spot_stream: Optional[SpotOracleStream] = None
        self._last_spot_rx_mono: Optional[float] = None
        self._clock_offset_ms: Optional[int] = None

        self._build_slots()

    def request_stop(self) -> None:
        self._stop_event.set()

    def dispatch_tg_alert(self, html_text: str, *, disable_notification: bool = False) -> None:
        if self.tg_adapter is None:
            return
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(self.tg_adapter.send_alert(html_text, disable_notification=disable_notification))
        except RuntimeError:
            pass

    def _build_slots(self) -> None:
        qty_eps = float(self.binance_cfg["qty_zero_epsilon"])
        snap_interval = int(self.analytics_cfg["snapshot_interval_sec"])
        snap_retention = float(self.analytics_cfg["snapshot_retention_days"])
        horizons = [int(h) for h in self.analytics_cfg["cascade_forward_horizons_sec"]]

        for slot_id, raw in self.app_cfg["active_strategies"].items():
            if str(slot_id).startswith("_") or not isinstance(raw, dict):
                continue
            slot_cfg = SlotConfig.from_dict(slot_id, raw)
            if not slot_cfg.enabled:
                continue
            passport = StrategyPassport.from_file(self.strategies_dir / slot_cfg.passport_filename)
            detector = CascadeClimaxDetector(passport)
            exit_engine = CascadeExitEngine(passport, qty_zero_epsilon=qty_eps)
            analytics = LiveAnalyticsManager(
                slot_cfg.slot_id, self.mode, slot_cfg.start_balance_usd, self.analytics_dir,
                snapshot_interval_sec=snap_interval, snapshot_retention_days=snap_retention,
            )
            recorder = CascadeEventRecorder(slot_cfg.slot_id, self.analytics_dir / "LEDGERS", horizons)
            if self.mode == "PROD":
                if self.rest_client is None:
                    raise RuntimeError("PROD mode requires BinanceFuturesRestClient")
                broker: ExecutionBroker = ProdExecutionBroker(
                    slot_cfg, passport, self.rest_client, exit_engine, self.runtime_store,
                    analytics=analytics, on_trade_event=self.dispatch_tg_alert,
                )
            else:
                broker = PaperExecutionBroker(
                    slot_cfg, passport, exit_engine, self.runtime_store,
                    analytics=analytics, on_trade_event=self.dispatch_tg_alert,
                )
            self.slots.append(StrategySlot(slot_cfg, passport, detector, exit_engine, broker, analytics, recorder, {}))

        if not self.slots:
            raise ValueError("No enabled active_strategies configured in CFG/app.json")

    def pause_trading(self) -> None:
        self.is_paused = True
        self.logger.info("[ORCH] Trading PAUSED (open positions continue to be managed)")

    def resume_trading(self) -> None:
        self.is_paused = False
        self.logger.info("[ORCH] Trading RESUMED")

    def get_active_pool_symbols(self) -> Set[str]:
        pool: Set[str] = set(self.symbols)
        for slot in self.slots:
            pool.update(slot.broker.get_active_symbols())
        return pool

    def _collect_all_in_flight_symbols(self) -> Set[str]:
        in_flight: Set[str] = set()
        for slot in self.slots:
            in_flight.update(slot.broker.get_active_symbols())
        return in_flight

    def _resolve_slot_input_symbols(
        self,
        slot: StrategySlot,
        fallback_symbols: Sequence[str],
        slot_symbols_map: Optional[Dict[str, Sequence[str]]],
    ) -> List[str]:
        if slot_symbols_map is not None and slot.slot_cfg.slot_id in slot_symbols_map:
            return [str(s).upper().strip() for s in slot_symbols_map[slot.slot_cfg.slot_id]]
        if slot.slot_cfg.symbols_source == "explicit":
            return list(slot.slot_cfg.explicit_symbols)
        return [str(s).upper().strip() for s in fallback_symbols]

    def initialize_universe(
        self,
        symbols: Sequence[str],
        specs: Dict[str, SymbolSpec],
        slot_symbols_map: Optional[Dict[str, Sequence[str]]] = None,
    ) -> None:
        """Restores open positions first, then binds universe WITH Active-Trade Protection."""
        self.specs.update(specs)
        for slot in self.slots:
            slot_syms = self._resolve_slot_input_symbols(slot, symbols, slot_symbols_map)
            slot.broker.restore_and_sync(slot_syms)

        self.apply_universe_refresh(symbols, specs, slot_symbols_map=slot_symbols_map)

    def apply_universe_refresh(
        self,
        new_eligible_symbols: Sequence[str],
        specs: Dict[str, SymbolSpec],
        slot_symbols_map: Optional[Dict[str, Sequence[str]]] = None,
    ) -> Set[str]:
        """
        Refreshes entry-eligible universe while strictly keeping any symbol with an open
        position/pending order in monitored streams & market_states until it closes cleanly.
        Returns set of newly added monitored symbols.
        """
        self.specs.update(specs)
        union_eligible: List[str] = []
        seen_union: Set[str] = set()

        for slot in self.slots:
            raw_slot_syms = self._resolve_slot_input_symbols(slot, new_eligible_symbols, slot_symbols_map)
            slot_eligible_set, slot_monitored = BinanceUniverseDiscovery.merge_with_retained_active(
                eligible_symbols=raw_slot_syms,
                active_position_symbols=slot.broker.get_active_symbols(),
                hard_blocked_symbols=self.delisted_blacklist,
            )
            slot.eligible_symbols = slot_eligible_set - self.delisting_warned_symbols
            for sym in raw_slot_syms:
                if sym not in seen_union:
                    seen_union.add(sym)
                    union_eligible.append(sym)
            for sym in slot_monitored:
                if sym not in slot.market_states:
                    slot.market_states[sym] = SymbolMarketState(sym, slot.passport.windows_ms)
            slot.analytics.update_open_positions(
                slot.broker.get_all_open_positions(),
                slot.broker.get_last_prices(),
                slot.broker.get_equity_usd(),
            )
            slot.analytics.flush()

        in_flight = self._collect_all_in_flight_symbols()
        eligible_set, monitored = BinanceUniverseDiscovery.merge_with_retained_active(
            eligible_symbols=union_eligible,
            active_position_symbols=in_flight,
            hard_blocked_symbols=self.delisted_blacklist,
        )
        prev_monitored = set(self.symbols)
        self.entry_eligible_symbols = eligible_set - self.delisting_warned_symbols
        self.symbols = monitored
        retained = [s for s in monitored if s not in eligible_set]
        if retained:
            self.logger.info(f"[UNIVERSE] Retained active in-flight symbols outside refreshed cache: {retained}")

        return set(monitored) - prev_monitored

    def warn_delisting_symbol(self, symbol: str) -> None:
        sym = symbol.upper().strip()
        self.delisting_warned_symbols.add(sym)
        self.entry_eligible_symbols.discard(sym)
        for slot in self.slots:
            slot.eligible_symbols.discard(sym)
            slot.detector.clear_armed(sym)

    async def emergency_delist_symbol(self, symbol: str, reason: str = "DELISTING") -> Dict[str, Any]:
        """Phase 2 Anti-Delisting: cancels pending orders, closes all LONG/SHORT legs, and purges cache."""
        sym = symbol.upper().strip()
        self.delisted_blacklist.add(sym)
        self.delisting_warned_symbols.discard(sym)
        self.entry_eligible_symbols.discard(sym)
        self.symbols = [s for s in self.symbols if s != sym]
        self.discovery.remove_symbol_from_cache(sym)

        now_ms = int(time.time() * 1000)
        closed_positions = 0
        canceled_orders = 0
        for slot in self.slots:
            slot.eligible_symbols.discard(sym)
            slot.detector.set_symbol_cooldown(sym, now_ms)
            canceled_orders += await slot.broker.cancel_pending_orders_for_symbol(sym)
            closed_trades = await slot.broker.close_all_sides(sym, reason=reason, now_ms=now_ms)
            closed_positions += len(closed_trades)

        return {"symbol": sym, "closed_positions": closed_positions, "canceled_orders": canceled_orders}

    async def handle_depth(self, snap: DepthSnapshot) -> None:
        self.radar.record_depth()
        for slot in self.slots:
            st = slot.market_states.get(snap.symbol)
            if st is not None:
                st.on_depth(snap)
                slot.broker.on_depth_update(snap)

    async def handle_spot_tick(self, tick: SpotTick) -> None:
        self.radar.record_spot()
        self._last_spot_rx_mono = time.monotonic()
        if self._spot_stream is not None and self._clock_offset_ms is not None:
            tick = SpotTick(tick.symbol, tick.bid, tick.ask, tick.mid, tick.event_time_ms - self._clock_offset_ms)
        for slot in self.slots:
            st = slot.market_states.get(tick.symbol)
            if st is not None:
                st.on_spot_tick(tick)

    async def handle_liquidation(self, event: LiquidationEvent) -> None:
        self.radar.record_liquidation(event.symbol, event.notional_usd)
        for slot in self.slots:
            st = slot.market_states.get(event.symbol)
            if st is not None:
                st.on_liquidation(event)

    async def handle_agg_trade(self, trade: AggTrade) -> None:
        self.radar.record_agg_tick()
        if self._agg_stream is not None:
            self._clock_offset_ms = int(time.time() * 1000) - trade.event_time_ms
        spot_age_ms = (
            int((time.monotonic() - self._last_spot_rx_mono) * 1000) if self._last_spot_rx_mono is not None else None
        )
        sym = trade.symbol
        can_enter_sym = (
            (not self.is_paused)
            and (sym in self.entry_eligible_symbols)
            and (sym not in self.delisted_blacklist)
            and (sym not in self.delisting_warned_symbols)
        )
        for idx, slot in enumerate(self.slots):
            st = slot.market_states.get(sym)
            if st is None:
                continue
            st.on_agg_trade(trade)
            slot.broker.on_agg_trade(trade)
            if not can_enter_sym or sym not in slot.eligible_symbols:
                continue

            blocked_sides = slot.broker.get_blocked_sides(sym)
            if len(blocked_sides) >= 2:
                continue

            signal, reason = slot.detector.evaluate(
                st, trade.event_time_ms, blocked_sides=blocked_sides, spot_stream_age_ms=spot_age_ms
            )
            if idx == 0:
                perp = st.get_perp_mid()
                vwap = st.get_rolling_vwap(trade.event_time_ms)
                vwap_dev = ((perp - vwap) / vwap) if (perp is not None and vwap is not None and vwap > 0.0) else None
                self.radar.record_evaluation(
                    sym,
                    reason,
                    basis_ratio=st.get_basis_ratio(),
                    vwap_dev_ratio=vwap_dev,
                    burst_usd=st.get_max_burst_usd(),
                    liq_5s_usd=st.get_max_liq_usd(),
                )
            if signal is None:
                continue

            spec = self.specs.get(signal.symbol)
            plan = slot.exit_engine.build_entry_plan(signal, st.depth, spec, slot.slot_cfg)
            if plan is None:
                slot.recorder.register_signal(signal, "PLAN_REJECTED")
                slot.detector.set_cooldown(signal.symbol, signal.side, trade.event_time_ms)
                continue

            ok, status = await slot.broker.submit_entry(plan, st.depth)
            slot.recorder.register_signal(signal, status)
            if not ok:
                slot.detector.set_cooldown(signal.symbol, signal.side, trade.event_time_ms)

    async def run_maintenance_step(self, now_ms: int) -> None:
        for slot in self.slots:
            expired, closed = await slot.broker.evaluate_maintenance(now_ms)
            for order in expired:
                slot.detector.set_cooldown(order.symbol, order.side, now_ms)
            for trade in closed:
                slot.detector.set_cooldown(trade.symbol, trade.side, now_ms)
            slot.recorder.update(slot.broker.get_last_prices(), now_ms)

    async def _restart_streams(self) -> None:
        for stream in (self._depth_stream, self._agg_stream, self._liq_stream, self._spot_stream):
            if stream is not None:
                await stream.aclose()
        if not self.symbols:
            return
        self._depth_stream = FuturesDepthStream(self.symbols, self.binance_cfg)
        self._agg_stream = FuturesAggTradeStream(self.symbols, self.binance_cfg)
        self._liq_stream = FuturesLiquidationStream(self.symbols, self.binance_cfg)
        self._spot_stream = SpotOracleStream(self.symbols, self.binance_cfg)
        self._depth_stream.start(self.handle_depth)
        self._agg_stream.start(self.handle_agg_trade)
        self._liq_stream.start(self.handle_liquidation)
        self._spot_stream.start(self.handle_spot_tick)

    async def _game_loop(self) -> None:
        last_sync = time.monotonic()
        last_radar = last_sync
        while not self._stop_event.is_set():
            now_ms = int(time.time() * 1000)
            await self.run_maintenance_step(now_ms)

            now_mono = time.monotonic()
            if (now_mono - last_sync) >= self.state_sync_interval_sec:
                for slot in self.slots:
                    slot.analytics.update_open_positions(
                        slot.broker.get_all_open_positions(),
                        slot.broker.get_last_prices(),
                        slot.broker.get_equity_usd(),
                        now_ms=now_ms,
                    )
                    slot.analytics.flush()
                last_sync = now_mono

            if (now_mono - last_radar) >= self.radar_interval_sec:
                snap = self.radar.snapshot(reset=True)
                line = CalibrationRadar.format_log_line(snap)
                if snap.silent_streams:
                    self.logger.warning(line)
                else:
                    self.logger.info(line)
                if self.radar_notify_tg:
                    self.dispatch_tg_alert(
                        CalibrationRadar.format_tg_html(snap, title="📡 Calibration Radar"),
                        disable_notification=True,
                    )
                last_radar = now_mono

            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=self.game_loop_interval_sec)

    async def _discover_for_slots(
        self, *, force_refresh: bool = False
    ) -> Tuple[List[str], Dict[str, List[str]], Dict[str, SymbolSpec]]:
        """Discovers symbol lists for each enabled slot based on its explicit symbols_source."""
        cached_by_source: Dict[str, List[str]] = {}
        slot_symbols_map: Dict[str, List[str]] = {}
        merged_specs: Dict[str, SymbolSpec] = {}
        union_syms: List[str] = []
        seen: Set[str] = set()

        for slot in self.slots:
            src = slot.slot_cfg.symbols_source
            if src == "explicit":
                syms, specs = await self.discovery.discover(
                    source="explicit", explicit_symbols=slot.slot_cfg.explicit_symbols,
                    exclude_extra=self.delisted_blacklist, force_refresh=force_refresh,
                )
                merged_specs.update(specs)
            else:
                if src not in cached_by_source:
                    syms, specs = await self.discovery.discover(
                        source=src, exclude_extra=self.delisted_blacklist, force_refresh=force_refresh
                    )
                    cached_by_source[src] = syms
                    merged_specs.update(specs)
                syms = cached_by_source[src]

            slot_symbols_map[slot.slot_cfg.slot_id] = list(syms)
            for s in syms:
                if s not in seen:
                    seen.add(s)
                    union_syms.append(s)

        return union_syms, slot_symbols_map, merged_specs

    async def _universe_refresh_loop(self) -> None:
        interval = float(self.discovery_cfg["refresh_check_interval_sec"])
        while not self._stop_event.is_set():
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)
            if self._stop_event.is_set():
                break
            if not any(s.slot_cfg.symbols_source == "volume_filter" for s in self.slots):
                continue
            if not self.discovery.is_universe_cache_expired(source="volume_filter"):
                continue
            try:
                syms, slot_map, specs = await self._discover_for_slots(force_refresh=True)
                if syms:
                    added = self.apply_universe_refresh(syms, specs, slot_symbols_map=slot_map)
                    if added:
                        self.logger.info(f"[UNIVERSE] Cache refreshed; restarting WS for {len(added)} new symbols")
                        await self._restart_streams()
            except Exception as exc:
                self.logger.warning(f"[UNIVERSE] Periodic refresh error: {exc}")

    async def _heartbeat_loop(self) -> None:
        if self.tg_adapter is None:
            return
        hb_interval = float(self.tg_cfg["heartbeat_interval_sec"])
        hb_autodelete = float(self.tg_cfg["heartbeat_autodelete_sec"])
        while not self._stop_event.is_set():
            slot = self.slots[0]
            eq = slot.broker.get_equity_usd()
            open_cnt = slot.broker.open_positions_count()
            status_str = (
                f"Mode: <code>{self.mode}</code> (HEDGE/{slot.passport.sides.mode}) | "
                f"{'⏸️ PAUSED' if self.is_paused else '▶️ RUNNING'} | "
                f"Eq: <b>${eq:,.2f}</b> | Open legs: <b>{open_cnt}</b> | Syms: <code>{len(self.symbols)}</code>"
            )
            await self.tg_adapter.send_or_update_heartbeat(self.bot_name, hb_autodelete, status_str)
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=hb_interval)

    async def start(self) -> None:
        self._stop_event.clear()
        self._stopped = False
        symbols, slot_map, specs = await self._discover_for_slots(force_refresh=False)
        if not symbols:
            raise RuntimeError("Universe discovery returned 0 tradable Futures ∩ Spot symbols")
        self.initialize_universe(symbols, specs, slot_symbols_map=slot_map)
        await self._restart_streams()

        self.delisting_detector.start()
        self._bg_tasks.append(asyncio.create_task(self._game_loop()))
        self._bg_tasks.append(asyncio.create_task(self._universe_refresh_loop()))
        if self.tg_adapter is not None:
            self._bg_tasks.append(asyncio.create_task(self._heartbeat_loop()))
        if self.tg_receiver is not None:
            self._bg_tasks.append(asyncio.create_task(self.tg_receiver.start()))

        self.logger.info(
            f"[ORCH] Started {self.bot_name} ({self.mode}) | symbols={len(self.symbols)} | slots={len(self.slots)}"
        )
        await self._stop_event.wait()

    async def stop(self) -> None:
        if self._stopped:
            return
        self._stopped = True
        self._stop_event.set()
        await self.delisting_detector.stop()
        for task in list(self._bg_tasks):
            task.cancel()
        if self._bg_tasks:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(asyncio.gather(*self._bg_tasks, return_exceptions=True), timeout=3.0)
        self._bg_tasks.clear()

        for stream in (self._depth_stream, self._agg_stream, self._liq_stream, self._spot_stream):
            if stream is not None:
                await stream.aclose()
        if self.tg_receiver is not None:
            await self.tg_receiver.stop()
        if self.tg_adapter is not None:
            await self.tg_adapter.aclose()
        if self.rest_client is not None:
            await self.rest_client.aclose()
        for slot in self.slots:
            slot.analytics.flush()
        self.logger.info("[ORCH] Shutdown complete.")
