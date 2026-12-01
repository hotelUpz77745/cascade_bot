# ============================================================
# FILE: CORE/orchestrator.py
# ROLE: Main BotOrchestrator wiring Binance streams, ClimaxDetector, Brokers, Analytics, and Telegram
# ============================================================

from __future__ import annotations

import asyncio
import contextlib
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

from ANALYTICS.cascade_recorder import CascadeEventRecorder
from ANALYTICS.live_analytics import LiveAnalyticsManager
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


class BotOrchestrator:
    """
    Top-level coordinator for CascadeClimaxBot (supports PAPER and PROD seamlessly).
    Exposes deterministic handle_* methods for unit/integration testing without live sockets.
    """

    def __init__(
        self,
        app_cfg: Dict[str, Any],
        *,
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
        self.analytics_cfg: Dict[str, Any] = app_cfg["analytics"]
        self.tg_cfg: Dict[str, Any] = app_cfg["telegram"]

        self.logger = UnifiedLogger("BotOrchestrator")
        self.runtime_store = RuntimeStateStore(self.runtime_dir)
        self.public_client = BinancePublicClient(self.binance_cfg)
        self.discovery = BinanceUniverseDiscovery(
            public_client=self.public_client,
            discovery_cfg=self.discovery_cfg,
            binance_cfg=self.binance_cfg,
            cache_dir=self.cache_dir,
        )
        self.rest_client: Optional[BinanceFuturesRestClient] = (
            BinanceFuturesRestClient(self.binance_cfg, api_key=api_key, api_secret=api_secret)
            if self.mode == "PROD"
            else None
        )

        tg_enabled = bool(self.tg_cfg["enabled"])
        allowed_users = [int(u) for u in self.tg_cfg["allowed_users"]]
        alert_chats: List[Any] = [tg_chat_override] if tg_chat_override else list(allowed_users)
        self.tg_adapter: Optional[TelegramAdapter] = (
            TelegramAdapter(
                token=tg_token,
                chat_ids=alert_chats,
                http_timeout_sec=float(self.tg_cfg["http_timeout_sec"]),
            )
            if tg_enabled and tg_token
            else None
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
            if tg_enabled and tg_token
            else None
        )

        self.symbols: List[str] = []
        self.specs: Dict[str, SymbolSpec] = {}
        self.slots: List[StrategySlot] = []
        self._bg_tasks: List[asyncio.Task[Any]] = []
        self._stop_event = asyncio.Event()

        self._depth_stream: Optional[FuturesDepthStream] = None
        self._agg_stream: Optional[FuturesAggTradeStream] = None
        self._liq_stream: Optional[FuturesLiquidationStream] = None
        self._spot_stream: Optional[SpotOracleStream] = None

        self._build_slots()

    def _schedule_alert(self, html_text: str) -> None:
        if self.tg_adapter is None:
            return
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(self.tg_adapter.send_alert(html_text))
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
                strategy_id=slot_cfg.slot_id,
                mode=self.mode,
                start_balance_usd=slot_cfg.start_balance_usd,
                storage_dir=self.analytics_dir,
                snapshot_interval_sec=snap_interval,
                snapshot_retention_days=snap_retention,
            )
            recorder = CascadeEventRecorder(
                strategy_id=slot_cfg.slot_id,
                ledgers_dir=self.analytics_dir / "LEDGERS",
                forward_horizons_sec=horizons,
            )

            if self.mode == "PROD":
                if self.rest_client is None:
                    raise RuntimeError("PROD mode requires BinanceFuturesRestClient")
                broker: ExecutionBroker = ProdExecutionBroker(
                    slot_cfg=slot_cfg,
                    passport=passport,
                    rest_client=self.rest_client,
                    exit_engine=exit_engine,
                    runtime_store=self.runtime_store,
                    analytics=analytics,
                    on_trade_event=self._schedule_alert,
                )
            else:
                broker = PaperExecutionBroker(
                    slot_cfg=slot_cfg,
                    passport=passport,
                    exit_engine=exit_engine,
                    runtime_store=self.runtime_store,
                    analytics=analytics,
                    on_trade_event=self._schedule_alert,
                )

            self.slots.append(
                StrategySlot(
                    slot_cfg=slot_cfg,
                    passport=passport,
                    detector=detector,
                    exit_engine=exit_engine,
                    broker=broker,
                    analytics=analytics,
                    recorder=recorder,
                    market_states={},
                )
            )

        if not self.slots:
            raise ValueError("No enabled active_strategies configured in CFG/app.json")

    def pause_trading(self) -> None:
        self.is_paused = True
        self.logger.info("[ORCH] Trading PAUSED (open positions continue to be managed)")

    def resume_trading(self) -> None:
        self.is_paused = False
        self.logger.info("[ORCH] Trading RESUMED")

    def initialize_universe(self, symbols: Sequence[str], specs: Dict[str, SymbolSpec]) -> None:
        """Binds discovered symbols and specs into all strategy slots and restores runtime state."""
        self.symbols = [s.upper().strip() for s in symbols]
        self.specs = dict(specs)
        for slot in self.slots:
            slot_syms = slot.slot_cfg.symbols if slot.slot_cfg.symbols else self.symbols
            slot.market_states = {
                sym: SymbolMarketState(sym, slot.passport.windows_ms) for sym in slot_syms
            }
            slot.broker.restore_and_sync(slot_syms)
            slot.analytics.update_open_positions(
                slot.broker.get_all_open_positions(),
                slot.broker.get_last_prices(),
                slot.broker.get_equity_usd(),
            )
            slot.analytics.flush()

    async def handle_depth(self, snap: DepthSnapshot) -> None:
        for slot in self.slots:
            st = slot.market_states.get(snap.symbol)
            if st is not None:
                st.on_depth(snap)
                slot.broker.on_depth_update(snap)

    async def handle_spot_tick(self, tick: SpotTick) -> None:
        for slot in self.slots:
            st = slot.market_states.get(tick.symbol)
            if st is not None:
                st.on_spot_tick(tick)

    async def handle_liquidation(self, event: LiquidationEvent) -> None:
        for slot in self.slots:
            st = slot.market_states.get(event.symbol)
            if st is not None:
                st.on_liquidation(event)

    async def handle_agg_trade(self, trade: AggTrade) -> None:
        for slot in self.slots:
            st = slot.market_states.get(trade.symbol)
            if st is None:
                continue
            st.on_agg_trade(trade)
            slot.broker.on_agg_trade(trade)
            if self.is_paused:
                continue
            if slot.broker.has_open_position(trade.symbol) or slot.broker.has_pending_order(trade.symbol):
                continue

            signal, reason = slot.detector.evaluate(st, trade.event_time_ms)
            if signal is None:
                continue

            spec = self.specs.get(signal.symbol)
            plan = slot.exit_engine.build_entry_plan(signal, st.depth, spec, slot.slot_cfg)
            if plan is None:
                slot.recorder.register_signal(signal, "PLAN_REJECTED")
                slot.detector.set_cooldown(signal.symbol, trade.event_time_ms)
                continue

            ok, status = await slot.broker.submit_entry(plan, st.depth)
            slot.recorder.register_signal(signal, status)
            if not ok:
                slot.detector.set_cooldown(signal.symbol, trade.event_time_ms)

    async def run_maintenance_step(self, now_ms: int) -> None:
        for slot in self.slots:
            expired, closed = await slot.broker.evaluate_maintenance(now_ms)
            for order in expired:
                slot.detector.set_cooldown(order.symbol, now_ms)
            for trade in closed:
                slot.detector.set_cooldown(trade.symbol, now_ms)
            slot.recorder.update(slot.broker.get_last_prices(), now_ms)

    async def _game_loop(self) -> None:
        last_sync = time.monotonic()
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

            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=self.game_loop_interval_sec)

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
                f"Mode: <code>{self.mode}</code> | "
                f"{'⏸️ PAUSED' if self.is_paused else '▶️ RUNNING'} | "
                f"Eq: <b>${eq:,.2f}</b> | Open: <b>{open_cnt}</b> | Syms: <code>{len(self.symbols)}</code>"
            )
            await self.tg_adapter.send_or_update_heartbeat(self.bot_name, hb_autodelete, status_str)
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=hb_interval)

    async def start(self) -> None:
        self._stop_event.clear()
        explicit = sorted({s for slot in self.slots for s in slot.slot_cfg.symbols})
        symbols, specs = await self.discovery.discover(explicit_symbols=explicit or None)
        if not symbols:
            raise RuntimeError("Universe discovery returned 0 tradable Futures ∩ Spot symbols")
        self.initialize_universe(symbols, specs)

        self._depth_stream = FuturesDepthStream(self.symbols, self.binance_cfg)
        self._agg_stream = FuturesAggTradeStream(self.symbols, self.binance_cfg)
        self._liq_stream = FuturesLiquidationStream(self.symbols, self.binance_cfg)
        self._spot_stream = SpotOracleStream(self.symbols, self.binance_cfg)

        self._depth_stream.start(self.handle_depth)
        self._agg_stream.start(self.handle_agg_trade)
        self._liq_stream.start(self.handle_liquidation)
        self._spot_stream.start(self.handle_spot_tick)

        self._bg_tasks.append(asyncio.create_task(self._game_loop()))
        if self.tg_adapter is not None:
            self._bg_tasks.append(asyncio.create_task(self._heartbeat_loop()))
        if self.tg_receiver is not None:
            self._bg_tasks.append(asyncio.create_task(self.tg_receiver.start()))

        self.logger.info(
            f"[ORCH] Started {self.bot_name} ({self.mode}) | symbols={len(self.symbols)} | slots={len(self.slots)}"
        )
        await self._stop_event.wait()

    async def stop(self) -> None:
        self._stop_event.set()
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
