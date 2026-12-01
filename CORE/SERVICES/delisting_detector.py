# ============================================================
# FILE: CORE/SERVICES/delisting_detector.py
# ROLE: Dual-contour Binance USD-M anti-delisting guard (Contour 1: exchangeInfo, Contour 2: CMS News)
# ============================================================

from __future__ import annotations

import asyncio
import contextlib
import re
import time
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Dict, List, Optional, Set

from c_log import UnifiedLogger


def _safe_int(value: Any) -> Optional[int]:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


@dataclass(frozen=True, slots=True)
class DelistingDetectorConfig:
    """Strict configuration for dual-contour anti-delisting guard (uniform unit: seconds)."""

    enabled: bool
    poll_interval_sec: float
    hard_close_sec: float
    delivery_horizon_sec: float
    ms_per_sec: int
    sec_per_hour: float
    notify_telegram: bool
    block_new_entries_on_warn: bool
    quote_asset: str
    exchange_active_statuses: frozenset[str]
    cms_base_url: str
    news_catalog_id: int
    news_page_no: int
    news_page_size: int
    news_http_timeout_sec: float
    news_keywords: tuple[str, ...]
    news_ticker_regex: str
    news_ticker_stopwords: frozenset[str]

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "DelistingDetectorConfig":
        return cls(
            enabled=bool(raw["enabled"]),
            poll_interval_sec=float(raw["poll_interval_sec"]),
            hard_close_sec=float(raw["hard_close_sec"]),
            delivery_horizon_sec=float(raw["delivery_horizon_sec"]),
            ms_per_sec=int(raw["ms_per_sec"]),
            sec_per_hour=float(raw["sec_per_hour"]),
            notify_telegram=bool(raw["notify_telegram"]),
            block_new_entries_on_warn=bool(raw["block_new_entries_on_warn"]),
            quote_asset=str(raw["quote_asset"]).upper().strip(),
            exchange_active_statuses=frozenset(str(s).upper().strip() for s in raw["exchange_active_statuses"]),
            cms_base_url=str(raw["cms_base_url"]),
            news_catalog_id=int(raw["news_catalog_id"]),
            news_page_no=int(raw["news_page_no"]),
            news_page_size=int(raw["news_page_size"]),
            news_http_timeout_sec=float(raw["news_http_timeout_sec"]),
            news_keywords=tuple(str(k).lower().strip() for k in raw["news_keywords"]),
            news_ticker_regex=str(raw["news_ticker_regex"]),
            news_ticker_stopwords=frozenset(str(w).upper().strip() for w in raw["news_ticker_stopwords"]),
        )


@dataclass(frozen=True, slots=True)
class DelistingSignal:
    """Detected delisting threat for a tracked symbol."""

    symbol: str
    reason: str  # "STATUS_CHANGE" | "DELIST_SCHEDULED" | "NEWS_DELIST"
    status: str
    delist_time_sec: float


InstrumentsFetcher = Callable[[], Awaitable[Optional[List[Dict[str, Any]]]]]


class CascadeDelistingDetector:
    """
    Dual-contour anti-delisting monitor ported from HRON_3 / MarioBot:
    - Contour 1 (exchangeInfo):
      * status not in exchange_active_statuses -> immediate Phase 2 (STATUS_CHANGE -> HARD_CLOSE);
      * deliveryDate inside delivery_horizon_sec -> Phase 2 when <= hard_close_sec, else Phase 1 (WARN).
    - Contour 2 (Binance CMS News):
      * futures/perpetual delisting announcement -> immediate Phase 2 (NEWS_DELIST -> HARD_CLOSE).
    - Zero direct HTTP inside CORE: all network calls are injected via API/BINANCE adapters.
    """

    def __init__(
        self,
        cfg: DelistingDetectorConfig,
        orchestrator: Any,
        instruments_fetcher: InstrumentsFetcher,
        cms_client: Any,
        now_fn: Callable[[], float] = time.time,
    ):
        self.logger = UnifiedLogger("DelistingDetector")
        self.cfg = cfg
        self.orchestrator = orchestrator
        self._instruments_fetcher = instruments_fetcher
        self._cms_client = cms_client
        self._now_fn = now_fn
        self._ticker_re = re.compile(cfg.news_ticker_regex)

        self._task: Optional[asyncio.Task[None]] = None
        self._warned: Set[str] = set()
        self._closed: Set[str] = set()
        self._parsed_article_codes: Set[str] = set()
        self._news_delisted_symbols: Set[str] = set()

    def _fmt_eta(self, sec: Optional[float]) -> str:
        if sec is None:
            return "неизвестно (новостной сигнал)"
        return f"≈{max(sec, 0.0) / self.cfg.sec_per_hour:.2f}ч"

    def start(self) -> None:
        if not self.cfg.enabled:
            self.logger.info("[DELISTING] Disabled via CFG/app.json.")
            return
        if self._task is not None and not self._task.done():
            return
        self.logger.info(
            f"[DELISTING] Started dual-contour guard "
            f"(poll={self.cfg.poll_interval_sec:.0f}s, hard_close={self.cfg.hard_close_sec:.0f}s)"
        )
        self._task = asyncio.create_task(self._loop(), name="cascade_delisting_detector")

    async def stop(self) -> None:
        if self._task is not None and not self._task.done():
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
        self._task = None

    async def _loop(self) -> None:
        while True:
            try:
                await self.check_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.logger.error(f"[DELISTING] Monitor iteration error: {exc}")
            await asyncio.sleep(self.cfg.poll_interval_sec)

    async def _collect_signals(self) -> Dict[str, DelistingSignal]:
        ours: Set[str] = {str(s).upper().strip() for s in self.orchestrator.get_active_pool_symbols()}
        if not ours:
            return {}

        now_sec = self._now_fn()
        signals: Dict[str, DelistingSignal] = {}

        # Contour 1: Binance Futures /fapi/v1/exchangeInfo
        try:
            instruments = await self._instruments_fetcher()
        except Exception as exc:
            self.logger.warning(f"[DELISTING] Contour 1 (exchangeInfo) error: {exc}")
            instruments = None

        if isinstance(instruments, list):
            for item in instruments:
                if not isinstance(item, dict):
                    continue
                sym = str(item.get("symbol") or "").upper().strip()
                if sym not in ours:
                    continue
                status = str(item.get("status") or "").upper().strip()
                if status and status not in self.cfg.exchange_active_statuses:
                    signals[sym] = DelistingSignal(sym, "STATUS_CHANGE", status, now_sec)
                    continue
                delivery_ms = _safe_int(item.get("deliveryDate"))
                if delivery_ms is None:
                    continue
                delivery_sec = delivery_ms / float(self.cfg.ms_per_sec)
                if now_sec < delivery_sec <= (now_sec + self.cfg.delivery_horizon_sec):
                    signals[sym] = DelistingSignal(sym, "DELIST_SCHEDULED", status, delivery_sec)

        # Contour 2: Binance CMS Delisting News (priority immediate trigger)
        for sym in await self._fetch_news_delistings():
            if sym in ours:
                signals[sym] = DelistingSignal(sym, "NEWS_DELIST", "", now_sec)

        return signals

    async def _fetch_news_delistings(self) -> Set[str]:
        if self._cms_client is None:
            return set()
        try:
            articles = await self._cms_client.get_cms_articles(
                self.cfg.news_catalog_id,
                self.cfg.news_page_no,
                self.cfg.news_page_size,
                self.cfg.news_http_timeout_sec,
            )
            if not articles:
                return set(self._news_delisted_symbols)

            quote = self.cfg.quote_asset
            for art in articles:
                if not isinstance(art, dict):
                    continue
                code = art.get("code")
                if not code or str(code) in self._parsed_article_codes:
                    continue
                cat_title = str(art.get("title") or "")
                if cat_title and not any(kw in cat_title.lower() for kw in self.cfg.news_keywords):
                    self._parsed_article_codes.add(str(code))
                    continue

                detail = await self._cms_client.get_cms_article_detail(str(code), self.cfg.news_http_timeout_sec)
                if not detail:
                    continue
                title = str(detail.get("title") or cat_title)
                body = str(detail.get("body") or "")
                self._parsed_article_codes.add(str(code))
                if not any(kw in title.lower() for kw in self.cfg.news_keywords):
                    continue

                for token in self._ticker_re.findall(f"{title} {body}"):
                    tok_u = token.upper()
                    if tok_u in self.cfg.news_ticker_stopwords:
                        continue
                    base = tok_u[: -len(quote)] if tok_u.endswith(quote) else tok_u
                    if base:
                        self._news_delisted_symbols.add(f"{base}{quote}")
        except Exception as exc:
            self.logger.warning(f"[DELISTING] Contour 2 (CMS News) error: {exc}")
        return set(self._news_delisted_symbols)

    async def check_once(self) -> Dict[str, str]:
        """Runs a single dual-contour check and returns {symbol: 'WARN' | 'HARD_CLOSE'}."""
        if not self.cfg.enabled:
            return {}
        actions: Dict[str, str] = {}
        signals = await self._collect_signals()
        if not signals:
            return actions

        now_sec = self._now_fn()
        for sym, sig in signals.items():
            if sig.reason == "NEWS_DELIST":
                if await self._escalate(sig, time_left_sec=None):
                    actions[sym] = "HARD_CLOSE"
                continue
            time_left_sec = sig.delist_time_sec - now_sec
            if sig.reason == "STATUS_CHANGE" or time_left_sec <= self.cfg.hard_close_sec:
                if await self._escalate(sig, time_left_sec=time_left_sec):
                    actions[sym] = "HARD_CLOSE"
            else:
                if await self._warn(sig, time_left_sec=time_left_sec):
                    actions[sym] = "WARN"
        return actions

    async def _warn(self, sig: DelistingSignal, time_left_sec: float) -> bool:
        sym = sig.symbol.upper()
        if sym in self._warned or sym in self._closed:
            return False
        self._warned.add(sym)
        self.logger.warning(
            f"[DELISTING][{sym}] Phase 1 WARN ({sig.reason}, status={sig.status}, eta={self._fmt_eta(time_left_sec)})"
        )
        if self.cfg.block_new_entries_on_warn and hasattr(self.orchestrator, "warn_delisting_symbol"):
            self.orchestrator.warn_delisting_symbol(sym)
        if self.cfg.notify_telegram:
            self._notify(
                f"⚠️ <b>[DELISTING WARNING] {sym}</b>\n"
                f"Причина: <code>{sig.reason}</code> | Статус: <code>{sig.status}</code>\n"
                f"До делистинга: <b>{self._fmt_eta(time_left_sec)}</b>\n"
                f"Новые входы заблокированы: <b>{'ДА' if self.cfg.block_new_entries_on_warn else 'НЕТ'}</b>."
            )
        return True

    async def _escalate(self, sig: DelistingSignal, time_left_sec: Optional[float]) -> bool:
        sym = sig.symbol.upper()
        if sym in self._closed:
            return False
        self._closed.add(sym)
        self._warned.discard(sym)
        self.logger.error(
            f"[DELISTING][{sym}] Phase 2 HARD CLOSE ({sig.reason}, status={sig.status}, eta={self._fmt_eta(time_left_sec)})"
        )
        result = await self.orchestrator.emergency_delist_symbol(sym, reason=f"DELISTING:{sig.reason}")
        if self.cfg.notify_telegram:
            self._notify(
                f"🚨 <b>[DELISTING → HARD CLOSE] {sym}</b>\n"
                f"Причина: <code>{sig.reason}</code> | ETA: <b>{self._fmt_eta(time_left_sec)}</b>\n"
                f"Закрыто ног: <code>{result.get('closed_positions', 0)}</code> | "
                f"Отменено ордеров: <code>{result.get('canceled_orders', 0)}</code>\n"
                f"Монета удалена из активного пула и кэша."
            )
        return True

    def _notify(self, html_text: str) -> None:
        if hasattr(self.orchestrator, "dispatch_tg_alert"):
            self.orchestrator.dispatch_tg_alert(html_text)
