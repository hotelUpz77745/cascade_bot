# ============================================================
# FILE: API/BINANCE/cms_client.py
# ROLE: Async REST adapter for Binance CMS delisting announcements (Contour 2 of anti-delisting)
# ============================================================

from __future__ import annotations

import os
from typing import Any, Awaitable, Callable, Dict, List, Optional

import aiohttp

from c_log import UnifiedLogger

AsyncHttpGetFn = Callable[[str, Dict[str, Any], float], Awaitable[Optional[Dict[str, Any]]]]


class BinanceCmsNewsClient:
    """
    Isolated async Binance CMS news client (adapted from MarioBot / HRON_3):
    - fetches catalog listings (catalogId=161) and article detail payloads via aiohttp;
    - strictly supports injectable async http_get_fn for deterministic offline unit tests.
    """

    CMS_CATALOG_PATH = "/bapi/composite/v1/public/cms/article/catalog/list/query"
    CMS_DETAIL_PATH = "/bapi/composite/v1/public/cms/article/detail/query"

    def __init__(self, cms_base_url: str, http_get_fn: Optional[AsyncHttpGetFn] = None):
        self.cms_base_url: str = str(cms_base_url).rstrip("/")
        self._http_get_fn = http_get_fn
        self.logger = UnifiedLogger("BinanceCmsNews")

    @staticmethod
    def _is_silent() -> bool:
        return os.environ.get("CASCADE_SILENT_MODE") == "1"

    async def _get_json(
        self,
        path: str,
        params: Dict[str, Any],
        timeout_sec: float,
    ) -> Optional[Dict[str, Any]]:
        url = f"{self.cms_base_url}{path}"
        if self._http_get_fn is not None:
            data = await self._http_get_fn(url, params, float(timeout_sec))
            return data if isinstance(data, dict) else None
        if self._is_silent():
            return None

        headers = {"User-Agent": "CascadeClimaxBot/1.0", "Accept": "application/json"}
        timeout = aiohttp.ClientTimeout(total=float(timeout_sec))
        try:
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.get(url, headers=headers, params=params) as resp:
                    if resp.status != 200:
                        return None
                    data = await resp.json()
                    return data if isinstance(data, dict) else None
        except Exception as exc:
            self.logger.warning(f"[CMS] GET failed ({path}): {exc}")
            return None

    async def get_cms_articles(
        self,
        catalog_id: int,
        page_no: int,
        page_size: int,
        timeout_sec: float,
    ) -> Optional[List[Dict[str, Any]]]:
        data = await self._get_json(
            self.CMS_CATALOG_PATH,
            params={"catalogId": int(catalog_id), "pageNo": int(page_no), "pageSize": int(page_size)},
            timeout_sec=timeout_sec,
        )
        if not isinstance(data, dict):
            return None
        inner = data.get("data")
        if isinstance(inner, dict):
            articles = inner.get("articles")
            if isinstance(articles, list):
                return articles
            catalogs = inner.get("catalogs")
            if isinstance(catalogs, list) and catalogs and isinstance(catalogs[0], dict):
                cat_articles = catalogs[0].get("articles")
                if isinstance(cat_articles, list):
                    return cat_articles
        return None

    async def get_cms_article_detail(self, article_code: str, timeout_sec: float) -> Optional[Dict[str, Any]]:
        data = await self._get_json(
            self.CMS_DETAIL_PATH,
            params={"articleCode": str(article_code)},
            timeout_sec=timeout_sec,
        )
        if isinstance(data, dict) and isinstance(data.get("data"), dict):
            return data["data"]
        return None
