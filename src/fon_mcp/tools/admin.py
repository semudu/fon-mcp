"""Admin MCP tools — cache management and fund data refresh."""

from __future__ import annotations

import logging
from datetime import date, timedelta

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from tefas_client import Tefas

from fon_mcp import _db as db
from fon_mcp._engine import get_engine
from fon_mcp._tefas_utils import fetch_with_fallback

logger = logging.getLogger(__name__)

_READ_ONLY_LOCAL = ToolAnnotations(readOnlyHint=True, idempotentHint=True, openWorldHint=False)
_WRITE_LOCAL_ONLY = ToolAnnotations(
    readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=False
)
_REFRESH = ToolAnnotations(
    readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=True
)


def register(mcp: FastMCP) -> None:
    @mcp.tool(annotations=_READ_ONLY_LOCAL)
    def get_cache_status() -> dict:
        """DuckDB cache durumunu gösterir: her tablodaki satır sayısı, DB yolu ve boyutu.

        Returns:
            {table_name: {rows: int}, db_file: str, db_file_size_mb: float}
        """
        return db.cache_status()

    @mcp.tool(annotations=_REFRESH)
    def refresh_fund(fund_code: str, price_history_days: int = 365) -> dict:
        """Bir fonun cache verisini temizler ve yeniden çeker (cache warm-up).

        Bu araç:
        1. Fondaki tüm cache kayıtlarını siler.
        2. Güncel fon snapshot'ını çeker.
        3. Belirtilen gün sayısı kadar fiyat geçmişini çeker.

        Args:
            fund_code: TEFAS fon kodu (örn. "AAK").
            price_history_days: Kaç günlük fiyat geçmişi çekilsin. Default 365.

        Returns:
            {fund_code, purged: true, snapshot_refreshed: bool, price_days_fetched: int}
        """
        code = fund_code.strip().upper()

        # Purge existing cache
        db.purge_fund(code)
        logger.info("Purged cache for %s", code)

        # Refresh snapshot
        snapshot_ok = False
        try:
            overview = get_engine().call_tefas(
                lambda tefas: tefas.fetch_overview(code),
                client_cls=Tefas,
            )
            snapshot_data = {
                "fund_code": code,
                "title": overview.title,
                "price": overview.price,
                "daily_return_pct": overview.daily_return,
                "portfolio_size": overview.market_cap,
                "share_count": overview.shares,
                "person_count": overview.number_of_investors,
                "market_share_pct": overview.market_share,
                "category": overview.category,
                "category_rank": overview.category_rank,
                "category_fund_count": overview.category_fund_count,
            }
            db.snapshot_cache_set(code, snapshot_data)
            snapshot_ok = True
        except Exception as e:
            logger.warning("Snapshot refresh failed for %s: %s", code, e)

        # Refresh price history with holiday/zero-price rollback
        end_date = date.today()
        start_date = end_date - timedelta(days=price_history_days)
        price_days = 0
        try:
            funds = fetch_with_fallback(code, start_date, end_date)
            if code in funds:
                fund = funds[code]
                rows = [
                    {
                        "date": h.date.isoformat(),
                        "price": h.price,
                        "portfolio_size": h.market_cap,
                        "share_count": h.number_of_shares,
                        "person_count": h.number_of_investors,
                    }
                    for h in fund.history
                ]
                db.price_cache_set(
                    code,
                    rows,
                    start_date=start_date.isoformat(),
                    end_date=end_date.isoformat(),
                )
                price_days = len(rows)
        except Exception as e:
            logger.warning("Price history refresh failed for %s: %s", code, e)

        return {
            "fund_code": code,
            "purged": True,
            "snapshot_refreshed": snapshot_ok,
            "price_days_fetched": price_days,
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
        }

    @mcp.tool(annotations=_READ_ONLY_LOCAL)
    def get_sync_status() -> dict:
        """Veri ambarı senkronizasyon durumunu, backfill yüzdesini ve rate-limit metriklerini döndürür.

        Returns:
            {running, sync_enabled, current_phase, current_scope, cycles_completed,
             coverage, datasets, watchlist, rate_limiters}
        """
        return get_engine().sync.status()

    @mcp.tool(annotations=_REFRESH)
    def trigger_sync(
        mode: str = "tail",
        fund_code: str | None = None,
        background: bool = False,
    ) -> dict:
        """Manuel senkronizasyon tetikler (tüm piyasa veya tek fon için).

        Args:
            mode: "tail" (eksik son günler + son dağılım), "watchlist" (takip listesi),
                "backfill" (1 adım geriye dönük doldurma) veya "all".
            fund_code: Verilirse yalnızca o fonun fiyat, dağılım geçmişi ve KAP bildirimleri güncellenir.
            background: True ise arka plan sync döngüsünü başlatır/uyandırır ve hemen döner.
        """
        eff_mode = mode.strip().lower()
        if eff_mode not in {"tail", "watchlist", "backfill", "all"}:
            return {
                "error": f"Geçersiz mode: '{mode}'. Geçerli değerler: tail, watchlist, backfill, all."
            }

        engine = get_engine()
        if background and fund_code is None:
            started = engine.sync.start()
            if not started:
                engine.sync.wake()
            return {
                "triggered": True,
                "background": True,
                "mode": eff_mode,
                "running": engine.sync.is_running(),
            }

        max_chunks = 1 if eff_mode in {"backfill", "all"} else None
        return engine.sync.run_once(
            mode=eff_mode,
            fund_code=fund_code,
            max_backfill_chunks=max_chunks,
        )

    @mcp.tool(annotations=_WRITE_LOCAL_ONLY)
    def manage_watchlist(
        action: str,
        fund_code: str | None = None,
        priority: int = 1,
        notes: str = "",
    ) -> dict:
        """Takip edilen fon listesini yönetir (geçmiş dağılım ve KAP bildirimleri otomatik taze tutulur).

        Args:
            action: "list", "add" veya "remove".
            fund_code: "add" ve "remove" için zorunlu TEFAS fon kodu (örn. "AAK").
            priority: Öncelik değeri (yüksek sayı önce senkronize edilir, varsayılan 1).
            notes: Opsiyonel kullanıcı notu.
        """
        act = action.strip().lower()
        if act == "list":
            items = db.watchlist_list()
            return {"action": "list", "watchlist": items, "count": len(items)}

        if act not in {"add", "remove"}:
            return {"error": f"Geçersiz action: '{action}'. Geçerli değerler: list, add, remove."}

        if not fund_code or not fund_code.strip():
            return {"error": f"'{act}' işlemi için fund_code zorunludur."}

        code = fund_code.strip().upper()
        if act == "add":
            item = db.watchlist_add(code, priority=priority, notes=notes)
            engine = get_engine()
            if engine.sync.is_running():
                engine.sync.wake()
            return {
                "action": "add",
                "item": item,
                "count": len(db.watchlist_list()),
            }

        removed = db.watchlist_remove(code)
        return {
            "action": "remove",
            "fund_code": code,
            "removed": removed,
            "count": len(db.watchlist_list()),
        }
