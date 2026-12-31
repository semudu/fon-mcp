"""State-driven catch-up synchronization engine for market.duckdb.

Designed to stay resilient across long sleeps or shutdowns by deriving all work
from ``sync_state`` rather than fixed wall-clock cron schedules:

1. **Tail catch-up** — bulk-fetch missing recent days (prices + latest day
   allocations) for each configured TEFAS fund type.
2. **Watchlist sync** — refresh deeper allocation history and recent KAP
   disclosures for user-watched / portfolio funds.
3. **Opportunistic backfill** — walk backward from ``earliest_date`` in bulk
   chunks at ``Priority.LOW``, yielding immediately whenever a ``HIGH`` priority
   user call arrives or a rate limit triggers a shared cooldown.
"""

from __future__ import annotations

import logging
import threading
from datetime import date, datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

from kap_client import Kap
from kap_client import RateLimitError as KapRateLimitError
from tefas_client import RateLimitError as TefasRateLimitError
from tefas_client import Tefas

from fon_mcp import _db as db
from fon_mcp._rate_limit import Priority
from fon_mcp._tefas_utils import prev_business_day, to_business_day

if TYPE_CHECKING:
    from fon_mcp._engine import FonEngine

logger = logging.getLogger(__name__)

_VALID_MODES = frozenset({"all", "tail", "watchlist", "backfill"})
_DEFAULT_TAIL_DAYS = 7
_MAX_TAIL_ROLLBACK = 3
_WATCHLIST_ALLOC_MAX_DAYS = 180
_WATCHLIST_KAP_DAYS = 90
_SINGLE_FUND_PRICE_DAYS = 30


def _now_iso() -> str:
    return datetime.now(tz=timezone.utc).isoformat()


def _parse_iso_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


def _split_chunks_forward(start: date, end: date, max_days: int) -> list[tuple[date, date]]:
    if start > end:
        return []
    step = max(1, max_days)
    chunks: list[tuple[date, date]] = []
    cur = start
    while cur <= end:
        c_end = min(end, cur + timedelta(days=step - 1))
        chunks.append((cur, c_end))
        cur = c_end + timedelta(days=1)
    return chunks


def _extract_price_rows(
    funds: dict[str, Any], fund_type: str
) -> tuple[list[tuple], list[dict[str, Any]], str | None]:
    """Flatten ``tefas.fetch()`` result into bulk price tuples, catalog entries, and max date."""
    tuples: list[tuple] = []
    catalog_entries: list[dict[str, Any]] = []
    max_dt: str | None = None

    for code, fund in funds.items():
        code_upper = str(code).strip().upper()
        latest_valid = None
        for h in fund.history:
            if h.price is None or h.price <= 0:
                continue
            dt_str = h.date.isoformat()
            tuples.append(
                (
                    code_upper,
                    dt_str,
                    h.price,
                    h.market_cap,
                    h.number_of_shares,
                    h.number_of_investors,
                    fund_type,
                )
            )
            latest_valid = h
            if max_dt is None or dt_str > max_dt:
                max_dt = dt_str
        if latest_valid is not None:
            catalog_entries.append(
                {
                    "fund_code": code_upper,
                    "title": getattr(fund, "title", ""),
                    "price": latest_valid.price,
                    "portfolio_size": latest_valid.market_cap,
                    "date": latest_valid.date.isoformat(),
                }
            )
    return tuples, catalog_entries, max_dt


def _extract_allocation_entries(
    alloc_map: dict[str, list[Any]],
) -> tuple[list[tuple[str, str, dict[str, Any]]], str | None, str | None]:
    """Flatten ``tefas.fetch_allocations()`` result into bulk cache tuples and date bounds."""
    entries: list[tuple[str, str, dict[str, Any]]] = []
    min_dt: str | None = None
    max_dt: str | None = None

    for code, alloc_list in alloc_map.items():
        code_upper = str(code).strip().upper()
        for alloc in alloc_list:
            dt_str = alloc.date.isoformat()
            entries.append(
                (
                    code_upper,
                    dt_str,
                    {"assets": alloc.assets, "asset_names": alloc.asset_names},
                )
            )
            if min_dt is None or dt_str < min_dt:
                min_dt = dt_str
            if max_dt is None or dt_str > max_dt:
                max_dt = dt_str
    return entries, min_dt, max_dt


class SyncEngine:
    """Background + on-demand catch-up synchronizer bound to a :class:`FonEngine`."""

    def __init__(
        self,
        engine: FonEngine,
        *,
        tefas_cls: Any = Tefas,
        kap_cls: Any = Kap,
    ) -> None:
        self.engine = engine
        self._tefas_cls = tefas_cls
        self._kap_cls = kap_cls

        self._state_lock = threading.Lock()
        self._run_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._wake_event = threading.Event()
        self._thread: threading.Thread | None = None

        self._current_phase: str = "idle"
        self._current_scope: str | None = None
        self._last_cycle_started_at: str | None = None
        self._last_cycle_finished_at: str | None = None
        self._last_error: str | None = None
        self._cycles_completed: int = 0
        self._empty_chunk_streaks: dict[tuple[str, str], int] = {}

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def is_running(self) -> bool:
        with self._state_lock:
            return self._thread is not None and self._thread.is_alive()

    def start(self) -> bool:
        """Start the background sync loop if enabled and not already running."""
        if not self.engine.cfg.sync_enabled:
            logger.info("SyncEngine disabled via configuration (sync_enabled=false)")
            return False
        with self._state_lock:
            if self._thread is not None and self._thread.is_alive():
                return False
            self._stop_event.clear()
            self._wake_event.clear()
            t = threading.Thread(target=self._loop, daemon=True, name="fon-sync-engine")
            self._thread = t
            t.start()
        logger.info(
            "SyncEngine started (heartbeat=%ds, backfill_days=%d, fund_types=%s)",
            self.engine.cfg.sync_heartbeat_seconds,
            self.engine.cfg.sync_backfill_days,
            self.engine.cfg.sync_fund_types,
        )
        return True

    def stop(self, timeout: float = 5.0) -> None:
        """Signal the background loop to exit and join up to *timeout* seconds."""
        self._stop_event.set()
        self._wake_event.set()
        with self._state_lock:
            t = self._thread
        if t is not None and t.is_alive() and t is not threading.current_thread():
            t.join(timeout=timeout)
        with self._state_lock:
            if self._thread is t and (t is None or not t.is_alive()):
                self._thread = None
                self._current_phase = "idle"
                self._current_scope = None

    def wake(self) -> None:
        """Wake a sleeping heartbeat loop so pending work runs immediately."""
        self._wake_event.set()

    def _set_phase(self, phase: str, scope: str | None = None) -> None:
        with self._state_lock:
            self._current_phase = phase
            self._current_scope = scope

    def _loop(self) -> None:
        while not self._stop_event.is_set():
            self._wake_event.clear()
            try:
                result = self.run_once(mode="all", max_backfill_chunks=3)
            except Exception as exc:
                logger.exception("SyncEngine cycle failed")
                with self._state_lock:
                    self._last_error = str(exc)
                result = {"rate_limited": False, "backfill_has_more": False}

            if self._stop_event.is_set():
                break

            if result.get("rate_limited"):
                cooldown_rem = float(
                    self.engine.tefas_limiter.status().get("cooldown_remaining_s", 0.0)
                )
                wait_s = max(5.0, cooldown_rem)
                self._set_phase("sleeping", "cooldown")
                self._wake_event.wait(timeout=wait_s)
            elif result.get("backfill_has_more"):
                self._set_phase("sleeping", "backfill_yield")
                self._stop_event.wait(timeout=0.5)
            else:
                self._set_phase("sleeping", None)
                self._wake_event.wait(timeout=max(1, self.engine.cfg.sync_heartbeat_seconds))

        self._set_phase("idle", None)

    # ------------------------------------------------------------------
    # Orchestration
    # ------------------------------------------------------------------

    def run_once(
        self,
        mode: str = "all",
        *,
        fund_code: str | None = None,
        max_backfill_chunks: int | None = None,
        today: date | None = None,
    ) -> dict[str, Any]:
        """Run one synchronous catch-up cycle (tail → watchlist → backfill)."""
        eff_mode = mode.strip().lower()
        if eff_mode not in _VALID_MODES:
            raise ValueError(f"Invalid sync mode {mode!r}; expected one of {sorted(_VALID_MODES)}")

        eff_today = today or date.today()
        with self._run_lock:
            started_at = _now_iso()
            with self._state_lock:
                self._last_cycle_started_at = started_at
                self._last_error = None

            summary: dict[str, Any] = {
                "mode": eff_mode,
                "today": eff_today.isoformat(),
                "rate_limited": False,
                "backfill_has_more": False,
            }

            try:
                if fund_code is not None:
                    summary["fund"] = self._sync_single_fund(fund_code.strip().upper(), eff_today)
                    return summary

                if eff_mode in {"all", "tail"}:
                    tail_res = self._sync_tail(eff_today)
                    summary["tail"] = tail_res
                    if tail_res.get("rate_limited"):
                        summary["rate_limited"] = True

                if (
                    eff_mode in {"all", "watchlist"}
                    and not summary["rate_limited"]
                    and not self._stop_event.is_set()
                ):
                    wl_res = self._sync_watchlist(eff_today)
                    summary["watchlist"] = wl_res
                    if wl_res.get("rate_limited"):
                        summary["rate_limited"] = True

                if (
                    eff_mode in {"all", "backfill"}
                    and not summary["rate_limited"]
                    and not self._stop_event.is_set()
                ):
                    bf_res = self._sync_backfill(eff_today, max_chunks=max_backfill_chunks)
                    summary["backfill"] = bf_res
                    summary["backfill_has_more"] = bool(bf_res.get("has_more"))
                    if bf_res.get("rate_limited"):
                        summary["rate_limited"] = True

                return summary
            except Exception as exc:
                with self._state_lock:
                    self._last_error = str(exc)
                raise
            finally:
                finished_at = _now_iso()
                with self._state_lock:
                    self._last_cycle_finished_at = finished_at
                    self._cycles_completed += 1
                    if not self._stop_event.is_set():
                        self._current_phase = "idle"
                        self._current_scope = None

    # ------------------------------------------------------------------
    # Stage 1: Tail Catch-Up (prices + latest allocations)
    # ------------------------------------------------------------------

    def _sync_tail(self, eff_today: date) -> dict[str, Any]:
        target_end = to_business_day(eff_today)
        chunk_days = max(1, int(self.engine.cfg.sync_bulk_chunk_days))
        fund_types = [ft.strip().upper() for ft in self.engine.cfg.sync_fund_types]

        price_rows_total = 0
        alloc_rows_total = 0
        chunks_fetched = 0
        rate_limited = False
        skipped_types: list[str] = []

        for ft in fund_types:
            if self._stop_event.is_set():
                break

            # --- Prices ---
            self._set_phase("tail_prices", ft)
            st = db.sync_state_get("prices", ft)
            if st is None or not st["latest_date"]:
                ranges = [(target_end - timedelta(days=_DEFAULT_TAIL_DAYS), target_end)]
            else:
                latest_dt = date.fromisoformat(st["latest_date"])
                if latest_dt >= target_end:
                    ranges = []
                    skipped_types.append(ft)
                else:
                    ranges = _split_chunks_forward(
                        latest_dt + timedelta(days=1), target_end, chunk_days
                    )

            for c_start, c_end in ranges:
                if self._stop_event.is_set():
                    break
                try:
                    funds = self._fetch_bulk_prices_with_tail_rollback(
                        ft, c_start, c_end, target_end, eff_today
                    )
                except TefasRateLimitError as exc:
                    db.sync_state_upsert(
                        "prices", ft, status="rate_limited", error=str(exc), rows_synced=0
                    )
                    rate_limited = True
                    break
                except Exception as exc:
                    logger.warning(
                        "Tail price sync failed (%s %s..%s): %s", ft, c_start, c_end, exc
                    )
                    db.sync_state_upsert(
                        "prices", ft, status="error", error=str(exc), rows_synced=0
                    )
                    break

                chunks_fetched += 1
                tuples, catalog_entries, max_dt = _extract_price_rows(funds, ft)
                if tuples:
                    db.price_cache_set_bulk(
                        tuples,
                        start_date=c_start.isoformat(),
                        end_date=max_dt or c_end.isoformat(),
                        fund_type=ft,
                    )
                    if catalog_entries:
                        db.fund_catalog_upsert(ft, catalog_entries)
                    db.sync_state_upsert(
                        "prices",
                        ft,
                        earliest_date=c_start.isoformat(),
                        latest_date=max_dt,
                        status="ok",
                        rows_synced=len(tuples),
                    )
                    price_rows_total += len(tuples)
                else:
                    # Do not advance latest_date when upstream returned no valid rows
                    db.sync_state_upsert("prices", ft, status="ok", error=None, rows_synced=0)

            if rate_limited or self._stop_event.is_set():
                break

            # --- Latest allocations (bulk 1-2 day window) ---
            self._set_phase("tail_allocations", ft)
            alloc_st = db.sync_state_get("allocations", ft)
            if (
                alloc_st is not None
                and alloc_st["latest_date"]
                and date.fromisoformat(alloc_st["latest_date"]) >= target_end
            ):
                continue

            alloc_start = prev_business_day(target_end)
            try:
                alloc_map = self.engine.call_tefas(
                    lambda t, _s=alloc_start, _e=target_end, _ft=ft: t.fetch_allocations(
                        "", start_date=_s, end_date=_e, fund_type=_ft
                    ),
                    client_cls=self._tefas_cls,
                    priority=Priority.LOW,
                    stop_event=self._stop_event,
                )
            except TefasRateLimitError as exc:
                db.sync_state_upsert(
                    "allocations", ft, status="rate_limited", error=str(exc), rows_synced=0
                )
                rate_limited = True
                break
            except Exception as exc:
                logger.warning("Tail allocation sync failed (%s): %s", ft, exc)
                db.sync_state_upsert(
                    "allocations", ft, status="error", error=str(exc), rows_synced=0
                )
                continue

            entries, min_dt, max_dt = _extract_allocation_entries(alloc_map)
            if entries:
                written = db.allocation_cache_set_bulk(entries)
                db.sync_state_upsert(
                    "allocations",
                    ft,
                    earliest_date=min_dt,
                    latest_date=max_dt,
                    status="ok",
                    rows_synced=written,
                )
                alloc_rows_total += written
            else:
                db.sync_state_upsert("allocations", ft, status="ok", rows_synced=0)

        return {
            "price_rows": price_rows_total,
            "allocation_rows": alloc_rows_total,
            "chunks_fetched": chunks_fetched,
            "skipped_types": skipped_types,
            "rate_limited": rate_limited,
        }

    def _fetch_bulk_prices_with_tail_rollback(
        self,
        fund_type: str,
        start_dt: date,
        end_dt: date,
        target_end: date,
        eff_today: date,
    ) -> dict[str, Any]:
        cur_end = end_dt
        allow_rollback = end_dt == target_end and (eff_today - end_dt).days <= 3
        max_attempts = _MAX_TAIL_ROLLBACK if allow_rollback else 1

        for _ in range(max_attempts):
            if cur_end < start_dt:
                return {}
            result = self.engine.call_tefas(
                lambda t, _s=start_dt, _e=cur_end, _ft=fund_type: t.fetch(
                    start_date=_s, end_date=_e, fund_type=_ft
                ),
                client_cls=self._tefas_cls,
                priority=Priority.LOW,
                stop_event=self._stop_event,
            )
            if result or not allow_rollback:
                return result
            cur_end = prev_business_day(cur_end)
        return {}

    # ------------------------------------------------------------------
    # Stage 2: Watchlist Deep Sync (allocation history + KAP disclosures)
    # ------------------------------------------------------------------

    def _sync_watchlist(self, eff_today: date) -> dict[str, Any]:
        items = db.watchlist_list()
        if not items:
            return {"funds": 0, "allocation_rows": 0, "disclosures": 0, "rate_limited": False}

        target_end = to_business_day(eff_today)
        alloc_lookback = min(_WATCHLIST_ALLOC_MAX_DAYS, int(self.engine.cfg.sync_backfill_days))
        alloc_rows = 0
        disc_total = 0
        rate_limited = False

        for item in items:
            if self._stop_event.is_set():
                break
            code = item["fund_code"]
            self._set_phase("watchlist", code)

            try:
                alloc_rows += self._sync_fund_allocations(
                    code, target_end, alloc_lookback, priority=Priority.LOW
                )
            except TefasRateLimitError:
                rate_limited = True
                break
            except Exception as exc:
                logger.warning("Watchlist allocation sync failed (%s): %s", code, exc)

            if self._stop_event.is_set():
                break

            try:
                disc_total += self._sync_fund_kap(code, eff_today, priority=Priority.LOW)
            except KapRateLimitError:
                rate_limited = True
                break
            except Exception as exc:
                logger.warning("Watchlist KAP sync failed (%s): %s", code, exc)

        return {
            "funds": len(items),
            "allocation_rows": alloc_rows,
            "disclosures": disc_total,
            "rate_limited": rate_limited,
        }

    def _sync_single_fund(self, code: str, eff_today: date) -> dict[str, Any]:
        """Targeted on-demand sync for one fund at ``Priority.HIGH``."""
        self._set_phase("watchlist", code)
        target_end = to_business_day(eff_today)
        known_ft = db.lookup_tefas_fund_type(code)
        price_start = to_business_day(target_end - timedelta(days=_SINGLE_FUND_PRICE_DAYS))
        alloc_lookback = min(_WATCHLIST_ALLOC_MAX_DAYS, int(self.engine.cfg.sync_backfill_days))

        price_rows = 0
        ft_kwargs: dict[str, Any] = {"fund_type": known_ft} if known_ft else {}
        funds = self.engine.call_tefas(
            lambda t: t.fetch(code, start_date=price_start, end_date=target_end, **ft_kwargs),
            client_cls=self._tefas_cls,
            priority=Priority.HIGH,
            stop_event=self._stop_event,
        )
        if code in funds and funds[code].history:
            rows = [
                {
                    "date": h.date.isoformat(),
                    "price": h.price,
                    "portfolio_size": h.market_cap,
                    "share_count": h.number_of_shares,
                    "person_count": h.number_of_investors,
                }
                for h in funds[code].history
                if h.price is not None and h.price > 0
            ]
            if rows:
                db.price_cache_set(
                    code,
                    rows,
                    start_date=price_start.isoformat(),
                    end_date=target_end.isoformat(),
                    fund_type=known_ft,
                )
                price_rows = len(rows)

        alloc_rows = self._sync_fund_allocations(
            code, target_end, alloc_lookback, priority=Priority.HIGH
        )
        disc_count = self._sync_fund_kap(code, eff_today, priority=Priority.HIGH, force=True)

        return {
            "fund_code": code,
            "price_rows": price_rows,
            "allocation_rows": alloc_rows,
            "disclosures": disc_count,
        }

    def _sync_fund_allocations(
        self,
        code: str,
        target_end: date,
        lookback_days: int,
        *,
        priority: Priority,
    ) -> int:
        st = db.sync_state_get("watchlist_allocations", code)
        if st is not None and st["latest_date"]:
            latest_dt = date.fromisoformat(st["latest_date"])
            if latest_dt >= target_end:
                return 0
            start_dt = latest_dt + timedelta(days=1)
        else:
            start_dt = to_business_day(target_end - timedelta(days=lookback_days))

        known_ft = db.lookup_tefas_fund_type(code)
        ft_kwargs: dict[str, Any] = {"fund_type": known_ft} if known_ft else {}
        alloc_map = self.engine.call_tefas(
            lambda t: t.fetch_allocations(
                code, start_date=start_dt, end_date=target_end, **ft_kwargs
            ),
            client_cls=self._tefas_cls,
            priority=priority,
            stop_event=self._stop_event,
        )
        entries, min_dt, max_dt = _extract_allocation_entries(alloc_map)
        if entries:
            written = db.allocation_cache_set_bulk(entries)
            db.sync_state_upsert(
                "watchlist_allocations",
                code,
                earliest_date=min_dt,
                latest_date=max_dt,
                status="ok",
                rows_synced=written,
            )
            return written
        db.sync_state_upsert("watchlist_allocations", code, status="ok", rows_synced=0)
        return 0

    def _sync_fund_kap(
        self,
        code: str,
        eff_today: date,
        *,
        priority: Priority,
        force: bool = False,
    ) -> int:
        fund_group = db.lookup_fund_group(code)
        if not fund_group:
            return 0

        if not force:
            st = db.sync_state_get("watchlist_kap", code)
            last_run = _parse_iso_dt(st["last_run_at"]) if st else None
            if (
                last_run is not None
                and (datetime.now(tz=timezone.utc) - last_run).total_seconds()
                <= self.engine.cfg.cache_ttl_disclosure
            ):
                return 0

        start_dt = eff_today - timedelta(days=_WATCHLIST_KAP_DAYS)
        # KAP truncates a response at 2000 rows, so a group-wide query filtered by
        # code on the client silently loses older rows. ``fund_oids`` filters on the
        # server, but KAP answers HTTP 500 unless ``fund_group`` is sent with it.
        fund_oid = self.engine.resolve_fund_oid(
            code,
            fund_group,
            client_cls=self._kap_cls,
            priority=priority,
            stop_event=self._stop_event,
        )
        fund_filter: dict[str, Any] = {"fund_oids": [fund_oid]} if fund_oid else {"fund_code": code}
        disclosures = self.engine.call_kap(
            lambda k: k.fetch_fund_disclosures(
                start_date=start_dt.isoformat(),
                end_date=eff_today.isoformat(),
                fund_group=fund_group,
                **fund_filter,
            ),
            client_cls=self._kap_cls,
            priority=priority,
            stop_event=self._stop_event,
        )
        for d in disclosures:
            db.fts_index_disclosure(
                {
                    "index": d.index,
                    "fund_code": d.fund_code,
                    "company_name": d.company_name,
                    "subject": d.subject,
                    "summary": d.summary,
                    "publish_date": d.publish_datetime.date().isoformat(),
                    "url": d.url,
                }
            )
        db.sync_state_upsert(
            "watchlist_kap",
            code,
            earliest_date=start_dt.isoformat(),
            latest_date=eff_today.isoformat(),
            status="ok",
            rows_synced=len(disclosures),
        )
        return len(disclosures)

    # ------------------------------------------------------------------
    # Stage 3: Opportunistic Backfill (LOW priority, yields to HIGH)
    # ------------------------------------------------------------------

    def _sync_backfill(
        self,
        eff_today: date,
        *,
        max_chunks: int | None = None,
    ) -> dict[str, Any]:
        target_earliest = to_business_day(
            eff_today - timedelta(days=int(self.engine.cfg.sync_backfill_days))
        )
        chunk_days = max(1, int(self.engine.cfg.sync_bulk_chunk_days))
        max_empty = max(1, int(self.engine.cfg.sync_backfill_max_empty_chunks))
        alloc_backfill_enabled = bool(self.engine.cfg.sync_allocation_backfill_enabled)
        fund_types = [ft.strip().upper() for ft in self.engine.cfg.sync_fund_types]

        chunks_fetched = 0
        rows_total = 0
        alloc_rows_total = 0
        early_stopped: list[str] = []
        rate_limited = False
        yielded_to_high = False

        # --- Stage 3a: Price backfill (priority over allocation backfill) ---
        for ft in fund_types:
            if self._stop_event.is_set() or rate_limited or yielded_to_high:
                break
            st = db.sync_state_get("prices", ft)
            if st is None or not st["earliest_date"] or st.get("last_status") == "complete":
                continue

            cur_earliest = date.fromisoformat(st["earliest_date"])
            while cur_earliest > target_earliest:
                if self._stop_event.is_set():
                    break
                if max_chunks is not None and chunks_fetched >= max_chunks:
                    break
                if self.engine.tefas_limiter.has_high_priority_waiters():
                    logger.debug("Backfill yielding to HIGH priority waiter")
                    yielded_to_high = True
                    break

                chunk_end = cur_earliest - timedelta(days=1)
                chunk_start = max(target_earliest, chunk_end - timedelta(days=chunk_days - 1))
                self._set_phase("backfill", f"prices:{ft}:{chunk_start}..{chunk_end}")

                try:
                    funds = self.engine.call_tefas(
                        lambda t, _s=chunk_start, _e=chunk_end, _ft=ft: t.fetch(
                            start_date=_s, end_date=_e, fund_type=_ft
                        ),
                        client_cls=self._tefas_cls,
                        priority=Priority.LOW,
                        stop_event=self._stop_event,
                    )
                except TefasRateLimitError as exc:
                    db.sync_state_upsert(
                        "prices", ft, status="rate_limited", error=str(exc), rows_synced=0
                    )
                    rate_limited = True
                    break
                except Exception as exc:
                    logger.warning(
                        "Backfill chunk failed (%s %s..%s): %s", ft, chunk_start, chunk_end, exc
                    )
                    db.sync_state_upsert(
                        "prices", ft, status="error", error=str(exc), rows_synced=0
                    )
                    break

                chunks_fetched += 1
                tuples, _, _ = _extract_price_rows(funds, ft)
                streak_key = ("prices", ft)
                if tuples:
                    self._empty_chunk_streaks[streak_key] = 0
                    db.price_cache_set_bulk(
                        tuples,
                        start_date=chunk_start.isoformat(),
                        end_date=chunk_end.isoformat(),
                        fund_type=ft,
                    )
                    rows_total += len(tuples)
                    db.sync_state_upsert(
                        "prices",
                        ft,
                        earliest_date=chunk_start.isoformat(),
                        status="ok",
                        rows_synced=len(tuples),
                    )
                else:
                    streak = self._empty_chunk_streaks.get(streak_key, 0) + 1
                    self._empty_chunk_streaks[streak_key] = streak
                    if streak >= max_empty:
                        logger.info(
                            "Early-stop price backfill for %s after %d consecutive empty chunks",
                            ft,
                            streak,
                        )
                        db.sync_state_upsert(
                            "prices",
                            ft,
                            earliest_date=target_earliest.isoformat(),
                            status="complete",
                            rows_synced=0,
                        )
                        early_stopped.append(f"prices:{ft}")
                        break
                    db.sync_state_upsert(
                        "prices",
                        ft,
                        earliest_date=chunk_start.isoformat(),
                        status="ok",
                        rows_synced=0,
                    )
                cur_earliest = chunk_start

        # --- Stage 3b: Allocation backfill (after price backfill completes per fund type) ---
        if alloc_backfill_enabled:
            for ft in fund_types:
                if self._stop_event.is_set() or rate_limited or yielded_to_high:
                    break
                p_st = db.sync_state_get("prices", ft)
                if p_st is None or not p_st["earliest_date"]:
                    continue
                prices_done = (
                    p_st.get("last_status") == "complete"
                    or date.fromisoformat(p_st["earliest_date"]) <= target_earliest
                )
                if not prices_done:
                    continue

                a_st = db.sync_state_get("allocations", ft)
                if (
                    a_st is None
                    or not a_st["earliest_date"]
                    or a_st.get("last_status") == "complete"
                ):
                    continue

                cur_earliest = date.fromisoformat(a_st["earliest_date"])
                while cur_earliest > target_earliest:
                    if self._stop_event.is_set():
                        break
                    if max_chunks is not None and chunks_fetched >= max_chunks:
                        break
                    if self.engine.tefas_limiter.has_high_priority_waiters():
                        yielded_to_high = True
                        break

                    chunk_end = cur_earliest - timedelta(days=1)
                    chunk_start = max(target_earliest, chunk_end - timedelta(days=chunk_days - 1))
                    self._set_phase("backfill", f"allocations:{ft}:{chunk_start}..{chunk_end}")

                    try:
                        alloc_map = self.engine.call_tefas(
                            lambda t, _s=chunk_start, _e=chunk_end, _ft=ft: t.fetch_allocations(
                                "", start_date=_s, end_date=_e, fund_type=_ft
                            ),
                            client_cls=self._tefas_cls,
                            priority=Priority.LOW,
                            stop_event=self._stop_event,
                        )
                    except TefasRateLimitError as exc:
                        db.sync_state_upsert(
                            "allocations", ft, status="rate_limited", error=str(exc), rows_synced=0
                        )
                        rate_limited = True
                        break
                    except Exception as exc:
                        logger.warning(
                            "Allocation backfill failed (%s %s..%s): %s",
                            ft,
                            chunk_start,
                            chunk_end,
                            exc,
                        )
                        db.sync_state_upsert(
                            "allocations", ft, status="error", error=str(exc), rows_synced=0
                        )
                        break

                    chunks_fetched += 1
                    entries, _, _ = _extract_allocation_entries(alloc_map)
                    streak_key = ("allocations", ft)
                    if entries:
                        self._empty_chunk_streaks[streak_key] = 0
                        written = db.allocation_cache_set_bulk(entries)
                        alloc_rows_total += written
                        db.sync_state_upsert(
                            "allocations",
                            ft,
                            earliest_date=chunk_start.isoformat(),
                            status="ok",
                            rows_synced=written,
                        )
                    else:
                        streak = self._empty_chunk_streaks.get(streak_key, 0) + 1
                        self._empty_chunk_streaks[streak_key] = streak
                        if streak >= max_empty:
                            logger.info(
                                "Early-stop allocation backfill for %s after %d consecutive empty chunks",
                                ft,
                                streak,
                            )
                            db.sync_state_upsert(
                                "allocations",
                                ft,
                                earliest_date=target_earliest.isoformat(),
                                status="complete",
                                rows_synced=0,
                            )
                            early_stopped.append(f"allocations:{ft}")
                            break
                        db.sync_state_upsert(
                            "allocations",
                            ft,
                            earliest_date=chunk_start.isoformat(),
                            status="ok",
                            rows_synced=0,
                        )
                    cur_earliest = chunk_start

        has_more = False
        for ft in fund_types:
            p_st = db.sync_state_get("prices", ft)
            if p_st is not None and p_st["earliest_date"] and p_st.get("last_status") != "complete":
                if date.fromisoformat(p_st["earliest_date"]) > target_earliest:
                    has_more = True
                    break
            if alloc_backfill_enabled:
                a_st = db.sync_state_get("allocations", ft)
                if (
                    a_st is not None
                    and a_st["earliest_date"]
                    and a_st.get("last_status") != "complete"
                    and date.fromisoformat(a_st["earliest_date"]) > target_earliest
                ):
                    has_more = True
                    break

        return {
            "chunks_fetched": chunks_fetched,
            "rows_synced": rows_total,
            "allocation_rows_synced": alloc_rows_total,
            "early_stopped": early_stopped,
            "target_earliest": target_earliest.isoformat(),
            "has_more": has_more,
            "yielded_to_high": yielded_to_high,
            "rate_limited": rate_limited,
        }

    # ------------------------------------------------------------------
    # Observability
    # ------------------------------------------------------------------

    def status(self, *, today: date | None = None) -> dict[str, Any]:
        """Return sync engine runtime state and per-fund-type warehouse coverage."""
        eff_today = today or date.today()
        target_latest = to_business_day(eff_today)
        target_earliest = to_business_day(
            eff_today - timedelta(days=int(self.engine.cfg.sync_backfill_days))
        )
        target_span = max(1, (target_latest - target_earliest).days)

        coverage: dict[str, dict[str, Any]] = {}
        for ft in [t.strip().upper() for t in self.engine.cfg.sync_fund_types]:
            st = db.sync_state_get("prices", ft)
            earliest_str = st["earliest_date"] if st else None
            latest_str = st["latest_date"] if st else None

            if earliest_str and latest_str:
                e_dt = date.fromisoformat(earliest_str)
                l_dt = date.fromisoformat(latest_str)
                covered = max(0, (min(l_dt, target_latest) - max(e_dt, target_earliest)).days)
                progress = round(min(100.0, (covered / target_span) * 100.0), 1)
                is_tail_fresh = l_dt >= target_latest
                is_backfill_complete = (
                    e_dt <= target_earliest or st.get("last_status") == "complete"
                )
            else:
                progress = 0.0
                is_tail_fresh = False
                is_backfill_complete = False

            a_st = db.sync_state_get("allocations", ft)
            a_earliest_str = a_st["earliest_date"] if a_st else None
            a_latest_str = a_st["latest_date"] if a_st else None
            if a_earliest_str and a_latest_str:
                ae_dt = date.fromisoformat(a_earliest_str)
                al_dt = date.fromisoformat(a_latest_str)
                a_covered = max(0, (min(al_dt, target_latest) - max(ae_dt, target_earliest)).days)
                a_progress = round(min(100.0, (a_covered / target_span) * 100.0), 1)
                a_complete = ae_dt <= target_earliest or a_st.get("last_status") == "complete"
            else:
                a_progress = 0.0
                a_complete = False

            coverage[ft] = {
                "earliest_date": earliest_str,
                "latest_date": latest_str,
                "target_earliest": target_earliest.isoformat(),
                "target_latest": target_latest.isoformat(),
                "backfill_progress_pct": progress,
                "is_tail_fresh": is_tail_fresh,
                "is_backfill_complete": is_backfill_complete,
                "rows_synced": st["rows_synced"] if st else 0,
                "last_status": st["last_status"] if st else None,
                "allocations_earliest_date": a_earliest_str,
                "allocations_latest_date": a_latest_str,
                "allocations_backfill_progress_pct": a_progress,
                "is_allocations_backfill_complete": a_complete,
            }

        with self._state_lock:
            phase = self._current_phase
            scope = self._current_scope
            cycles = self._cycles_completed
            started = self._last_cycle_started_at
            finished = self._last_cycle_finished_at
            last_err = self._last_error
            running = self._thread is not None and self._thread.is_alive()

        return {
            "running": running,
            "sync_enabled": self.engine.cfg.sync_enabled,
            "current_phase": phase,
            "current_scope": scope,
            "cycles_completed": cycles,
            "last_cycle_started_at": started,
            "last_cycle_finished_at": finished,
            "last_error": last_err,
            "coverage": coverage,
            "datasets": db.sync_state_list(),
            "watchlist": db.watchlist_list(),
            "rate_limiters": {
                "tefas": self.engine.tefas_limiter.status(),
                "kap": self.engine.kap_limiter.status(),
            },
        }
