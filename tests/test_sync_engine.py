"""Tests for SyncEngine, sync/watchlist MCP tools, and fon://sync/status resource."""

from __future__ import annotations

import json
import threading
from datetime import date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import patch

from kap_client import RateLimitError as KapRateLimitError
from tefas_client import RateLimitError as TefasRateLimitError

from fon_mcp import _db as db
from fon_mcp import server
from fon_mcp._engine import FonEngine, set_engine
from fon_mcp._rate_limit import Priority
from fon_mcp._settings import Settings
from fon_mcp._sync import SyncEngine
from fon_mcp.tools import admin


def _make_cfg(tmp_path, **overrides) -> Settings:
    base = {
        "db_file": str(tmp_path / "sync.duckdb"),
        "attachments_dir": str(tmp_path / "attachments"),
        "tefas_min_interval_seconds": 0.0,
        "kap_min_interval_seconds": 0.0,
        "sync_enabled": True,
        "sync_heartbeat_seconds": 60,
        "sync_fund_types": ["YAT"],
        "sync_backfill_days": 30,
        "sync_bulk_chunk_days": 10,
        "cache_ttl_disclosure": 3600,
    }
    base.update(overrides)
    return Settings(**base)


def _make_fake_fund(code: str, title: str, days: list[date], price_start: float = 10.0):
    history = [
        SimpleNamespace(
            date=d,
            price=price_start + i * 0.1,
            market_cap=1_000_000.0 + i * 1000.0,
            number_of_shares=100_000.0,
            number_of_investors=500 + i,
        )
        for i, d in enumerate(days)
    ]
    return SimpleNamespace(code=code, title=title, history=history)


def _make_fake_alloc(d: date, pct: float = 80.0):
    return SimpleNamespace(
        date=d,
        assets={"HS": pct, "R": round(100.0 - pct, 2)},
        asset_names={"HS": "Hisse", "R": "Repo"},
    )


def _make_fake_disclosure(index: int, code: str, dt: datetime, subject: str = "Portföy Raporu"):
    return SimpleNamespace(
        index=index,
        fund_code=code,
        company_name="Ak Portföy",
        subject=subject,
        summary="Aylık portföy dağılım bildirimi",
        publish_datetime=dt,
        url=f"https://www.kap.org.tr/tr/Bildirim/{index}",
    )


def _fake_tefas_cls(fetch_fn, alloc_fn=None):
    class _FakeTefas:
        def __init__(self, **kwargs) -> None:
            self._before = kwargs.get("before_request")

        def __enter__(self):
            return self

        def __exit__(self, *args) -> None:
            return None

        def fetch(self, *args, **kwargs):
            if self._before:
                self._before()
            return fetch_fn(*args, **kwargs)

        def fetch_allocations(self, *args, **kwargs):
            if self._before:
                self._before()
            if alloc_fn is None:
                return {}
            return alloc_fn(*args, **kwargs)

    return _FakeTefas


def _fake_kap_cls(disc_fn, funds_fn=None):
    class _FakeKap:
        def __init__(self, **kwargs) -> None:
            self._before = kwargs.get("before_request")

        def __enter__(self):
            return self

        def __exit__(self, *args) -> None:
            return None

        def fetch_fund_disclosures(self, **kwargs):
            if self._before:
                self._before()
            return disc_fn(**kwargs)

        def fetch_funds(self, group, **kwargs):
            if self._before:
                self._before()
            return funds_fn(group) if funds_fn else []

    return _FakeKap


# ---------------------------------------------------------------------------
# Tail catch-up & idempotency
# ---------------------------------------------------------------------------


def test_fresh_tail_catchup_populates_prices_allocations_and_catalog(tmp_path) -> None:
    cfg = _make_cfg(tmp_path)
    engine = FonEngine(cfg)
    today = date(2026, 3, 20)  # Friday

    fetch_calls: list[tuple] = []
    alloc_calls: list[tuple] = []

    def fake_fetch(*args, start_date, end_date, fund_type=None, **kwargs):
        fetch_calls.append((start_date, end_date, fund_type))
        return {
            "AAK": _make_fake_fund("AAK", "Ata Portföy Fonu", [date(2026, 3, 19), today]),
            "AFA": _make_fake_fund("AFA", "Ak Portföy Fonu", [today], price_start=20.0),
        }

    def fake_alloc(*args, start_date, end_date, fund_type=None, **kwargs):
        alloc_calls.append((start_date, end_date, fund_type))
        return {
            "AAK": [_make_fake_alloc(today, 75.0)],
            "AFA": [_make_fake_alloc(today, 90.0)],
        }

    sync = SyncEngine(engine, tefas_cls=_fake_tefas_cls(fake_fetch, fake_alloc))
    res = sync.run_once(mode="tail", today=today)

    assert res["rate_limited"] is False
    assert res["tail"]["price_rows"] == 3
    assert res["tail"]["allocation_rows"] == 2
    assert len(fetch_calls) == 1
    assert len(alloc_calls) == 1

    st_p = db.sync_state_get("prices", "YAT")
    st_a = db.sync_state_get("allocations", "YAT")
    assert st_p is not None and st_p["latest_date"] == "2026-03-20"
    assert st_a is not None and st_a["latest_date"] == "2026-03-20"

    catalog = db.fund_catalog_get("YAT", ttl_seconds=3600)
    assert catalog is not None and {c["fund_code"] for c in catalog} == {"AAK", "AFA"}

    # Already up to date -> second tail run skips upstream completely
    fetch_calls.clear()
    alloc_calls.clear()
    res2 = sync.run_once(mode="tail", today=today)
    assert res2["tail"]["skipped_types"] == ["YAT"]
    assert fetch_calls == []
    assert alloc_calls == []


def test_offline_catchup_advances_latest_preserving_earliest(tmp_path) -> None:
    cfg = _make_cfg(tmp_path, sync_bulk_chunk_days=10)
    engine = FonEngine(cfg)
    today = date(2026, 3, 20)

    db.sync_state_upsert(
        "prices",
        "YAT",
        earliest_date="2026-02-20",
        latest_date="2026-03-06",
        status="ok",
        rows_synced=50,
    )
    db.sync_state_upsert(
        "allocations",
        "YAT",
        earliest_date="2026-03-06",
        latest_date="2026-03-06",
        status="ok",
        rows_synced=10,
    )

    ranges: list[tuple[date, date]] = []

    def fake_fetch(*args, start_date, end_date, **kwargs):
        ranges.append((start_date, end_date))
        return {"AAK": _make_fake_fund("AAK", "AAK", [end_date])}

    sync = SyncEngine(engine, tefas_cls=_fake_tefas_cls(fake_fetch))
    sync.run_once(mode="tail", today=today)

    assert ranges == [
        (date(2026, 3, 7), date(2026, 3, 16)),
        (date(2026, 3, 17), date(2026, 3, 20)),
    ]
    st = db.sync_state_get("prices", "YAT")
    assert st is not None
    assert st["earliest_date"] == "2026-02-20"
    assert st["latest_date"] == "2026-03-20"


# ---------------------------------------------------------------------------
# Backfill resumability, 429 resilience, and HIGH-priority preemption
# ---------------------------------------------------------------------------


def test_backfill_chunks_resumes_and_completes(tmp_path) -> None:
    cfg = _make_cfg(tmp_path, sync_backfill_days=30, sync_bulk_chunk_days=10)
    engine = FonEngine(cfg)
    today = date(2026, 3, 20)

    db.sync_state_upsert(
        "prices",
        "YAT",
        earliest_date="2026-03-11",
        latest_date="2026-03-20",
        status="ok",
        rows_synced=10,
    )

    calls: list[tuple[date, date]] = []

    def fake_fetch(*args, start_date, end_date, **kwargs):
        calls.append((start_date, end_date))
        return {"AAK": _make_fake_fund("AAK", "AAK", [start_date, end_date])}

    sync = SyncEngine(engine, tefas_cls=_fake_tefas_cls(fake_fetch))

    # Cycle 1: fetch 1 chunk only
    r1 = sync.run_once(mode="backfill", max_backfill_chunks=1, today=today)
    assert r1["backfill"]["chunks_fetched"] == 1
    assert r1["backfill_has_more"] is True
    assert calls == [(date(2026, 3, 1), date(2026, 3, 10))]
    assert db.sync_state_get("prices", "YAT")["earliest_date"] == "2026-03-01"

    # Cycle 2: resume from 2026-02-28 down to target_earliest (2026-02-18)
    r2 = sync.run_once(mode="backfill", today=today)
    assert r2["backfill_has_more"] is False
    assert calls[1:] == [
        (date(2026, 2, 19), date(2026, 2, 28)),
        (date(2026, 2, 18), date(2026, 2, 18)),
    ]

    st = sync.status(today=today)["coverage"]["YAT"]
    assert st["is_tail_fresh"] is True
    assert st["is_backfill_complete"] is True
    assert st["backfill_progress_pct"] == 100.0


def test_backfill_handles_rate_limit_preserving_progress(tmp_path) -> None:
    cfg = _make_cfg(tmp_path, sync_backfill_days=30, sync_bulk_chunk_days=10)
    engine = FonEngine(cfg)
    today = date(2026, 3, 20)

    db.sync_state_upsert(
        "prices",
        "YAT",
        earliest_date="2026-03-11",
        latest_date="2026-03-20",
        status="ok",
        rows_synced=10,
    )

    attempt = 0

    def fake_fetch(*args, start_date, end_date, **kwargs):
        nonlocal attempt
        attempt += 1
        if attempt == 2:
            raise TefasRateLimitError(retry_after=0.01)
        return {"AAK": _make_fake_fund("AAK", "AAK", [start_date])}

    sync = SyncEngine(engine, tefas_cls=_fake_tefas_cls(fake_fetch))
    res = sync.run_once(mode="backfill", today=today)

    assert res["rate_limited"] is True
    assert res["backfill"]["chunks_fetched"] == 1
    assert engine.tefas_limiter.status()["total_rate_limits"] == 1
    st = db.sync_state_get("prices", "YAT")
    assert st["earliest_date"] == "2026-03-01"
    assert st["last_status"] == "rate_limited"


def test_backfill_yields_to_high_priority_waiter(tmp_path) -> None:
    cfg = _make_cfg(tmp_path, sync_backfill_days=30, sync_bulk_chunk_days=10)
    engine = FonEngine(cfg)
    today = date(2026, 3, 20)
    db.sync_state_upsert(
        "prices",
        "YAT",
        earliest_date="2026-03-11",
        latest_date="2026-03-20",
        status="ok",
        rows_synced=10,
    )

    called = False

    def fake_fetch(*args, **kwargs):
        nonlocal called
        called = True
        return {}

    sync = SyncEngine(engine, tefas_cls=_fake_tefas_cls(fake_fetch))
    with patch.object(engine.tefas_limiter, "has_high_priority_waiters", return_value=True):
        res = sync.run_once(mode="backfill", today=today)

    assert called is False
    assert res["backfill"]["yielded_to_high"] is True
    assert res["backfill"]["chunks_fetched"] == 0


# ---------------------------------------------------------------------------
# Watchlist deep sync & admin MCP tools / resource
# ---------------------------------------------------------------------------


def test_watchlist_deep_sync_allocations_and_kap(tmp_path) -> None:
    cfg = _make_cfg(tmp_path)
    engine = FonEngine(cfg)
    today = date(2026, 3, 20)

    db.watchlist_add("AFA", priority=2, notes="Takip")
    db.cache_set(
        "fund_list_cache",
        "cache_key",
        "kap_funds:YF:active",
        [
            {
                "oid": "123",
                "code": "AFA",
                "title": "Ak Portföy",
                "fund_type": "YF",
                "is_active": True,
            }
        ],
    )

    def fake_alloc(code, *, start_date, end_date, **kwargs):
        assert code == "AFA"
        return {
            "AFA": [
                _make_fake_alloc(today - timedelta(days=2), 85.0),
                _make_fake_alloc(today, 88.0),
            ]
        }

    def fake_disc(**kwargs):
        assert kwargs["fund_oids"] == ["123"]
        assert kwargs["fund_group"] == "YF"
        assert "fund_code" not in kwargs
        return [_make_fake_disclosure(5001, "AFA", datetime(2026, 3, 18, 10, 0))]

    sync = SyncEngine(
        engine,
        tefas_cls=_fake_tefas_cls(lambda *a, **kw: {}, fake_alloc),
        kap_cls=_fake_kap_cls(fake_disc),
    )
    res = sync.run_once(mode="watchlist", today=today)

    assert res["watchlist"]["funds"] == 1
    assert res["watchlist"]["allocation_rows"] == 2
    assert res["watchlist"]["disclosures"] == 1

    latest_alloc = db.allocation_cache_latest("AFA", ttl_seconds=3600)
    assert latest_alloc is not None and latest_alloc[1]["assets"]["HS"] == 88.0

    fts_hits = db.fts_search("portföy dağılım", "AFA", None, None, 10)
    assert len(fts_hits) == 1
    assert fts_hits[0]["index"] == 5001


def test_sync_and_watchlist_admin_tools_and_resource(mcp, tmp_path) -> None:
    cfg = _make_cfg(tmp_path)
    engine = FonEngine(cfg)
    engine._sync = SyncEngine(
        engine,
        tefas_cls=_fake_tefas_cls(
            lambda *a, **kw: {"AAK": _make_fake_fund("AAK", "AAK", [date.today()])},
            lambda *a, **kw: {"AAK": [_make_fake_alloc(date.today(), 70.0)]},
        ),
        kap_cls=_fake_kap_cls(lambda **kw: []),
    )
    set_engine(engine)

    admin.register(mcp)
    server._register_resources(mcp, cfg)

    assert "fon://sync/status" in mcp.resources
    res_payload = json.loads(mcp.resources["fon://sync/status"]())
    assert "coverage" in res_payload

    # manage_watchlist CRUD
    assert "error" in mcp.tools["manage_watchlist"]("invalid")
    assert "error" in mcp.tools["manage_watchlist"]("add")

    added = mcp.tools["manage_watchlist"]("add", fund_code="aak", priority=3, notes="Ana fon")
    assert added["item"]["fund_code"] == "AAK"
    listed = mcp.tools["manage_watchlist"]("list")
    assert listed["count"] == 1

    # trigger_sync invalid / tail / single fund
    assert "error" in mcp.tools["trigger_sync"](mode="nope")
    tail_res = mcp.tools["trigger_sync"](mode="tail")
    assert tail_res["tail"]["price_rows"] >= 1
    single_res = mcp.tools["trigger_sync"](fund_code="AAK")
    assert single_res["fund"]["fund_code"] == "AAK"

    status_res = mcp.tools["get_sync_status"]()
    assert status_res["cycles_completed"] == 2
    assert status_res["coverage"]["YAT"]["is_tail_fresh"] is True

    removed = mcp.tools["manage_watchlist"]("remove", fund_code="AAK")
    assert removed["removed"] is True
    assert removed["count"] == 0


def test_sync_engine_start_and_stop_lifecycle(tmp_path) -> None:
    cfg = _make_cfg(tmp_path, sync_enabled=True, sync_heartbeat_seconds=30)
    engine = FonEngine(cfg)
    ran = threading.Event()

    def fake_fetch(*args, **kwargs):
        ran.set()
        return {}

    sync = SyncEngine(engine, tefas_cls=_fake_tefas_cls(fake_fetch))
    assert sync.start() is True
    assert sync.is_running() is True
    assert sync.start() is False  # already running
    assert ran.wait(timeout=2.0) is True
    sync.stop(timeout=2.0)
    assert sync.is_running() is False
    assert engine.tefas_limiter.status()["total_requests"] >= 1
    assert Priority.LOW == 1


def test_backfill_early_stop_on_consecutive_empty_chunks(tmp_path) -> None:
    cfg = _make_cfg(
        tmp_path,
        sync_backfill_days=100,
        sync_bulk_chunk_days=10,
        sync_backfill_max_empty_chunks=2,
        sync_allocation_backfill_enabled=False,
    )
    engine = FonEngine(cfg)
    today = date(2026, 3, 20)
    db.sync_state_upsert(
        "prices",
        "YAT",
        earliest_date="2026-03-11",
        latest_date="2026-03-20",
        status="ok",
        rows_synced=10,
    )

    calls = 0

    def empty_fetch(*args, **kwargs):
        nonlocal calls
        calls += 1
        return {}

    sync = SyncEngine(engine, tefas_cls=_fake_tefas_cls(empty_fetch))
    res = sync.run_once(mode="backfill", today=today)

    assert calls == 2
    assert res["backfill"]["early_stopped"] == ["prices:YAT"]
    assert res["backfill_has_more"] is False
    st = db.sync_state_get("prices", "YAT")
    assert st["last_status"] == "complete"
    assert sync.status(today=today)["coverage"]["YAT"]["is_backfill_complete"] is True


def test_allocation_backfill_runs_after_price_backfill_completes(tmp_path) -> None:
    cfg = _make_cfg(
        tmp_path,
        sync_backfill_days=20,
        sync_bulk_chunk_days=10,
        sync_allocation_backfill_enabled=True,
    )
    engine = FonEngine(cfg)
    today = date(2026, 3, 20)
    # Price backfill already complete
    db.sync_state_upsert(
        "prices",
        "YAT",
        earliest_date="2026-02-28",
        latest_date="2026-03-20",
        status="complete",
        rows_synced=20,
    )
    # Allocation tail exists, older history missing
    db.sync_state_upsert(
        "allocations",
        "YAT",
        earliest_date="2026-03-11",
        latest_date="2026-03-20",
        status="ok",
        rows_synced=5,
    )

    alloc_calls: list[tuple[date, date]] = []

    def fake_alloc(*args, start_date, end_date, **kwargs):
        alloc_calls.append((start_date, end_date))
        return {"AAK": [_make_fake_alloc(start_date, 70.0)]}

    sync = SyncEngine(engine, tefas_cls=_fake_tefas_cls(lambda *a, **kw: {}, fake_alloc))
    res = sync.run_once(mode="backfill", today=today)

    assert res["backfill"]["allocation_rows_synced"] >= 2
    assert res["backfill_has_more"] is False
    assert len(alloc_calls) == 2
    cov = sync.status(today=today)["coverage"]["YAT"]
    assert cov["is_allocations_backfill_complete"] is True
    assert cov["allocations_backfill_progress_pct"] == 100.0


# ---------------------------------------------------------------------------
# Watchlist KAP sync: per-fund (OID) query
# ---------------------------------------------------------------------------


def _watch_funds_without_cached_oid(*codes: str) -> None:
    """Watch *codes*, cached as YF funds whose OID is unknown."""
    for code in codes:
        db.watchlist_add(code)
    db.cache_set(
        "fund_list_cache",
        "cache_key",
        "kap_funds:YF:active",
        [{"oid": "", "code": code} for code in codes],
    )


def _run_kap_sync(tmp_path, funds_fn):
    queries: list[dict] = []

    def fake_disc(**kwargs):
        queries.append(kwargs)
        return []

    sync = SyncEngine(
        FonEngine(_make_cfg(tmp_path)),
        tefas_cls=_fake_tefas_cls(lambda *a, **kw: {}),
        kap_cls=_fake_kap_cls(fake_disc, funds_fn),
    )
    res = sync.run_once(mode="watchlist", today=date(2026, 3, 20))
    return res, queries


def test_watchlist_kap_fetches_fund_list_once_per_group(tmp_path) -> None:
    _watch_funds_without_cached_oid("AFA", "THF")
    list_calls: list[str] = []

    def fake_funds(group):
        list_calls.append(group)
        return [SimpleNamespace(code="AFA", oid="oid-a"), SimpleNamespace(code="THF", oid="oid-t")]

    _, queries = _run_kap_sync(tmp_path, fake_funds)

    assert list_calls == ["YF"]
    assert sorted(q["fund_oids"][0] for q in queries) == ["oid-a", "oid-t"]
    assert all(q["fund_group"] == "YF" and "fund_code" not in q for q in queries)


def test_watchlist_kap_falls_back_when_oid_is_unknown(tmp_path) -> None:
    _watch_funds_without_cached_oid("AFA")

    _, queries = _run_kap_sync(tmp_path, lambda group: [])

    assert len(queries) == 1
    assert queries[0]["fund_code"] == "AFA"
    assert queries[0]["fund_group"] == "YF"
    assert "fund_oids" not in queries[0]


def test_watchlist_kap_falls_back_when_fund_list_fails(tmp_path) -> None:
    _watch_funds_without_cached_oid("AFA")

    def broken_funds(group):
        raise RuntimeError("connection reset")

    _, queries = _run_kap_sync(tmp_path, broken_funds)

    assert [q["fund_code"] for q in queries] == ["AFA"]


def test_watchlist_kap_stops_on_rate_limit_while_resolving_oid(tmp_path) -> None:
    _watch_funds_without_cached_oid("AFA")

    def limited_funds(group):
        raise KapRateLimitError(retry_after=0.01)

    res, queries = _run_kap_sync(tmp_path, limited_funds)

    assert res["rate_limited"] is True
    assert queries == []
