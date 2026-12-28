"""Tests for PriorityRateLimiter, Singleflight, FonEngine, and v2 DuckDB tables."""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from kap_client import RateLimitError as KapRateLimitError
from tefas_client import RateLimitError as TefasRateLimitError

from fon_mcp import _db as db
from fon_mcp._engine import FonEngine
from fon_mcp._rate_limit import Priority, PriorityRateLimiter, Singleflight


class _FakeClock:
    def __init__(self, start: float = 0.0) -> None:
        self._now = start
        self._lock = threading.Lock()

    def __call__(self) -> float:
        with self._lock:
            return self._now

    def advance(self, seconds: float) -> None:
        with self._lock:
            self._now += seconds


# ---------------------------------------------------------------------------
# PriorityRateLimiter
# ---------------------------------------------------------------------------


def test_rate_limiter_high_priority_jumps_ahead_of_low() -> None:
    limiter = PriorityRateLimiter("test", min_interval=0.05)
    order: list[str] = []
    order_lock = threading.Lock()

    # Hold the first slot so subsequent LOW and HIGH waiters queue behind it
    assert limiter.acquire(Priority.HIGH) is True

    def worker(label: str, prio: Priority) -> None:
        assert limiter.acquire(prio) is True
        with order_lock:
            order.append(label)

    t_low = threading.Thread(target=worker, args=("low", Priority.LOW))
    t_low.start()
    time.sleep(0.01)

    t_high = threading.Thread(target=worker, args=("high", Priority.HIGH))
    t_high.start()
    t_low.join(timeout=2.0)
    t_high.join(timeout=2.0)

    assert order == ["high", "low"]


def test_rate_limiter_enforces_min_interval() -> None:
    limiter = PriorityRateLimiter("test", min_interval=0.05)
    t0 = time.monotonic()
    assert limiter.acquire(Priority.HIGH) is True
    assert limiter.acquire(Priority.HIGH) is True
    elapsed = time.monotonic() - t0
    assert elapsed >= 0.04


def test_rate_limiter_cooldown_and_status() -> None:
    clock = _FakeClock(10.0)
    limiter = PriorityRateLimiter("tefas", min_interval=0.0, clock=clock)
    limiter.cooldown(5.0)
    st = limiter.status()
    assert st["name"] == "tefas"
    assert st["total_rate_limits"] == 1
    assert st["cooldown_remaining_s"] == 5.0
    assert limiter.acquire(Priority.HIGH, timeout=0.01) is False
    clock.advance(5.0)
    assert limiter.acquire(Priority.HIGH, timeout=0.1) is True


def test_rate_limiter_stop_event_cancels_waiter() -> None:
    limiter = PriorityRateLimiter("test", min_interval=10.0)
    stop = threading.Event()
    assert limiter.acquire(Priority.HIGH) is True

    result_box: list[bool] = []

    def low_worker() -> None:
        result_box.append(limiter.acquire(Priority.LOW, stop_event=stop))

    t = threading.Thread(target=low_worker)
    t.start()
    time.sleep(0.02)
    stop.set()
    t.join(timeout=1.0)

    assert result_box == [False]


# ---------------------------------------------------------------------------
# Singleflight
# ---------------------------------------------------------------------------


def test_singleflight_coalesces_concurrent_calls() -> None:
    sf = Singleflight()
    calls = 0
    calls_lock = threading.Lock()
    barrier = threading.Barrier(4)

    def expensive() -> str:
        nonlocal calls
        with calls_lock:
            calls += 1
        time.sleep(0.05)
        return "shared-value"

    def run_one(_: int) -> str:
        barrier.wait()
        return sf.do("key-1", expensive)

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(run_one, range(4)))

    assert calls == 1
    assert results == ["shared-value"] * 4
    assert sf.in_flight_count() == 0


def test_singleflight_propagates_error_and_clears_key() -> None:
    sf = Singleflight()
    attempts = 0
    barrier = threading.Barrier(2)

    def flaky() -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            time.sleep(0.03)
            raise ValueError("boom")
        return "recovered"

    def run_fail(_: int) -> str:
        barrier.wait()
        return sf.do("err-key", flaky)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futs = [pool.submit(run_fail, i) for i in range(2)]
        for f in futs:
            with pytest.raises(ValueError, match="boom"):
                f.result()

    assert attempts == 1
    assert sf.in_flight_count() == 0
    assert sf.do("err-key", flaky) == "recovered"
    assert attempts == 2


# ---------------------------------------------------------------------------
# DuckDB v2 tables: sync_state, watchlist, bulk allocation
# ---------------------------------------------------------------------------


def test_sync_state_upsert_merges_bounds_and_accumulates_rows() -> None:
    db.sync_state_upsert(
        "prices",
        "YAT",
        earliest_date="2026-03-01",
        latest_date="2026-03-10",
        status="ok",
        rows_synced=100,
    )
    db.sync_state_upsert(
        "prices",
        "YAT",
        earliest_date="2026-02-01",
        latest_date="2026-03-05",
        status="ok",
        rows_synced=250,
    )
    db.sync_state_upsert(
        "prices",
        "YAT",
        latest_date="2026-03-20",
        status="partial",
        error="timeout",
        rows_synced=10,
    )

    row = db.sync_state_get("prices", "YAT")
    assert row is not None
    assert row["earliest_date"] == "2026-02-01"
    assert row["latest_date"] == "2026-03-20"
    assert row["last_status"] == "partial"
    assert row["last_error"] == "timeout"
    assert row["rows_synced"] == 360
    assert len(db.sync_state_list()) == 1


def test_watchlist_crud() -> None:
    assert db.watchlist_list() == []
    added = db.watchlist_add("aak", priority=2, notes="Çekirdek")
    db.watchlist_add("AFA", priority=1)
    assert added["fund_code"] == "AAK"

    items = db.watchlist_list()
    assert [i["fund_code"] for i in items] == ["AAK", "AFA"]
    assert db.watchlist_remove("aak") is True
    assert db.watchlist_remove("aak") is False
    assert [i["fund_code"] for i in db.watchlist_list()] == ["AFA"]


def test_allocation_cache_bulk_and_latest() -> None:
    count = db.allocation_cache_set_bulk(
        [
            ("aak", "2026-03-10", {"assets": {"HS": 80.0}, "asset_names": {"HS": "Hisse"}}),
            ("AAK", "2026-03-12", {"assets": {"HS": 82.0}, "asset_names": {"HS": "Hisse"}}),
            ("AFA", "2026-03-12", {"assets": {"AS": 90.0}, "asset_names": {"AS": "Yabancı"}}),
        ]
    )
    assert count == 3
    latest = db.allocation_cache_latest("aak", ttl_seconds=3600)
    assert latest is not None
    dt, payload = latest
    assert dt == "2026-03-12"
    assert payload["assets"]["HS"] == 82.0


def test_batched_bulk_upserts_across_multiple_batches() -> None:
    rows = [
        (f"F{i:04d}", "2026-03-12", 10.0 + i * 0.01, 1000.0, 100.0, 50, "YAT") for i in range(650)
    ]
    db.price_cache_set_bulk(rows, start_date="2026-03-12", end_date="2026-03-12", fund_type="YAT")
    st = db.cache_status()
    assert st["price_cache"]["rows"] == 650
    assert st["price_fetch_ranges"]["rows"] == 650


# ---------------------------------------------------------------------------
# FonEngine
# ---------------------------------------------------------------------------


def test_engine_call_tefas_cooldown_and_priority_retry(test_settings) -> None:
    engine = FonEngine(test_settings)
    attempts = 0

    class _FakeTefas:
        def __init__(self, **kwargs) -> None:
            self._before = kwargs["before_request"]

        def __enter__(self):
            return self

        def __exit__(self, *args) -> None:
            return None

        def run(self) -> str:
            nonlocal attempts
            self._before()
            attempts += 1
            if attempts == 1:
                raise TefasRateLimitError(retry_after=0.01)
            return "ok"

    res = engine.call_tefas(lambda c: c.run(), client_cls=_FakeTefas, priority=Priority.HIGH)
    assert res == "ok"
    assert attempts == 2
    assert engine.tefas_limiter.status()["total_rate_limits"] == 1

    # LOW priority must NOT retry on 429
    attempts = 0
    with pytest.raises(TefasRateLimitError):
        engine.call_tefas(lambda c: c.run(), client_cls=_FakeTefas, priority=Priority.LOW)
    assert attempts == 1


def test_engine_call_kap_cooldown_and_status(test_settings) -> None:
    engine = FonEngine(test_settings)

    class _FakeKap:
        def __init__(self, **kwargs) -> None:
            self._before = kwargs["before_request"]

        def __enter__(self):
            return self

        def __exit__(self, *args) -> None:
            return None

        def boom(self) -> None:
            self._before()
            raise KapRateLimitError(retry_after=0.0)

    with pytest.raises(KapRateLimitError):
        engine.call_kap(lambda c: c.boom(), client_cls=_FakeKap, priority=Priority.LOW)

    st = engine.status()
    assert "db" in st
    assert "rate_limiters" in st
    assert st["rate_limiters"]["kap"]["total_rate_limits"] == 1
    assert "sync_state" in st
    assert "watchlist_count" in st
    assert "sync_state" in st["db"]
    assert "watchlist" in st["db"]
