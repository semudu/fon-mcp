"""Tests for admin tools, TEFAS fallback utilities, and background warmup."""

from __future__ import annotations

import threading
import time
from datetime import date
from unittest.mock import MagicMock, patch

import pytest

from fon_mcp import _db as db
from fon_mcp import warmup
from fon_mcp._tefas_utils import fetch_with_fallback, prev_business_day, to_business_day
from fon_mcp.tools import admin


@pytest.fixture
def tools(mcp):
    admin.register(mcp)
    return mcp.tools


class TestAdminTools:
    def test_get_cache_status_returns_tables_and_db_file(self, tools):
        status = tools["get_cache_status"]()
        assert "price_cache" in status
        assert "price_fetch_ranges" in status
        assert "fund_catalog" in status
        assert "document_cache" in status
        assert "db_file" in status

    def test_refresh_fund_purges_and_refetches(self, tools):
        db.price_cache_set(
            "AAK",
            [
                {
                    "date": "2024-01-02",
                    "price": 1.0,
                    "portfolio_size": 1e8,
                    "share_count": 1e7,
                    "person_count": 10,
                }
            ],
            fund_type="YAT",
        )

        ov = MagicMock()
        ov.title = "AAK Fonu"
        ov.price = 12.0
        ov.daily_return = 0.5
        ov.market_cap = 2e9
        ov.shares = 1e8
        ov.number_of_investors = 500
        ov.market_share = 0.01
        ov.category = "Karma"
        ov.category_rank = 1
        ov.category_fund_count = 10

        mock_ov = MagicMock()
        mock_ov.__enter__ = MagicMock(return_value=mock_ov)
        mock_ov.__exit__ = MagicMock(return_value=False)
        mock_ov.fetch_overview.return_value = ov

        h = MagicMock()
        h.date = date(2025, 1, 2)
        h.price = 12.0
        h.market_cap = 2e9
        h.number_of_shares = 1e8
        h.number_of_investors = 500

        fund = MagicMock()
        fund.history = [h]

        with (
            patch("fon_mcp.tools.admin.Tefas", return_value=mock_ov),
            patch("fon_mcp.tools.admin.fetch_with_fallback", return_value={"AAK": fund}),
        ):
            result = tools["refresh_fund"]("aak", price_history_days=30)

        assert result["fund_code"] == "AAK"
        assert result["purged"] is True
        assert result["snapshot_refreshed"] is True
        assert result["price_days_fetched"] == 1


class TestTefasUtils:
    def test_to_business_day_weekend(self):
        # 2025-01-04 Sat, 2025-01-05 Sun -> 2025-01-03 Fri
        assert to_business_day(date(2025, 1, 4)) == date(2025, 1, 3)
        assert to_business_day(date(2025, 1, 5)) == date(2025, 1, 3)
        assert to_business_day(date(2025, 1, 6)) == date(2025, 1, 6)

    def test_prev_business_day_from_monday(self):
        assert prev_business_day(date(2025, 1, 6)) == date(2025, 1, 3)
        assert prev_business_day(date(2025, 1, 7)) == date(2025, 1, 6)

    def test_fetch_with_fallback_rolls_back_on_zero_price(self):
        zero_h = MagicMock()
        zero_h.price = 0.0
        zero_fund = MagicMock()
        zero_fund.history = [zero_h]

        valid_h = MagicMock()
        valid_h.price = 15.5
        valid_fund = MagicMock()
        valid_fund.history = [valid_h]

        mock_tefas = MagicMock()
        mock_tefas.__enter__ = MagicMock(return_value=mock_tefas)
        mock_tefas.__exit__ = MagicMock(return_value=False)
        mock_tefas.fetch.side_effect = [{"AAK": zero_fund}, {"AAK": valid_fund}]

        with patch("fon_mcp._tefas_utils.Tefas", return_value=mock_tefas):
            result = fetch_with_fallback("AAK", date(2025, 1, 1), date(2025, 1, 3))

        assert result["AAK"].history[-1].price == 15.5
        assert mock_tefas.fetch.call_count == 2

    def test_fetch_with_fallback_stops_immediately_on_empty_long_range(self):
        mock_tefas = MagicMock()
        mock_tefas.__enter__ = MagicMock(return_value=mock_tefas)
        mock_tefas.__exit__ = MagicMock(return_value=False)
        mock_tefas.fetch.return_value = {}

        with patch("fon_mcp._tefas_utils.Tefas", return_value=mock_tefas):
            result = fetch_with_fallback("ZZZ99", date(2025, 1, 1), date(2025, 12, 31))

        assert result == {}
        assert mock_tefas.fetch.call_count == 1

    def test_fetch_with_fallback_skips_refetch_when_long_range_has_valid_history(self):
        valid_h = MagicMock()
        valid_h.price = 12.0
        zero_h = MagicMock()
        zero_h.price = 0.0
        fund = MagicMock()
        fund.history = [valid_h, zero_h]

        mock_tefas = MagicMock()
        mock_tefas.__enter__ = MagicMock(return_value=mock_tefas)
        mock_tefas.__exit__ = MagicMock(return_value=False)
        mock_tefas.fetch.return_value = {"AFT": fund}

        with patch("fon_mcp._tefas_utils.Tefas", return_value=mock_tefas):
            result = fetch_with_fallback("AFT", date(2025, 1, 1), date(2025, 1, 31))

        assert "AFT" in result
        assert mock_tefas.fetch.call_count == 1


class TestWarmupBackground:
    def test_run_in_background_does_not_block(self, test_settings):
        entered = threading.Event()
        release = threading.Event()

        def slow_run(cfg):
            entered.set()
            release.wait(timeout=2.0)

        with patch("fon_mcp.warmup.run", side_effect=slow_run):
            t0 = time.monotonic()
            thread = warmup.run_in_background(test_settings)
            elapsed = time.monotonic() - t0
            assert elapsed < 0.5
            assert entered.wait(timeout=1.0)
            release.set()
            thread.join(timeout=2.0)
            assert not thread.is_alive()
