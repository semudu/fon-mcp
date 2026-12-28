"""Tests for analytics MCP tools — calculate_metrics, compare_funds, correlate_funds."""

from __future__ import annotations

from datetime import date, timedelta
from unittest.mock import MagicMock, patch

import pytest

from fon_mcp import _db as db
from fon_mcp.tools import analytics

# ---------------------------------------------------------------------------
# Module-level fixture: patch Tefas to prevent real HTTP calls.
# Tests that need actual prices should seed data via _seed_prices before calling tools.
# _ensure_prices will find the seeded data in cache and skip the Tefas call.
# For unknown funds (no cache, no seeded data), Tefas returns empty dict → no prices.
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def no_real_tefas():
    mock_instance = MagicMock()
    mock_instance.__enter__ = MagicMock(return_value=mock_instance)
    mock_instance.__exit__ = MagicMock(return_value=False)
    mock_instance.fetch.return_value = {}
    with patch("fon_mcp._tefas_utils.Tefas", return_value=mock_instance):
        yield


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _seed_prices(fund_code: str, start: str, prices: list[float]) -> None:
    """Insert a synthetic price series into price_cache starting from `start`."""
    start_dt = date.fromisoformat(start)
    rows = [
        {
            "date": (start_dt + timedelta(days=i)).isoformat(),
            "price": p,
            "portfolio_size": 1e9,
            "share_count": 1e8,
            "person_count": 1000,
        }
        for i, p in enumerate(prices)
    ]
    db.price_cache_set(fund_code, rows)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def tools(mcp):
    analytics.register(mcp)
    return mcp.tools


# ---------------------------------------------------------------------------
# Test: calculate_metrics happy path (rising prices)
# ---------------------------------------------------------------------------


class TestCalculateMetrics:
    def test_rising_prices_cagr_positive(self, tools):
        # 30 days of monotonically rising prices: 10.0 → ~13.0 (+30%)
        prices = [10.0 + i * 0.1 for i in range(30)]
        _seed_prices("AAK", "2024-01-01", prices)

        result = tools["calculate_metrics"]("AAK", "2024-01-01", "2024-01-30")

        assert "error" not in result
        assert result["cagr_pct"] > 0
        assert result["total_return_pct"] > 0
        assert result["trading_days"] == 30

    def test_falling_prices_max_drawdown_negative(self, tools):
        # 30 days of monotonically falling prices: 20.0 → 11.0
        prices = [20.0 - i * 0.3 for i in range(30)]
        _seed_prices("IPB", "2024-01-01", prices)

        result = tools["calculate_metrics"]("IPB", "2024-01-01", "2024-01-30")

        assert "error" not in result
        assert result["max_drawdown_pct"] < 0
        assert result["cagr_pct"] < 0

    def test_single_price_returns_error(self, tools):
        _seed_prices("TI2", "2024-01-01", [15.0])

        result = tools["calculate_metrics"]("TI2", "2024-01-01", "2024-01-01")

        assert "error" in result
        assert "Yetersiz veri" in result["error"]

    def test_returns_sharpe_ratio(self, tools):
        prices = [10.0 + i * 0.05 for i in range(30)]
        _seed_prices("AAK", "2024-01-01", prices)

        result = tools["calculate_metrics"]("AAK", "2024-01-01", "2024-01-30", risk_free_rate=0.0)

        # With zero risk-free rate and positive CAGR, Sharpe should be positive
        assert result.get("sharpe_ratio") is not None
        assert result["sharpe_ratio"] > 0

    def test_cache_hit_on_second_call(self, tools):
        prices = [10.0 + i * 0.1 for i in range(30)]
        _seed_prices("AAK", "2024-01-01", prices)

        r1 = tools["calculate_metrics"]("AAK", "2024-01-01", "2024-01-30")
        r2 = tools["calculate_metrics"]("AAK", "2024-01-01", "2024-01-30")

        assert r1["cagr_pct"] == r2["cagr_pct"]
        assert r2["source"] == "cache"

    def test_risk_free_rate_from_config(self, tools, test_settings):
        prices = [10.0 + i * 0.05 for i in range(30)]
        _seed_prices("AAK", "2024-01-01", prices)

        result = tools["calculate_metrics"]("AAK", "2024-01-01", "2024-01-30")

        assert result["risk_free_rate_used"] == test_settings.risk_free_rate


# ---------------------------------------------------------------------------
# Test: compare_funds
# ---------------------------------------------------------------------------


class TestCompareFunds:
    def test_two_funds_sorted_by_cagr(self, tools):
        # Fund A grows faster than fund B
        _seed_prices("AFAST", "2024-01-01", [10.0 + i * 0.2 for i in range(30)])
        _seed_prices("BSLOW", "2024-01-01", [10.0 + i * 0.05 for i in range(30)])

        result = tools["compare_funds"](["AFAST", "BSLOW"], "2024-01-01", "2024-01-30")

        comps = result["comparisons"]
        assert len(comps) == 2
        # Sorted descending by cagr_pct
        assert comps[0]["cagr_pct"] >= comps[1]["cagr_pct"]
        assert comps[0]["fund_code"] == "AFAST"

    def test_compare_with_missing_fund_has_error_entry(self, tools):
        _seed_prices("GOOD", "2024-01-01", [10.0 + i * 0.1 for i in range(10)])
        # NONE has no price data seeded

        result = tools["compare_funds"](["GOOD", "NOFUND"], "2024-01-01", "2024-01-10")

        codes = [c["fund_code"] for c in result["comparisons"]]
        assert "GOOD" in codes
        missing = next(c for c in result["comparisons"] if c["fund_code"] == "NOFUND")
        assert "error" in missing


# ---------------------------------------------------------------------------
# Test: correlate_funds
# ---------------------------------------------------------------------------


class TestCorrelateFunds:
    def test_identical_prices_correlation_is_one(self, tools):
        prices = [10.0 + i * 0.1 for i in range(30)]
        _seed_prices("FX", "2024-01-01", prices)
        _seed_prices("FY", "2024-01-01", prices)

        result = tools["correlate_funds"](["FX", "FY"], "2024-01-01", "2024-01-30")

        assert result["matrix"]["FX"]["FY"] == pytest.approx(1.0, abs=0.01)

    def test_opposite_price_series_correlation_is_minus_one(self, tools):
        # Zigzag returns: UP goes +1% on even days, -0.5% on odd; DN does the opposite
        up_prices, dn_prices = [10.0], [10.0]
        for i in range(1, 30):
            factor = 1.01 if i % 2 == 0 else 0.995
            up_prices.append(up_prices[-1] * factor)
            dn_prices.append(dn_prices[-1] * (1 / factor))  # inverse

        _seed_prices("UP", "2024-01-01", up_prices)
        _seed_prices("DN", "2024-01-01", dn_prices)

        result = tools["correlate_funds"](["UP", "DN"], "2024-01-01", "2024-01-30")

        corr = result["matrix"]["UP"]["DN"]
        assert corr is not None
        assert corr < -0.9

    def test_diagonal_is_always_one(self, tools):
        prices = [10.0 + i * 0.1 for i in range(20)]
        _seed_prices("FA", "2024-01-01", prices)
        _seed_prices("FB", "2024-01-01", [p * 1.1 for p in prices])

        result = tools["correlate_funds"](["FA", "FB"], "2024-01-01", "2024-01-20")

        assert result["matrix"]["FA"]["FA"] == 1.0
        assert result["matrix"]["FB"]["FB"] == 1.0

    def test_no_data_returns_empty_matrix(self, tools):
        result = tools["correlate_funds"](["NONE1", "NONE2"], "2024-01-01", "2024-01-30")
        assert result["matrix"] == {}


# ---------------------------------------------------------------------------
# Test: composite metrics_cache + fund_type isolation + investor flows
# ---------------------------------------------------------------------------


def _seed_typed_prices(
    fund_code: str,
    start: str,
    prices: list[float],
    fund_type: str,
    investors: list[int] | None = None,
) -> None:
    start_dt = date.fromisoformat(start)
    rows = [
        {
            "date": (start_dt + timedelta(days=i)).isoformat(),
            "price": p,
            "portfolio_size": 1e9 + i * 1e7,
            "share_count": 1e8,
            "person_count": investors[i] if investors else 1000 + i * 10,
        }
        for i, p in enumerate(prices)
    ]
    db.price_cache_set(fund_code, rows, fund_type=fund_type)


class TestMetricsCacheCompositeKey:
    def test_different_risk_free_rate_recomputes(self, tools):
        # Slightly varying daily returns so volatility > 0 and Sharpe is defined
        prices = [10.0]
        for i in range(1, 30):
            prices.append(prices[-1] * (1.004 if i % 2 == 0 else 0.999))
        _seed_prices("AAK", "2024-01-01", prices)

        r1 = tools["calculate_metrics"]("AAK", "2024-01-01", "2024-01-30", risk_free_rate=0.10)
        r2 = tools["calculate_metrics"]("AAK", "2024-01-01", "2024-01-30", risk_free_rate=0.50)

        assert r1["source"] == "api"
        assert r2["source"] == "api"
        assert r1["risk_free_rate_used"] == 0.10
        assert r2["risk_free_rate_used"] == 0.50
        assert r1["sharpe_ratio"] is not None
        assert r2["sharpe_ratio"] is not None
        assert r1["sharpe_ratio"] != r2["sharpe_ratio"]


class TestRankAndInvestorFlow:
    def test_rank_funds_isolates_fund_type(self, tools):
        start = (date.today() - timedelta(days=40)).isoformat()
        prices = [10.0 + i * 0.1 for i in range(35)]
        _seed_typed_prices("YAT1", start, prices, fund_type="YAT")
        _seed_typed_prices("BYF1", start, prices, fund_type="BYF")

        result = tools["rank_funds"](fund_type="BYF", period_days=40)
        codes = [item["fund_code"] for item in result["ranked"]]
        assert codes == ["BYF1"]

    def test_rank_funds_skips_tefas_on_fresh_repeat(self, tools):
        start = (date.today() - timedelta(days=40)).isoformat()
        prices = [10.0 + i * 0.1 for i in range(35)]
        _seed_typed_prices("BYF2", start, prices, fund_type="BYF")

        with patch("fon_mcp.tools.analytics.fetch_with_fallback", return_value={}) as mock_fetch:
            r1 = tools["rank_funds"](fund_type="BYF", period_days=40)
            r2 = tools["rank_funds"](fund_type="BYF", period_days=40)

        assert len(r1["ranked"]) == 1
        assert len(r2["ranked"]) == 1
        assert mock_fetch.call_count == 1

    def test_analyze_investor_flow(self, tools):
        prices = [10.0 + i * 0.05 for i in range(10)]
        investors = [100 + i * 20 for i in range(10)]
        _seed_typed_prices("FLW", "2025-01-01", prices, fund_type="YAT", investors=investors)

        result = tools["analyze_investor_flow"]("FLW", "2025-01-01", "2025-01-10")
        assert result["investors"]["start"] == 100
        assert result["investors"]["end"] == 280
        assert result["investors"]["delta"] == 180
        assert result["investors"]["pct_change"] == 180.0

    def test_rank_by_investor_flow_isolates_fund_type(self, tools):
        start = (date.today() - timedelta(days=15)).isoformat()
        prices = [10.0 + i * 0.05 for i in range(10)]
        _seed_typed_prices(
            "YATFLW", start, prices, fund_type="YAT", investors=[100 + i * 50 for i in range(10)]
        )
        _seed_typed_prices(
            "EMKFLW", start, prices, fund_type="EMK", investors=[200 + i * 10 for i in range(10)]
        )

        result = tools["rank_by_investor_flow"](fund_type="EMK", period_days=20)
        codes = [item["fund_code"] for item in result["ranked"]]
        assert codes == ["EMKFLW"]


# ---------------------------------------------------------------------------
# Test: Phase 3 — extended risk metrics, summary, benchmark, portfolio
# ---------------------------------------------------------------------------


class TestExtendedRiskMetrics:
    def test_drawdown_recovery_and_sortino_calmar(self, tools):
        # V-shaped series: peaks at day 5 (12.0), drops to day 10 (9.0 = -25%), recovers at day 15 (12.5)
        prices = [
            10.0,
            10.5,
            11.0,
            11.2,
            11.5,
            12.0,  # peak (2025-01-06)
            11.0,
            10.5,
            10.0,
            9.5,
            9.0,  # trough (2025-01-11)
            9.8,
            10.6,
            11.2,
            11.8,
            12.5,  # recovery (2025-01-16)
            12.8,
            13.0,
        ]
        _seed_prices("VSH", "2025-01-01", prices)

        r = tools["calculate_metrics"]("VSH", "2025-01-01", "2025-01-18", risk_free_rate=0.0)

        assert r["max_drawdown_pct"] == pytest.approx(-25.0, abs=0.01)
        assert r["max_drawdown_peak_date"] == "2025-01-06"
        assert r["max_drawdown_trough_date"] == "2025-01-11"
        assert r["max_drawdown_recovery_date"] == "2025-01-16"
        assert r["max_drawdown_recovery_days"] == 10
        assert r["sortino_ratio"] is not None
        assert r["calmar_ratio"] is not None
        assert r["positive_days_pct"] > 50.0
        assert r["best_day_pct"] > 0
        assert r["worst_day_pct"] < 0

    def test_unrecovered_drawdown_has_none_recovery(self, tools):
        prices = [10.0, 12.0, 11.0, 10.0, 9.0, 9.5]
        _seed_prices("UNR", "2025-01-01", prices)

        r = tools["calculate_metrics"]("UNR", "2025-01-01", "2025-01-06", risk_free_rate=0.0)

        assert r["max_drawdown_pct"] == pytest.approx(-25.0, abs=0.01)
        assert r["max_drawdown_peak_date"] == "2025-01-02"
        assert r["max_drawdown_trough_date"] == "2025-01-05"
        assert r["max_drawdown_recovery_date"] is None
        assert r["max_drawdown_recovery_days"] is None


class TestFundPerformanceSummary:
    def test_full_year_summary_populates_all_windows_and_monthly(self, tools):
        as_of = "2026-06-30"
        start = "2025-06-25"
        prices = [10.0]
        for i in range(1, 371):
            prices.append(prices[-1] * (1.003 if i % 3 != 0 else 0.998))
        _seed_prices("SUM1", start, prices)

        r = tools["get_fund_performance_summary"]("SUM1", risk_free_rate=0.10, as_of_date=as_of)

        assert r["fund_code"] == "SUM1"
        assert set(r["periods"].keys()) == {"1M", "3M", "6M", "YTD", "1Y"}
        for key in ("1M", "3M", "6M", "YTD", "1Y"):
            assert "insufficient_data" not in r["periods"][key]
            assert "total_return_pct" in r["periods"][key]
        assert len(r["monthly_returns"]["months"]) == 12
        assert r["monthly_returns"]["best_month"] is not None
        assert r["risk_summary"] is not None
        assert r["latest"]["price"] > 0

    def test_young_fund_marks_long_windows_insufficient(self, tools):
        as_of = "2026-06-30"
        as_of_dt = date.fromisoformat(as_of)
        start = (as_of_dt - timedelta(days=45)).isoformat()
        prices = [10.0 * (1.002**i) for i in range(46)]
        start_dt = date.fromisoformat(start)
        rows = [
            {
                "date": (start_dt + timedelta(days=i)).isoformat(),
                "price": p,
                "portfolio_size": 1e9,
                "share_count": 1e8,
                "person_count": 1000,
            }
            for i, p in enumerate(prices)
        ]
        # Simulate real _ensure_prices: requested 366-day window recorded, only 46 days exist
        db.price_cache_set(
            "YNG",
            rows,
            start_date=(as_of_dt - timedelta(days=366)).isoformat(),
            end_date=as_of,
        )

        r = tools["get_fund_performance_summary"]("YNG", risk_free_rate=0.10, as_of_date=as_of)

        assert "insufficient_data" not in r["periods"]["1M"]
        assert r["periods"]["6M"]["insufficient_data"] is True
        assert r["periods"]["1Y"]["insufficient_data"] is True


class TestCompareWithBenchmark:
    def test_identical_series_beta_one_excess_zero(self, tools):
        prices = [10.0]
        for i in range(1, 40):
            prices.append(prices[-1] * (1.01 if i % 2 == 0 else 0.995))
        _seed_prices("FND", "2025-01-01", prices)
        _seed_prices("BMK", "2025-01-01", [p * 5.0 for p in prices])

        r = tools["compare_with_benchmark"](
            "FND", "BMK", "2025-01-01", "2025-02-09", risk_free_rate=0.10
        )

        rel = r["relative_metrics"]
        assert rel["beta"] == pytest.approx(1.0, abs=0.001)
        assert rel["correlation"] == pytest.approx(1.0, abs=0.001)
        assert rel["r_squared"] == pytest.approx(1.0, abs=0.001)
        assert rel["excess_total_return_pct"] == pytest.approx(0.0, abs=0.01)

    def test_double_beta_and_capture_ratios(self, tools):
        bmk_prices = [100.0]
        fnd_prices = [100.0]
        for i in range(1, 40):
            ret = 0.01 if i % 2 == 0 else -0.006
            bmk_prices.append(bmk_prices[-1] * (1.0 + ret))
            fnd_prices.append(fnd_prices[-1] * (1.0 + 2.0 * ret))

        _seed_prices("LEV", "2025-01-01", fnd_prices)
        _seed_prices("IDX", "2025-01-01", bmk_prices)

        r = tools["compare_with_benchmark"](
            "LEV", "IDX", "2025-01-01", "2025-02-09", risk_free_rate=0.0
        )

        rel = r["relative_metrics"]
        assert rel["beta"] == pytest.approx(2.0, abs=0.01)
        assert rel["upside_capture_pct"] == pytest.approx(200.0, abs=0.5)
        assert rel["downside_capture_pct"] == pytest.approx(200.0, abs=0.5)


class TestAnalyzePortfolio:
    def test_normalizes_tl_amounts_and_diversification_ratio(self, tools):
        up = [10.0]
        dn = [10.0]
        for i in range(1, 40):
            r_up = 0.02 if i % 2 == 0 else -0.01
            r_dn = -0.01 if i % 2 == 0 else 0.02
            up.append(up[-1] * (1.0 + r_up))
            dn.append(dn[-1] * (1.0 + r_dn))
        _seed_prices("PA", "2025-01-01", up)
        _seed_prices("PB", "2025-01-01", dn)

        # TL amounts 300k / 100k -> 75% / 25%
        r = tools["analyze_portfolio"](
            {"pa": 300_000, "pb": 100_000},
            "2025-01-01",
            "2025-02-09",
            risk_free_rate=0.0,
            benchmark_code="PA",
        )

        assert r["diversification_ratio"] is not None
        assert r["diversification_ratio"] > 1.0
        by_code = {h["fund_code"]: h for h in r["holdings_breakdown"]}
        assert by_code["PA"]["weight_pct"] == pytest.approx(75.0, abs=0.01)
        assert by_code["PB"]["weight_pct"] == pytest.approx(25.0, abs=0.01)
        risk_sum = sum(h["risk_contribution_pct"] for h in r["holdings_breakdown"])
        assert risk_sum == pytest.approx(100.0, abs=0.2)
        assert r["correlation_highlights"] is not None
        assert r["benchmark_comparison"] is not None
        assert r["benchmark_comparison"]["benchmark_code"] == "PA"

    def test_invalid_holdings_returns_error(self, tools):
        assert "error" in tools["analyze_portfolio"]({}, "2025-01-01", "2025-01-31")
        assert "error" in tools["analyze_portfolio"]({"AAK": -5}, "2025-01-01", "2025-01-31")
