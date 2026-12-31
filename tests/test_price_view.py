from __future__ import annotations

from datetime import date, timedelta

from fon_mcp._price_view import shape_price_result
from fon_mcp.tools.tefas import _chunk_ranges


def _series(days: int) -> list[dict]:
    start = date(2022, 1, 14)
    return [
        {
            "fund_code": "ONS",
            "date": (start + timedelta(days=i)).isoformat(),
            "price": 1.0 + i * 0.01,
            "portfolio_size": 10.0,
            "share_count": 5.0,
            "person_count": 3,
        }
        for i in range(days)
    ]


def test_long_history_is_downsampled_with_full_summary() -> None:
    res = shape_price_result({"fund_code": "ONS", "entries": _series(1500)})
    assert len(res["entries"]) <= 120
    assert res["resolution"] in {"weekly", "monthly"}
    assert res["total_available_points"] == 1500
    assert "fund_code" not in res["entries"][0]
    assert res["summary"]["first_date"] == "2022-01-14"
    assert res["summary"]["trading_days"] == 1500
    assert res["entries"][-1]["date"] == _series(1500)[-1]["date"]  # last point preserved


def test_short_history_stays_daily() -> None:
    res = shape_price_result({"fund_code": "AAK", "entries": _series(30)})
    assert res["resolution"] == "daily"
    assert len(res["entries"]) == 30
    assert "resampled_note" not in res


def test_explicit_max_points_is_capped() -> None:
    res = shape_price_result(
        {"fund_code": "ONS", "entries": _series(2000)}, resolution="daily", max_points=9999
    )
    assert len(res["entries"]) <= 500


def test_chunk_ranges_newest_first() -> None:
    chunks = _chunk_ranges([("2022-01-01", "2022-12-31")], 120)
    assert chunks[0][1] == "2022-12-31"
    assert chunks[-1][0] == "2022-01-01"
    assert all((date.fromisoformat(b) - date.fromisoformat(a)).days < 120 for a, b in chunks)
