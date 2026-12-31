"""LLM-friendly shaping of long NAV histories: resampling, compact rows and a summary block."""

from __future__ import annotations

import math
from datetime import date
from typing import Any

MAX_POINTS_HARD_CAP = 500
DEFAULT_MAX_POINTS = 120
RESOLUTIONS = ("auto", "daily", "weekly", "monthly")


def _period_key(iso_date: str, resolution: str) -> tuple[int, int]:
    d = date.fromisoformat(iso_date[:10])
    if resolution == "weekly":
        iso = d.isocalendar()
        return (iso[0], iso[1])
    return (d.year, d.month)


def _last_per_period(entries: list[dict[str, Any]], resolution: str) -> list[dict[str, Any]]:
    """Keep the last observation of every week/month (period-end NAV)."""
    out: list[dict[str, Any]] = []
    last_key: tuple[int, int] | None = None
    for row in entries:
        key = _period_key(str(row["date"]), resolution)
        if key == last_key and out:
            out[-1] = row
        else:
            out.append(row)
            last_key = key
    return out


def _even_sample(entries: list[dict[str, Any]], limit: int) -> list[dict[str, Any]]:
    if len(entries) <= limit or limit < 2:
        return entries
    step = (len(entries) - 1) / (limit - 1)
    idx = sorted({round(i * step) for i in range(limit)})
    return [entries[i] for i in idx]


def resample(
    entries: list[dict[str, Any]], resolution: str, max_points: int
) -> tuple[list[dict[str, Any]], str]:
    """Return ``(entries, resolution_used)`` limited to ``max_points`` rows."""
    limit = max(2, min(int(max_points), MAX_POINTS_HARD_CAP))
    res = resolution if resolution in RESOLUTIONS else "auto"
    if res == "auto":
        res = "daily"
        if len(entries) > limit:
            weekly = _last_per_period(entries, "weekly")
            res = "weekly" if len(weekly) <= limit else "monthly"
    out = entries if res == "daily" else _last_per_period(entries, res)
    return _even_sample(out, limit), res


def summarize(entries: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Compact statistics computed on the *full* daily series (before resampling)."""
    prices = [(str(r["date"]), float(r["price"])) for r in entries if r.get("price")]
    if len(prices) < 2:
        return None
    first_date, first = prices[0]
    last_date, last = prices[-1]
    peak = first
    max_dd = 0.0
    rets: list[float] = []
    prev = first
    for _, p in prices[1:]:
        rets.append(p / prev - 1.0)
        prev = p
        peak = max(peak, p)
        max_dd = min(max_dd, p / peak - 1.0)
    mean = sum(rets) / len(rets)
    var = sum((r - mean) ** 2 for r in rets) / max(1, len(rets) - 1)
    lo = min(prices, key=lambda x: x[1])
    hi = max(prices, key=lambda x: x[1])
    days = (date.fromisoformat(last_date) - date.fromisoformat(first_date)).days
    out: dict[str, Any] = {
        "first_date": first_date,
        "last_date": last_date,
        "first_price": first,
        "last_price": last,
        "total_return_pct": round((last / first - 1.0) * 100, 2),
        "min_price": lo[1],
        "min_date": lo[0],
        "max_price": hi[1],
        "max_date": hi[0],
        "max_drawdown_pct": round(max_dd * 100, 2),
        "annualized_volatility_pct": round(math.sqrt(var) * math.sqrt(252) * 100, 2),
        "trading_days": len(prices),
    }
    if days >= 365:
        out["annualized_return_pct"] = round(((last / first) ** (365.0 / days) - 1.0) * 100, 2)
    return out


def shape_price_result(
    result: dict[str, Any],
    *,
    resolution: str = "auto",
    max_points: int = DEFAULT_MAX_POINTS,
) -> dict[str, Any]:
    """Resample ``result['entries']``, drop redundant keys and attach a ``summary`` block."""
    entries: list[dict[str, Any]] = list(result.get("entries") or [])
    if not entries:
        return result
    summary = summarize(entries)
    shaped, used = resample(entries, resolution, max_points)
    compact = [{k: v for k, v in row.items() if k != "fund_code"} for row in shaped]
    out = {**result, "entries": compact, "resolution": used, "total_available_points": len(entries)}
    if summary:
        out["summary"] = summary
    if len(compact) < len(entries):
        out["resampled_note"] = (
            f"{len(entries)} günlük kayıt {len(compact)} noktaya indirildi ({used}, dönem sonu fiyatı). "
            "İstatistikler (summary) tüm günlük veriden hesaplandı. Daha sık nokta için "
            "start_date/end_date aralığını daraltın veya resolution='daily' verin."
        )
    return out
