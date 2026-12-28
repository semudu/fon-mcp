"""Analytics MCP tools — 9 tools using DuckDB and deterministic Python for fund analysis."""

from __future__ import annotations

import json
import logging
import math
from datetime import date, timedelta
from typing import Any

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations

from fon_mcp import _db as db
from fon_mcp._engine import get_engine
from fon_mcp._settings import get as settings
from fon_mcp._tefas_utils import fetch_with_fallback, to_business_day

_MAX_FUND_BATCH = 20  # tek seferde karşılaştırılabilecek maksimum fon sayısı
_READ_ONLY = ToolAnnotations(readOnlyHint=True, idempotentHint=True, openWorldHint=True)

logger = logging.getLogger(__name__)


def _ensure_prices(fund_code: str, start_date: str, end_date: str, cfg: Any) -> bool:
    """Ensure price data for fund_code is in cache using delta sub-range fetching."""
    code = fund_code.strip().upper()
    missing = db.price_cache_missing_ranges(code, start_date, end_date, cfg.cache_ttl_price)
    if not missing:
        return True

    known_ft = db.lookup_tefas_fund_type(code)
    ft_kwargs: dict[str, Any] = {"fund_type": known_ft} if known_ft else {}

    engine = get_engine()
    fetched_any = False
    for m_start, m_end in missing:

        def _fetch_part(_s: str = m_start, _e: str = m_end) -> bool:
            s_dt = to_business_day(date.fromisoformat(_s))
            e_dt = to_business_day(date.fromisoformat(_e))
            funds = fetch_with_fallback(code, s_dt, e_dt, **ft_kwargs)
            if code not in funds or not funds[code].history:
                return False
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
                db.price_cache_set(code, rows, start_date=_s, end_date=_e, fund_type=known_ft)
                return True
            return False

        if engine.singleflight.do(f"ensure_prices:{code}:{m_start}:{m_end}", _fetch_part):
            fetched_any = True

    with db.cursor() as con:
        cnt = con.execute(
            """
            SELECT COUNT(*) FROM price_cache
            WHERE fund_code = ? AND date BETWEEN ? AND ? AND price IS NOT NULL AND price > 0
            """,
            [code, start_date, end_date],
        ).fetchone()
    has_data = bool(cnt and cnt[0] > 0)
    if has_data and fetched_any:
        db.price_cache_set(code, [], start_date=start_date, end_date=end_date)
    return has_data


def _rank_all_metrics_sql(
    start_date: str,
    end_date: str,
    rfr: float,
    min_trading_days: int = 20,
    *,
    fund_type: str | None = None,
    fund_codes: set[str] | None = None,
) -> list[dict]:
    """Compute CAGR, volatility, max drawdown, Sharpe for cached funds in one SQL query.

    Vastly faster than calling _compute_metrics_sql per fund because DuckDB
    evaluates the partitioned window functions in a single vectorised pass.
    """
    conditions = ["date BETWEEN ? AND ?", "price IS NOT NULL", "price > 0"]
    params: list[Any] = [start_date, end_date]

    if fund_type is not None:
        conditions.append("fund_type = ?")
        params.append(fund_type.strip().upper())

    if fund_codes is not None:
        if not fund_codes:
            return []
        sorted_codes = sorted(fund_codes)
        placeholders = ",".join("?" * len(sorted_codes))
        conditions.append(f"fund_code IN ({placeholders})")
        params.extend(sorted_codes)

    where_sql = " AND ".join(conditions)
    params.append(min_trading_days)

    with db.cursor() as con:
        rows = con.execute(
            f"""
            WITH base AS (
                SELECT
                    fund_code,
                    date::DATE AS dt,
                    price
                FROM price_cache
                WHERE {where_sql}
            ),
            returns AS (
                SELECT
                    fund_code,
                    dt,
                    price,
                    price / LAG(price) OVER (PARTITION BY fund_code ORDER BY dt) - 1 AS daily_return
                FROM base
            ),
            dd AS (
                SELECT
                    fund_code,
                    dt,
                    price,
                    daily_return,
                    MAX(price) OVER (
                        PARTITION BY fund_code ORDER BY dt
                        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                    ) AS running_max
                FROM returns
            ),
            stats AS (
                SELECT
                    fund_code,
                    FIRST(price ORDER BY dt ASC)  AS start_price,
                    LAST(price ORDER BY dt ASC)   AS end_price,
                    STDDEV_POP(daily_return)       AS daily_std,
                    MIN(price / running_max - 1)   AS max_drawdown,
                    COUNT(*)                       AS trading_days,
                    DATEDIFF('day', MIN(dt), MAX(dt)) AS calendar_days
                FROM dd
                GROUP BY fund_code
                HAVING COUNT(*) >= ?
                  AND FIRST(price ORDER BY dt ASC) > 0
                  AND DATEDIFF('day', MIN(dt), MAX(dt)) > 0
            )
            SELECT fund_code, start_price, end_price, daily_std,
                   max_drawdown, trading_days, calendar_days
            FROM stats
            """,
            params,
        ).fetchall()

    results: list[dict] = []
    for row in rows:
        fund_code, start_price, end_price, daily_std, max_drawdown, trading_days, calendar_days = (
            row
        )
        if not start_price or not end_price:
            continue
        cagr = (end_price / start_price) ** (365.0 / calendar_days) - 1
        vol = daily_std * math.sqrt(252) if daily_std else None
        sharpe = (cagr - rfr) / vol if vol else None
        results.append(
            {
                "fund_code": fund_code,
                "cagr_pct": round(cagr * 100, 4),
                "volatility_ann_pct": round(vol * 100, 4) if vol is not None else None,
                "max_drawdown_pct": round(max_drawdown * 100, 4)
                if max_drawdown is not None
                else None,
                "sharpe_ratio": round(sharpe, 4) if sharpe is not None else None,
                "trading_days": trading_days,
            }
        )
    return results


def _compute_metrics_sql(fund_code: str, start_date: str, end_date: str) -> dict | None:
    """Compute CAGR, volatility, max drawdown, Sharpe using DuckDB SQL."""
    with db.cursor() as con:
        result = con.execute(
            """
        WITH base AS (
            SELECT
                date::DATE AS dt,
                price
            FROM price_cache
            WHERE fund_code = ? AND date BETWEEN ? AND ? AND price IS NOT NULL
            ORDER BY date
        ),
        returns AS (
            SELECT
                dt,
                price,
                price / LAG(price) OVER (ORDER BY dt) - 1 AS daily_return
            FROM base
        ),
        drawdown AS (
            SELECT
                dt,
                price,
                daily_return,
                MAX(price) OVER (ORDER BY dt ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_max
            FROM returns
        ),
        stats AS (
            SELECT
                MIN(dt) AS start_dt,
                MAX(dt) AS end_dt,
                FIRST(price ORDER BY dt ASC) AS start_price,
                LAST(price ORDER BY dt ASC) AS end_price,
                STDDEV_POP(daily_return) AS daily_std,
                MIN(price / running_max - 1) AS max_drawdown,
                AVG(daily_return) AS mean_daily_return,
                COUNT(*) AS trading_days
            FROM drawdown
        )
        SELECT
            start_dt::VARCHAR, end_dt::VARCHAR,
            start_price, end_price,
            daily_std,
            max_drawdown,
            mean_daily_return,
            trading_days,
            DATEDIFF('day', start_dt, end_dt) AS calendar_days
        FROM stats
        """,
            [fund_code, start_date, end_date],
        ).fetchone()

    if result is None:
        return None

    # Verify we have at least 2 data points (trading_days >= 2)
    if result[7] is None or result[7] < 2:
        return None

    (
        start_dt,
        end_dt,
        start_price,
        end_price,
        daily_std,
        max_drawdown,
        mean_daily_return,
        trading_days,
        calendar_days,
    ) = result

    if start_price is None or start_price <= 0 or end_price is None or calendar_days == 0:
        return None

    # Annualised CAGR
    cagr = (end_price / start_price) ** (365.0 / calendar_days) - 1

    # Annualised volatility (252 trading days)
    volatility = (daily_std or 0.0) * math.sqrt(252)

    return {
        "start_date": start_dt,
        "end_date": end_dt,
        "start_price": round(start_price, 6),
        "end_price": round(end_price, 6),
        "total_return_pct": round((end_price / start_price - 1) * 100, 4),
        "cagr_pct": round(cagr * 100, 4),
        "volatility_ann_pct": round(volatility * 100, 4),
        "max_drawdown_pct": round((max_drawdown or 0.0) * 100, 4),
        "trading_days": trading_days,
        "calendar_days": calendar_days,
    }


def register(mcp: FastMCP) -> None:
    cfg = settings()

    @mcp.tool(annotations=_READ_ONLY)
    def calculate_metrics(
        fund_code: str,
        start_date: str,
        end_date: str,
        risk_free_rate: float | None = None,
    ) -> dict:
        """Bir fonun finansal performans metriklerini hesaplar.

        Hesaplanan metrikler:
        - **CAGR** (Bileşik Yıllık Büyüme Oranı)
        - **Toplam Getiri** (%)
        - **Yıllık Volatilite** (günlük getirilerin standart sapması × √252)
        - **Maksimum Drawdown** (tepe değerden en derin düşüş)
        - **Sharpe Oranı** (CAGR − risksiz oran) / volatilite

        ⚠️ Fon kodu bilinmiyorsa önce search_funds kullanın.
        Yanıtta error="Fiyat verisi bulunamadı" gelirse fon kodu yanlış olabilir — farklı kodlar tahmin etmeyin.

        Args:
            fund_code: TEFAS fon kodu (örn. "AAK", "IPB").
            start_date: Analiz başlangıç tarihi (YYYY-MM-DD).
            end_date: Analiz bitiş tarihi (YYYY-MM-DD).
            risk_free_rate: Yıllık risksiz oran (örn. 0.40 = %40). Belirtilmezse config değeri kullanılır.

        Returns:
            {fund_code, cagr_pct, total_return_pct, volatility_ann_pct, max_drawdown_pct, sharpe_ratio, ...}
        """
        code = fund_code.strip().upper()
        rfr = risk_free_rate if risk_free_rate is not None else cfg.risk_free_rate

        # Check metrics cache using composite key (fund_code + version + date range + risk_free_rate)
        cache_key = f"{code}:v2:{start_date}:{end_date}:{rfr:.6f}"
        cached = db.cache_get("metrics_cache", "cache_key", cache_key, cfg.cache_ttl_metrics)
        if cached:
            data = json.loads(cached)
            return {**data, "fund_code": code, "source": "cache"}

        if not _ensure_prices(code, start_date, end_date, cfg):
            return {
                "fund_code": code,
                "error": "fund_not_found",
                "message": f"'{code}' fon kodu bulunamadı veya belirtilen tarih aralığında fiyat verisi yok. Fon kodunu doğrulamak için search_funds kullanın — farklı kodlar tahmin etmeyin.",
                "source": "api",
            }

        raw_points = _fetch_price_series(code, start_date, end_date)
        price_points = [(dt_s, price) for dt_s, price, _, _ in raw_points]
        m = _compute_series_metrics(price_points, rfr)
        if m is None:
            return {
                "fund_code": code,
                "error": "Yetersiz veri (en az 2 fiyat gerekli)",
                "source": "api",
            }

        result = {
            **m,
            "risk_free_rate_used": rfr,
        }

        db.cache_set("metrics_cache", "cache_key", cache_key, result)

        return {"fund_code": code, **result, "source": "api"}

    @mcp.tool(annotations=_READ_ONLY)
    def get_fund_performance_summary(
        fund_code: str,
        risk_free_rate: float | None = None,
        as_of_date: str | None = None,
    ) -> dict:
        """Tek çağrıda bir fonun çoklu dönem performans özetini döndürür.

        1M, 3M, 6M, YTD ve 1Y pencereleri için getiri/risk metrikleri, son 12 aylık
        aylık getiri tablosu, drawdown toparlanma özeti ve güncel AUM/yatırımcı bilgisini
        tek seferde üretir. Genç fonlarda yeterli geçmişi olmayan pencereler
        `insufficient_data: true` olarak işaretlenir.

        Args:
            fund_code: TEFAS fon kodu (örn. "AFT", "IPB").
            risk_free_rate: Yıllık risksiz getiri oranı. Belirtilmezse config değeri kullanılır.
            as_of_date: Referans bitiş tarihi (YYYY-MM-DD). Belirtilmezse bugün kullanılır.

        Returns:
            {fund_code, as_of_date, latest, periods: {1M, 3M, 6M, YTD, 1Y},
             risk_summary, monthly_returns, risk_free_rate_used}
        """
        code = fund_code.strip().upper()
        rfr = risk_free_rate if risk_free_rate is not None else cfg.risk_free_rate
        end_dt = to_business_day(date.fromisoformat(as_of_date) if as_of_date else date.today())
        start_dt = end_dt - timedelta(days=366)

        if not _ensure_prices(code, start_dt.isoformat(), end_dt.isoformat(), cfg):
            return {
                "fund_code": code,
                "error": "fund_not_found",
                "message": f"'{code}' fon kodu bulunamadı veya fiyat verisi yok. search_funds ile doğrulayın.",
            }

        raw_points = _fetch_price_series(code, start_dt.isoformat(), end_dt.isoformat())
        if len(raw_points) < 2:
            return {"fund_code": code, "error": "Yetersiz veri (en az 2 fiyat gerekli)"}

        price_points = [(dt_s, price) for dt_s, price, _, _ in raw_points]
        latest_dt, latest_price, latest_aum, latest_inv = raw_points[-1]

        window_defs = [
            ("1M", end_dt - timedelta(days=30)),
            ("3M", end_dt - timedelta(days=90)),
            ("6M", end_dt - timedelta(days=180)),
            ("YTD", date(end_dt.year, 1, 1)),
            ("1Y", end_dt - timedelta(days=365)),
        ]

        periods: dict[str, dict[str, Any]] = {}
        full_metrics_by_window: dict[str, dict[str, Any]] = {}
        for label, w_start in window_defs:
            w_start_str = w_start.isoformat()
            sub = [(d, p) for d, p in price_points if d >= w_start_str]
            if len(sub) < 2:
                periods[label] = {
                    "insufficient_data": True,
                    "available_from": sub[0][0] if sub else price_points[0][0],
                }
                continue
            first_sub_dt = date.fromisoformat(sub[0][0])
            if (first_sub_dt - w_start).days > 15:
                periods[label] = {
                    "insufficient_data": True,
                    "available_from": sub[0][0],
                }
                continue
            wm = _compute_series_metrics(sub, rfr)
            if wm is None:
                periods[label] = {"insufficient_data": True, "available_from": sub[0][0]}
                continue
            full_metrics_by_window[label] = wm
            periods[label] = {
                "start_date": wm["start_date"],
                "end_date": wm["end_date"],
                "total_return_pct": wm["total_return_pct"],
                "cagr_pct": wm["cagr_pct"],
                "volatility_ann_pct": wm["volatility_ann_pct"],
                "max_drawdown_pct": wm["max_drawdown_pct"],
                "sharpe_ratio": wm["sharpe_ratio"],
                "sortino_ratio": wm["sortino_ratio"],
                "trading_days": wm["trading_days"],
            }

        # Risk özeti için 1Y varsa onu, yoksa mevcut tüm seriyi kullan
        longest_m = full_metrics_by_window.get("1Y") or _compute_series_metrics(price_points, rfr)
        risk_summary = (
            {
                "window_start": longest_m["start_date"],
                "window_end": longest_m["end_date"],
                "volatility_ann_pct": longest_m["volatility_ann_pct"],
                "max_drawdown_pct": longest_m["max_drawdown_pct"],
                "max_drawdown_peak_date": longest_m["max_drawdown_peak_date"],
                "max_drawdown_trough_date": longest_m["max_drawdown_trough_date"],
                "max_drawdown_recovery_date": longest_m["max_drawdown_recovery_date"],
                "max_drawdown_recovery_days": longest_m["max_drawdown_recovery_days"],
                "sharpe_ratio": longest_m["sharpe_ratio"],
                "sortino_ratio": longest_m["sortino_ratio"],
                "calmar_ratio": longest_m["calmar_ratio"],
                "positive_days_pct": longest_m["positive_days_pct"],
                "best_day_pct": longest_m["best_day_pct"],
                "worst_day_pct": longest_m["worst_day_pct"],
            }
            if longest_m
            else None
        )

        return {
            "fund_code": code,
            "as_of_date": end_dt.isoformat(),
            "risk_free_rate_used": rfr,
            "latest": {
                "date": latest_dt,
                "price": round(latest_price, 6),
                "portfolio_size_tl": round(latest_aum, 2) if latest_aum is not None else None,
                "person_count": latest_inv,
            },
            "periods": periods,
            "risk_summary": risk_summary,
            "monthly_returns": _compute_monthly_returns(price_points),
        }

    @mcp.tool(annotations=_READ_ONLY)
    def compare_with_benchmark(
        fund_code: str,
        benchmark_code: str,
        start_date: str,
        end_date: str,
        risk_free_rate: float | None = None,
    ) -> dict:
        """Bir fonu referans başka bir TEFAS fonuna (benchmark) göre analiz eder.

        Dış API olmadan seçtiğiniz herhangi bir fonu (örn. bir para piyasası, altın,
        BIST 30 veya yabancı teknoloji fonu) kıyas ölçütü olarak kullanır.

        Hesaplanan göreceli metrikler: excess getiri, Beta, yıllıklandırılmış Jensen Alpha,
        korelasyon, R², tracking error, information ratio, upside/downside capture ve
        benchmark'ı geçtiği gün oranı.

        Args:
            fund_code: İncelenen TEFAS fon kodu.
            benchmark_code: Referans TEFAS fon kodu.
            start_date: Başlangıç tarihi (YYYY-MM-DD).
            end_date: Bitiş tarihi (YYYY-MM-DD).
            risk_free_rate: Yıllık risksiz getiri oranı. Belirtilmezse config değeri kullanılır.

        Returns:
            {fund_code, benchmark_code, start_date, end_date, fund_metrics,
             benchmark_metrics, relative_metrics}
        """
        code = fund_code.strip().upper()
        bench = benchmark_code.strip().upper()
        rfr = risk_free_rate if risk_free_rate is not None else cfg.risk_free_rate

        if not _ensure_prices(code, start_date, end_date, cfg):
            return {"fund_code": code, "benchmark_code": bench, "error": f"'{code}' verisi yok."}
        if not _ensure_prices(bench, start_date, end_date, cfg):
            return {"fund_code": code, "benchmark_code": bench, "error": f"'{bench}' verisi yok."}

        fund_map = {dt_s: p for dt_s, p, _, _ in _fetch_price_series(code, start_date, end_date)}
        bench_map = {dt_s: p for dt_s, p, _, _ in _fetch_price_series(bench, start_date, end_date)}
        common_dates = sorted(set(fund_map) & set(bench_map))
        if len(common_dates) < 2:
            return {
                "fund_code": code,
                "benchmark_code": bench,
                "error": "Ortak tarih sayısı yetersiz (en az 2 ortak işlem günü gerekli).",
            }

        fund_pts = [(d, fund_map[d]) for d in common_dates]
        bench_pts = [(d, bench_map[d]) for d in common_dates]
        fm = _compute_series_metrics(fund_pts, rfr)
        bm = _compute_series_metrics(bench_pts, rfr)
        if fm is None or bm is None:
            return {"fund_code": code, "benchmark_code": bench, "error": "Yetersiz veri."}

        rel = _compute_relative_metrics(
            _returns_map(fund_pts),
            _returns_map(bench_pts),
            rfr,
            fm["cagr_pct"] / 100.0,
            bm["cagr_pct"] / 100.0,
        )
        rel["excess_total_return_pct"] = round(fm["total_return_pct"] - bm["total_return_pct"], 4)
        rel["excess_cagr_pct"] = round(fm["cagr_pct"] - bm["cagr_pct"], 4)

        return {
            "fund_code": code,
            "benchmark_code": bench,
            "start_date": common_dates[0],
            "end_date": common_dates[-1],
            "risk_free_rate_used": rfr,
            "fund_metrics": fm,
            "benchmark_metrics": bm,
            "relative_metrics": rel,
        }

    @mcp.tool(annotations=_READ_ONLY)
    def analyze_portfolio(
        holdings: dict[str, float],
        start_date: str,
        end_date: str,
        risk_free_rate: float | None = None,
        benchmark_code: str | None = None,
    ) -> dict:
        """Çoklu fon portföyünün birleşik getiri, risk ve çeşitlendirme analizini yapar.

        `holdings` değerleri ağırlık (örn. `{"AFT": 0.4, "IPB": 0.6}`) veya TL tutarı
        (örn. `{"AFT": 150000, "IPB": 250000}`) olarak verilebilir; otomatik olarak
        toplamı %100 olacak şekilde normalize edilir. Günlük sabit ağırlıklı yeniden
        dengeleme varsayımıyla sentetik portföy serisi üretilir.

        Args:
            holdings: {fon_kodu: ağırlık_veya_tutar} sözlüğü (en fazla 20 fon, tüm değerler > 0).
            start_date: Başlangıç tarihi (YYYY-MM-DD).
            end_date: Bitiş tarihi (YYYY-MM-DD).
            risk_free_rate: Yıllık risksiz getiri oranı. Belirtilmezse config değeri kullanılır.
            benchmark_code: Opsiyonel referans fon kodu (portföy vs benchmark kıyası için).

        Returns:
            {portfolio_metrics, diversification_ratio, holdings_breakdown,
             correlation_highlights, missing_funds, benchmark_comparison}
        """
        if not holdings:
            return {"error": "holdings boş olamaz."}
        if len(holdings) > _MAX_FUND_BATCH:
            return {
                "error": f"En fazla {_MAX_FUND_BATCH} fon analiz edilebilir, {len(holdings)} gönderildi."
            }

        cleaned: dict[str, float] = {}
        for raw_code, val in holdings.items():
            code = raw_code.strip().upper()
            if val is None or val <= 0:
                return {"error": f"'{code}' için ağırlık/tutar sıfırdan büyük olmalıdır."}
            cleaned[code] = cleaned.get(code, 0.0) + float(val)

        rfr = risk_free_rate if risk_free_rate is not None else cfg.risk_free_rate

        price_maps: dict[str, dict[str, float]] = {}
        missing_funds: list[str] = []
        for code in cleaned:
            if not _ensure_prices(code, start_date, end_date, cfg):
                missing_funds.append(code)
                continue
            pts = _fetch_price_series(code, start_date, end_date)
            if len(pts) < 2:
                missing_funds.append(code)
                continue
            price_maps[code] = {dt_s: p for dt_s, p, _, _ in pts}

        if not price_maps:
            return {
                "error": "Portföydeki hiçbir fon için yeterli fiyat verisi bulunamadı.",
                "missing_funds": missing_funds,
            }

        # Ortak tarihler
        common_dates = sorted(set.intersection(*(set(m) for m in price_maps.values())))
        if len(common_dates) < 2:
            return {
                "error": "Portföy fonları arasında yeterli ortak işlem günü yok.",
                "missing_funds": missing_funds,
            }

        # Verisi bulunan fonların ağırlıklarını normalize et
        total_w = sum(cleaned[c] for c in price_maps)
        weights = {c: cleaned[c] / total_w for c in price_maps}

        # Tekil fon serileri ve günlük getiriler
        per_fund_rets: dict[str, list[float]] = {}
        per_fund_metrics: dict[str, dict[str, Any]] = {}
        for code in price_maps:
            pts = [(d, price_maps[code][d]) for d in common_dates]
            m = _compute_series_metrics(pts, rfr)
            if m is None:
                return {"error": f"'{code}' için metrik hesaplanamadı."}
            per_fund_metrics[code] = m
            per_fund_rets[code] = [pts[i][1] / pts[i - 1][1] - 1 for i in range(1, len(pts))]

        # Günlük sabit ağırlıklı portföy getirisi ve sentetik 100.0 tabanlı NAV serisi
        n_rets = len(common_dates) - 1
        port_rets = [sum(weights[c] * per_fund_rets[c][i] for c in weights) for i in range(n_rets)]
        nav = 100.0
        port_pts: list[tuple[str, float]] = [(common_dates[0], nav)]
        for i, r in enumerate(port_rets):
            nav *= 1.0 + r
            port_pts.append((common_dates[i + 1], nav))

        port_metrics = _compute_series_metrics(port_pts, rfr)
        if port_metrics is None:
            return {"error": "Portföy metrikleri hesaplanamadı."}
        port_metrics["rebalancing"] = "daily_constant_weight"

        # Çeşitlendirme oranı & fon bazlı risk/getiri katkısı
        port_vol = port_metrics["volatility_ann_pct"] / 100.0
        port_var = _pop_std(port_rets) ** 2
        weighted_vol = sum(
            weights[c] * (per_fund_metrics[c]["volatility_ann_pct"] / 100.0) for c in weights
        )
        diversification_ratio = round(weighted_vol / port_vol, 4) if port_vol > 0 else None

        holdings_breakdown: list[dict[str, Any]] = []
        for code, w in sorted(weights.items(), key=lambda kv: kv[1], reverse=True):
            fm = per_fund_metrics[code]
            cov_ip = _cov(per_fund_rets[code], port_rets)
            risk_contrib = round((w * cov_ip / port_var) * 100.0, 2) if port_var > 0 else None
            holdings_breakdown.append(
                {
                    "fund_code": code,
                    "weight_pct": round(w * 100.0, 2),
                    "total_return_pct": fm["total_return_pct"],
                    "cagr_pct": fm["cagr_pct"],
                    "volatility_ann_pct": fm["volatility_ann_pct"],
                    "max_drawdown_pct": fm["max_drawdown_pct"],
                    "return_contribution_pct": round(w * fm["total_return_pct"], 4),
                    "risk_contribution_pct": risk_contrib,
                }
            )

        # Korelasyon uç noktaları
        codes_list = sorted(weights.keys())
        correlation_highlights: dict[str, Any] | None = None
        if len(codes_list) >= 2:
            pairs: list[dict[str, Any]] = []
            for i in range(len(codes_list)):
                for j in range(i + 1, len(codes_list)):
                    ca, cb = codes_list[i], codes_list[j]
                    corr = _pearson(per_fund_rets[ca], per_fund_rets[cb])
                    if corr is not None:
                        pairs.append({"pair": [ca, cb], "correlation": round(corr, 4)})
            if pairs:
                pairs.sort(key=lambda x: x["correlation"])
                correlation_highlights = {
                    "lowest_pair": pairs[0],
                    "highest_pair": pairs[-1],
                }

        # Opsiyonel benchmark kıyası
        benchmark_comparison: dict[str, Any] | None = None
        if benchmark_code:
            bench = benchmark_code.strip().upper()
            if _ensure_prices(bench, common_dates[0], common_dates[-1], cfg):
                bench_map = {
                    dt_s: p
                    for dt_s, p, _, _ in _fetch_price_series(
                        bench, common_dates[0], common_dates[-1]
                    )
                }
                b_dates = sorted(set(common_dates) & set(bench_map))
                if len(b_dates) >= 2:
                    port_map = dict(port_pts)
                    p_aligned = [(d, port_map[d]) for d in b_dates]
                    b_aligned = [(d, bench_map[d]) for d in b_dates]
                    pm_a = _compute_series_metrics(p_aligned, rfr)
                    bm_a = _compute_series_metrics(b_aligned, rfr)
                    if pm_a and bm_a:
                        rel = _compute_relative_metrics(
                            _returns_map(p_aligned),
                            _returns_map(b_aligned),
                            rfr,
                            pm_a["cagr_pct"] / 100.0,
                            bm_a["cagr_pct"] / 100.0,
                        )
                        rel["excess_total_return_pct"] = round(
                            pm_a["total_return_pct"] - bm_a["total_return_pct"], 4
                        )
                        rel["excess_cagr_pct"] = round(pm_a["cagr_pct"] - bm_a["cagr_pct"], 4)
                        benchmark_comparison = {
                            "benchmark_code": bench,
                            "benchmark_metrics": bm_a,
                            "relative_metrics": rel,
                        }

        return {
            "start_date": common_dates[0],
            "end_date": common_dates[-1],
            "risk_free_rate_used": rfr,
            "portfolio_metrics": port_metrics,
            "diversification_ratio": diversification_ratio,
            "holdings_breakdown": holdings_breakdown,
            "correlation_highlights": correlation_highlights,
            "missing_funds": missing_funds,
            "benchmark_comparison": benchmark_comparison,
        }

    @mcp.tool(annotations=_READ_ONLY)
    def compare_funds(
        fund_codes: list[str],
        start_date: str,
        end_date: str,
        risk_free_rate: float | None = None,
    ) -> dict:
        """Birden fazla fonun performans metriklerini yan yana karşılaştırır.

        Her fon için CAGR, volatilite, Sharpe oranı ve maksimum drawdown hesaplanır.
        Sonuçlar CAGR'a göre büyükten küçüğe sıralanır.

        Args:
            fund_codes: Karşılaştırılacak fon kodları listesi (örn. ["AAK", "IPB", "TI2"]).
            start_date: Analiz başlangıç tarihi (YYYY-MM-DD).
            end_date: Analiz bitiş tarihi (YYYY-MM-DD).
            risk_free_rate: Yıllık risksiz oran. Belirtilmezse config değeri kullanılır.

        Returns:
            {comparisons: [{fund_code, cagr_pct, volatility_ann_pct, sharpe_ratio, max_drawdown_pct}]}
        """
        if len(fund_codes) > _MAX_FUND_BATCH:
            return {
                "error": f"En fazla {_MAX_FUND_BATCH} fon karşılaştırılabilir, {len(fund_codes)} gönderildi."
            }
        rfr = risk_free_rate if risk_free_rate is not None else cfg.risk_free_rate
        results = []

        for raw_code in fund_codes:
            code = raw_code.strip().upper()
            _ensure_prices(code, start_date, end_date, cfg)
            m = _compute_metrics_sql(code, start_date, end_date)
            if m is None:
                results.append({"fund_code": code, "error": "Veri yok"})
                continue
            vol = m["volatility_ann_pct"] / 100
            cagr = m["cagr_pct"] / 100
            sharpe = (cagr - rfr) / vol if vol else None
            results.append(
                {
                    "fund_code": code,
                    "cagr_pct": m["cagr_pct"],
                    "total_return_pct": m["total_return_pct"],
                    "volatility_ann_pct": m["volatility_ann_pct"],
                    "max_drawdown_pct": m["max_drawdown_pct"],
                    "sharpe_ratio": round(sharpe, 4) if sharpe is not None else None,
                    "trading_days": m["trading_days"],
                }
            )

        results.sort(key=lambda x: x.get("cagr_pct") or float("-inf"), reverse=True)
        return {
            "start_date": start_date,
            "end_date": end_date,
            "risk_free_rate": rfr,
            "comparisons": results,
        }

    @mcp.tool(annotations=_READ_ONLY)
    def correlate_funds(
        fund_codes: list[str],
        start_date: str,
        end_date: str,
    ) -> dict:
        """Fonların günlük getirileri arasındaki korelasyon matrisini hesaplar.

        1.0'e yakın değer = yüksek korelasyon (aynı yönde hareket)
        0'a yakın değer = bağımsız hareket
        −1.0'e yakın değer = ters yönlü hareket

        Args:
            fund_codes: En az 2 fon kodu içeren liste.
            start_date: Başlangıç tarihi (YYYY-MM-DD).
            end_date: Bitiş tarihi (YYYY-MM-DD).

        Returns:
            {matrix: {fund_a: {fund_b: correlation_value}}}
        """
        if len(fund_codes) > _MAX_FUND_BATCH:
            return {
                "error": f"En fazla {_MAX_FUND_BATCH} fon karşılaştırılabilir, {len(fund_codes)} gönderildi.",
                "matrix": {},
            }
        codes = [c.strip().upper() for c in fund_codes]

        # Ensure all funds are in cache
        for code in codes:
            _ensure_prices(code, start_date, end_date, cfg)

        # Build pivot of daily returns using DuckDB
        # First get all (date, fund_code, price) rows
        with db.cursor() as con:
            rows = con.execute(
                """
                SELECT fund_code, date::VARCHAR AS dt, price
                FROM price_cache
                WHERE fund_code IN ({})
                  AND date BETWEEN ? AND ?
                  AND price IS NOT NULL
                ORDER BY fund_code, date
                """.format(",".join("?" * len(codes))),
                codes + [start_date, end_date],
            ).fetchall()

        if not rows:
            return {"error": "Fiyat verisi bulunamadı", "matrix": {}}

        # Build per-fund daily return series
        by_fund: dict[str, dict[str, float]] = {}
        prev_price: dict[str, float] = {}
        for fund_code, dt, price in rows:
            if price is None:
                continue
            if fund_code in prev_price and prev_price[fund_code] > 0:
                ret = price / prev_price[fund_code] - 1
                by_fund.setdefault(fund_code, {})[dt] = ret
            prev_price[fund_code] = price

        # Compute correlation matrix in Python
        matrix: dict[str, dict[str, float]] = {}
        valid_codes = [c for c in codes if c in by_fund]

        for ca in valid_codes:
            matrix[ca] = {}
            for cb in valid_codes:
                if ca == cb:
                    matrix[ca][cb] = 1.0
                    continue
                common_dates = sorted(set(by_fund[ca]) & set(by_fund[cb]))
                if len(common_dates) < 2:
                    matrix[ca][cb] = None
                    continue
                xs = [by_fund[ca][d] for d in common_dates]
                ys = [by_fund[cb][d] for d in common_dates]
                corr = _pearson(xs, ys)
                matrix[ca][cb] = round(corr, 4) if corr is not None else None

        return {
            "start_date": start_date,
            "end_date": end_date,
            "matrix": matrix,
            "funds_with_data": valid_codes,
        }

    _RANK_TOP_N_MAX = 50  # rank fonksiyonlarında izin verilen maksimum fon sayısı

    @mcp.tool(annotations=_READ_ONLY)
    def rank_funds(
        fund_type: str = "YAT",
        metric: str = "cagr",
        period_days: int = 365,
        top_n: int = 20,
        risk_free_rate: float | None = None,
        umbrella_type: int | None = None,
        founder_code: str | None = None,
    ) -> dict:
        """TEFAS'taki fonları seçilen metriğe göre sıralandırır.

        İlgili `fund_type` için cache soğuksa tam dönemi çeker; sıcaksa yalnızca son
        28 günü tazeler. Sonuçlar yalnızca istenen `fund_type` (ve verildiyse
        `umbrella_type`/`founder_code`) kapsamındaki fonlar üzerinden hesaplanır.

        Haftasonu ve tatil günlerinde end_date otomatik olarak son iş gününe çekilir.

        Args:
            fund_type: "YAT", "EMK" veya "BYF".
            metric: Sıralama metriği: "cagr", "sharpe", "volatility" (düşükten), "max_drawdown" (düşükten).
            period_days: Analiz penceresi (gün). Default 365.
            top_n: Döndürülecek maksimum fon sayısı. Default 20, maksimum 50.
            risk_free_rate: Sharpe hesabı için risksiz oran.
            umbrella_type: Opsiyonel şemsiye fon tipi kodu (list_fund_types ile bulunabilir).
            founder_code: Opsiyonel kurucu kodu (list_founders ile bulunabilir).

        Returns:
            {ranked: [{rank, fund_code, cagr_pct, sharpe_ratio, volatility_ann_pct, max_drawdown_pct, trading_days}]}
        """
        ft = fund_type.strip().upper()
        top_n = min(top_n, _RANK_TOP_N_MAX)
        rfr = risk_free_rate if risk_free_rate is not None else cfg.risk_free_rate

        end_dt = to_business_day(date.today())
        start_dt = to_business_day(date.today() - timedelta(days=period_days))
        end_date = end_dt.isoformat()
        start_date = start_dt.isoformat()

        # Cache kontrolü yalnızca istenen fund_type için yapılır
        with db.cursor() as con:
            oldest_row = con.execute(
                "SELECT MIN(date) FROM price_cache WHERE fund_type = ? AND date >= ?",
                [ft, start_date],
            ).fetchone()
        oldest_cached = str(oldest_row[0]) if oldest_row and oldest_row[0] else None
        cold_cache = (
            oldest_cached is None or oldest_cached > (start_dt + timedelta(days=10)).isoformat()
        )

        bulk_key = f"price_bulk_refreshed:{ft}"
        bulk_ttl = min(cfg.cache_ttl_price, 3600)
        bulk_fresh = (
            umbrella_type is None
            and founder_code is None
            and not cold_cache
            and db.cache_get("fund_list_cache", "cache_key", bulk_key, bulk_ttl) is not None
        )

        funds_data: dict[str, Any] = {}
        if bulk_fresh:
            logger.info("rank_funds: %s toplu cache taze — TEFAS atlanıyor.", ft)
        else:
            if cold_cache:
                fetch_start_dt = start_dt
                logger.info(
                    "rank_funds: Cache soğuk — %s tipi fonlar tam dönem çekiliyor (%s – %s)",
                    ft,
                    start_date,
                    end_date,
                )
            else:
                fetch_start_dt = to_business_day(end_dt - timedelta(days=28))
                logger.info(
                    "rank_funds: Cache sıcak — %s tipi fonlar tazeleniyor (%s – %s)",
                    ft,
                    fetch_start_dt.isoformat(),
                    end_date,
                )

            funds_data = fetch_with_fallback(
                None,
                fetch_start_dt,
                end_dt,
                fund_type=ft,
                umbrella_type=umbrella_type,
                founder_code=founder_code,
            )
            bulk_rows = [
                (
                    code,
                    h.date.isoformat(),
                    h.price,
                    h.market_cap,
                    h.number_of_shares,
                    h.number_of_investors,
                )
                for code, fund in funds_data.items()
                for h in fund.history
            ]
            db.price_cache_set_bulk(
                bulk_rows,
                start_date=fetch_start_dt.isoformat(),
                end_date=end_date,
                fund_type=ft,
            )
            if umbrella_type is None and founder_code is None:
                db.cache_set("fund_list_cache", "cache_key", bulk_key, {"end_date": end_date})

        narrowed_codes = (
            set(funds_data.keys())
            if (umbrella_type is not None or founder_code is not None)
            else None
        )
        results = _rank_all_metrics_sql(
            start_date, end_date, rfr, fund_type=ft, fund_codes=narrowed_codes
        )

        if not results:
            return {
                "ranked": [],
                "note": "Cache'de yeterli veri yok. Yeni fonlar için en az 20 işlem günü gereklidir.",
            }

        # Sort by selected metric
        metric = metric.lower()
        reverse = True
        sort_key: str
        if metric == "cagr":
            sort_key = "cagr_pct"
        elif metric == "sharpe":
            sort_key = "sharpe_ratio"
        elif metric == "volatility":
            sort_key = "volatility_ann_pct"
            reverse = False
        elif metric == "max_drawdown":
            sort_key = "max_drawdown_pct"
            reverse = False  # less negative = better
        else:
            sort_key = "cagr_pct"

        results.sort(
            key=lambda x: x.get(sort_key) or (float("-inf") if reverse else float("inf")),
            reverse=reverse,
        )
        top = results[:top_n]
        for i, item in enumerate(top, 1):
            item["rank"] = i

        return {
            "start_date": start_date,
            "end_date": end_date,
            "metric": metric,
            "risk_free_rate": rfr,
            "total_analyzed": len(results),
            "ranked": top,
        }

    @mcp.tool(annotations=_READ_ONLY)
    def analyze_investor_flow(
        fund_code: str,
        start_date: str,
        end_date: str,
    ) -> dict:
        """Bir fonun yatırımcı sayısı, AUM ve pay adedi değişimini analiz eder.

        Yatırımcı kazanımı/kaybı, nakit giriş/çıkış (AUM değişimi) ve pay ihracı/itfası
        hakkında dönemsel özet sunar.

        Args:
            fund_code: TEFAS fon kodu (örn. "AAK").
            start_date: Analiz başlangıç tarihi (YYYY-MM-DD).
            end_date: Analiz bitiş tarihi (YYYY-MM-DD).

        Returns:
            {fund_code, investors: {start, end, delta, pct_change}, aum_tl: {...}, shares: {...}}
        """
        code = fund_code.strip().upper()
        _ensure_prices(code, start_date, end_date, cfg)

        with db.cursor() as con:
            rows = con.execute(
                """
                SELECT date::VARCHAR, person_count, portfolio_size, share_count
                FROM price_cache
                WHERE fund_code = ? AND date BETWEEN ? AND ?
                  AND (person_count IS NOT NULL OR portfolio_size IS NOT NULL)
                ORDER BY date
                """,
                [code, start_date, end_date],
            ).fetchall()

        if len(rows) < 2:
            return {"fund_code": code, "error": "Yetersiz veri (en az 2 nokta gerekli)"}

        first, last = rows[0], rows[-1]

        def _delta(a, b):
            return (b - a) if (a is not None and b is not None) else None

        def _pct(a, b):
            if a is None or b is None or a == 0:
                return None
            return round((b - a) / a * 100, 2)

        return {
            "fund_code": code,
            "start_date": first[0],
            "end_date": last[0],
            "data_points": len(rows),
            "investors": {
                "start": first[1],
                "end": last[1],
                "delta": _delta(first[1], last[1]),
                "pct_change": _pct(first[1], last[1]),
            },
            "aum_tl": {
                "start": round(first[2], 2) if first[2] is not None else None,
                "end": round(last[2], 2) if last[2] is not None else None,
                "delta": round(_delta(first[2], last[2]), 2)
                if _delta(first[2], last[2]) is not None
                else None,
                "pct_change": _pct(first[2], last[2]),
            },
            "shares": {
                "start": first[3],
                "end": last[3],
                "delta": round(_delta(first[3], last[3]), 2)
                if _delta(first[3], last[3]) is not None
                else None,
                "pct_change": _pct(first[3], last[3]),
            },
        }

    @mcp.tool(annotations=_READ_ONLY)
    def rank_by_investor_flow(
        period_days: int = 30,
        top_n: int = 20,
        metric: str = "investor_delta",
        ascending: bool = False,
        fund_type: str = "YAT",
    ) -> dict:
        """TEFAS'taki fonları yatırımcı sayısı veya AUM değişimine göre sıralar.

        Her çağrıda TEFAS'tan taze veri çekilir; yeni eklenen fonlar da sıralamaya girer.
        Haftasonu/tatil günlerinde end_date otomatik olarak son iş gününe çekilir.

        "En çok yatırımcı kazanan/kaybeden fonlar" veya "en büyük AUM girişi/çıkışı"
        sorularını yanıtlar.

        Args:
            period_days: Analiz penceresi (gün). Default 30.
            top_n: Döndürülecek fon sayısı. Default 20, maksimum 50.
            metric: Sıralama kriteri: "investor_delta" (yatırımcı sayısı değişimi),
                    "investor_pct" (yüzde değişim), "aum_delta" (TL cinsinden AUM değişimi),
                    "aum_pct" (AUM yüzde değişimi).
            ascending: True = en çok kaybeden önce. Default False (en çok kazanan önce).
            fund_type: "YAT", "EMK" veya "BYF". Default "YAT".

        Returns:
            {ranked: [{rank, fund_code, investor_delta, investor_pct, aum_delta_tl, aum_pct}]}
        """
        ft = fund_type.strip().upper()
        top_n = min(top_n, _RANK_TOP_N_MAX)

        end_dt = to_business_day(date.today())
        start_dt = to_business_day(date.today() - timedelta(days=period_days))
        end_date = end_dt.isoformat()
        start_date = start_dt.isoformat()

        bulk_key = f"price_bulk_refreshed:{ft}"
        bulk_ttl = min(cfg.cache_ttl_price, 3600)
        bulk_fresh = db.cache_get("fund_list_cache", "cache_key", bulk_key, bulk_ttl) is not None

        if bulk_fresh:
            logger.info("rank_by_investor_flow: %s toplu cache taze — TEFAS atlanıyor.", ft)
        else:
            # TEFAS'tan tüm fon tipini çek; tek chunk (≤28 gün) ile hız garantilenir.
            # period_days > 28 ise eski veriler cache'den okunur.
            refresh_days = min(period_days, 28)
            refresh_start_dt = to_business_day(end_dt - timedelta(days=refresh_days))
            logger.info(
                "rank_by_investor_flow: TEFAS'tan %s tipi fonlar tazeleniyor (%s – %s)",
                ft,
                refresh_start_dt.isoformat(),
                end_date,
            )
            funds_data = fetch_with_fallback(None, refresh_start_dt, end_dt, fund_type=ft)
            bulk_rows = [
                (
                    code,
                    h.date.isoformat(),
                    h.price,
                    h.market_cap,
                    h.number_of_shares,
                    h.number_of_investors,
                )
                for code, fund in funds_data.items()
                for h in fund.history
            ]
            db.price_cache_set_bulk(
                bulk_rows,
                start_date=refresh_start_dt.isoformat(),
                end_date=end_date,
                fund_type=ft,
            )
            db.cache_set("fund_list_cache", "cache_key", bulk_key, {"end_date": end_date})

        with db.cursor() as con:
            rows = con.execute(
                """
                SELECT
                    fund_code,
                    FIRST(person_count ORDER BY date ASC)   AS start_investors,
                    LAST(person_count ORDER BY date ASC)    AS end_investors,
                    FIRST(portfolio_size ORDER BY date ASC) AS start_aum,
                    LAST(portfolio_size ORDER BY date ASC)  AS end_aum,
                    COUNT(*) AS data_points
                FROM price_cache
                WHERE fund_type = ?
                  AND date BETWEEN ? AND ?
                  AND person_count IS NOT NULL
                GROUP BY fund_code
                HAVING COUNT(*) >= 5
                """,
                [ft, start_date, end_date],
            ).fetchall()

        if not rows:
            return {
                "ranked": [],
                "note": "TEFAS'tan veri alınamadı (tatil, API hatası veya yetersiz veri).",
            }

        results = []
        for fund_code, s_inv, e_inv, s_aum, e_aum, dp in rows:
            inv_delta = (e_inv - s_inv) if (e_inv is not None and s_inv is not None) else None
            inv_pct = round((e_inv - s_inv) / s_inv * 100, 2) if (e_inv and s_inv) else None
            aum_delta = (
                round(e_aum - s_aum, 2) if (e_aum is not None and s_aum is not None) else None
            )
            aum_pct = round((e_aum - s_aum) / s_aum * 100, 2) if (e_aum and s_aum) else None
            results.append(
                {
                    "fund_code": fund_code,
                    "investor_delta": inv_delta,
                    "investor_pct": inv_pct,
                    "aum_delta_tl": aum_delta,
                    "aum_pct": aum_pct,
                    "start_investors": s_inv,
                    "end_investors": e_inv,
                    "data_points": dp,
                }
            )

        sort_key_map = {
            "investor_delta": "investor_delta",
            "investor_pct": "investor_pct",
            "aum_delta": "aum_delta_tl",
            "aum_pct": "aum_pct",
        }
        sort_key = sort_key_map.get(metric.lower(), "investor_delta")
        null_fallback = float("inf") if ascending else float("-inf")
        results.sort(
            key=lambda x: x.get(sort_key) if x.get(sort_key) is not None else null_fallback,
            reverse=not ascending,
        )
        top = results[:top_n]
        for i, item in enumerate(top, 1):
            item["rank"] = i

        return {
            "start_date": start_date,
            "end_date": end_date,
            "period_days": period_days,
            "metric": metric,
            "ascending": ascending,
            "total_funds_analyzed": len(results),
            "ranked": top,
        }


# ---------------------------------------------------------------------------
# Internal series & math helpers
# ---------------------------------------------------------------------------


def _fetch_price_series(
    fund_code: str, start_date: str, end_date: str
) -> list[tuple[str, float, float | None, int | None]]:
    """Return ordered (date_str, price, portfolio_size, person_count) rows with valid prices."""
    with db.cursor() as con:
        rows = con.execute(
            """
            SELECT date::VARCHAR, price, portfolio_size, person_count
            FROM price_cache
            WHERE fund_code = ? AND date BETWEEN ? AND ?
              AND price IS NOT NULL AND price > 0
            ORDER BY date
            """,
            [fund_code, start_date, end_date],
        ).fetchall()
    return [(r[0], float(r[1]), r[2], r[3]) for r in rows]


def _pop_std(values: list[float]) -> float:
    n = len(values)
    if n == 0:
        return 0.0
    mean = sum(values) / n
    return math.sqrt(sum((v - mean) ** 2 for v in values) / n)


def _cov(xs: list[float], ys: list[float]) -> float:
    n = len(xs)
    if n == 0:
        return 0.0
    mx = sum(xs) / n
    my = sum(ys) / n
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / n


def _returns_map(points: list[tuple[str, float]]) -> dict[str, float]:
    out: dict[str, float] = {}
    for i in range(1, len(points)):
        prev_p = points[i - 1][1]
        if prev_p > 0:
            out[points[i][0]] = points[i][1] / prev_p - 1.0
    return out


def _compute_series_metrics(points: list[tuple[str, float]], rfr: float) -> dict[str, Any] | None:
    """Compute return, risk, ratio, and drawdown recovery metrics from (date, price) points."""
    if len(points) < 2:
        return None
    start_dt, start_price = points[0]
    end_dt, end_price = points[-1]
    if start_price <= 0 or end_price <= 0:
        return None

    calendar_days = (date.fromisoformat(end_dt) - date.fromisoformat(start_dt)).days
    if calendar_days <= 0:
        return None

    rets = [points[i][1] / points[i - 1][1] - 1.0 for i in range(1, len(points))]
    total_return = end_price / start_price - 1.0
    cagr = (end_price / start_price) ** (365.0 / calendar_days) - 1.0
    vol_ann = _pop_std(rets) * math.sqrt(252)

    downside_sq_mean = sum(r * r for r in rets if r < 0) / len(rets)
    downside_ann = math.sqrt(downside_sq_mean) * math.sqrt(252)

    # Max drawdown + peak/trough/recovery
    running_peak_price = start_price
    running_peak_date = start_dt
    max_dd = 0.0
    dd_peak_date: str | None = None
    dd_peak_price = start_price
    dd_trough_date: str | None = None
    dd_trough_idx = 0

    for idx, (dt_s, price) in enumerate(points):
        if price > running_peak_price:
            running_peak_price = price
            running_peak_date = dt_s
        dd = price / running_peak_price - 1.0
        if dd < max_dd:
            max_dd = dd
            dd_peak_date = running_peak_date
            dd_peak_price = running_peak_price
            dd_trough_date = dt_s
            dd_trough_idx = idx

    recovery_date: str | None = None
    recovery_days: int | None
    if max_dd < 0 and dd_peak_date is not None:
        recovery_days = None
        for dt_s, price in points[dd_trough_idx + 1 :]:
            if price >= dd_peak_price:
                recovery_date = dt_s
                recovery_days = (date.fromisoformat(dt_s) - date.fromisoformat(dd_peak_date)).days
                break
    else:
        dd_peak_date = None
        dd_trough_date = None
        recovery_days = 0

    sharpe = (cagr - rfr) / vol_ann if vol_ann > 0 else None
    sortino = (cagr - rfr) / downside_ann if downside_ann > 0 else None
    calmar = cagr / abs(max_dd) if max_dd < 0 else None
    positive_days_pct = sum(1 for r in rets if r > 0) / len(rets) * 100.0

    return {
        "start_date": start_dt,
        "end_date": end_dt,
        "start_price": round(start_price, 6),
        "end_price": round(end_price, 6),
        "total_return_pct": round(total_return * 100.0, 4),
        "cagr_pct": round(cagr * 100.0, 4),
        "volatility_ann_pct": round(vol_ann * 100.0, 4),
        "max_drawdown_pct": round(max_dd * 100.0, 4),
        "max_drawdown_peak_date": dd_peak_date,
        "max_drawdown_trough_date": dd_trough_date,
        "max_drawdown_recovery_date": recovery_date,
        "max_drawdown_recovery_days": recovery_days,
        "sharpe_ratio": round(sharpe, 4) if sharpe is not None else None,
        "sortino_ratio": round(sortino, 4) if sortino is not None else None,
        "calmar_ratio": round(calmar, 4) if calmar is not None else None,
        "positive_days_pct": round(positive_days_pct, 2),
        "best_day_pct": round(max(rets) * 100.0, 4),
        "worst_day_pct": round(min(rets) * 100.0, 4),
        "trading_days": len(points),
        "calendar_days": calendar_days,
    }


def _compute_monthly_returns(points: list[tuple[str, float]]) -> dict[str, Any]:
    """Compute last 12 monthly returns and summary stats."""
    if len(points) < 2:
        return {"months": [], "positive_months_pct": None, "best_month": None, "worst_month": None}

    by_month: dict[str, list[float]] = {}
    for dt_s, price in points:
        by_month.setdefault(dt_s[:7], []).append(price)

    months_sorted = sorted(by_month.keys())
    all_monthly: list[dict[str, Any]] = []
    prev_close: float | None = None

    for ym in months_sorted:
        prices = by_month[ym]
        close = prices[-1]
        base = prev_close if prev_close is not None else prices[0]
        if base > 0:
            ret_pct = round((close / base - 1.0) * 100.0, 2)
            all_monthly.append({"month": ym, "return_pct": ret_pct})
        prev_close = close

    recent = all_monthly[-12:]
    if not recent:
        return {"months": [], "positive_months_pct": None, "best_month": None, "worst_month": None}

    pos_pct = round(sum(1 for m in recent if m["return_pct"] > 0) / len(recent) * 100.0, 2)
    best = max(recent, key=lambda m: m["return_pct"])
    worst = min(recent, key=lambda m: m["return_pct"])
    return {
        "months": recent,
        "positive_months_pct": pos_pct,
        "best_month": best,
        "worst_month": worst,
    }


def _compute_relative_metrics(
    fund_returns: dict[str, float],
    bench_returns: dict[str, float],
    rfr: float,
    fund_cagr: float,
    bench_cagr: float,
) -> dict[str, Any]:
    """Compute Beta, Jensen Alpha, R², tracking error, IR, and capture ratios."""
    common = sorted(set(fund_returns) & set(bench_returns))
    if len(common) < 2:
        return {"common_trading_days": len(common)}

    xs = [fund_returns[d] for d in common]
    ys = [bench_returns[d] for d in common]
    corr = _pearson(xs, ys)
    r_sq = round(corr * corr, 4) if corr is not None else None

    mean_y = sum(ys) / len(ys)
    var_y = sum((y - mean_y) ** 2 for y in ys) / len(ys)
    beta = _cov(xs, ys) / var_y if var_y > 0 else None
    alpha = (fund_cagr - (rfr + beta * (bench_cagr - rfr))) if beta is not None else None

    te_ann = _pop_std([x - y for x, y in zip(xs, ys)]) * math.sqrt(252)
    ir = (fund_cagr - bench_cagr) / te_ann if te_ann > 0 else None

    up_pairs = [(x, y) for x, y in zip(xs, ys) if y > 0]
    dn_pairs = [(x, y) for x, y in zip(xs, ys) if y < 0]
    upside_capture = (
        round((sum(x for x, _ in up_pairs) / sum(y for _, y in up_pairs)) * 100.0, 2)
        if up_pairs
        else None
    )
    downside_capture = (
        round((sum(x for x, _ in dn_pairs) / sum(y for _, y in dn_pairs)) * 100.0, 2)
        if dn_pairs
        else None
    )
    beat_pct = round(sum(1 for x, y in zip(xs, ys) if x > y) / len(xs) * 100.0, 2)

    return {
        "common_trading_days": len(common),
        "correlation": round(corr, 4) if corr is not None else None,
        "r_squared": r_sq,
        "beta": round(beta, 4) if beta is not None else None,
        "alpha_ann_pct": round(alpha * 100.0, 4) if alpha is not None else None,
        "tracking_error_ann_pct": round(te_ann * 100.0, 4),
        "information_ratio": round(ir, 4) if ir is not None else None,
        "upside_capture_pct": upside_capture,
        "downside_capture_pct": downside_capture,
        "beat_benchmark_days_pct": beat_pct,
    }


def _pearson(xs: list[float], ys: list[float]) -> float | None:
    """Pearson correlation coefficient."""
    n = len(xs)
    if n < 2:
        return None
    mean_x = sum(xs) / n
    mean_y = sum(ys) / n
    num = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys))
    den_x = math.sqrt(sum((x - mean_x) ** 2 for x in xs))
    den_y = math.sqrt(sum((y - mean_y) ** 2 for y in ys))
    if den_x == 0 or den_y == 0:
        return None
    return num / (den_x * den_y)
