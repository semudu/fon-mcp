"""DuckDB schema init, connection management, and thread-safe CRUD helpers."""

from __future__ import annotations

import json
import logging
import threading
from collections.abc import Generator
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb

logger = logging.getLogger(__name__)

_conn: duckdb.DuckDBPyConnection | None = None
_db_path: str = ""
_lock = threading.RLock()


def init(db_file: str) -> None:
    """Initialise (or open) the DuckDB database and create schema if needed."""
    global _conn, _db_path
    with _lock:
        path = Path(db_file).expanduser().resolve()
        path.parent.mkdir(parents=True, exist_ok=True)
        _db_path = str(path)
        _conn = duckdb.connect(_db_path)
        _drop_stale_cache_tables(_conn)
        _create_schema(_conn)
        logger.info("DuckDB opened at %s", _db_path)


def close() -> None:
    global _conn
    with _lock:
        if _conn is not None:
            _conn.close()
            _conn = None


def get() -> duckdb.DuckDBPyConnection:
    with _lock:
        if _conn is None:
            raise RuntimeError("DB not initialised — call db.init() first")
        return _conn


@contextmanager
def cursor() -> Generator[duckdb.DuckDBPyConnection, None, None]:
    """Thread-safe DuckDB cursor context manager."""
    with _lock:
        con = get().cursor()
        try:
            yield con
        finally:
            con.close()


# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------


def _drop_stale_cache_tables(con: duckdb.DuckDBPyConnection) -> None:
    """Cache tablolarının şeması değiştiyse sıfırdan oluşturulsun diye düşür."""
    tables = {row[0] for row in con.execute("SHOW TABLES").fetchall()}
    if "metrics_cache" in tables:
        cols = {row[1] for row in con.execute("PRAGMA table_info('metrics_cache')").fetchall()}
        if "cache_key" not in cols or "data_json" not in cols:
            con.execute("DROP TABLE metrics_cache")
            logger.info("metrics_cache eski şemayla bulundu, yeniden oluşturulacak.")


def _create_schema(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("""
        CREATE TABLE IF NOT EXISTS price_cache (
            fund_code      VARCHAR NOT NULL,
            date           DATE    NOT NULL,
            price          DOUBLE,
            portfolio_size DOUBLE,
            share_count    DOUBLE,
            person_count   INTEGER,
            fund_type      VARCHAR,
            cached_at      TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (fund_code, date)
        )
    """)
    con.execute("ALTER TABLE price_cache ADD COLUMN IF NOT EXISTS fund_type VARCHAR")

    con.execute("""
        CREATE TABLE IF NOT EXISTS price_fetch_ranges (
            fund_code   VARCHAR NOT NULL,
            start_date  DATE    NOT NULL,
            end_date    DATE    NOT NULL,
            fetched_at  TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (fund_code, start_date, end_date)
        )
    """)

    con.execute("""
        CREATE TABLE IF NOT EXISTS allocation_cache (
            fund_code   VARCHAR NOT NULL,
            date        DATE    NOT NULL,
            asset_json  VARCHAR NOT NULL,
            cached_at   TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (fund_code, date)
        )
    """)

    con.execute("""
        CREATE TABLE IF NOT EXISTS snapshot_cache (
            fund_code     VARCHAR NOT NULL PRIMARY KEY,
            snapshot_json VARCHAR NOT NULL,
            cached_at     TIMESTAMPTZ NOT NULL
        )
    """)

    con.execute("""
        CREATE TABLE IF NOT EXISTS fund_list_cache (
            cache_key   VARCHAR NOT NULL PRIMARY KEY,
            data_json   VARCHAR NOT NULL,
            cached_at   TIMESTAMPTZ NOT NULL
        )
    """)

    con.execute("""
        CREATE TABLE IF NOT EXISTS fund_catalog (
            fund_code      VARCHAR NOT NULL PRIMARY KEY,
            title          VARCHAR NOT NULL,
            fund_type      VARCHAR NOT NULL,
            price          DOUBLE,
            portfolio_size DOUBLE,
            latest_date    DATE,
            cached_at      TIMESTAMPTZ NOT NULL
        )
    """)

    con.execute("""
        CREATE TABLE IF NOT EXISTS disclosure_cache (
            cache_key   VARCHAR NOT NULL PRIMARY KEY,
            data_json   VARCHAR NOT NULL,
            cached_at   TIMESTAMPTZ NOT NULL
        )
    """)

    con.execute("""
        CREATE TABLE IF NOT EXISTS disclosure_detail_cache (
            url         VARCHAR NOT NULL PRIMARY KEY,
            data_json   VARCHAR NOT NULL,
            cached_at   TIMESTAMPTZ NOT NULL
        )
    """)

    con.execute("""
        CREATE TABLE IF NOT EXISTS document_cache (
            url               VARCHAR NOT NULL PRIMARY KEY,
            filename          VARCHAR NOT NULL,
            content           VARCHAR NOT NULL,
            total_chars       INTEGER NOT NULL,
            pages_json        VARCHAR,
            outline_json      VARCHAR,
            page_count        INTEGER,
            extractor_version INTEGER,
            cached_at         TIMESTAMPTZ NOT NULL
        )
    """)
    con.execute("ALTER TABLE document_cache ADD COLUMN IF NOT EXISTS pages_json VARCHAR")
    con.execute("ALTER TABLE document_cache ADD COLUMN IF NOT EXISTS outline_json VARCHAR")
    con.execute("ALTER TABLE document_cache ADD COLUMN IF NOT EXISTS page_count INTEGER")
    con.execute("ALTER TABLE document_cache ADD COLUMN IF NOT EXISTS extractor_version INTEGER")

    con.execute("""
        CREATE TABLE IF NOT EXISTS metrics_cache (
            cache_key   VARCHAR NOT NULL PRIMARY KEY,
            data_json   VARCHAR NOT NULL,
            cached_at   TIMESTAMPTZ NOT NULL
        )
    """)

    # FTS table for disclosures
    con.execute("""
        CREATE TABLE IF NOT EXISTS disclosure_fts (
            disclosure_index INTEGER NOT NULL PRIMARY KEY,
            fund_code        VARCHAR NOT NULL,
            company_name     VARCHAR NOT NULL,
            subject          VARCHAR NOT NULL,
            summary          VARCHAR NOT NULL,
            publish_date     DATE NOT NULL,
            url              VARCHAR NOT NULL
        )
    """)

    # v2 warehouse sync state & watchlist
    con.execute("""
        CREATE TABLE IF NOT EXISTS sync_state (
            dataset       VARCHAR NOT NULL,
            scope         VARCHAR NOT NULL,
            earliest_date DATE,
            latest_date   DATE,
            last_run_at   TIMESTAMPTZ,
            last_status   VARCHAR,
            last_error    VARCHAR,
            rows_synced   INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (dataset, scope)
        )
    """)

    con.execute("""
        CREATE TABLE IF NOT EXISTS watchlist (
            fund_code VARCHAR NOT NULL PRIMARY KEY,
            priority  INTEGER NOT NULL DEFAULT 1,
            notes     VARCHAR NOT NULL DEFAULT '',
            added_at  TIMESTAMPTZ NOT NULL
        )
    """)

    # v3 fund metadata & structured KAP portfolio holdings
    con.execute("""
        CREATE TABLE IF NOT EXISTS fund_metadata (
            fund_code               VARCHAR NOT NULL PRIMARY KEY,
            isin                    VARCHAR,
            title                   VARCHAR,
            category                VARCHAR,
            is_equity_intensive     BOOLEAN,
            risk_value              INTEGER,
            buy_valor               INTEGER,
            sell_valor              INTEGER,
            tefas_status            VARCHAR,
            kap_link                VARCHAR,
            founder                 VARCHAR,
            manager                 VARCHAR,
            management_fee_annual   DOUBLE,
            management_fee_daily    DOUBLE,
            benchmark               VARCHAR,
            portfolio_managers_json VARCHAR,
            raw_json                VARCHAR,
            cached_at               TIMESTAMPTZ NOT NULL
        )
    """)

    con.execute("""
        CREATE TABLE IF NOT EXISTS fund_holdings_report (
            report_id         VARCHAR NOT NULL PRIMARY KEY,
            fund_code         VARCHAR NOT NULL,
            report_date       VARCHAR,
            disclosure_index  INTEGER,
            source_url        VARCHAR NOT NULL,
            filename          VARCHAR,
            parse_method      VARCHAR NOT NULL,
            sum_weight_pct    DOUBLE,
            item_count        INTEGER NOT NULL DEFAULT 0,
            confidence        VARCHAR NOT NULL,
            fill_rate_pct     DOUBLE,
            parser_version    INTEGER DEFAULT 1,
            parsed_at         TIMESTAMPTZ NOT NULL
        )
    """)
    con.execute(
        "ALTER TABLE fund_holdings_report ADD COLUMN IF NOT EXISTS parser_version INTEGER DEFAULT 1"
    )

    con.execute("""
        CREATE TABLE IF NOT EXISTS fund_holding_item (
            report_id       VARCHAR NOT NULL,
            fund_code       VARCHAR NOT NULL,
            canonical_id    VARCHAR NOT NULL,
            isin            VARCHAR,
            ticker          VARCHAR,
            raw_name        VARCHAR,
            asset_class     VARCHAR NOT NULL,
            currency        VARCHAR,
            market_value_tl DOUBLE,
            weight_pct      DOUBLE NOT NULL,
            PRIMARY KEY (report_id, canonical_id, asset_class)
        )
    """)


# ---------------------------------------------------------------------------
# TTL-aware generic helpers
# ---------------------------------------------------------------------------


def _now() -> datetime:
    return datetime.now(tz=timezone.utc)


def cache_get(table: str, key_col: str, key_val: Any, ttl_seconds: int) -> Any | None:
    """Return cached JSON string if fresh, else None."""
    with _lock:
        con = get()
        rows = con.execute(
            f"SELECT data_json, cached_at FROM {table} WHERE {key_col} = ?", [key_val]
        ).fetchall()
    if not rows:
        return None
    data_json, cached_at = rows[0]
    age = (_now() - cached_at).total_seconds()
    if age > ttl_seconds:
        return None
    return data_json


def cache_set(table: str, key_col: str, key_val: Any, data: Any) -> None:
    """Upsert serialised data into the given single-key cache table."""
    json_str = json.dumps(data, default=str)
    with _lock:
        con = get()
        con.execute(
            f"""
            INSERT INTO {table} ({key_col}, data_json, cached_at)
            VALUES (?, ?, ?)
            ON CONFLICT ({key_col}) DO UPDATE SET
                data_json  = excluded.data_json,
                cached_at  = excluded.cached_at
            """,
            [key_val, json_str, _now()],
        )


# ---------------------------------------------------------------------------
# Price cache helpers (range-aware)
# ---------------------------------------------------------------------------


def _merge_intervals(
    intervals: list[tuple[date, date]], max_gap_days: int = 4
) -> list[tuple[date, date]]:
    if not intervals:
        return []
    sorted_ivs = sorted(intervals, key=lambda iv: (iv[0], iv[1]))
    merged: list[tuple[date, date]] = [sorted_ivs[0]]
    for start, end in sorted_ivs[1:]:
        cur_start, cur_end = merged[-1]
        if start <= cur_end + timedelta(days=max_gap_days):
            merged[-1] = (cur_start, max(cur_end, end))
        else:
            merged.append((start, end))
    return merged


def _execute_batched_upsert(
    con: duckdb.DuckDBPyConnection,
    prefix_sql: str,
    suffix_sql: str,
    rows: list[tuple[Any, ...]],
    num_cols: int,
    batch_size: int = 500,
) -> None:
    """Insert rows in multi-row ``VALUES`` batches (100x+ faster than DuckDB executemany)."""
    if not rows:
        return
    row_ph = "(" + ",".join("?" * num_cols) + ")"
    for i in range(0, len(rows), batch_size):
        batch = rows[i : i + batch_size]
        values_sql = ",".join([row_ph] * len(batch))
        params = [val for tup in batch for val in tup]
        con.execute(f"{prefix_sql} VALUES {values_sql} {suffix_sql}", params)


def _record_fetch_ranges(
    con: duckdb.DuckDBPyConnection, range_rows: list[tuple[str, str, str, datetime]]
) -> None:
    if not range_rows:
        return
    _execute_batched_upsert(
        con,
        "INSERT INTO price_fetch_ranges (fund_code, start_date, end_date, fetched_at)",
        """
        ON CONFLICT (fund_code, start_date, end_date) DO UPDATE SET
            fetched_at = excluded.fetched_at
        """,
        range_rows,
        num_cols=4,
    )


def price_cache_get(
    fund_code: str, start_date: str, end_date: str, ttl_seconds: int
) -> list[dict] | None:
    """Return price rows for fund_code if the requested range is fully covered.

    Historical dates older than 3 days are treated as immutable and do not expire;
    only recent ranges touching the last 3 days are checked against `ttl_seconds`.
    """
    code = fund_code.strip().upper()
    req_start = date.fromisoformat(start_date)
    req_end = date.fromisoformat(end_date)
    today = date.today()
    eff_end = min(req_end, today)
    recent_cutoff = today - timedelta(days=3)
    now = _now()

    with _lock:
        con = get()
        rows = con.execute(
            """
            SELECT fund_code, date::VARCHAR, price, portfolio_size, share_count, person_count, cached_at
            FROM price_cache
            WHERE fund_code = ? AND date BETWEEN ? AND ?
            ORDER BY date
            """,
            [code, start_date, end_date],
        ).fetchall()
        if not rows:
            return None

        range_rows = con.execute(
            """
            SELECT start_date, end_date, fetched_at
            FROM price_fetch_ranges
            WHERE fund_code = ?
            """,
            [code],
        ).fetchall()

    # 1) Exact range-tracking coverage check (historical ranges immutable; recent ranges TTL-checked)
    valid_intervals: list[tuple[date, date]] = []
    for r_start, r_end, fetched_at in range_rows:
        s = r_start if isinstance(r_start, date) else date.fromisoformat(str(r_start))
        e = r_end if isinstance(r_end, date) else date.fromisoformat(str(r_end))
        age = (now - fetched_at).total_seconds()
        if e < recent_cutoff:
            if ttl_seconds > 0:
                valid_intervals.append((s, e))
        elif age <= ttl_seconds:
            valid_intervals.append((s, e))

    if range_rows:
        for iv_start, iv_end in _merge_intervals(valid_intervals):
            if iv_start <= req_start and iv_end >= eff_end:
                return _format_price_rows(rows)
        return None

    # 2) Legacy fallback heuristic for pre-migration rows without price_fetch_ranges records
    if eff_end >= recent_cutoff:
        newest_age = min((now - r[6]).total_seconds() for r in rows)
        if newest_age > ttl_seconds:
            return None
    elif ttl_seconds <= 0:
        return None

    first_dt = date.fromisoformat(rows[0][1])
    last_dt = date.fromisoformat(rows[-1][1])
    span_days = (eff_end - req_start).days
    if (
        (first_dt - req_start).days <= 5
        and (eff_end - last_dt).days <= 5
        and (span_days <= 14 or len(rows) >= int(span_days * 0.45))
    ):
        return _format_price_rows(rows)

    return None


def price_cache_missing_ranges(
    fund_code: str, start_date: str, end_date: str, ttl_seconds: int
) -> list[tuple[str, str]]:
    """Return only the missing or stale sub-ranges that need to be fetched from TEFAS.

    Returns `[]` when the full `[start_date, end_date]` range is already covered in cache.
    Avoids re-fetching 365 days when only the last few days are missing or stale.
    """
    if price_cache_get(fund_code, start_date, end_date, ttl_seconds) is not None:
        return []

    code = fund_code.strip().upper()
    req_start = date.fromisoformat(start_date)
    req_end = date.fromisoformat(end_date)
    today = date.today()
    eff_end = min(req_end, today)
    recent_cutoff = today - timedelta(days=3)
    now = _now()

    with _lock:
        con = get()
        row = con.execute(
            """
            SELECT MIN(date), MAX(date), COUNT(*), MAX(cached_at)
            FROM price_cache
            WHERE fund_code = ? AND date BETWEEN ? AND ?
            """,
            [code, start_date, end_date],
        ).fetchone()

    if not row or row[0] is None or row[1] is None or row[2] == 0:
        return [(start_date, end_date)]

    min_dt = row[0] if isinstance(row[0], date) else date.fromisoformat(str(row[0]))
    max_dt = row[1] if isinstance(row[1], date) else date.fromisoformat(str(row[1]))
    count = int(row[2])
    max_cached_at = row[3]

    # Eğer eldeki verinin kapladığı iç aralıkta ciddi boşluk varsa tamamını çek
    cached_span = (max_dt - min_dt).days
    if cached_span > 14 and count < int(cached_span * 0.45):
        return [(start_date, end_date)]

    missing: list[tuple[str, str]] = []
    if (min_dt - req_start).days > 5:
        head_end = min_dt - timedelta(days=1)
        if head_end >= req_start:
            missing.append((req_start.isoformat(), head_end.isoformat()))

    tail_stale = (
        eff_end >= recent_cutoff
        and max_cached_at is not None
        and (now - max_cached_at).total_seconds() > ttl_seconds
    )
    if (eff_end - max_dt).days > 3 or tail_stale:
        tail_start = max(req_start, max_dt - timedelta(days=3))
        if tail_start <= req_end:
            missing.append((tail_start.isoformat(), req_end.isoformat()))

    if not missing:
        # Sınırlar yakın ama price_fetch_ranges eksik; sadece son 7 günü tazele
        tail_start = max(req_start, eff_end - timedelta(days=7))
        missing.append((tail_start.isoformat(), req_end.isoformat()))

    return missing


def lookup_tefas_fund_type(fund_code: str) -> str | None:
    """Bilinen TEFAS fon tipini (YAT/EMK/BYF) cache'ten döndürür; yoksa None."""
    code = fund_code.strip().upper()
    with _lock:
        con = get()
        row = con.execute(
            "SELECT fund_type FROM fund_catalog WHERE fund_code = ? AND fund_type IS NOT NULL LIMIT 1",
            [code],
        ).fetchone()
        if row and row[0]:
            return str(row[0])
        row = con.execute(
            "SELECT fund_type FROM price_cache WHERE fund_code = ? AND fund_type IS NOT NULL LIMIT 1",
            [code],
        ).fetchone()
        if row and row[0]:
            return str(row[0])
    return None


def _format_price_rows(rows: list[tuple]) -> list[dict]:
    return [
        {
            "fund_code": r[0],
            "date": r[1],
            "price": r[2],
            "portfolio_size": r[3],
            "share_count": r[4],
            "person_count": r[5],
        }
        for r in rows
    ]


def price_cache_set(
    fund_code: str,
    rows: list[dict],
    *,
    start_date: str | None = None,
    end_date: str | None = None,
    fund_type: str | None = None,
) -> None:
    code = fund_code.strip().upper()
    now = _now()
    tuples = [
        (
            code,
            row["date"],
            row.get("price"),
            row.get("portfolio_size"),
            row.get("share_count"),
            row.get("person_count"),
            fund_type,
            now,
        )
        for row in rows
    ]
    range_rows: list[tuple[str, str, str, datetime]] = []
    if rows or (start_date is not None and end_date is not None):
        rec_start = start_date or min(r["date"] for r in rows)
        rec_end = end_date or max(r["date"] for r in rows)
        range_rows.append((code, rec_start, rec_end, now))

    with _lock:
        _price_cache_executemany(tuples)
        if range_rows:
            _record_fetch_ranges(get(), range_rows)


def price_cache_set_bulk(
    all_rows: list[tuple],
    *,
    start_date: str | None = None,
    end_date: str | None = None,
    fund_type: str | None = None,
) -> None:
    """Birden fazla fon için tüm satırları tek bir executemany çağrısında yaz.

    Her eleman:
        - 6-tuple: (fund_code, date_str, price, portfolio_size, share_count, person_count)
        - 7-tuple: (fund_code, date_str, price, portfolio_size, share_count, person_count, fund_type)
    """
    if not all_rows:
        return
    now = _now()
    tuples: list[tuple] = []
    codes: set[str] = set()
    for row in all_rows:
        code = str(row[0]).strip().upper()
        codes.add(code)
        if len(row) >= 7:
            row_ft = row[6] if row[6] is not None else fund_type
            tuples.append((code, row[1], row[2], row[3], row[4], row[5], row_ft, now))
        else:
            tuples.append((code, row[1], row[2], row[3], row[4], row[5], fund_type, now))

    range_rows: list[tuple[str, str, str, datetime]] = []
    if start_date is not None and end_date is not None:
        range_rows = [(c, start_date, end_date, now) for c in sorted(codes)]

    with _lock:
        _price_cache_executemany(tuples)
        if range_rows:
            _record_fetch_ranges(get(), range_rows)


def _price_cache_executemany(tuples: list[tuple]) -> None:
    if not tuples:
        return
    con = get()
    _execute_batched_upsert(
        con,
        """
        INSERT INTO price_cache (
            fund_code, date, price, portfolio_size, share_count, person_count, fund_type, cached_at
        )
        """,
        """
        ON CONFLICT (fund_code, date) DO UPDATE SET
            price          = excluded.price,
            portfolio_size = excluded.portfolio_size,
            share_count    = excluded.share_count,
            person_count   = excluded.person_count,
            fund_type      = COALESCE(excluded.fund_type, price_cache.fund_type),
            cached_at      = excluded.cached_at
        """,
        tuples,
        num_cols=8,
    )


# ---------------------------------------------------------------------------
# Fund catalog cache helpers
# ---------------------------------------------------------------------------


def fund_catalog_upsert(fund_type: str, entries: list[dict]) -> None:
    """Upsert fund catalog entries for a given fund_type (YAT/EMK/BYF)."""
    if not entries:
        return
    ft = fund_type.strip().upper()
    now = _now()
    tuples = [
        (
            str(e["fund_code"]).strip().upper(),
            str(e.get("title", "")),
            ft,
            e.get("price"),
            e.get("portfolio_size"),
            e.get("date"),
            now,
        )
        for e in entries
    ]
    with _lock:
        con = get()
        _execute_batched_upsert(
            con,
            """
            INSERT INTO fund_catalog (
                fund_code, title, fund_type, price, portfolio_size, latest_date, cached_at
            )
            """,
            """
            ON CONFLICT (fund_code) DO UPDATE SET
                title          = excluded.title,
                fund_type      = excluded.fund_type,
                price          = excluded.price,
                portfolio_size = excluded.portfolio_size,
                latest_date    = excluded.latest_date,
                cached_at      = excluded.cached_at
            """,
            tuples,
            num_cols=7,
        )


def fund_catalog_get(fund_type: str, ttl_seconds: int) -> list[dict] | None:
    """Return cached catalog rows for fund_type if present and fresh, else None."""
    ft = fund_type.strip().upper()
    with _lock:
        con = get()
        rows = con.execute(
            """
            SELECT fund_code, title, price, portfolio_size, latest_date::VARCHAR, cached_at
            FROM fund_catalog
            WHERE fund_type = ?
            ORDER BY portfolio_size DESC NULLS LAST
            """,
            [ft],
        ).fetchall()
    if not rows:
        return None
    oldest_age = max((_now() - r[5]).total_seconds() for r in rows)
    if oldest_age > ttl_seconds:
        return None
    return [
        {
            "fund_code": r[0],
            "title": r[1],
            "price": r[2],
            "portfolio_size": r[3],
            "date": r[4],
        }
        for r in rows
    ]


# ---------------------------------------------------------------------------
# Allocation cache helpers
# ---------------------------------------------------------------------------


def allocation_cache_get(fund_code: str, date_str: str, ttl_seconds: int) -> dict | None:
    code = fund_code.strip().upper()
    with _lock:
        con = get()
        rows = con.execute(
            "SELECT asset_json, cached_at FROM allocation_cache WHERE fund_code = ? AND date = ?",
            [code, date_str],
        ).fetchall()
    if not rows:
        return None
    asset_json, cached_at = rows[0]
    if (_now() - cached_at).total_seconds() > ttl_seconds:
        return None
    return json.loads(asset_json)


def allocation_cache_set(fund_code: str, date_str: str, assets: dict) -> None:
    code = fund_code.strip().upper()
    with _lock:
        con = get()
        con.execute(
            """
            INSERT INTO allocation_cache (fund_code, date, asset_json, cached_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT (fund_code, date) DO UPDATE SET
                asset_json = excluded.asset_json,
                cached_at  = excluded.cached_at
            """,
            [code, date_str, json.dumps(assets), _now()],
        )


def allocation_cache_set_bulk(entries: list[tuple[str, str, dict]]) -> int:
    """Bulk upsert allocation entries: list of ``(fund_code, date_str, assets_dict)``."""
    if not entries:
        return 0
    now = _now()
    tuples = [
        (code.strip().upper(), date_str, json.dumps(assets), now)
        for code, date_str, assets in entries
    ]
    with _lock:
        con = get()
        _execute_batched_upsert(
            con,
            "INSERT INTO allocation_cache (fund_code, date, asset_json, cached_at)",
            """
            ON CONFLICT (fund_code, date) DO UPDATE SET
                asset_json = excluded.asset_json,
                cached_at  = excluded.cached_at
            """,
            tuples,
            num_cols=4,
        )
    return len(tuples)


def allocation_cache_latest(fund_code: str, ttl_seconds: int) -> tuple[str, dict] | None:
    """Return newest ``(date_str, assets_dict)`` for *fund_code* if within *ttl_seconds*."""
    code = fund_code.strip().upper()
    with _lock:
        con = get()
        rows = con.execute(
            """
            SELECT date::VARCHAR, asset_json, cached_at
            FROM allocation_cache
            WHERE fund_code = ?
            ORDER BY date DESC
            LIMIT 1
            """,
            [code],
        ).fetchall()
    if not rows:
        return None
    date_str, asset_json, cached_at = rows[0]
    if (_now() - cached_at).total_seconds() > ttl_seconds:
        return None
    return str(date_str), json.loads(asset_json)


# ---------------------------------------------------------------------------
# Snapshot cache helpers
# ---------------------------------------------------------------------------


def snapshot_cache_get(fund_code: str, ttl_seconds: int) -> dict | None:
    code = fund_code.strip().upper()
    with _lock:
        con = get()
        rows = con.execute(
            "SELECT snapshot_json, cached_at FROM snapshot_cache WHERE fund_code = ?",
            [code],
        ).fetchall()
    if not rows:
        return None
    snapshot_json, cached_at = rows[0]
    if (_now() - cached_at).total_seconds() > ttl_seconds:
        return None
    return json.loads(snapshot_json)


def snapshot_cache_set(fund_code: str, snapshot: dict) -> None:
    code = fund_code.strip().upper()
    with _lock:
        con = get()
        con.execute(
            """
            INSERT INTO snapshot_cache (fund_code, snapshot_json, cached_at)
            VALUES (?, ?, ?)
            ON CONFLICT (fund_code) DO UPDATE SET
                snapshot_json = excluded.snapshot_json,
                cached_at     = excluded.cached_at
            """,
            [code, json.dumps(snapshot, default=str), _now()],
        )


# ---------------------------------------------------------------------------
# Document cache helpers (converted KAP attachment Markdown)
# ---------------------------------------------------------------------------


def document_cache_get(url: str, ttl_seconds: int, *, min_version: int = 1) -> dict | None:
    """Return cached converted document with pages/outline if fresh and version-compatible."""
    with _lock:
        con = get()
        rows = con.execute(
            """
            SELECT filename, content, total_chars, pages_json, outline_json,
                   page_count, extractor_version, cached_at
            FROM document_cache
            WHERE url = ?
            """,
            [url],
        ).fetchall()
    if not rows:
        return None
    (
        filename,
        content,
        total_chars,
        pages_json,
        outline_json,
        page_count,
        extractor_version,
        cached_at,
    ) = rows[0]
    if (_now() - cached_at).total_seconds() > ttl_seconds:
        return None
    eff_version = extractor_version if extractor_version is not None else 1
    if eff_version < min_version:
        return None
    pages = json.loads(pages_json) if pages_json else [content]
    outline = json.loads(outline_json) if outline_json else []
    full_content = (
        content
        if content
        else "\n\n".join(f"<!-- Sayfa {i} -->\n{p}" for i, p in enumerate(pages, 1))
    )
    return {
        "filename": filename,
        "content": full_content,
        "total_chars": total_chars,
        "pages": pages,
        "outline": outline,
        "page_count": page_count if page_count is not None else len(pages),
        "extractor_version": eff_version,
    }


def document_cache_set(
    url: str,
    filename: str,
    content: str,
    total_chars: int,
    *,
    pages: list[str] | None = None,
    outline: list[dict] | None = None,
    extractor_version: int = 1,
) -> None:
    """Upsert converted document text, pages, outline, and extractor version."""
    eff_pages = pages if pages is not None else [content]
    eff_outline = outline if outline is not None else []
    pages_json = json.dumps(eff_pages, ensure_ascii=False)
    outline_json = json.dumps(eff_outline, ensure_ascii=False)
    page_count = len(eff_pages)
    # Avoid storing identical text twice in DuckDB (pages_json is canonical; content is stitched on read)
    stored_content = "" if pages is not None and len(eff_pages) > 0 else content
    with _lock:
        con = get()
        con.execute(
            """
            INSERT INTO document_cache (
                url, filename, content, total_chars, pages_json, outline_json,
                page_count, extractor_version, cached_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (url) DO UPDATE SET
                filename          = excluded.filename,
                content           = excluded.content,
                total_chars       = excluded.total_chars,
                pages_json        = excluded.pages_json,
                outline_json      = excluded.outline_json,
                page_count        = excluded.page_count,
                extractor_version = excluded.extractor_version,
                cached_at         = excluded.cached_at
            """,
            [
                url,
                filename,
                stored_content,
                total_chars,
                pages_json,
                outline_json,
                page_count,
                extractor_version,
                _now(),
            ],
        )


# ---------------------------------------------------------------------------
# Disclosure FTS helpers
# ---------------------------------------------------------------------------


def fts_index_disclosure(d: dict) -> None:
    """Insert or replace a disclosure record in the FTS table."""
    with _lock:
        con = get()
        con.execute(
            """
            INSERT INTO disclosure_fts (disclosure_index, fund_code, company_name, subject, summary, publish_date, url)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (disclosure_index) DO UPDATE SET
                subject      = excluded.subject,
                summary      = excluded.summary,
                publish_date = excluded.publish_date
            """,
            [
                d["index"],
                d.get("fund_code", ""),
                d.get("company_name", ""),
                d.get("subject", ""),
                d.get("summary", ""),
                d.get("publish_date", ""),
                d.get("url", ""),
            ],
        )


def fts_search(
    query: str, fund_code: str | None, start_date: str | None, end_date: str | None, limit: int
) -> list[dict]:
    """Full-text search over disclosure subject + summary using DuckDB LIKE."""
    conditions = ["(subject ILIKE ? OR summary ILIKE ?)"]
    params: list[Any] = [f"%{query}%", f"%{query}%"]

    if fund_code:
        conditions.append("fund_code = ?")
        params.append(fund_code.upper())
    if start_date:
        conditions.append("publish_date >= ?")
        params.append(start_date)
    if end_date:
        conditions.append("publish_date <= ?")
        params.append(end_date)

    where = " AND ".join(conditions)
    with _lock:
        con = get()
        rows = con.execute(
            f"""
            SELECT disclosure_index, fund_code, company_name, subject, summary, publish_date::VARCHAR, url
            FROM disclosure_fts
            WHERE {where}
            ORDER BY publish_date DESC
            LIMIT ?
            """,
            params + [limit],
        ).fetchall()

    return [
        {
            "index": r[0],
            "fund_code": r[1],
            "company_name": r[2],
            "subject": r[3],
            "summary": r[4],
            "publish_date": r[5],
            "url": r[6],
        }
        for r in rows
    ]


# ---------------------------------------------------------------------------
# Fund group lookup
# ---------------------------------------------------------------------------


def lookup_fund_group(fund_code: str) -> str | None:
    """fund_list_cache'ten fon koduna ait KAP grup kodunu döndürür.

    cache_key formatı: 'kap_funds:{GROUP}:active' veya 'kap_funds:{GROUP}:all'
    Dönen değer örn: 'YF', 'BYF', 'EYF'.  Bulunamazsa None.
    """
    with _lock:
        con = get()
        rows = con.execute(
            "SELECT cache_key, data_json FROM fund_list_cache WHERE cache_key LIKE 'kap_funds:%'"
        ).fetchall()
    code_upper = fund_code.strip().upper()
    for cache_key, data_json in rows:
        try:
            funds = json.loads(data_json)
            if any(f.get("code", "").upper() == code_upper for f in funds):
                # 'kap_funds:YF:active' → 'YF'
                parts = cache_key.split(":")
                if len(parts) >= 2:
                    return parts[1]
        except Exception:
            continue
    return None


def lookup_fund_oid(fund_code: str) -> str | None:
    """fund_list_cache'ten fon koduna ait KAP OID'ini döndürür.

    Dönen değer 32 karakterli hex OID (örn. '4028328c950ba8c70195140f682921da').
    Bulunamazsa None.
    """
    with _lock:
        con = get()
        rows = con.execute(
            "SELECT data_json FROM fund_list_cache WHERE cache_key LIKE 'kap_funds:%'"
        ).fetchall()
    code_upper = fund_code.strip().upper()
    for (data_json,) in rows:
        try:
            funds = json.loads(data_json)
            for f in funds:
                if f.get("code", "").upper() == code_upper:
                    oid = f.get("oid", "")
                    return oid if oid else None
        except Exception:
            continue
    return None


def lookup_fund_permalink(fund_code: str) -> str | None:
    """Return a fund's KAP permalink slug from ``fund_list_cache`` or ``fund_metadata``."""
    code_upper = fund_code.strip().upper()
    with _lock:
        con = get()
        rows = con.execute(
            "SELECT data_json FROM fund_list_cache WHERE cache_key LIKE 'kap_funds:%'"
        ).fetchall()
    for (data_json,) in rows:
        try:
            funds = json.loads(data_json)
            for f in funds:
                if f.get("code", "").upper() == code_upper:
                    slug = (f.get("permalink") or "").strip().strip("/")
                    if slug:
                        return slug
        except Exception:
            continue
    # Fallback to kap_link stored in fund_metadata
    with _lock:
        con = get()
        meta_row = con.execute(
            "SELECT kap_link FROM fund_metadata WHERE fund_code = ?", [code_upper]
        ).fetchone()
    if meta_row and meta_row[0]:
        kap_link = str(meta_row[0]).strip()
        for marker in ("/genel/", "/ozet/"):
            if marker in kap_link:
                slug = kap_link.split(marker, 1)[1].strip("/")
                if slug:
                    return slug
    return None


# ---------------------------------------------------------------------------
# Sync state & watchlist helpers (v2 warehouse)
# ---------------------------------------------------------------------------


def sync_state_get(dataset: str, scope: str) -> dict | None:
    """Return sync state row for ``(dataset, scope)`` or ``None``."""
    with _lock:
        con = get()
        row = con.execute(
            """
            SELECT dataset, scope, earliest_date::VARCHAR, latest_date::VARCHAR,
                   last_run_at::VARCHAR, last_status, last_error, rows_synced
            FROM sync_state
            WHERE dataset = ? AND scope = ?
            """,
            [dataset, scope],
        ).fetchone()
    if not row:
        return None
    return {
        "dataset": row[0],
        "scope": row[1],
        "earliest_date": row[2],
        "latest_date": row[3],
        "last_run_at": row[4],
        "last_status": row[5],
        "last_error": row[6],
        "rows_synced": row[7],
    }


def sync_state_list() -> list[dict]:
    """Return all sync state rows ordered by ``dataset, scope``."""
    with _lock:
        con = get()
        rows = con.execute(
            """
            SELECT dataset, scope, earliest_date::VARCHAR, latest_date::VARCHAR,
                   last_run_at::VARCHAR, last_status, last_error, rows_synced
            FROM sync_state
            ORDER BY dataset, scope
            """
        ).fetchall()
    return [
        {
            "dataset": r[0],
            "scope": r[1],
            "earliest_date": r[2],
            "latest_date": r[3],
            "last_run_at": r[4],
            "last_status": r[5],
            "last_error": r[6],
            "rows_synced": r[7],
        }
        for r in rows
    ]


def sync_state_upsert(
    dataset: str,
    scope: str,
    *,
    earliest_date: str | None = None,
    latest_date: str | None = None,
    status: str = "ok",
    error: str | None = None,
    rows_synced: int = 0,
) -> None:
    """Upsert sync progress, expanding date bounds and accumulating rows_synced."""
    now = _now()
    with _lock:
        con = get()
        con.execute(
            """
            INSERT INTO sync_state (
                dataset, scope, earliest_date, latest_date,
                last_run_at, last_status, last_error, rows_synced
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (dataset, scope) DO UPDATE SET
                earliest_date = CASE
                    WHEN sync_state.earliest_date IS NULL THEN excluded.earliest_date
                    WHEN excluded.earliest_date IS NULL THEN sync_state.earliest_date
                    ELSE LEAST(sync_state.earliest_date, excluded.earliest_date)
                END,
                latest_date = CASE
                    WHEN sync_state.latest_date IS NULL THEN excluded.latest_date
                    WHEN excluded.latest_date IS NULL THEN sync_state.latest_date
                    ELSE GREATEST(sync_state.latest_date, excluded.latest_date)
                END,
                last_run_at = excluded.last_run_at,
                last_status = excluded.last_status,
                last_error  = excluded.last_error,
                rows_synced = sync_state.rows_synced + excluded.rows_synced
            """,
            [dataset, scope, earliest_date, latest_date, now, status, error, int(rows_synced)],
        )


def watchlist_list() -> list[dict]:
    """Return all watched funds ordered by priority descending, code ascending."""
    with _lock:
        con = get()
        rows = con.execute(
            """
            SELECT fund_code, priority, notes, added_at::VARCHAR
            FROM watchlist
            ORDER BY priority DESC, fund_code ASC
            """
        ).fetchall()
    return [
        {
            "fund_code": r[0],
            "priority": r[1],
            "notes": r[2],
            "added_at": r[3],
        }
        for r in rows
    ]


def watchlist_add(fund_code: str, *, priority: int = 1, notes: str = "") -> dict:
    """Add or update a fund in the local watchlist."""
    code = fund_code.strip().upper()
    now = _now()
    with _lock:
        con = get()
        con.execute(
            """
            INSERT INTO watchlist (fund_code, priority, notes, added_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT (fund_code) DO UPDATE SET
                priority = excluded.priority,
                notes    = excluded.notes
            """,
            [code, int(priority), notes, now],
        )
        row = con.execute(
            "SELECT fund_code, priority, notes, added_at::VARCHAR FROM watchlist WHERE fund_code = ?",
            [code],
        ).fetchone()
    return {
        "fund_code": row[0],
        "priority": row[1],
        "notes": row[2],
        "added_at": row[3],
    }


def watchlist_remove(fund_code: str) -> bool:
    """Remove a fund from the watchlist. Returns ``True`` if a row was deleted."""
    code = fund_code.strip().upper()
    with _lock:
        con = get()
        exists = con.execute(
            "SELECT 1 FROM watchlist WHERE fund_code = ? LIMIT 1", [code]
        ).fetchone()
        if not exists:
            return False
        con.execute("DELETE FROM watchlist WHERE fund_code = ?", [code])
    return True


# ---------------------------------------------------------------------------
# Fund metadata & structured holdings helpers (v3)
# ---------------------------------------------------------------------------


def fund_metadata_get(fund_code: str, ttl_seconds: int) -> dict | None:
    """Return cached fund metadata dict if fresh, else ``None``."""
    code = fund_code.strip().upper()
    with _lock:
        con = get()
        row = con.execute(
            """
            SELECT fund_code, isin, title, category, is_equity_intensive, risk_value,
                   buy_valor, sell_valor, tefas_status, kap_link, founder, manager,
                   management_fee_annual, management_fee_daily, benchmark,
                   portfolio_managers_json, raw_json, cached_at
            FROM fund_metadata
            WHERE fund_code = ?
            """,
            [code],
        ).fetchone()
    if not row:
        return None
    cached_at = row[17]
    if (_now() - cached_at).total_seconds() > ttl_seconds:
        return None
    managers = json.loads(row[15]) if row[15] else []
    extra: dict[str, Any] = {}
    if row[16]:
        try:
            raw_obj = json.loads(row[16])
            if isinstance(raw_obj, dict):
                extra = raw_obj
        except (TypeError, ValueError):
            extra = {}

    result: dict[str, Any] = {
        **extra,
        "fund_code": row[0],
        "isin": row[1],
        "title": row[2],
        "category": row[3],
        "is_equity_intensive": row[4],
        "risk_value": row[5],
        "buy_valor": row[6],
        "sell_valor": row[7],
        "tefas_status": row[8],
        "kap_link": row[9],
        "founder": row[10],
        "manager": row[11],
        "management_fee_annual": row[12],
        "management_fee_daily": row[13],
        "benchmark": row[14],
        "portfolio_managers": managers,
    }
    return result


def fund_metadata_set(fund_code: str, data: dict) -> None:
    """Upsert fund metadata record into ``fund_metadata``."""
    code = fund_code.strip().upper()
    managers_json = json.dumps(data.get("portfolio_managers") or [], ensure_ascii=False)
    raw_json = json.dumps(data, ensure_ascii=False, default=str)
    with _lock:
        con = get()
        con.execute(
            """
            INSERT INTO fund_metadata (
                fund_code, isin, title, category, is_equity_intensive, risk_value,
                buy_valor, sell_valor, tefas_status, kap_link, founder, manager,
                management_fee_annual, management_fee_daily, benchmark,
                portfolio_managers_json, raw_json, cached_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (fund_code) DO UPDATE SET
                isin                    = COALESCE(excluded.isin, fund_metadata.isin),
                title                   = COALESCE(excluded.title, fund_metadata.title),
                category                = COALESCE(excluded.category, fund_metadata.category),
                is_equity_intensive     = COALESCE(excluded.is_equity_intensive, fund_metadata.is_equity_intensive),
                risk_value              = COALESCE(excluded.risk_value, fund_metadata.risk_value),
                buy_valor               = COALESCE(excluded.buy_valor, fund_metadata.buy_valor),
                sell_valor              = COALESCE(excluded.sell_valor, fund_metadata.sell_valor),
                tefas_status            = COALESCE(excluded.tefas_status, fund_metadata.tefas_status),
                kap_link                = COALESCE(excluded.kap_link, fund_metadata.kap_link),
                founder                 = COALESCE(excluded.founder, fund_metadata.founder),
                manager                 = COALESCE(excluded.manager, fund_metadata.manager),
                management_fee_annual   = COALESCE(excluded.management_fee_annual, fund_metadata.management_fee_annual),
                management_fee_daily    = COALESCE(excluded.management_fee_daily, fund_metadata.management_fee_daily),
                benchmark               = COALESCE(excluded.benchmark, fund_metadata.benchmark),
                portfolio_managers_json = excluded.portfolio_managers_json,
                raw_json                = excluded.raw_json,
                cached_at               = excluded.cached_at
            """,
            [
                code,
                data.get("isin"),
                data.get("title"),
                data.get("category"),
                data.get("is_equity_intensive"),
                data.get("risk_value"),
                data.get("buy_valor"),
                data.get("sell_valor"),
                data.get("tefas_status"),
                data.get("kap_link"),
                data.get("founder"),
                data.get("manager"),
                data.get("management_fee_annual"),
                data.get("management_fee_daily"),
                data.get("benchmark"),
                managers_json,
                raw_json,
                _now(),
            ],
        )


def _format_holdings_report(row: tuple, items: list[tuple]) -> dict:
    holdings = [
        {
            "canonical_id": it[0],
            "isin": it[1],
            "ticker": it[2],
            "raw_name": it[3],
            "asset_class": it[4],
            "currency": it[5],
            "market_value_tl": it[6],
            "weight_pct": it[7],
        }
        for it in items
    ]
    summary: dict[str, float] = {}
    for h in holdings:
        ac = h["asset_class"]
        summary[ac] = round(summary.get(ac, 0.0) + (h["weight_pct"] or 0.0), 2)

    return {
        "report_id": row[0],
        "fund_code": row[1],
        "report_date": row[2],
        "disclosure_index": row[3],
        "source_url": row[4],
        "filename": row[5],
        "parse_method": row[6],
        "sum_weight_pct": row[7],
        "item_count": row[8],
        "confidence": row[9],
        "fill_rate_pct": row[10],
        "parser_version": row[11] if row[11] is not None else 1,
        "parsed_at": row[12],
        "asset_class_summary": dict(sorted(summary.items(), key=lambda kv: kv[1], reverse=True)),
        "holdings": holdings,
    }


def holdings_report_get_by_url(source_url: str) -> dict | None:
    """Return stored holdings report and items for *source_url*, or ``None``."""
    with _lock:
        con = get()
        row = con.execute(
            """
            SELECT report_id, fund_code, report_date, disclosure_index, source_url,
                   filename, parse_method, sum_weight_pct, item_count, confidence,
                   fill_rate_pct, parser_version, parsed_at::VARCHAR
            FROM fund_holdings_report
            WHERE source_url = ?
            ORDER BY parsed_at DESC
            LIMIT 1
            """,
            [source_url],
        ).fetchone()
        if not row:
            return None
        items = con.execute(
            """
            SELECT canonical_id, isin, ticker, raw_name, asset_class, currency,
                   market_value_tl, weight_pct
            FROM fund_holding_item
            WHERE report_id = ?
            ORDER BY weight_pct DESC
            """,
            [row[0]],
        ).fetchall()
    return _format_holdings_report(row, items)


def holdings_report_latest(fund_code: str) -> dict | None:
    """Return newest stored holdings report for *fund_code*, or ``None``."""
    code = fund_code.strip().upper()
    with _lock:
        con = get()
        row = con.execute(
            """
            SELECT report_id, fund_code, report_date, disclosure_index, source_url,
                   filename, parse_method, sum_weight_pct, item_count, confidence,
                   fill_rate_pct, parser_version, parsed_at::VARCHAR
            FROM fund_holdings_report
            WHERE fund_code = ?
            ORDER BY COALESCE(report_date, '') DESC, parsed_at DESC
            LIMIT 1
            """,
            [code],
        ).fetchone()
        if not row:
            return None
        items = con.execute(
            """
            SELECT canonical_id, isin, ticker, raw_name, asset_class, currency,
                   market_value_tl, weight_pct
            FROM fund_holding_item
            WHERE report_id = ?
            ORDER BY weight_pct DESC
            """,
            [row[0]],
        ).fetchall()
    return _format_holdings_report(row, items)


def holdings_report_save(report: dict, items: list[dict]) -> None:
    """Upsert a parsed holdings report header and replace its holding items."""
    report_id = str(report["report_id"])
    fund_code = str(report["fund_code"]).strip().upper()
    now = _now()
    item_rows = [
        (
            report_id,
            fund_code,
            str(it["canonical_id"]),
            it.get("isin"),
            it.get("ticker"),
            it.get("raw_name"),
            str(it.get("asset_class") or "other"),
            it.get("currency"),
            it.get("market_value_tl"),
            float(it["weight_pct"]),
        )
        for it in items
    ]
    with _lock:
        con = get()
        con.execute("DELETE FROM fund_holding_item WHERE report_id = ?", [report_id])
        con.execute(
            """
            INSERT INTO fund_holdings_report (
                report_id, fund_code, report_date, disclosure_index, source_url,
                filename, parse_method, sum_weight_pct, item_count, confidence,
                fill_rate_pct, parser_version, parsed_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (report_id) DO UPDATE SET
                report_date      = excluded.report_date,
                disclosure_index = excluded.disclosure_index,
                source_url       = excluded.source_url,
                filename         = excluded.filename,
                parse_method     = excluded.parse_method,
                sum_weight_pct   = excluded.sum_weight_pct,
                item_count       = excluded.item_count,
                confidence       = excluded.confidence,
                fill_rate_pct    = excluded.fill_rate_pct,
                parser_version   = excluded.parser_version,
                parsed_at        = excluded.parsed_at
            """,
            [
                report_id,
                fund_code,
                report.get("report_date"),
                report.get("disclosure_index"),
                str(report["source_url"]),
                report.get("filename"),
                str(report.get("parse_method") or "deterministic_spk"),
                report.get("sum_weight_pct"),
                len(item_rows),
                str(report.get("confidence") or "low"),
                report.get("fill_rate_pct"),
                int(report.get("parser_version") or 1),
                now,
            ],
        )
        _execute_batched_upsert(
            con,
            """
            INSERT INTO fund_holding_item (
                report_id, fund_code, canonical_id, isin, ticker, raw_name,
                asset_class, currency, market_value_tl, weight_pct
            )
            """,
            """
            ON CONFLICT (report_id, canonical_id, asset_class) DO UPDATE SET
                isin            = excluded.isin,
                ticker          = excluded.ticker,
                raw_name        = excluded.raw_name,
                currency        = excluded.currency,
                market_value_tl = excluded.market_value_tl,
                weight_pct      = excluded.weight_pct
            """,
            item_rows,
            num_cols=10,
        )


# ---------------------------------------------------------------------------
# Cache invalidation
# ---------------------------------------------------------------------------


def purge_fund(fund_code: str) -> None:
    """Delete all cached data for a single fund code."""
    code = fund_code.strip().upper()
    with _lock:
        con = get()
        con.execute("DELETE FROM price_cache WHERE fund_code = ?", [code])
        con.execute("DELETE FROM price_fetch_ranges WHERE fund_code = ?", [code])
        con.execute("DELETE FROM allocation_cache WHERE fund_code = ?", [code])
        con.execute("DELETE FROM snapshot_cache WHERE fund_code = ?", [code])
        con.execute("DELETE FROM metrics_cache WHERE cache_key LIKE ?", [f"{code}:%"])
        con.execute(
            "DELETE FROM disclosure_cache WHERE cache_key LIKE ?", [f"disclosures:{code}:%"]
        )
        con.execute("DELETE FROM disclosure_fts WHERE fund_code = ?", [code])
        con.execute("DELETE FROM fund_catalog WHERE fund_code = ?", [code])
        con.execute("DELETE FROM fund_metadata WHERE fund_code = ?", [code])
        con.execute("DELETE FROM fund_holding_item WHERE fund_code = ?", [code])
        con.execute("DELETE FROM fund_holdings_report WHERE fund_code = ?", [code])
    logger.info("Purged all cache for fund %s", code)


def cache_status() -> dict:
    """Return row counts, DB file path, and approximate size for each cache table."""
    tables = [
        "price_cache",
        "price_fetch_ranges",
        "allocation_cache",
        "snapshot_cache",
        "fund_list_cache",
        "fund_catalog",
        "disclosure_cache",
        "disclosure_detail_cache",
        "document_cache",
        "metrics_cache",
        "disclosure_fts",
        "sync_state",
        "watchlist",
        "fund_metadata",
        "fund_holdings_report",
        "fund_holding_item",
    ]
    result: dict[str, Any] = {}
    with _lock:
        con = get()
        for t in tables:
            row = con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()
            result[t] = {"rows": row[0] if row else 0}
        db_path = _db_path

    if db_path:
        result["db_file"] = db_path
        p = Path(db_path)
        if p.exists():
            result["db_file_size_mb"] = round(p.stat().st_size / 1024 / 1024, 2)
    return result
