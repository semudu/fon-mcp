"""Portfolio-independent DuckDB market warehouse export/import via ZSTD Parquet ZIP."""

from __future__ import annotations

import json
import tempfile
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fon_mcp import _db as db
from fon_mcp._holdings import PARSER_VERSION

FORMAT_VERSION = 1

PUBLIC_TABLES: tuple[str, ...] = (
    "price_cache",
    "price_fetch_ranges",
    "allocation_cache",
    "fund_catalog",
    "fund_metadata",
    "fund_holdings_report",
    "fund_holding_item",
    "disclosure_fts",
    "sync_state",
)

ALL_PORTABLE_TABLES: tuple[str, ...] = (*PUBLIC_TABLES, "watchlist")


def _select_tables(tables: list[str] | None, *, include_watchlist: bool) -> list[str]:
    allowed = ALL_PORTABLE_TABLES if include_watchlist else PUBLIC_TABLES
    if not tables:
        return list(allowed)
    allowed_set = set(allowed)
    selected = [t.strip() for t in tables if t.strip() in allowed_set]
    if not selected:
        raise ValueError(f"No valid portable tables selected. Allowed: {', '.join(allowed)}")
    return list(dict.fromkeys(selected))


def export_warehouse(
    output_zip: str | Path,
    *,
    tables: list[str] | None = None,
    include_watchlist: bool = False,
) -> dict[str, Any]:
    """Export public market warehouse tables as a portable ZSTD-compressed Parquet ZIP."""
    out_path = Path(output_zip).expanduser().resolve()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    selected = _select_tables(tables, include_watchlist=include_watchlist)
    counts: dict[str, int] = {}

    with tempfile.TemporaryDirectory() as td:
        tmp_dir = Path(td)
        with db._lock:
            con = db.get()
            for table in selected:
                cnt_row = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
                counts[table] = int(cnt_row[0]) if cnt_row else 0
                pq_path = (tmp_dir / f"{table}.parquet").as_posix().replace("'", "''")
                con.execute(f"COPY {table} TO '{pq_path}' (FORMAT PARQUET, COMPRESSION ZSTD)")

        manifest = {
            "format_version": FORMAT_VERSION,
            "exported_at": datetime.now(timezone.utc).isoformat(),
            "parser_version": PARSER_VERSION,
            "include_watchlist": include_watchlist,
            "tables": counts,
            "total_rows": sum(counts.values()),
        }
        manifest_path = tmp_dir / "manifest.json"
        manifest_path.write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
        )

        with zipfile.ZipFile(out_path, "w", compression=zipfile.ZIP_STORED) as zf:
            zf.write(manifest_path, arcname="manifest.json")
            for table in selected:
                pq_file = tmp_dir / f"{table}.parquet"
                zf.write(pq_file, arcname=f"{table}.parquet")

    return {
        "output_zip": str(out_path),
        "size_mb": round(out_path.stat().st_size / 1024 / 1024, 3),
        **manifest,
    }


def import_warehouse(
    input_zip: str | Path,
    *,
    mode: str = "merge",
    tables: list[str] | None = None,
) -> dict[str, Any]:
    """Import a Parquet ZIP warehouse package into the local DuckDB idempotently."""
    if mode not in ("merge", "replace"):
        raise ValueError("mode must be 'merge' or 'replace'")
    in_path = Path(input_zip).expanduser().resolve()
    if not in_path.exists():
        raise FileNotFoundError(f"Archive not found: {in_path}")

    requested_set = {t.strip() for t in tables if t.strip()} if tables else None
    imported: dict[str, int] = {}

    with tempfile.TemporaryDirectory() as td:
        tmp_dir = Path(td)
        with zipfile.ZipFile(in_path, "r") as zf:
            names = set(zf.namelist())
            if "manifest.json" not in names:
                raise ValueError("Invalid warehouse archive: missing manifest.json")
            manifest = json.loads(zf.read("manifest.json").decode("utf-8"))
            zf.extractall(tmp_dir)

        with db._lock:
            con = db.get()
            for table in ALL_PORTABLE_TABLES:
                if requested_set is not None and table not in requested_set:
                    continue
                pq_file = tmp_dir / f"{table}.parquet"
                if not pq_file.exists():
                    continue

                pq_sql = pq_file.as_posix().replace("'", "''")
                target_cols = [
                    str(r[1]) for r in con.execute(f"PRAGMA table_info('{table}')").fetchall()
                ]
                pq_cols = [
                    str(r[0])
                    for r in con.execute(
                        f"DESCRIBE SELECT * FROM read_parquet('{pq_sql}')"
                    ).fetchall()
                ]
                pq_col_set = set(pq_cols)
                common_cols = [c for c in target_cols if c in pq_col_set]
                if not common_cols:
                    continue

                col_list = ", ".join(f'"{c}"' for c in common_cols)
                if mode == "replace":
                    con.execute(f"DELETE FROM {table}")

                cnt_row = con.execute(f"SELECT COUNT(*) FROM read_parquet('{pq_sql}')").fetchone()
                row_count = int(cnt_row[0]) if cnt_row else 0
                if row_count > 0:
                    con.execute(
                        f"INSERT OR REPLACE INTO {table} ({col_list}) "
                        f"SELECT {col_list} FROM read_parquet('{pq_sql}')"
                    )
                imported[table] = row_count

    return {
        "input_zip": str(in_path),
        "mode": mode,
        "archive_format_version": manifest.get("format_version"),
        "archive_exported_at": manifest.get("exported_at"),
        "tables_imported": imported,
        "total_rows": sum(imported.values()),
    }
