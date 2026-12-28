"""Tests for DuckDB cache layer (_db.py)."""

from __future__ import annotations

import json

from fon_mcp import _db as db


class TestPriceCache:
    def test_set_and_get(self):
        rows = [
            {
                "date": "2025-01-02",
                "price": 10.5,
                "portfolio_size": 1e9,
                "share_count": 1e8,
                "person_count": 500,
            },
            {
                "date": "2025-01-03",
                "price": 11.0,
                "portfolio_size": 1.1e9,
                "share_count": 1e8,
                "person_count": 510,
            },
        ]
        db.price_cache_set("AAK", rows)
        result = db.price_cache_get("AAK", "2025-01-02", "2025-01-03", ttl_seconds=3600)
        assert result is not None
        assert len(result) == 2
        assert result[0]["price"] == 10.5
        assert result[1]["price"] == 11.0

    def test_cache_miss_for_unknown_fund(self):
        result = db.price_cache_get("UNKNOWN", "2025-01-01", "2025-01-31", ttl_seconds=3600)
        assert result is None

    def test_cache_returns_none_when_no_rows_in_range(self):
        rows = [
            {
                "date": "2024-01-01",
                "price": 5.0,
                "portfolio_size": None,
                "share_count": None,
                "person_count": None,
            }
        ]
        db.price_cache_set("AAK", rows)
        # Query a different range — should return None (no rows found)
        result = db.price_cache_get("AAK", "2025-06-01", "2025-06-30", ttl_seconds=3600)
        assert result is None


class TestAllocationCache:
    def test_set_and_get(self):
        data = {
            "assets": {"hs": 0.60, "dt": 0.40},
            "asset_names": {"hs": "Hisse Senedi", "dt": "Devlet Tahvili"},
        }
        db.allocation_cache_set("TI2", "2025-01-02", data)
        result = db.allocation_cache_get("TI2", "2025-01-02", ttl_seconds=3600)
        assert result is not None
        assert result["assets"]["hs"] == 0.60

    def test_miss_on_unknown_fund(self):
        result = db.allocation_cache_get("XYZ", "2025-01-01", ttl_seconds=3600)
        assert result is None


class TestSnapshotCache:
    def test_set_and_get(self):
        data = {"fund_code": "IPB", "price": 25.5, "daily_return_pct": 0.5}
        db.snapshot_cache_set("IPB", data)
        result = db.snapshot_cache_get("IPB", ttl_seconds=3600)
        assert result is not None
        assert result["price"] == 25.5

    def test_miss_on_unknown(self):
        assert db.snapshot_cache_get("NONE", ttl_seconds=3600) is None


class TestGenericCache:
    def test_set_and_get_dict(self):
        payload = [{"code": "YF", "name": "Yatırım Fonu"}]
        db.cache_set("fund_list_cache", "cache_key", "test-key", payload)
        raw = db.cache_get("fund_list_cache", "cache_key", "test-key", ttl_seconds=3600)
        assert raw is not None
        parsed = json.loads(raw)
        assert parsed[0]["code"] == "YF"

    def test_miss_returns_none(self):
        assert db.cache_get("fund_list_cache", "cache_key", "no-such-key", ttl_seconds=3600) is None


class TestFTSIndex:
    def test_index_and_search(self):
        db.fts_index_disclosure(
            {
                "index": 1001,
                "fund_code": "THF",
                "company_name": "Tacirler Portföy",
                "subject": "KESINLESEN_PORTFOY_BILGILERI",
                "summary": "Kesinleşen portföy bilgileri açıklaması",
                "publish_date": "2025-03-01",
                "url": "https://www.kap.org.tr/tr/Bildirim/1001",
            }
        )
        results = db.fts_search("portföy", "THF", None, None, 10)
        assert len(results) >= 1
        assert results[0]["fund_code"] == "THF"

    def test_search_no_results(self):
        results = db.fts_search("yokböylebirşey", None, None, None, 10)
        assert results == []


class TestRangeAwarePriceCache:
    def test_partial_range_returns_miss(self):
        db.price_cache_set(
            "AAK",
            [
                {
                    "date": "2025-01-10",
                    "price": 10.0,
                    "portfolio_size": 1e9,
                    "share_count": 1e8,
                    "person_count": 500,
                }
            ],
            start_date="2025-01-10",
            end_date="2025-01-10",
        )
        assert db.price_cache_get("AAK", "2024-01-10", "2025-01-10", ttl_seconds=3600) is None

    def test_merged_covering_ranges_hit(self):
        db.price_cache_set(
            "AAK",
            [
                {
                    "date": "2025-01-02",
                    "price": 10.0,
                    "portfolio_size": 1e9,
                    "share_count": 1e8,
                    "person_count": 500,
                },
                {
                    "date": "2025-01-03",
                    "price": 10.2,
                    "portfolio_size": 1e9,
                    "share_count": 1e8,
                    "person_count": 500,
                },
            ],
            start_date="2025-01-01",
            end_date="2025-01-05",
        )
        db.price_cache_set(
            "AAK",
            [
                {
                    "date": "2025-01-07",
                    "price": 10.5,
                    "portfolio_size": 1e9,
                    "share_count": 1e8,
                    "person_count": 500,
                },
            ],
            start_date="2025-01-06",
            end_date="2025-01-10",
        )
        hit = db.price_cache_get("AAK", "2025-01-01", "2025-01-10", ttl_seconds=3600)
        assert hit is not None
        assert len(hit) == 3

    def test_fund_type_not_overwritten_by_none(self):
        row = {
            "date": "2025-01-02",
            "price": 10.0,
            "portfolio_size": 1e9,
            "share_count": 1e8,
            "person_count": 100,
        }
        db.price_cache_set("GLDTR", [row], fund_type="BYF")
        db.price_cache_set("GLDTR", [row], fund_type=None)

        with db.cursor() as con:
            ft = con.execute(
                "SELECT fund_type FROM price_cache WHERE fund_code = 'GLDTR'"
            ).fetchone()
        assert ft == ("BYF",)

    def test_historical_prices_do_not_expire(self):
        from datetime import datetime, timedelta, timezone

        db.price_cache_set(
            "OLD",
            [
                {
                    "date": "2024-01-02",
                    "price": 10.0,
                    "portfolio_size": 1e9,
                    "share_count": 1e8,
                    "person_count": 100,
                },
                {
                    "date": "2024-01-03",
                    "price": 10.5,
                    "portfolio_size": 1e9,
                    "share_count": 1e8,
                    "person_count": 100,
                },
            ],
            start_date="2024-01-02",
            end_date="2024-01-03",
        )
        old_ts = datetime.now(tz=timezone.utc) - timedelta(days=10)
        with db.cursor() as con:
            con.execute("UPDATE price_cache SET cached_at = ? WHERE fund_code = 'OLD'", [old_ts])
            con.execute(
                "UPDATE price_fetch_ranges SET fetched_at = ? WHERE fund_code = 'OLD'", [old_ts]
            )

        hit = db.price_cache_get("OLD", "2024-01-02", "2024-01-03", ttl_seconds=60)
        assert hit is not None
        assert len(hit) == 2

    def test_missing_ranges_returns_only_delta_tail(self):
        from datetime import date, timedelta

        today = date.today()
        start = today - timedelta(days=100)
        cached_end = today - timedelta(days=10)
        rows = [
            {
                "date": (start + timedelta(days=i)).isoformat(),
                "price": 10.0 + i * 0.01,
                "portfolio_size": 1e9,
                "share_count": 1e8,
                "person_count": 100,
            }
            for i in range(91)
        ]
        db.price_cache_set(
            "DLT", rows, start_date=start.isoformat(), end_date=cached_end.isoformat()
        )

        missing = db.price_cache_missing_ranges(
            "DLT", start.isoformat(), today.isoformat(), ttl_seconds=3600
        )
        assert len(missing) == 1
        m_start, m_end = missing[0]
        assert m_end == today.isoformat()
        # Should only fetch ~13-day tail, NOT the full 100-day range
        assert (date.fromisoformat(m_end) - date.fromisoformat(m_start)).days <= 15

    def test_lookup_tefas_fund_type(self):
        db.fund_catalog_upsert(
            "BYF",
            [
                {
                    "fund_code": "ZGOLD",
                    "title": "Altın BYF",
                    "price": 100.0,
                    "portfolio_size": 1e9,
                    "date": "2025-01-02",
                }
            ],
        )
        assert db.lookup_tefas_fund_type("zgold") == "BYF"
        assert db.lookup_tefas_fund_type("UNKNOWN") is None


class TestCatalogDocumentAndPurge:
    def test_fund_catalog_upsert_and_get(self):
        db.fund_catalog_upsert(
            "yat",
            [
                {
                    "fund_code": "AAK",
                    "title": "Ata Portföy Fonu",
                    "price": 12.5,
                    "portfolio_size": 5e8,
                    "date": "2025-01-02",
                },
                {
                    "fund_code": "IPB",
                    "title": "İstanbul Portföy Fonu",
                    "price": 5.0,
                    "portfolio_size": 2e9,
                    "date": "2025-01-02",
                },
            ],
        )
        rows = db.fund_catalog_get("YAT", ttl_seconds=3600)
        assert rows is not None
        assert [r["fund_code"] for r in rows] == ["IPB", "AAK"]
        assert db.fund_catalog_get("BYF", ttl_seconds=3600) is None

    def test_document_cache_set_and_get(self):
        url = "https://www.kap.org.tr/tr/api/file/download/abc"
        db.document_cache_set(url, "rapor.pdf", "merhaba dünya", 13)
        hit = db.document_cache_get(url, ttl_seconds=3600)
        assert hit == {
            "filename": "rapor.pdf",
            "content": "merhaba dünya",
            "total_chars": 13,
            "pages": ["merhaba dünya"],
            "outline": [],
            "page_count": 1,
            "extractor_version": 1,
        }
        assert db.document_cache_get("https://example.com/missing", ttl_seconds=3600) is None

    def test_purge_fund_clears_all_related_tables(self):
        db.price_cache_set(
            "AAK",
            [
                {
                    "date": "2025-01-02",
                    "price": 10.0,
                    "portfolio_size": 1e9,
                    "share_count": 1e8,
                    "person_count": 100,
                }
            ],
            start_date="2025-01-02",
            end_date="2025-01-02",
            fund_type="YAT",
        )
        db.fund_catalog_upsert(
            "YAT",
            [
                {
                    "fund_code": "AAK",
                    "title": "AAK",
                    "price": 10.0,
                    "portfolio_size": 1e9,
                    "date": "2025-01-02",
                }
            ],
        )
        db.cache_set("metrics_cache", "cache_key", "AAK:2025-01-01:2025-01-31:0.400000", {"x": 1})
        db.cache_set("metrics_cache", "cache_key", "IPB:2025-01-01:2025-01-31:0.400000", {"x": 2})
        db.cache_set("disclosure_cache", "cache_key", "disclosures:AAK:2025-01-01:2025-01-31::", [])
        db.cache_set("disclosure_cache", "cache_key", "disclosures:IPB:2025-01-01:2025-01-31::", [])

        db.purge_fund("aak")

        status = db.cache_status()
        assert status["price_cache"]["rows"] == 0
        assert status["price_fetch_ranges"]["rows"] == 0
        assert status["fund_catalog"]["rows"] == 0
        assert status["metrics_cache"]["rows"] == 1
        assert status["disclosure_cache"]["rows"] == 1
        assert "db_file" in status

    def test_legacy_schema_migration(self, tmp_path):
        import duckdb

        legacy_path = str(tmp_path / "legacy.duckdb")
        con = duckdb.connect(legacy_path)
        con.execute("""
            CREATE TABLE price_cache (
                fund_code VARCHAR NOT NULL,
                date DATE NOT NULL,
                price DOUBLE,
                portfolio_size DOUBLE,
                share_count DOUBLE,
                person_count INTEGER,
                cached_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (fund_code, date)
            )
        """)
        con.execute("""
            CREATE TABLE metrics_cache (
                fund_code VARCHAR NOT NULL PRIMARY KEY,
                data_json VARCHAR NOT NULL,
                cached_at TIMESTAMPTZ NOT NULL
            )
        """)
        con.close()

        db.close()
        db.init(legacy_path)

        with db.cursor() as cur:
            p_cols = {r[1] for r in cur.execute("PRAGMA table_info('price_cache')").fetchall()}
            m_cols = {r[1] for r in cur.execute("PRAGMA table_info('metrics_cache')").fetchall()}
        assert "fund_type" in p_cols
        assert "cache_key" in m_cols

    def test_concurrent_read_write_smoke(self):
        import threading

        errors: list[Exception] = []

        def worker(idx: int) -> None:
            try:
                for i in range(10):
                    code = f"F{idx}"
                    db.price_cache_set(
                        code,
                        [
                            {
                                "date": f"2025-01-{i + 1:02d}",
                                "price": 10.0 + i,
                                "portfolio_size": 1e9,
                                "share_count": 1e8,
                                "person_count": 100 + i,
                            }
                        ],
                        fund_type="YAT",
                    )
                    _ = db.cache_status()
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert errors == []
