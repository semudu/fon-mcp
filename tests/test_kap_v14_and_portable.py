"""Tests for kap-client v1.4.0 integration, PARSER_VERSION/fallback, and portable export/import."""

from __future__ import annotations

from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from fon_mcp import _db as db
from fon_mcp import _holdings as holdings
from fon_mcp._portable import export_warehouse, import_warehouse
from fon_mcp.tools import kap, tefas


def test_enriched_get_fund_profile_and_raw_json_roundtrip(mcp) -> None:
    tefas.register(mcp)

    fake_details = SimpleNamespace(
        isin="TRYSRMD00010",
        title="MAC TEST",
        risk_value="6",
        buy_valor=1,
        sell_valor=2,
        tefas_status="TEFAS'ta işlem görüyor",
        kap_link="https://www.kap.org.tr/tr/fon-bilgileri/genel/mac-test",
    )
    fake_overview = SimpleNamespace(
        title="MARMARA CAPITAL HİSSE SENEDİ YOĞUN FON",
        category="Hisse Senedi Fonu",
    )
    fake_kap_info = {
        "Kurucunun Ünvanı": {"value": "MARMARA CAPİTAL PYŞ"},
        "Fon Yönetim Ücreti Oranı ve Giriş-Çıkış Komisyonları": {
            "value": [
                {
                    "uygulananYonetimUcretiOraniYillikYuzde": "2,68",
                    "uygulananYonetimUcretiOraniGunlukYuzde": "0,00734",
                    "performansUcretiOrani": "0",
                    "girisKomisyonu": "0",
                    "cikisKomisyonu": "0,5",
                }
            ]
        },
        "Fon Karşılaştırma Ölçütü": {
            "value": [{"karsilastirmaOlcutu": "MSCI Türkiye", "karsilastirmaOlcutununOrani": "100"}]
        },
        "Eşik Değer": {"value": "BIST-KYD 1 Aylık Mevduat"},
        "Fonun Yatırım Amacı veya Stratejisi": {
            "value": [{"fonunYatirimAmaci": "En az %80 yerli ortaklık payları."}]
        },
        "Temel Alım Satım Bilgileri": {
            "value": [{"alimSatimSaatleri": "Alım satım talimatları 13:30'a kadar"}]
        },
        "Fonun Faiz İçeriği": {"value": "Faiz İçermez"},
        "Fon Portföy Yöneticileri": {
            "value": [
                {
                    "adSoyad": "Haydar Acun",
                    "goreveAtanmaTarihi": "20150526000000",
                    "spTecrubesi": "25",
                    "sonYaptigiIsler": "Marmara Capital",
                    "sahipOlunanLisanslar": "SPF Düzey 3",
                }
            ]
        },
    }

    mock_tefas = MagicMock()
    mock_tefas.__enter__ = MagicMock(return_value=mock_tefas)
    mock_tefas.__exit__ = MagicMock(return_value=False)
    mock_tefas.fetch_details.return_value = fake_details
    mock_tefas.fetch_overview.return_value = fake_overview

    mock_kap = MagicMock()
    mock_kap.__enter__ = MagicMock(return_value=mock_kap)
    mock_kap.__exit__ = MagicMock(return_value=False)
    mock_kap.fetch_fund_general_info.return_value = fake_kap_info

    with (
        patch("fon_mcp.tools.tefas.Tefas", return_value=mock_tefas),
        patch("fon_mcp.tools.tefas.Kap", return_value=mock_kap),
    ):
        r1 = mcp.tools["get_fund_profile"]("MAC")
        r2 = mcp.tools["get_fund_profile"]("MAC")

    for r in (r1, r2):
        assert r["performance_fee_pct"] == 0.0
        assert r["entry_commission_pct"] == 0.0
        assert r["exit_commission_pct"] == 0.5
        assert r["threshold"] == "BIST-KYD 1 Aylık Mevduat"
        assert r["strategy"] == "En az %80 yerli ortaklık payları."
        assert r["trading_hours"] == "Alım satım talimatları 13:30'a kadar"
        assert r["interest_content"] == "Faiz İçermez"
        assert r["portfolio_managers"][0]["recent_roles"] == "Marmara Capital"
        assert r["portfolio_managers"][0]["licenses"] == "SPF Düzey 3"
    assert r1["source"] == "api"
    assert r2["source"] == "cache"


def test_get_fund_expenses_parses_tgo_and_caches(mcp) -> None:
    kap.register(mcp)

    disc = SimpleNamespace(
        index=1677624,
        publish_datetime=datetime(2026, 10, 8, 17, 45),
        has_attachment=False,
        url="https://www.kap.org.tr/tr/Bildirim/1677624",
    )
    tgo_tables = [
        [
            ["", "Yıllık Azami Fon Toplam Gider Oranı (%)", "% 2"],
            ["", "İlgili Döneme Denk Gelen Azami Fon Toplam Gider Oranı (%)", "% 0,49"],
            ["", "Dönem Sonu İtibariyle Gerçekleşen Fon Toplam Gider Oranı (%)", "% 1,08"],
            ["", "Dönem Sonu İtibariyla Gerçekleşen Net Fon Toplam Gider Oranı (%)", "% 1,08"],
            ["", "Varsa İade Tutarı (TL)", "0"],
            [
                "",
                "Portföy Yöneticisinin Fon Toplam Giderlerinden Aldığı Payın Tutarı (TL)",
                "993579119,43",
            ],
            [
                "",
                "Portföy Yöneticisinin Fon Toplam Giderlerinden Aldığı Payın Oranı (%)",
                "% 89,63",
            ],
            ["", "a) Yönetim Ücreti (Yıllık) (%)", "% 89,8"],
            ["", "b) Aracılık Komisyonları (%)", "% 2,93"],
            ["", "c) Saklama Ücreti (%)", "% 5,66"],
            ["", "d) Diğer Giderler (%)", "% 1,61"],
        ]
    ]
    db.cache_set(
        "fund_list_cache",
        "cache_key",
        "kap_funds:YF:active",
        [{"oid": "oid_tly", "code": "TLY", "title": "TLY", "fund_type": "YF", "is_active": True}],
    )

    mock_kap = MagicMock()
    mock_kap.__enter__ = MagicMock(return_value=mock_kap)
    mock_kap.__exit__ = MagicMock(return_value=False)
    mock_kap.fetch_fund_disclosures_by_filter.return_value = [disc]
    mock_kap.fetch_disclosure_tables.return_value = tgo_tables

    with patch("fon_mcp.tools.kap.Kap", return_value=mock_kap):
        r1 = mcp.tools["get_fund_expenses"]("TLY")
        r2 = mcp.tools["get_fund_expenses"]("TLY")

    assert r1["source"] == "api"
    assert r2["source"] == "cache"
    assert r1["max_expense_ratio_annual_pct"] == 2.0
    assert r1["max_expense_ratio_period_pct"] == 0.49
    assert r1["realized_expense_ratio_pct"] == 1.08
    assert r1["manager_share_tl"] == 993579119.43
    assert r1["distribution_pct"] == {
        "management_fee": 89.8,
        "brokerage_commissions": 2.93,
        "depository_fee": 5.66,
        "other_expenses": 1.61,
    }


def test_get_expected_disclosures_explicit_and_watchlist(mcp) -> None:
    kap.register(mcp)
    db.cache_set(
        "fund_list_cache",
        "cache_key",
        "kap_funds:YF:active",
        [{"oid": "oid_aft", "code": "AFT", "title": "AFT", "fund_type": "YF", "is_active": True}],
    )
    db.watchlist_add("AFT", priority=1, notes="test")

    sched_item = SimpleNamespace(
        fund_code="AFT",
        fund_name="AK PORTFÖY YENİ TEKNOLOJİLER",
        subject="Portföy Dağılım Raporu",
        rule_type="12. Ay",
        year=2026,
        start_date="01.01.2027",
        end_date="11.01.2027",
    )
    mock_kap = MagicMock()
    mock_kap.__enter__ = MagicMock(return_value=mock_kap)
    mock_kap.__exit__ = MagicMock(return_value=False)
    mock_kap.fetch_expected_fund_disclosures.return_value = [sched_item]

    with patch("fon_mcp.tools.kap.Kap", return_value=mock_kap):
        r1 = mcp.tools["get_expected_disclosures"](["AFT"])
        r2 = mcp.tools["get_expected_disclosures"]()

    assert r1["count"] == 1
    assert r1["items"][0]["end_date"] == "11.01.2027"
    assert r2["requested_funds"] == ["AFT"]
    assert mock_kap.fetch_expected_fund_disclosures.call_args_list[1].kwargs["fund_oids"] == [
        "oid_aft"
    ]


def test_get_fund_disclosures_important_only_filters_repo_noise(mcp) -> None:
    kap.register(mcp)
    db.cache_set(
        "fund_list_cache",
        "cache_key",
        "kap_funds:YF:active",
        [{"oid": "oid_tly", "code": "TLY", "title": "TLY", "fund_type": "YF", "is_active": True}],
    )

    d_repo = SimpleNamespace(
        index=1,
        publish_datetime=datetime(2026, 9, 15, 10, 0),
        company_name="TLY",
        fund_code="TLY",
        subject="Borsa Dışı Repo - Ters Repo Sözleşmesi",
        summary="Günlük repo",
        has_attachment=False,
        is_corrective=False,
        url="https://www.kap.org.tr/tr/Bildirim/1",
    )
    d_pdr = SimpleNamespace(
        index=2,
        publish_datetime=datetime(2026, 9, 14, 10, 0),
        company_name="TLY",
        fund_code="TLY",
        subject="Portföy Dağılım Raporu",
        summary="Ağustos raporu",
        has_attachment=True,
        is_corrective=False,
        url="https://www.kap.org.tr/tr/Bildirim/2",
    )
    mock_kap = MagicMock()
    mock_kap.__enter__ = MagicMock(return_value=mock_kap)
    mock_kap.__exit__ = MagicMock(return_value=False)
    mock_kap.fetch_fund_disclosures.return_value = [d_repo, d_pdr]

    with patch("fon_mcp.tools.kap.Kap", return_value=mock_kap):
        full = mcp.tools["get_fund_disclosures"]("TLY", "2026-09-01", "2026-09-30", fund_group="YF")
        filtered = mcp.tools["get_fund_disclosures"](
            "TLY", "2026-09-01", "2026-09-30", fund_group="YF", important_only=True
        )

    assert full["count"] == 2
    assert filtered["count"] == 1
    assert filtered["source"] == "cache"
    assert filtered["disclosures"][0]["subject"] == "Portföy Dağılım Raporu"


def test_get_fund_document_falls_back_to_fund_summary(mcp) -> None:
    kap.register(mcp)
    db.cache_set(
        "fund_list_cache",
        "cache_key",
        "kap_funds:YF:active",
        [
            {
                "oid": "oid_aft",
                "code": "AFT",
                "title": "AFT",
                "fund_type": "YF",
                "is_active": True,
                "permalink": "aft-slug",
            }
        ],
    )
    pinned = SimpleNamespace(
        doc_type="BILGI_FORMU",
        file_oid="oid_ybf",
        disclosure_index=1671391,
        filename="AFT_YBF.pdf",
        extension="pdf",
        url="https://www.kap.org.tr/tr/api/file/download/oid_ybf",
    )
    fake_summary = MagicMock()
    fake_summary.latest_document.return_value = pinned

    mock_kap = MagicMock()
    mock_kap.__enter__ = MagicMock(return_value=mock_kap)
    mock_kap.__exit__ = MagicMock(return_value=False)
    mock_kap.fetch_fund_disclosures_by_filter.return_value = []
    mock_kap.fetch_fund_disclosures.return_value = []
    mock_kap.fetch_fund_summary.return_value = fake_summary
    mock_kap.download_attachment.return_value = b"%PDF-1.4"

    fake_doc = {
        "pages": ["Yatırımcı Bilgi Formu içeriği"],
        "outline": [],
        "content": "<!-- Sayfa 1 -->\nYatırımcı Bilgi Formu içeriği",
        "page_count": 1,
        "total_chars": 45,
        "extractor_version": 2,
    }

    with (
        patch("fon_mcp.tools.kap.Kap", return_value=mock_kap),
        patch("fon_mcp.tools.kap.docs.extract_document", return_value=fake_doc),
    ):
        res = mcp.tools["get_fund_document"]("AFT", "yatırımcı bilgi formu")

    assert res["source_strategy"] == "kap_fund_summary"
    assert res["filenames"] == ["AFT_YBF.pdf"]
    assert "Yatırımcı Bilgi Formu" in res["markdown_content"]


def test_holdings_parser_version_invalidation_and_raw_fallback(mcp) -> None:
    kap.register(mcp)
    url = "https://www.kap.org.tr/tr/api/file/download/low_conf_pdf"
    db.holdings_report_save(
        {
            "report_id": "stale_id",
            "fund_code": "XYZ",
            "report_date": "2026-10",
            "disclosure_index": 555,
            "source_url": url,
            "filename": "XYZ.pdf",
            "parse_method": "deterministic_spk_template_a",
            "sum_weight_pct": 10.0,
            "confidence": "low",
            "fill_rate_pct": None,
            "parser_version": holdings.PARSER_VERSION - 1,
        },
        [],
    )
    disc = SimpleNamespace(
        index=555,
        publish_datetime=datetime(2026, 10, 31, 12, 0),
        has_attachment=True,
        url="https://www.kap.org.tr/tr/Bildirim/555",
    )
    att = SimpleNamespace(filename="XYZ.pdf", url=url)
    db.cache_set(
        "fund_list_cache",
        "cache_key",
        "kap_funds:YF:active",
        [{"oid": "oid_xyz", "code": "XYZ", "title": "XYZ", "fund_type": "YF", "is_active": True}],
    )
    mock_kap = MagicMock()
    mock_kap.__enter__ = MagicMock(return_value=mock_kap)
    mock_kap.__exit__ = MagicMock(return_value=False)
    mock_kap.fetch_fund_disclosures_by_filter.return_value = [disc]
    mock_kap.fetch_attachments.return_value = [att]
    mock_kap.download_attachment.return_value = b"%PDF-1.4"

    weird_pages = [
        "XYZ FONU\nIII-FON PORTFÖY DEĞERİ TABLOSU\nUNUSUAL ROW ALPHA 42%\nIV-FON TOPLAM DEĞERİ TABLOSU"
    ]
    fake_doc = {
        "pages": weird_pages,
        "outline": [],
        "content": weird_pages[0],
        "page_count": 1,
        "total_chars": len(weird_pages[0]),
        "extractor_version": 2,
    }
    with (
        patch("fon_mcp.tools.kap.Kap", return_value=mock_kap),
        patch("fon_mcp.tools.kap.docs.extract_document", return_value=fake_doc),
    ):
        res = mcp.tools["get_fund_holdings"]("XYZ")

    assert res["source"] == "api"  # auto-invalidated stale low-confidence report
    assert res["parser_version"] == holdings.PARSER_VERSION
    assert res["confidence"] == "low"
    assert "UNUSUAL ROW ALPHA 42%" in res["raw_section_text"]
    assert "fallback_hint" in res


def test_portable_export_import_merge_and_replace(tmp_path) -> None:
    db_a = tmp_path / "a.duckdb"
    db_b = tmp_path / "b.duckdb"
    archive = tmp_path / "market_export.zip"

    # Populate DB A (public + private watchlist)
    db.init(str(db_a))
    try:
        db.price_cache_set(
            "AFT",
            [
                {
                    "date": "2026-11-02",
                    "price": 1.25,
                    "portfolio_size": 1000.0,
                    "share_count": 800.0,
                    "person_count": 10,
                }
            ],
            start_date="2026-11-01",
            end_date="2026-11-05",
            fund_type="YAT",
        )
        db.watchlist_add("AFT", priority=5, notes="private")
        exp = export_warehouse(archive)
    finally:
        db.close()

    assert archive.exists()
    assert exp["tables"]["price_cache"] == 1
    assert exp["tables"]["price_fetch_ranges"] == 1
    assert "watchlist" not in exp["tables"]

    # Import into fresh DB B (merge + idempotent repeat + replace)
    db.init(str(db_b))
    try:
        db.price_cache_set(
            "MAC",
            [
                {
                    "date": "2026-11-02",
                    "price": 0.58,
                    "portfolio_size": 500.0,
                    "share_count": 900.0,
                    "person_count": 5,
                }
            ],
            start_date="2026-11-01",
            end_date="2026-11-05",
            fund_type="YAT",
        )
        imp_merge = import_warehouse(archive, mode="merge")
        assert imp_merge["tables_imported"]["price_cache"] == 1
        assert len(db.price_cache_get("AFT", "2026-11-01", "2026-11-05", 86400) or []) == 1
        assert len(db.price_cache_get("MAC", "2026-11-01", "2026-11-05", 86400) or []) == 1
        # Watchlist was excluded from export
        assert db.watchlist_list() == []

        # Idempotent re-merge
        import_warehouse(archive, mode="merge")
        assert len(db.price_cache_get("AFT", "2026-11-01", "2026-11-05", 86400) or []) == 1

        # Replace wipes MAC in price_cache and restores AFT
        import_warehouse(archive, mode="replace", tables=["price_cache"])
        assert db.price_cache_get("MAC", "2026-11-01", "2026-11-05", 86400) is None
        assert len(db.price_cache_get("AFT", "2026-11-01", "2026-11-05", 86400) or []) == 1
    finally:
        db.close()


def test_get_expected_disclosures_does_not_widen_to_group_without_oid(mcp) -> None:
    kap.register(mcp)
    db.cache_set(
        "fund_list_cache",
        "cache_key",
        "kap_funds:YF:active",
        [{"oid": "oid_aft", "code": "AFT"}],
    )
    mock_kap = MagicMock()
    mock_kap.__enter__ = MagicMock(return_value=mock_kap)
    mock_kap.__exit__ = MagicMock(return_value=False)
    mock_kap.fetch_expected_fund_disclosures.return_value = []

    with (
        patch("fon_mcp.tools.kap.Kap", return_value=mock_kap),
        patch("fon_mcp.tools.kap._warmup_mod._warmup_kap_fund_groups"),
    ):
        none_found = mcp.tools["get_expected_disclosures"](["XXX"])
        mock_kap.fetch_expected_fund_disclosures.assert_not_called()
        partial = mcp.tools["get_expected_disclosures"](["AFT", "XXX"])

    assert none_found["items"] == []
    assert none_found["unresolved_funds"] == ["XXX"]
    assert partial["unresolved_funds"] == ["XXX"]
    kwargs = mock_kap.fetch_expected_fund_disclosures.call_args.kwargs
    assert kwargs["fund_oids"] == ["oid_aft"]
