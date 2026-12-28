"""Tests for SPK holdings parser, overlap engine, get_fund_profile, and holdings MCP tools."""

from __future__ import annotations

from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from fon_mcp import _db as db
from fon_mcp import _holdings as holdings
from fon_mcp.tools import kap, tefas

_TEMPLATE_A_PAGES = [
    """
AFT-AK PORTFÖY YENİ TEKNOLOJİLER Y.HİSSE FONU
Nisan-2026
III-FON PORTFÖY DEĞERİ TABLOSU
HİSSE SENETLERİ
Hisse Yabancı
NVDA US | USD | NVIDIA | US67066G1040 | 1.000,00 | 100,00 30/04/26 | 120,00 | 6.000.000,00 | 60,00 | 60,00 | 60,00
TSM US | USD | TAIWAN | US8740391003 | 500,00 | 200,00 28/04/26 | 210,00 | 2.000.000,00 | 20,00 | 20,00 | 20,00
GRUP TOPLAMI | 8.000.000,00 80,00 | 80,00 | 80,00
Hisse Türk
AKBNK | TL | AKBANK | TRAAKBNK91N6 | 10.000,00 | 70,00 29/04/26 | 72,00 | 1.000.000,00 | 10,00 | 10,00 | 10,00
DİĞER
Borsa Y.Fonu Yabancı
QQQ US | USD INVESCO | US46090E1038 | 190,00 | 616,40 09/03/26 | 661,32 | 1.000.000,00 | 10,00 | 10,00 | 10,00
IV-FON TOPLAM DEĞERİ TABLOSU
"""
]

_TEMPLATE_B_PAGES = [
    """
CPT MART 2026 PORTFÖY DAĞILIM RAPORU
G. AYLIK ORTALAMA TEDAVÜL ORANI | : 13.94%
3- FON PORTFÖY DEĞERİ TABLOSU
A) HİSSE SENETLERİ
AKBNK | AKBANK T.A.Ş. | 10,000.00 | 1,500,000.00 | 15.00%
US67066G1040 | NVDA US EQUITY | 2,181.00 | 2,500,000.00 | 25.00%
US8740391003 | TSM US EQUITY | 1,123.00 | 3,000,000.00 | 30.00%
TOPLAM: | 7,000,000.00
T) REPO / TERS REPO
TERS REPO - TRT190728T34 | Hazine ve Maliye Bakanlığı | 1500000 | 1500000 | 0.15
TERS REPO - TRT190728T34 | Hazine ve Maliye Bakanlığı | 1500000 | 1500000 | 0.15
4- FON TOPLAM DEĞERİ TABLOSU
"""
]


def test_parse_template_a_and_b_and_cross_template_overlap() -> None:
    pa = holdings.parse_holdings_from_pages(_TEMPLATE_A_PAGES, fund_code="AFT")
    pb = holdings.parse_holdings_from_pages(_TEMPLATE_B_PAGES, fund_code="CPT")

    assert pa["report_date"] == "2026-04"
    assert pa["parse_method"] == "deterministic_spk_template_a"
    assert pa["confidence"] == "high"
    assert pa["sum_weight_pct"] == 100.0
    assert pa["asset_class_summary"]["fund"] == 10.0  # QQQ foreign ETF -> fund

    assert pb["report_date"] == "2026-03"
    assert pb["parse_method"] == "deterministic_spk_template_b"
    assert pb["fill_rate_pct"] == 13.94
    assert pb["confidence"] == "high"
    assert pb["sum_weight_pct"] == 100.0
    # Duplicate TRT190728T34 fraction rows aggregated: 0.15*100 + 0.15*100 = 30%
    repo_row = next(h for h in pb["holdings"] if h["canonical_id"] == "TRT190728T34")
    assert repo_row["weight_pct"] == 30.0

    ov = holdings.compute_fund_overlap(
        {"AFT": pa["holdings"], "CPT": pb["holdings"]},
        weights={"AFT": 60, "CPT": 40},
    )
    pair = ov["pairs"][0]
    # Shared: NVDA (min 60, 25 = 25), TSM (min 20, 30 = 20), AKBNK (min 10, 15 = 10) -> 55%
    assert pair["overlap_pct"] == 55.0
    assert pair["shared_count"] == 3
    assert ov["weights_pct"] == {"AFT": 60.0, "CPT": 40.0}
    nvda = next(i for i in ov["top_instruments"] if i["canonical_id"] == "US67066G1040")
    assert nvda["effective_weight_pct"] == 46.0  # 0.6*60 + 0.4*25


def test_get_fund_profile_fetches_merges_and_caches(mcp) -> None:
    tefas.register(mcp)

    fake_details = SimpleNamespace(
        isin="TRYAKBK00144",
        title="AK PORTFÖY YENİ TEKNOLOJİLER",
        risk_value="6",
        buy_valor=1,
        sell_valor=2,
        tefas_status="TEFAS'ta işlem görüyor",
        kap_link="https://www.kap.org.tr/tr/fon-bilgileri/genel/aft-test-slug",
    )
    fake_overview = SimpleNamespace(
        title="AK PORTFÖY YENİ TEKNOLOJİLER YABANCI HİSSE SENEDİ FONU",
        category="Hisse Senedi Fonu",
    )
    fake_kap_info = {
        "Kurucunun Ünvanı": {"value": "AK PORTFÖY YÖNETİMİ A.Ş."},
        "Portföy Yöneticisi Kuruluş": {
            "value": [{"portfoyYoneticisiKurulusunTicaretUnvani": "Ak Portföy Yönetimi A.Ş."}]
        },
        "Fon Yönetim Ücreti Oranı ve Giriş-Çıkış Komisyonları": {
            "value": [
                {
                    "uygulananYonetimUcretiOranYillikYuzde": "2,9",
                    "uygulananYonetimUcretiOraniGunlukYuzde": "0,00795",
                }
            ]
        },
        "Fon Karşılaştırma Ölçütü": {
            "value": [
                {"karsilastirmaOlcutu": "MSCI USA Tech 125", "karsilastirmaOlcutununOrani": "100"}
            ]
        },
        "Fon Portföy Yöneticileri": {
            "value": [{"adSoyad": "Test Yönetici", "goreveAtanmaTarihi": None, "spTecrubesi": "12"}]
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
        r1 = mcp.tools["get_fund_profile"]("aft")
        r2 = mcp.tools["get_fund_profile"]("AFT")

    assert r1["source"] == "api"
    assert r2["source"] == "cache"
    assert r1["isin"] == "TRYAKBK00144"
    assert r1["is_equity_intensive"] is False
    assert r1["risk_value"] == 6
    assert r1["management_fee_annual"] == 2.9
    assert r1["management_fee_daily"] == 0.00795
    assert r1["benchmark"] == "MSCI USA Tech 125 (%100)"
    assert r1["portfolio_managers"][0]["name"] == "Test Yönetici"
    mock_kap.fetch_fund_general_info.assert_called_once_with("aft-test-slug")


def test_get_fund_holdings_and_overlap_mcp_tools(mcp) -> None:
    kap.register(mcp)

    d_aft = SimpleNamespace(
        index=101,
        publish_datetime=datetime(2026, 4, 30, 12, 0),
        has_attachment=True,
        url="https://www.kap.org.tr/tr/Bildirim/101",
    )
    d_cpt = SimpleNamespace(
        index=102,
        publish_datetime=datetime(2026, 3, 31, 12, 0),
        has_attachment=True,
        url="https://www.kap.org.tr/tr/Bildirim/102",
    )
    att_aft = SimpleNamespace(
        filename="AFT.pdf", url="https://www.kap.org.tr/tr/api/file/download/aft1"
    )
    att_cpt = SimpleNamespace(
        filename="CPT.pdf", url="https://www.kap.org.tr/tr/api/file/download/cpt1"
    )

    db.cache_set(
        "fund_list_cache",
        "cache_key",
        "kap_funds:YF:active",
        [
            {"oid": "oid_aft", "code": "AFT", "title": "AFT", "fund_type": "YF", "is_active": True},
            {"oid": "oid_cpt", "code": "CPT", "title": "CPT", "fund_type": "YF", "is_active": True},
        ],
    )

    mock_kap = MagicMock()
    mock_kap.__enter__ = MagicMock(return_value=mock_kap)
    mock_kap.__exit__ = MagicMock(return_value=False)
    mock_kap.fetch_fund_disclosures_by_filter.side_effect = lambda fund_oid, **kw: (
        [d_aft] if fund_oid == "oid_aft" else [d_cpt]
    )
    mock_kap.fetch_attachments.side_effect = lambda idx: [att_aft] if idx == 101 else [att_cpt]
    mock_kap.download_attachment.return_value = b"%PDF-1.4"

    def fake_extract(path: str):
        pages = _TEMPLATE_A_PAGES if "AFT.pdf" in path else _TEMPLATE_B_PAGES
        return {
            "pages": pages,
            "outline": [],
            "content": "\n".join(pages),
            "page_count": 1,
            "total_chars": len("\n".join(pages)),
            "extractor_version": 2,
        }

    with (
        patch("fon_mcp.tools.kap.Kap", return_value=mock_kap),
        patch("fon_mcp.tools.kap.docs.extract_document", side_effect=fake_extract),
    ):
        h1 = mcp.tools["get_fund_holdings"]("AFT")
        h2 = mcp.tools["get_fund_holdings"]("AFT")
        ov = mcp.tools["analyze_fund_overlap"](["AFT", "CPT"], weights={"AFT": 50, "CPT": 50})

    assert h1["source"] == "api"
    assert h2["source"] == "cache"
    assert h1["confidence"] == "high"
    assert ov["pairs"][0]["overlap_pct"] == 55.0
    assert db.holdings_report_latest("AFT") is not None
    db.purge_fund("AFT")
    assert db.holdings_report_latest("AFT") is None


def test_parse_eurobond_fx_viop_and_negative_forward() -> None:
    pages = [
        """
IPV-İŞ PORTFÖY EUROBOND B.A. (DÖVİZ) FONU
Kasım-2026
III-FON PORTFÖY DEĞERİ TABLOSU
BORÇLANMA SENETLERİ
Eurobond Türk
US900123DQ00 | USD REPUBLIC 29/05/32 | 2006 | 3,38 | 2 | 3.000.000,00 | 108,163300 17/11/25 7,552312 | 98,815912 | 150.356.809,74 | 75,00 | 75,00 | 75,00
GRUP TOPLAMI | 34.074.000,00 | 1.748.162.709,78 100,00 84,75 73,35
TÜREV
Forward
01.12.2026 USD ALIŞ | TL | 01/12/26 | 4.000.000,00 | 50,872000 25/11/26 | 50,810900 | -244.400,00 | -8,49 | -0,01 | -0,01
GRUP TOPLAMI | -4.000.000,00 | 2.879.600,00 100,00 | 0,14 | 0,12
VIOP Nakit Teminatı
VIOP Nakit Teminatı | 186.970.487,93 | 186.970.487,93 | 100,00 | 10,00
GRUP TOPLAMI | 186.970.487,93 | 186.970.487,93 100,00 | 10,00
Döviz
USD | USD | FED | USD | 6.543.618,31 | 50,582911 30/11/26 | 50,719500 | 331.889.048,87 | 0,00 | 0,00 | 15,01
IV-FON TOPLAM DEĞERİ TABLOSU
"""
    ]
    parsed = holdings.parse_holdings_from_pages(pages, fund_code="IPV")
    assert parsed["report_date"] == "2026-11"
    assert parsed["confidence"] == "high"
    assert parsed["asset_class_summary"]["eurobond"] == 75.0
    assert parsed["asset_class_summary"]["fx_cash"] == 15.01
    assert parsed["asset_class_summary"]["cash_collateral"] == 10.0
    assert parsed["asset_class_summary"]["derivative"] == -0.01
    assert parsed["sum_weight_pct"] == 100.0


def test_parse_ziraat_wrapped_multiline_and_fraction_fill_rate() -> None:
    pages = [
        """
TCA-ALTIN KATILIM FO
Kasım-2026 AYLIK RAPORU
G - AYLIK ORTALAMA TEDAVÜL ORANI | : 0,059239
""",
        """
3 - FON PORTFÖY DEĞERİ TABLOSU
A.PAY | Isin Kodu | İhraçcı | Vade | Toplam | Grup (%) Toplam
ALTIN.S1 | DARPHANE VE | 1 6.695.389 28,571000 | 67,81000 1.132.11 | 100,00 | 10,00
DAMGA | ,000 | 0 4.328,09
ARA GRUP | 16.695.38 | 1.132.11 | 100,00 | 10,00
C. KİRA | Isin Kodu | İhraçcı | Vade | Toplam | Grup (%) Toplam
TRD041028T18 | HAZİNE | 04.10.2028 | 0,00 | 609.182, 484.909. | 100,00 | 25,00
0 | 77000 | 26 | 195400 | 73,41
E. ALTIN VE | Isin Kodu | İhraçcı | Vade | Toplam | Grup (%) Toplam
DİĞER | Faiz | Ödeme | Değer | Alış | Alış
SGOLD995 | 939.000,0 6.078,385 | 6.036,60 5.668.37 | 100,00 | 49,08
G.4. Katılım Hesabı
3AyaKadarVD-A LK-TRY | ALBARAKA | 08.01.2027 | 36,75 | 200.000 | 100,00 | 5,00
G.8. Katılma Payı
ZGOLD.F | ZİRAAT | 1.157.060 | 616,50 | 713.327 | 100,00 | 5,00
GAYRİMENKUL | 00 | 24 | 0 | 3,06
G.11. Satım Vaadiyle Alım
TRD160627T37 | 01.12.2026 | 39,00 | 1 538.274.5 | 100,00 | 5,00
4 - TOPLAM DEĞERİ TABLOSU
""",
    ]
    parsed = holdings.parse_holdings_from_pages(pages, fund_code="TCA")
    assert parsed["report_date"] == "2026-11"
    assert parsed["fill_rate_pct"] == 5.92
    assert parsed["confidence"] == "high"
    assert parsed["sum_weight_pct"] == 99.08
    assert parsed["asset_class_summary"] == {
        "precious_metal": 49.08,
        "sukuk": 25.0,
        "equity_domestic": 10.0,
        "deposit": 5.0,
        "fund": 5.0,
        "repo": 5.0,
    }
    # Wrapped numeric fragment, wrapped text continuation, and ARA GRUP must not appear
    cids = {h["canonical_id"] for h in parsed["holdings"]}
    assert "0" not in cids
    assert "ARA" not in cids
    assert "GAYRİMENKUL" not in cids


def test_parse_mac_lot_aggregation_and_yay_headers() -> None:
    mac_pages = [
        """
YATIRIM FONLARI PORTFÖY DAĞILIM RAPORU
Rapor Dönemi | 01/11/2026 ve 30/11/2026
III-FON PORTFÖY DEĞERİ TABLOSU
A.PAY
AGESA.E | AGESA HAYAT | TRECUHE00019 | 0,00% | 0 42.960,00 | 231,24 22.05.2026 | 200,3 8.604.888,00 60,00% 50,00%
AGESA.E | AGESA HAYAT | TRECUHE00019 | 0,00% | 0 24.145,00 | 231,38 25.05.2026 | 200,3 7.000.000,00 40,00% 45,00%
TAKASBANK BORSA PARA PİYASASI
TBPP | TAKASBANK | 01.12.2026 | TBPP | 41,65% | 0 117.640.085,61 100,00% 5,00%
Ana Grup Toplamı | 117.640.085,61 | 117.640.085,61 100,00% 5,00%
IV- FON TOPLAM DEĞERİ TABLOSU
"""
    ]
    pm = holdings.parse_holdings_from_pages(mac_pages, fund_code="MAC")
    assert pm["report_date"] == "2026-11"
    assert pm["confidence"] == "high"
    assert pm["sum_weight_pct"] == 100.0
    assert len(pm["holdings"]) == 2
    agesa = next(h for h in pm["holdings"] if h["canonical_id"] == "AGESA")
    assert agesa["ticker"] == "AGESA"
    assert agesa["weight_pct"] == 95.0
    assert agesa["asset_class"] == "equity_domestic"

    yay_pages = [
        """
(YAY) YAPI KREDI PORTFOY YABANCI TEKNOLOJI SEKTORU HISSE SENEDI FONU
01.11.2026 - 30.11.2026 PORTFÖY DAĞILIM RAPORUDUR.
III- FON PORTFÖY DEĞERİ | :
""",
        """
MU | US5951121038 | MICRON TECHNOLOGY INC | 19,421.00 | 669,929,196.15 | 10.00
AVGO.O | US11135F1012 | BROADCOM Ltd | 20,546.00 | 336,051,918.58 | 38.00
LITE.OQ | US55024U1097 | LUMENTUM HOLDINGS INC | 12,516.00 | 342,126,391.54 | 50.00
TOPLAM | 33,062.00 | 678,178,310.12 | 98.00
Ş) YATIRIM FONU KATILMA | :
YLB | YAPI KREDI PORTFOY PARA | 88,298,837.00 | 176,798,907.05 | 2.00
IV- FON TOPLAM DEĞERİ | :
""",
    ]
    py = holdings.parse_holdings_from_pages(yay_pages, fund_code="YAY")
    assert py["report_date"] == "2026-11"
    assert py["confidence"] == "high"
    assert py["sum_weight_pct"] == 100.0
    assert py["asset_class_summary"] == {"equity_foreign": 98.0, "fund": 2.0}
    mu = next(h for h in py["holdings"] if h["isin"] == "US5951121038")
    assert mu["ticker"] == "MU"
    assert mu["asset_class"] == "equity_foreign"
    avgo = next(h for h in py["holdings"] if h["isin"] == "US11135F1012")
    assert avgo["ticker"] == "AVGO"
    lite = next(h for h in py["holdings"] if h["isin"] == "US55024U1097")
    assert lite["ticker"] == "LITE"


def test_parse_scanned_pdf_returns_warning() -> None:
    parsed = holdings.parse_holdings_from_pages(["", "   ", "\n"], fund_code="PPN")
    assert parsed["parse_method"] == "scanned_pdf_no_text"
    assert parsed["confidence"] == "low"
    assert parsed["item_count"] == 0
    assert parsed["warnings"]


def test_multi_attachment_fallback_and_negative_pending_sale_netting(mcp) -> None:
    kap.register(mcp)

    d_iih = SimpleNamespace(
        index=202,
        publish_datetime=datetime(2026, 11, 30, 12, 0),
        has_attachment=True,
        url="https://www.kap.org.tr/tr/Bildirim/202",
    )
    att_annex = SimpleNamespace(
        filename="IIH_2026.11A.pdf", url="https://www.kap.org.tr/tr/api/file/download/iih_a"
    )
    att_main = SimpleNamespace(
        filename="IIH_2026.11.pdf", url="https://www.kap.org.tr/tr/api/file/download/iih_main"
    )
    db.cache_set(
        "fund_list_cache",
        "cache_key",
        "kap_funds:YF:active",
        [{"oid": "oid_iih", "code": "IIH", "title": "IIH", "fund_type": "YF", "is_active": True}],
    )

    iih_main_pages = [
        """
IIH-İSTANBUL PORTFÖY ÜÇÜNCÜ HİSSE SENEDİ FONU
Kasım-2026
III-FON PORTFÖY DEĞERİ TABLOSU
HİSSE SENETLERİ
Hisse Türk
GARAN | TL | GARANTI | 440.000,00 | 125,82 30/11/26 | 140,20 | 61.688.000,00 | 6,19 | 5,55 | 5,51
GARAN | TL | GARANTI | -100.000,00 | 125,82 27/11/26 | 140,20 | -14.020.000,00 | -1,41 | -1,26 | -1,25
EREGL | TL | EREĞLİ | 800.000,00 | 31,78 13/11/26 | 32,66 | 26.128.000,00 | 95,22 | 95,22 | 95,74
IV-FON TOPLAM DEĞERİ TABLOSU
"""
    ]

    mock_kap = MagicMock()
    mock_kap.__enter__ = MagicMock(return_value=mock_kap)
    mock_kap.__exit__ = MagicMock(return_value=False)
    mock_kap.fetch_fund_disclosures_by_filter.return_value = [d_iih]
    mock_kap.fetch_attachments.return_value = [att_annex, att_main]
    mock_kap.download_attachment.return_value = b"%PDF-1.4"

    def fake_extract(path: str):
        pages = (
            iih_main_pages if "IIH_2026.11.pdf" in path else ["VII-PORTFÖYDEN SATIŞLAR\nGARAN | 1"]
        )
        return {
            "pages": pages,
            "outline": [],
            "content": "\n".join(pages),
            "page_count": 1,
            "total_chars": len("\n".join(pages)),
            "extractor_version": 2,
        }

    with (
        patch("fon_mcp.tools.kap.Kap", return_value=mock_kap),
        patch("fon_mcp.tools.kap.docs.extract_document", side_effect=fake_extract),
    ):
        res = mcp.tools["get_fund_holdings"]("IIH")

    assert res["filename"] == "IIH_2026.11.pdf"
    assert res["confidence"] == "high"
    garan = next(h for h in res["holdings"] if h["canonical_id"] == "GARAN")
    assert garan["weight_pct"] == 4.26  # 5.51 - 1.25
