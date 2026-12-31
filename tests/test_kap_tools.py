"""Tests for KAP MCP tools — most frequent user queries."""

from __future__ import annotations

from datetime import datetime
from unittest.mock import MagicMock, patch

import pytest

from fon_mcp.tools import kap
from fon_mcp.tools.kap import DOC_TYPE_ALIASES

# ---------------------------------------------------------------------------
# Helpers: build fake kap_client model objects
# ---------------------------------------------------------------------------


def _make_fund(code: str = "THF", oid: str = "abc123", fund_type: str = "Hisse Senedi Fonu"):
    f = MagicMock()
    f.oid = oid
    f.code = code
    f.title = f"{code} Test Fonu"
    f.fund_type = fund_type
    f.is_active = True
    return f


def _make_disclosure(
    index: int = 9001, fund_code: str = "THF", subject: str = "KESINLESEN_PORTFOY_BILGILERI"
):
    d = MagicMock()
    d.index = index
    d.publish_datetime = datetime(2025, 3, 1, 12, 0)
    d.company_name = "Tacirler Portföy"
    d.fund_code = fund_code
    d.stock_codes = ""
    d.subject = subject
    d.summary = "Test özeti"
    d.disclosure_type = "FR"
    d.has_attachment = True
    d.is_late = False
    d.is_corrective = False
    d.is_english = False
    d.url = f"https://www.kap.org.tr/tr/Bildirim/{index}"
    return d


def _make_attachment(filename: str = "portfoy.pdf"):
    a = MagicMock()
    a.filename = filename
    a.url = f"https://www.kap.org.tr/tr/attachments/{filename}"
    return a


def _mock_kap_cm(return_value_attr: str, return_value):
    """Build a Kap() context manager mock that returns a value for one method."""
    m = MagicMock()
    m.__enter__ = MagicMock(return_value=m)
    m.__exit__ = MagicMock(return_value=False)
    getattr(m, return_value_attr).return_value = return_value
    return m


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def tools(mcp):
    kap.register(mcp)
    return mcp.tools


# ---------------------------------------------------------------------------
# Test: "YF grubundaki fonlar neler?" → list_kap_funds
# ---------------------------------------------------------------------------


class TestListKapFunds:
    def test_returns_fund_list(self, tools):
        funds = [_make_fund("THF"), _make_fund("AFA", oid="def456")]
        mock_kap = _mock_kap_cm("fetch_funds", funds)

        with patch("fon_mcp.tools.kap.Kap", return_value=mock_kap):
            result = tools["list_kap_funds"]("YF")

        assert result["fund_group"] == "YF"
        assert len(result["funds"]) == 2
        codes = [f["code"] for f in result["funds"]]
        assert "THF" in codes
        assert result["source"] == "api"

    def test_result_cached_on_repeat(self, tools):
        funds = [_make_fund("THF")]
        mock_kap = _mock_kap_cm("fetch_funds", funds)

        with patch("fon_mcp.tools.kap.Kap", return_value=mock_kap):
            tools["list_kap_funds"]("YF")
            result = tools["list_kap_funds"]("YF")

        assert result["source"] == "cache"
        mock_kap.fetch_funds.assert_called_once()  # API called only once

    def test_fund_group_uppercased(self, tools):
        mock_kap = _mock_kap_cm("fetch_funds", [])

        with patch("fon_mcp.tools.kap.Kap", return_value=mock_kap):
            result = tools["list_kap_funds"]("yf")

        assert result["fund_group"] == "YF"


# ---------------------------------------------------------------------------
# Test: "THF fonunun son bildirimleri" → get_fund_disclosures
# ---------------------------------------------------------------------------


class TestGetFundDisclosures:
    def test_returns_disclosures(self, tools):
        disclosures = [_make_disclosure(9001, "THF"), _make_disclosure(9002, "THF")]
        mock_kap = _mock_kap_cm("fetch_fund_disclosures", disclosures)

        with patch("fon_mcp.tools.kap.Kap", return_value=mock_kap):
            result = tools["get_fund_disclosures"]("THF", "2025-01-01", "2025-03-31")

        assert len(result["disclosures"]) == 2
        assert result["disclosures"][0]["fund_code"] == "THF"
        assert result["source"] == "api"

    def test_disclosures_cached(self, tools):
        mock_kap = _mock_kap_cm("fetch_fund_disclosures", [_make_disclosure()])

        with patch("fon_mcp.tools.kap.Kap", return_value=mock_kap):
            tools["get_fund_disclosures"]("THF", "2025-01-01", "2025-03-31")
            result = tools["get_fund_disclosures"]("THF", "2025-01-01", "2025-03-31")

        assert result["source"] == "cache"

    def test_fts_indexed_on_fetch(self, tools):
        from fon_mcp import _db as db

        disclosures = [_make_disclosure(7777, "THF", "KESINLESEN_PORTFOY_BILGILERI")]
        mock_kap = _mock_kap_cm("fetch_fund_disclosures", disclosures)

        with patch("fon_mcp.tools.kap.Kap", return_value=mock_kap):
            tools["get_fund_disclosures"]("THF", "2025-01-01", "2025-03-31")

        hits = db.fts_search("Test özeti", "THF", None, None, 10)
        assert any(h["fund_code"] == "THF" for h in hits)


# ---------------------------------------------------------------------------
# Test: "X fonunun portföy raporu" → get_fund_document
# ---------------------------------------------------------------------------


class TestGetFundDocument:
    def _setup_kap_mock(self, disclosure_list, attachments):
        """Return a Kap mock that alternates fetch_fund_disclosures / fetch_attachments calls."""
        m = MagicMock()
        m.__enter__ = MagicMock(return_value=m)
        m.__exit__ = MagicMock(return_value=False)
        m.fetch_fund_disclosures.return_value = disclosure_list
        m.fetch_attachments.return_value = attachments
        return m

    def test_unknown_document_type_returns_error(self, tools):
        result = tools["get_fund_document"]("THF", "bilinmeyen_tur")
        assert "error" in result
        assert "Bilinmeyen belge türü" in result["error"]

    def test_portfoy_alias_resolved(self, tools):
        disclosure = _make_disclosure(8001)
        attachment = _make_attachment("portfoy.pdf")
        mock_kap = self._setup_kap_mock([disclosure], [attachment])
        mock_kap.download_attachment.return_value = b"%PDF-1.4 test content"

        with patch("fon_mcp.tools.kap.Kap", return_value=mock_kap):
            result = tools["get_fund_document"]("THF", "portföy")

        assert "error" not in result or "Markdown conversion failed" in result.get("error", "")
        assert result.get("fund_code") == "THF"
        mock_kap.download_attachment.assert_called_once()

    def test_izahname_alias_resolves(self):
        assert DOC_TYPE_ALIASES.get("izahname") == "IZAHNAME"

    def test_kid_alias_resolves(self):
        assert DOC_TYPE_ALIASES.get("kid") == "FON_SUREKLI_BILGILENDIRME_FORMU"

    def test_performans_alias_resolves(self):
        assert DOC_TYPE_ALIASES.get("performans") == "PERFORMANS_SUNUM_RAPORU"

    def test_gider_alias_resolves(self):
        assert DOC_TYPE_ALIASES.get("gider") == "FON_GIDER_BILGILERI"

    def test_no_attachment_returns_error(self, tools):
        disc_no_attachment = _make_disclosure(8002)
        disc_no_attachment.has_attachment = False
        mock_kap = self._setup_kap_mock([disc_no_attachment], [])

        with patch("fon_mcp.tools.kap.Kap", return_value=mock_kap):
            result = tools["get_fund_document"]("THF", "portföy")

        assert "error" in result


# ---------------------------------------------------------------------------
# Test: search_disclosures (FTS)
# ---------------------------------------------------------------------------


class TestSearchDisclosures:
    def test_fts_search(self, tools):
        from fon_mcp import _db as db

        db.fts_index_disclosure(
            {
                "index": 6001,
                "fund_code": "AFA",
                "company_name": "Ak Portföy",
                "subject": "PERFORMANS_SUNUM_RAPORU",
                "summary": "2024 yılı performans raporu açıklaması",
                "publish_date": "2025-02-01",
                "url": "https://www.kap.org.tr/tr/Bildirim/6001",
            }
        )

        result = tools["search_disclosures"]("performans raporu", fund_code="AFA")
        assert len(result["results"]) >= 1
        assert result["results"][0]["fund_code"] == "AFA"

    def test_empty_result_for_no_match(self, tools):
        result = tools["search_disclosures"]("hiçbirşeybulunamazsın12345")
        assert result["results"] == []


class TestKapHardening:
    def test_chunked_fetch_splits_at_year_boundary(self):
        calls: list[tuple[str, str]] = []
        mock_kap = MagicMock()

        def fake_fetch(*, start_date, end_date, **kwargs):
            calls.append((start_date, end_date))
            return []

        mock_kap.fetch_fund_disclosures.side_effect = fake_fetch

        kap._fetch_disclosures_chunked(
            mock_kap,
            start_date="2025-11-15",
            end_date="2026-01-15",
            fund_code="THF",
            fund_group="YF",
        )

        assert len(calls) == 2
        assert calls[0] == ("2025-11-15", "2025-12-31")
        assert calls[1] == ("2026-01-01", "2026-01-15")
        for s, e in calls:
            assert s[:4] == e[:4]

    def test_safe_attachment_path_prevents_traversal_and_collision(self, tmp_path):
        name1, p1 = kap._safe_attachment_path(
            tmp_path, "https://www.kap.org.tr/tr/api/file/download/111", "../../secret.pdf"
        )
        name2, p2 = kap._safe_attachment_path(
            tmp_path, "https://www.kap.org.tr/tr/api/file/download/222", "portfoy.pdf"
        )
        name3, p3 = kap._safe_attachment_path(
            tmp_path, "https://www.kap.org.tr/tr/api/file/download/333", "portfoy.pdf"
        )

        assert name1 == "secret.pdf"
        assert p1.parent == tmp_path
        assert name2 == name3 == "portfoy.pdf"
        assert p2 != p3

    def test_download_attachment_uses_document_cache(self, tools):
        url = "https://www.kap.org.tr/tr/api/file/download/cachetest1"
        mock_kap = _mock_kap_cm("download_attachment", b"dummy")

        fake_doc = {
            "pages": ["## Başlık\nİçerik"],
            "outline": [{"page": 1, "heading": "## Başlık"}],
            "content": "<!-- Sayfa 1 -->\n## Başlık\nİçerik",
            "page_count": 1,
            "total_chars": 34,
            "extractor_version": 2,
        }

        with (
            patch("fon_mcp.tools.kap.Kap", return_value=mock_kap),
            patch("fon_mcp.tools.kap.docs.extract_document", return_value=fake_doc) as mock_conv,
        ):
            r1 = tools["download_attachment"](url, filename="test.pdf")
            r2 = tools["download_attachment"](url, filename="test.pdf")

        assert r1["source"] == "api"
        assert r2["source"] == "cache"
        assert r2["content_source"] == "external_kap_document"
        assert r2["page_count"] == 1
        assert r2["outline"] == [{"page": 1, "heading": "## Başlık"}]
        assert "İçerik" in r2["markdown_content"]
        mock_kap.download_attachment.assert_called_once()
        mock_conv.assert_called_once()

    def test_get_fund_document_uses_document_cache(self, tools):
        disclosure = _make_disclosure(9901)
        attachment = _make_attachment("portfoy.pdf")
        mock_kap = MagicMock()
        mock_kap.__enter__ = MagicMock(return_value=mock_kap)
        mock_kap.__exit__ = MagicMock(return_value=False)
        mock_kap.fetch_fund_disclosures.return_value = [disclosure]
        mock_kap.fetch_attachments.return_value = [attachment]
        mock_kap.download_attachment.return_value = b"dummy"

        fake_doc = {
            "pages": ["Portföy Raporu", "Sayfa 2 içerik"],
            "outline": [{"page": 1, "heading": "I-FONU TANITICI BİLGİLER"}],
            "content": "<!-- Sayfa 1 -->\nPortföy Raporu\n\n<!-- Sayfa 2 -->\nSayfa 2 içerik",
            "page_count": 2,
            "total_chars": 65,
            "extractor_version": 2,
        }

        with (
            patch("fon_mcp.tools.kap.Kap", return_value=mock_kap),
            patch("fon_mcp.tools.kap._warmup_mod._warmup_kap_fund_groups"),
            patch("fon_mcp.tools.kap.docs.extract_document", return_value=fake_doc) as mock_conv,
        ):
            r1 = tools["get_fund_document"]("THF", "portföy", fund_group="YF")
            r2 = tools["get_fund_document"]("THF", "portföy", fund_group="YF")

        assert r1["content_source"] == "external_kap_document"
        assert r2["content_source"] == "external_kap_document"
        assert r2["page_count"] == 2
        assert r2["report_index"] == 0
        assert len(r2["available_reports"]) == 1
        assert "Portföy Raporu" in r2["markdown_content"]
        mock_kap.download_attachment.assert_called_once()
        mock_conv.assert_called_once()

    def test_get_fund_document_report_index_selects_previous(self, tools):
        d_new = _make_disclosure(9910)
        d_new.publish_datetime = datetime(2026, 4, 24, 12, 0)
        d_old = _make_disclosure(9909)
        d_old.publish_datetime = datetime(2026, 4, 17, 12, 0)

        mock_kap = MagicMock()
        mock_kap.__enter__ = MagicMock(return_value=mock_kap)
        mock_kap.__exit__ = MagicMock(return_value=False)
        mock_kap.fetch_fund_disclosures.return_value = [d_new, d_old]
        mock_kap.fetch_attachments.return_value = [_make_attachment("prev.pdf")]
        mock_kap.download_attachment.return_value = b"dummy"

        fake_doc = {
            "pages": ["Önceki hafta raporu"],
            "outline": [],
            "content": "<!-- Sayfa 1 -->\nÖnceki hafta raporu",
            "page_count": 1,
            "total_chars": 36,
            "extractor_version": 2,
        }

        with (
            patch("fon_mcp.tools.kap.Kap", return_value=mock_kap),
            patch("fon_mcp.tools.kap._warmup_mod._warmup_kap_fund_groups"),
            patch("fon_mcp.tools.kap.docs.extract_document", return_value=fake_doc),
        ):
            r = tools["get_fund_document"]("THF", "portföy", fund_group="YF", report_index=1)
            r_oob = tools["get_fund_document"]("THF", "portföy", fund_group="YF", report_index=5)

        assert r["report_index"] == 1
        assert r["disclosure_url"].endswith("/9909")
        assert len(r["available_reports"]) == 2
        assert "error" in r_oob

    def test_read_document_pages_and_search_document(self, tools):
        url = "https://www.kap.org.tr/tr/api/file/download/pages_test"
        fake_doc = {
            "pages": [
                "I-GENEL\nGiriş satırı",
                "NVDA US | NVIDIA CORP | 5,20\nYÖNETİM ÜCRETİ: %1,50",
                "Son sayfa özeti",
            ],
            "outline": [{"page": 1, "heading": "I-GENEL"}],
            "content": "full",
            "page_count": 3,
            "total_chars": 90,
            "extractor_version": 2,
        }

        mock_kap = _mock_kap_cm("download_attachment", b"dummy")

        with (
            patch("fon_mcp.tools.kap.Kap", return_value=mock_kap),
            patch("fon_mcp.tools.kap.docs.extract_document", return_value=fake_doc) as mock_conv,
        ):
            pg = tools["read_document_pages"](url, start_page=2, end_page=2)
            sr = tools["search_document"](url, "yönetim ücreti", context_lines=1)

        assert pg["source"] == "api"
        assert pg["start_page"] == 2
        assert pg["end_page"] == 2
        assert pg["has_more_pages"] is True
        assert "NVDA US" in pg["content"]
        assert sr["source"] == "cache"
        assert sr["total_matches"] == 1
        assert sr["matches"][0]["page"] == 2
        mock_kap.download_attachment.assert_called_once()
        mock_conv.assert_called_once()

    def test_stale_extractor_version_refreshes_cache(self, tools):
        from fon_mcp import _db as db

        url = "https://www.kap.org.tr/tr/api/file/download/old_ver"
        db.document_cache_set(url, "old.pdf", "eski düz metin", 14, extractor_version=1)

        fake_doc = {
            "pages": ["Yeni tablo | sütun"],
            "outline": [],
            "content": "<!-- Sayfa 1 -->\nYeni tablo | sütun",
            "page_count": 1,
            "total_chars": 35,
            "extractor_version": 2,
        }

        mock_kap = _mock_kap_cm("download_attachment", b"dummy")

        with (
            patch("fon_mcp.tools.kap.Kap", return_value=mock_kap),
            patch("fon_mcp.tools.kap.docs.extract_document", return_value=fake_doc),
        ):
            res = tools["download_attachment"](url, filename="old.pdf")

        assert res["source"] == "api"
        assert "Yeni tablo | sütun" in res["markdown_content"]
        mock_kap.download_attachment.assert_called_once()

    def test_get_disclosure_detail_uses_kap_client_and_caches(self, tools):
        url = "https://www.kap.org.tr/tr/Bildirim/123456"
        mock_kap = _mock_kap_cm("fetch_disclosure_detail", "Önemli bildirim metni")

        with patch("fon_mcp.tools.kap.Kap", return_value=mock_kap):
            r1 = tools["get_disclosure_detail"](url)
            r2 = tools["get_disclosure_detail"](url)

        assert r1 == {"url": url, "content": "Önemli bildirim metni", "source": "api"}
        assert r2 == {"url": url, "content": "Önemli bildirim metni", "source": "cache"}
        mock_kap.fetch_disclosure_detail.assert_called_once_with(url, as_text=True, use_export=True)


class TestPerFundQuery:
    """byCriteria calls filter by fund OID on the server when the OID is known."""

    def test_disclosures_query_uses_fund_oid(self, tools):
        mock_kap = _mock_kap_cm("fetch_fund_disclosures", [_make_disclosure()])
        mock_kap.fetch_funds.return_value = [_make_fund("THF", oid="abc123")]

        with patch("fon_mcp.tools.kap.Kap", return_value=mock_kap):
            tools["get_fund_disclosures"]("THF", "2025-01-01", "2025-03-31", fund_group="YF")

        kwargs = mock_kap.fetch_fund_disclosures.call_args.kwargs
        assert kwargs["fund_oids"] == ["abc123"]
        assert kwargs["fund_group"] == "YF"
        assert "fund_code" not in kwargs

    def test_chunked_fetch_sends_oid_with_group_on_every_chunk(self):
        mock_kap = MagicMock()
        mock_kap.fetch_fund_disclosures.return_value = []

        kap._fetch_disclosures_chunked(
            mock_kap,
            start_date="2025-11-15",
            end_date="2026-01-15",
            fund_code="THF",
            fund_group="YF",
            fund_oid="abc123",
        )

        calls = mock_kap.fetch_fund_disclosures.call_args_list
        assert len(calls) == 2
        for call in calls:
            assert call.kwargs["fund_oids"] == ["abc123"]
            assert call.kwargs["fund_group"] == "YF"
            assert "fund_code" not in call.kwargs
