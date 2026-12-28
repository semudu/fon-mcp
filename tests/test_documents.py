"""Tests for _documents.py — table-aware PDF extraction, outline, slicing, and search."""

from __future__ import annotations

import fitz

from fon_mcp import _documents as docs


def _create_sample_pdf(path: str) -> None:
    """Create a 3-page PDF with Turkish text, aligned columns, headings, and dates."""
    doc = fitz.open()

    # Page 1: headings + aligned table + date line
    p1 = doc.new_page()
    p1.insert_htmlbox(
        fitz.Rect(40, 40, 550, 400),
        """
        <div style="font-family: sans-serif; font-size: 11pt;">
            <p>I-FONU TANITICI BİLGİLER</p>
            <p>1- FONU TANITICI BİLGİLER</p>
            <p>02-Mar-26</p>
            <p>2.Nis.26</p>
            <table style="width:100%; border-spacing: 25px 4px;">
                <tr><td>ISCTR</td><td>İŞ BANKASI</td><td>12,50</td></tr>
                <tr><td>ALTIN</td><td>GRAM ALTIN</td><td>8,20</td></tr>
            </table>
        </div>
        """,
    )

    # Page 2: another heading + long filler text
    p2 = doc.new_page()
    p2.insert_htmlbox(
        fitz.Rect(40, 40, 550, 500),
        """
        <div style="font-family: sans-serif; font-size: 11pt;">
            <p>II-FONUN PERFORMANSINA İLİŞKİN BİLGİLER</p>
            <p>YÖNETİM ÜCRETİ: %2,00</p>
            <p>Performans özeti ve aylık getiri bilgileri burada yer almaktadır.</p>
        </div>
        """,
    )

    # Page 3: closing section
    p3 = doc.new_page()
    p3.insert_htmlbox(
        fitz.Rect(40, 40, 550, 400),
        """
        <div style="font-family: sans-serif; font-size: 11pt;">
            <p>3- FON PORTFÖY DEĞERİ TABLOSU</p>
            <p>NVDA US | NVIDIA CORP | 5,40</p>
        </div>
        """,
    )

    doc.save(path)
    doc.close()


class TestPdfExtractionAndIndexing:
    def test_extract_pdf_pages_preserves_columns(self, tmp_path):
        pdf_path = str(tmp_path / "sample.pdf")
        _create_sample_pdf(pdf_path)

        pages = docs.extract_pdf_pages(pdf_path)

        assert len(pages) == 3
        assert "|" in pages[0]
        assert "ISCTR" in pages[0]
        assert "12,50" in pages[0]

    def test_extract_outline_captures_headings_and_skips_dates(self, tmp_path):
        pdf_path = str(tmp_path / "sample.pdf")
        _create_sample_pdf(pdf_path)

        extracted = docs.extract_document(pdf_path)
        headings = [item["heading"] for item in extracted["outline"]]

        assert extracted["page_count"] == 3
        assert extracted["extractor_version"] == docs.EXTRACTOR_VERSION
        assert any("FONU TANITICI" in h for h in headings)
        assert any("PERFORMANSINA" in h for h in headings)
        assert any("PORTFÖY DEĞERİ TABLOSU" in h for h in headings)
        assert not any("02-Mar-26" in h for h in headings)
        assert not any("2.Nis.26" in h for h in headings)

    def test_slice_pages_by_budget_truncates_at_page_boundary(self):
        pages = ["A" * 100, "B" * 100, "C" * 100]
        text, start_pg, end_pg, truncated = docs.slice_pages_by_budget(pages, max_chars=230)

        assert start_pg == 1
        assert end_pg == 1
        assert truncated is True
        assert "A" * 100 in text
        assert "B" * 100 not in text

    def test_slice_page_range_clamps_to_max_pages(self):
        pages = [f"Page {i}" for i in range(1, 31)]
        text, sp, ep = docs.slice_page_range(pages, start_page=5, end_page=40)

        assert sp == 5
        assert ep == 5 + docs.MAX_PAGES_PER_READ - 1
        assert "<!-- Sayfa 5 -->" in text
        assert f"<!-- Sayfa {ep} -->" in text

    def test_search_pages_turkish_case_insensitive(self, tmp_path):
        pdf_path = str(tmp_path / "sample.pdf")
        _create_sample_pdf(pdf_path)

        pages = docs.extract_pdf_pages(pdf_path)

        r1 = docs.search_pages(pages, "iş bankası", context_lines=1)
        assert r1["total_matches"] == 1
        assert r1["matches"][0]["page"] == 1
        assert "ISCTR" in r1["matches"][0]["snippet"]

        r2 = docs.search_pages(pages, "yönetim ücreti", context_lines=1)
        assert r2["total_matches"] == 1
        assert r2["matches"][0]["page"] == 2
