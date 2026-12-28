"""Document extraction, table-aware PDF layout, outline indexing, and page slicing."""

from __future__ import annotations

import concurrent.futures
import logging
import re
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

EXTRACTOR_VERSION = 2
DEFAULT_MAX_CHARS = 40_000
MAX_PAGES_PER_READ = 20
DEFAULT_PAGES_PER_READ = 5

_ROW_Y_TOLERANCE = 3.5  # pt
_COL_X_GAP = 10.0  # pt
_SYNTHETIC_PAGE_CHARS = 8_000

_ROMAN_HEADING_RE = re.compile(
    r"^(?:I|II|III|IV|V|VI|VII|VIII|IX|X|XI|XII)\s*[-.)]\s*[A-ZÇĞİÖŞÜ][^\n]{2,110}$"
)
_NUMBERED_HEADING_RE = re.compile(
    r"^[1-9][0-9]?\s*[-.)]\s*[A-ZÇĞİÖŞÜ][A-ZÇĞİÖŞÜ0-9\s/()&,. -]{3,110}$"
)
_MD_HEADING_RE = re.compile(r"^#{1,3}\s+\S.{2,110}$")
_DATE_LINE_RE = re.compile(
    r"^\d{1,2}\s*[-./]\s*(?:\d{1,2}|[A-Za-zÇĞİÖŞÜçğıöşü]{3,})\s*[-./]\s*\d{2,4}$"
)
_ONLY_UPPER_WORDS_RE = re.compile(r"[a-zçğıöşü]")


def normalize_tr(text: str) -> str:
    """Türkçe büyük/küçük harf duyarsız karşılaştırma için normalize eder."""
    return text.replace("İ", "i").replace("I", "ı").lower()


def _cluster_words_to_text(words: list[tuple]) -> str:
    """PyMuPDF `get_text('words')` çıktısını satır ve sütun hizalı metne çevirir."""
    rows: list[tuple[float, list[tuple[float, float, str]]]] = []
    for item in sorted(words, key=lambda r: (round(r[1] / 3.0), r[0])):
        x0, y0, x1, _y1, word = item[0], item[1], item[2], item[3], item[4]
        if not rows or abs(rows[-1][0] - y0) > _ROW_Y_TOLERANCE:
            rows.append((y0, [(x0, x1, word)]))
        else:
            rows[-1][1].append((x0, x1, word))

    lines: list[str] = []
    for _, cells in rows:
        cells.sort(key=lambda c: c[0])
        parts: list[str] = []
        prev_x1: float | None = None
        for x0, x1, word in cells:
            if prev_x1 is not None:
                if (x0 - prev_x1) > _COL_X_GAP:
                    parts.append(" | ")
                else:
                    parts.append(" ")
            parts.append(word)
            prev_x1 = x1
        lines.append("".join(parts))
    return "\n".join(lines)


def extract_pdf_pages(path: str) -> list[str]:
    """PDF dosyasını tablo sütunlarını koruyarak sayfa listesi olarak döndürür."""
    import fitz  # PyMuPDF

    doc = fitz.open(path)
    try:
        pages: list[str] = []
        for page in doc:
            words = page.get_text("words")
            if words:
                pages.append(_cluster_words_to_text(words))
            else:
                pages.append(page.get_text("text").strip())
        return pages
    finally:
        doc.close()


def _split_text_into_pages(text: str, target_chars: int = _SYNTHETIC_PAGE_CHARS) -> list[str]:
    """PDF dışı belgeleri paragraf sınırlarından sentetik sayfalara böler."""
    text = text.strip()
    if not text:
        return [""]
    if len(text) <= target_chars:
        return [text]

    paragraphs = re.split(r"\n{2,}", text)
    pages: list[str] = []
    buf: list[str] = []
    buf_len = 0

    for para in paragraphs:
        p_len = len(para)
        if buf and (buf_len + p_len + 2) > target_chars:
            pages.append("\n\n".join(buf))
            buf = [para]
            buf_len = p_len
        else:
            buf.append(para)
            buf_len += p_len + (2 if len(buf) > 1 else 0)

    if buf:
        pages.append("\n\n".join(buf))
    return pages


def stitch_pages(pages: list[str], start_page: int = 1) -> str:
    """Sayfaları sayfa numarası işaretleriyle tek metinde birleştirir."""
    return "\n\n".join(f"<!-- Sayfa {i} -->\n{p}" for i, p in enumerate(pages, start_page))


def extract_outline(pages: list[str], max_entries: int = 60) -> list[dict[str, Any]]:
    """Sayfalardan ana bölüm başlıklarını (içindekiler) çıkarır."""
    outline: list[dict[str, Any]] = []
    seen: set[tuple[int, str]] = set()

    for page_no, page_text in enumerate(pages, 1):
        for raw_line in page_text.splitlines():
            line = raw_line.strip()
            if not line or "|" in line or len(line) > 115:
                continue
            if _DATE_LINE_RE.match(line):
                continue

            matched = False
            if _MD_HEADING_RE.match(line):
                matched = True
            elif _ROMAN_HEADING_RE.match(line):
                # Çok küçük harf içeren tablo dipnotları yerine başlıkları tut
                matched = True
            elif _NUMBERED_HEADING_RE.match(line) and not _ONLY_UPPER_WORDS_RE.search(line):
                matched = True

            if matched:
                key = (page_no, line)
                if key not in seen:
                    seen.add(key)
                    outline.append({"page": page_no, "heading": line})
                    if len(outline) >= max_entries:
                        return outline

    return outline


def extract_document(path: str) -> dict[str, Any]:
    """Dosyayı sayfa bazlı, tablo-korumalı metin ve outline ile çıkarır."""
    p = Path(path)
    logger.info("Belge dönüştürülüyor: %s (%.1f KB)", p.name, p.stat().st_size / 1024)

    if p.suffix.lower() == ".pdf":
        pages = extract_pdf_pages(str(p))
    else:
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as ex:
            future = ex.submit(
                lambda: __import__("markitdown").MarkItDown().convert(str(p)).text_content
            )
            try:
                raw_text = future.result(timeout=60)
            except concurrent.futures.TimeoutError:
                future.cancel()
                raise TimeoutError(f"Dönüşüm 60s içinde tamamlanamadı: {p.name}")
        pages = _split_text_into_pages(raw_text)

    outline = extract_outline(pages)
    content = stitch_pages(pages)
    logger.info(
        "Dönüşüm tamam: %s → %d sayfa, %d karakter, %d başlık",
        p.name,
        len(pages),
        len(content),
        len(outline),
    )
    return {
        "pages": pages,
        "outline": outline,
        "content": content,
        "page_count": len(pages),
        "total_chars": len(content),
        "extractor_version": EXTRACTOR_VERSION,
    }


def slice_pages_by_budget(
    pages: list[str], max_chars: int = DEFAULT_MAX_CHARS
) -> tuple[str, int, int, bool]:
    """Sayfa 1'den başlayarak `max_chars` bütçesine sığan tam sayfaları birleştirir.

    Returns:
        (text, start_page, end_page, truncated)
    """
    if not pages:
        return "", 0, 0, False

    chunks: list[str] = []
    total_len = 0
    end_page = 0
    truncated = False

    for page_no, page_text in enumerate(pages, 1):
        block = f"<!-- Sayfa {page_no} -->\n{page_text}"
        sep_len = 2 if chunks else 0
        if chunks and (total_len + sep_len + len(block)) > max_chars:
            truncated = True
            break
        if not chunks and len(block) > max_chars:
            chunks.append(block[:max_chars])
            end_page = page_no
            truncated = True
            break
        chunks.append(block)
        total_len += sep_len + len(block)
        end_page = page_no

    if end_page < len(pages):
        truncated = True

    return "\n\n".join(chunks), 1, end_page, truncated


def slice_page_range(
    pages: list[str], start_page: int = 1, end_page: int | None = None
) -> tuple[str, int, int]:
    """İstenen sayfa aralığını güvenli sınırlar içinde birleştirir.

    Returns:
        (text, actual_start_page, actual_end_page)
    """
    if not pages:
        return "", 0, 0

    total = len(pages)
    actual_start = max(1, min(start_page, total))
    if end_page is None:
        requested_end = actual_start + DEFAULT_PAGES_PER_READ - 1
    else:
        requested_end = max(actual_start, end_page)
    actual_end = min(requested_end, actual_start + MAX_PAGES_PER_READ - 1, total)

    text = stitch_pages(pages[actual_start - 1 : actual_end], start_page=actual_start)
    return text, actual_start, actual_end


def search_pages(
    pages: list[str],
    query: str,
    *,
    context_lines: int = 2,
    max_matches: int = 20,
) -> dict[str, Any]:
    """Sayfalar içinde Türkçe büyük/küçük harf duyarsız arama yapar."""
    needle = normalize_tr(query.strip())
    if not needle:
        return {"total_matches": 0, "matches": []}

    ctx = max(0, min(context_lines, 5))
    cap = max(1, min(max_matches, 50))
    total_matches = 0
    matches: list[dict[str, Any]] = []

    for page_no, page_text in enumerate(pages, 1):
        lines = page_text.splitlines()
        for idx, line in enumerate(lines):
            if needle in normalize_tr(line):
                total_matches += 1
                if len(matches) < cap:
                    lo = max(0, idx - ctx)
                    hi = min(len(lines), idx + ctx + 1)
                    matches.append(
                        {
                            "page": page_no,
                            "line_number": idx + 1,
                            "snippet": "\n".join(lines[lo:hi]),
                        }
                    )

    return {"total_matches": total_matches, "matches": matches}
