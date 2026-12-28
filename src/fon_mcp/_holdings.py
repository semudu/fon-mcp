"""Deterministic SPK/KAP portfolio distribution PDF parser & overlap engine."""

from __future__ import annotations

import re
from typing import Any

PARSER_VERSION = 2

_ISIN_RE = re.compile(r"\b([A-Z]{2}[A-Z0-9]{9}[0-9])\b")
_NUM_TOKEN_RE = re.compile(r"-?\d[\d.,]*%?")
_DATE_TOKEN_RE = re.compile(r"\b\d{2}/\d{2}/\d{2,4}\b")
_BIST_TICKER_RE = re.compile(r"^[A-Z0-9]{3,6}$")
_FOREIGN_TICKER_RE = re.compile(r"\b([A-Z][A-Z0-9.]{0,5})\s+(?:US|LN|LI|GR|FP|JP|HK|SW|CN)\b")

_TR_MONTHS: dict[str, str] = {
    "OCAK": "01",
    "SUBAT": "02",
    "ŞUBAT": "02",
    "MART": "03",
    "NISAN": "04",
    "NİSAN": "04",
    "MAYIS": "05",
    "HAZIRAN": "06",
    "HAZİRAN": "06",
    "TEMMUZ": "07",
    "AGUSTOS": "08",
    "AĞUSTOS": "08",
    "EYLUL": "09",
    "EYLÜL": "09",
    "EKIM": "10",
    "EKİM": "10",
    "KASIM": "11",
    "ARALIK": "12",
}

_SECTION_HEADERS: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"^\s*A[.)]\s*(?:H[İI]SSE|PAY)\b", re.I), "equity_domestic"),
    (re.compile(r"^\s*H[İI]SSE\s+YABANCI", re.I), "equity_foreign"),
    (re.compile(r"^\s*YABANCI\s+H[İI]SSE", re.I), "equity_foreign"),
    (re.compile(r"^\s*H[İI]SSE\s+T[ÜU]RK", re.I), "equity_domestic"),
    (re.compile(r"^\s*H[İI]SSE\s+SENETLER[İI]", re.I), "equity_domestic"),
    (re.compile(r"^\s*B\)\s*VARANT", re.I), "derivative"),
    (re.compile(r"^\s*EUROBOND\b", re.I), "eurobond"),
    (re.compile(r"^\s*C\)\s*DEVLET\s+TAHV[İI]L", re.I), "bond_gov"),
    (re.compile(r"^\s*(?:D\)|E\)|F\))\s*(?:BANKA|F[İI]NANSMAN|ÖZEL\s+SEKTÖR)", re.I), "bond_corp"),
    (re.compile(r"^\s*BORÇLANMA\s+(?:SENETLER[İI]|ARAÇLARI)", re.I), "bond_corp"),
    (re.compile(r"^\s*(?:[A-ZÇĞİÖŞÜ][.)]\s*)?K[İI]RA(?:\s+SERT[İI]F[İI]KA|\s*$)", re.I), "sukuk"),
    (re.compile(r"^\s*K\)\s*YABANCI\s+SAB[İI]T", re.I), "bond_corp"),
    (
        re.compile(r"^\s*(?:[A-ZÇĞİÖŞÜ][.)]\s*)?ALTIN\b|^\s*KIYMETL[İI]\s+MADEN", re.I),
        "precious_metal",
    ),
    (
        re.compile(r"^\s*(?:(?:G\.\d+\.|M\))\s*)?(?:DÖV[İI]Z\s+)?KATIL[IM][MA]\s+HESAB", re.I),
        "deposit",
    ),
    (
        re.compile(
            r"^\s*(?:(?:G\.\d+\.|[A-ZÇĞİÖŞÜ]\))\s*)?(?:KATILMA\s+(?:PAYI|BELGE)|YATIRIM\s+FONU)",
            re.I,
        ),
        "fund",
    ),
    (re.compile(r"^\s*Y\.?\s*FONU", re.I), "fund"),
    (re.compile(r"^\s*BORSA\s+(?:YATIRIM|Y\.?\s*FON)", re.I), "fund"),
    (re.compile(r"^\s*(?:G\.\d+\.\s*)?SATIM\s+VAAD", re.I), "repo"),
    (re.compile(r"^\s*T[ÜU]REV\b|^\s*FORWARD\b", re.I), "derivative"),
    (re.compile(r"^\s*O\)\s*V[İI]OP\s+[İI][ŞS]LEM", re.I), "derivative"),
    (re.compile(r"^\s*P\)\s*OPS[İI]YON", re.I), "derivative"),
    (re.compile(r"^\s*(?:R\)\s*)?V[İI]OP\s+NAK[İI]T\s+TEM[İI]NAT", re.I), "cash_collateral"),
    (re.compile(r"^\s*S\)\s*DÖV[İI]ZE\s+ENDEKSL[İI]", re.I), "bond_gov"),
    (re.compile(r"^\s*T\)\s*REPO|^\s*T\.?\s*REPO|^\s*TERS\s+REPO\s*$", re.I), "repo"),
    (
        re.compile(r"^\s*U\)\s*PARA\s+P[İI]YASASI|^\s*TAKASBANK\s+(?:BORSA\s+)?PARA", re.I),
        "repo",
    ),
    (re.compile(r"^\s*V\)\s*MEVDUAT|^\s*MEVDUAT\s*$", re.I), "deposit"),
    (re.compile(r"^\s*(?:H\.?\s*NAK[İI]T|DÖV[İI]Z\s*$)", re.I), "fx_cash"),
    (re.compile(r"^\s*(?:[A-ZÇĞİÖŞÜ][.)]\s*)?D[İI][ĞG]ER\s*$", re.I), "other"),
]

_STOP_SECTION_RE = re.compile(
    r"(?:FON\s+TOPLAM\s+DE[ĞG]ER[İI]\s+TABLOSU"
    r"|^\s*(?:IV|4)\s*[-.)]\s*(?:FON\s+)?TOPLAM\s+DE[ĞG]ER"
    r"|^\s*(?:V|5)[-\s]*AY\s+[İI][ÇC][İI]NDE"
    r"|^\s*(?:VII|7)[-\s]*PORTFÖYDEN"
    r"|^\s*(?:IX|9)[-\s]*PORTFÖYE)",
    re.I,
)
_SKIP_ROW_RE = re.compile(
    r"^(?:GRUP\s+TOPLAMI|TOPLAM|GENEL\s+TOPLAM|(?:ARA|ANA)\s+GRUP\b|FON\s*/?\s*ORTAKLIK\b|FON\s+PORTFÖY\s+DE[ĞG]ER)"
    r"|\bTOPLAMI?\s*:",
    re.I,
)
_HEADER_ROW_RE = re.compile(
    r"(?:ISIN\s+KODU|RAY[İI][ÇC]\s+DE[ĞG]ER|NOM[İI]NAL\s+DE[ĞG]ER|\(FTD)",
    re.I,
)
_LETTER_RE = re.compile(r"[A-Za-zÇĞİÖŞÜçğıöşü]")


def _upper_tr(text: str) -> str:
    return text.replace("i", "İ").replace("ı", "I").upper()


def _parse_number(raw: str) -> tuple[float | None, bool]:
    """Parse Turkish or English formatted numbers. Returns ``(value, had_percent)``."""
    s = raw.strip()
    if not s:
        return None, False
    had_pct = s.endswith("%")
    s = s.rstrip("%").strip()
    if not re.fullmatch(r"-?\d[\d.,]*", s):
        return None, had_pct

    if "." in s and "," in s:
        if s.rfind(",") > s.rfind("."):
            # Turkish: 1.113.242.804,88
            norm = s.replace(".", "").replace(",", ".")
        else:
            # English: 27,139,266.00
            norm = s.replace(",", "")
    elif "," in s:
        parts = s.split(",")
        if len(parts) == 2 and len(parts[1]) in (1, 2, 3, 4, 5, 6):
            # Likely Turkish decimal: 4,53 or 370,720000
            if len(parts[1]) == 3 and len(parts[0]) >= 1 and len(parts[0]) <= 3 and len(parts) > 2:
                norm = s.replace(",", "")
            else:
                norm = s.replace(",", ".")
        else:
            norm = s.replace(",", "")
    elif "." in s:
        parts = s.split(".")
        if len(parts) > 2:
            # Turkish thousands separators: 1.234.567
            norm = s.replace(".", "")
        else:
            norm = s
    else:
        norm = s

    try:
        return float(norm), had_pct
    except ValueError:
        return None, had_pct


def _extract_report_date(pages: list[str]) -> str | None:
    """Extract ``YYYY-MM`` period from Page 1 headers like ``Nisan-2026`` or ``01.11.2026 - 30.11.2026``."""
    if not pages:
        return None
    head = "\n".join(pages[0].splitlines()[:15])
    pattern = re.compile(
        r"\b(" + "|".join(_TR_MONTHS.keys()) + r")\s*[-\s/]+\s*(20\d{2})\b",
        re.IGNORECASE,
    )
    m = pattern.search(head)
    if m:
        month_key = _upper_tr(m.group(1))
        month_num = _TR_MONTHS.get(month_key) or _TR_MONTHS.get(m.group(1).upper())
        if month_num:
            return f"{m.group(2)}-{month_num}"

    range_m = re.search(
        r"\b\d{1,2}[./]\d{1,2}[./](?:20\d{2})\s*(?:-|–|ve)\s*\d{1,2}[./](\d{1,2})[./](20\d{2})\b",
        head,
        re.IGNORECASE,
    )
    if range_m:
        mm = int(range_m.group(1))
        if 1 <= mm <= 12:
            return f"{range_m.group(2)}-{mm:02d}"
    return None


def _extract_fill_rate(pages: list[str]) -> float | None:
    """Extract monthly average circulation rate (``TEDAVÜL ORANI``) if reported."""
    if not pages:
        return None
    for line in pages[0].splitlines():
        if "TEDAVÜL ORANI" in _upper_tr(line):
            nums = _NUM_TOKEN_RE.findall(line)
            if nums:
                raw_tok = nums[-1]
                val, had_pct = _parse_number(raw_tok)
                if val is not None:
                    if not had_pct and 0 < val <= 1.0:
                        dec_part = re.split(r"[.,]", raw_tok.strip())
                        if len(dec_part) >= 2 and len(dec_part[-1]) >= 4:
                            val = val * 100.0
                    if 0 <= val <= 1000:
                        return round(val, 2)
    return None


def _match_section_header(line: str) -> str | None:
    for rx, asset_class in _SECTION_HEADERS:
        if rx.search(line):
            return asset_class
    return None


def _detect_currency(cells: list[str], isin: str | None) -> str | None:
    for c in cells[1:4]:
        tok = c.strip().upper().split()
        if tok and tok[0] in {"TL", "TRY", "USD", "EUR", "GBP", "CHF", "JPY"}:
            return "TRY" if tok[0] == "TL" else tok[0]
    if isin:
        if isin.startswith("TR"):
            return "TRY"
        if isin.startswith("US"):
            return "USD"
    return None


def _normalize_instrument(
    cells: list[str], asset_class: str
) -> tuple[str, str | None, str | None, str, str]:
    """Return ``(canonical_id, isin, ticker, raw_name, effective_asset_class)``."""
    joined = " ".join(cells)
    isin_m = _ISIN_RE.search(joined.upper())
    isin = isin_m.group(1) if isin_m else None

    first_cell = cells[0].strip()
    raw_name = first_cell
    if len(cells) >= 2 and not _NUM_TOKEN_RE.fullmatch(cells[1].strip()):
        cand = cells[1].strip()
        if cand.upper() not in {"TL", "TRY", "USD", "EUR", "GBP"}:
            raw_name = f"{first_cell} {cand}".strip()
        elif len(cells) >= 3 and not _ISIN_RE.fullmatch(cells[2].strip()):
            raw_name = cells[2].strip()

    eff_ac = asset_class
    if isin and not isin.startswith("TR") and asset_class == "equity_domestic":
        eff_ac = "equity_foreign"
    elif "EQUITY" in joined.upper() and (isin and not isin.startswith("TR")):
        eff_ac = "equity_foreign"

    # Extract ticker
    ticker: str | None = None
    ft_m = _FOREIGN_TICKER_RE.search(joined.upper())
    if ft_m:
        ticker = ft_m.group(1)
    else:
        first_tok = first_cell.upper().replace("TERS REPO -", "").strip().split()[0]
        stripped_tok = re.sub(r"\.(?:E|OQ|O|K|L)$", "", first_tok)
        if _BIST_TICKER_RE.fullmatch(stripped_tok) and stripped_tok not in {
            "USD",
            "EUR",
            "TRY",
            "TL",
            "GBP",
            "REPO",
            "TERS",
            "MEVDUAT",
        }:
            ticker = stripped_tok

    if eff_ac == "other" and isin and not isin.startswith("TR") and not isin.startswith("XS"):
        if first_cell.upper() != isin:
            eff_ac = "equity_foreign"

    if eff_ac == "equity_foreign" and not ticker:
        first_tok = first_cell.upper().replace("TERS REPO -", "").strip().split()[0]
        stripped_tok = re.sub(r"\.(?:E|OQ|O|K|L)$", "", first_tok)
        if re.fullmatch(r"[A-Z]{1,5}", stripped_tok) and stripped_tok not in {
            "USD",
            "EUR",
            "TRY",
            "TL",
            "GBP",
        }:
            ticker = stripped_tok

    # Canonical key for cross-fund overlap
    if eff_ac == "equity_domestic" and ticker:
        canonical_id = ticker
    elif isin and (isin.startswith("TRA") or isin.startswith("TRE")) and ticker:
        canonical_id = ticker
    elif isin:
        canonical_id = isin
    elif ticker:
        canonical_id = ticker
    else:
        cleaned = re.sub(r"\s+", " ", first_cell.upper()).strip()
        canonical_id = cleaned[:40] if cleaned else "UNKNOWN"

    return canonical_id, isin, ticker, raw_name[:120], eff_ac


def _extract_trailing_numbers(cells: list[str]) -> list[tuple[float, bool]]:
    """Collect numeric tokens from the trailing cells of a pipe-separated row."""
    nums: list[tuple[float, bool]] = []
    for cell in reversed(cells):
        c = cell.strip()
        if not c:
            continue
        # Remove embedded dates like "30/04/26" so they aren't split into numbers
        cleaned = _DATE_TOKEN_RE.sub("", c).strip()
        parts = cleaned.split()
        if not parts:
            break
        parsed_cell: list[tuple[float, bool]] = []
        all_numeric = True
        for p in parts:
            val, had_pct = _parse_number(p)
            if val is None:
                all_numeric = False
                break
            parsed_cell.append((val, had_pct))
        if not all_numeric:
            break
        for item in reversed(parsed_cell):
            nums.append(item)
        if len(nums) >= 4:
            break
    nums.reverse()
    return nums


def parse_holdings_from_pages(pages: list[str], *, fund_code: str = "") -> dict[str, Any]:
    """Deterministically parse SPK/KAP Section III portfolio holdings from extracted PDF pages."""
    code = fund_code.strip().upper()
    total_text = sum(len(p.strip()) for p in pages)
    if pages and total_text < 50:
        return {
            "fund_code": code,
            "report_date": None,
            "parse_method": "scanned_pdf_no_text",
            "sum_weight_pct": 0.0,
            "item_count": 0,
            "confidence": "low",
            "fill_rate_pct": None,
            "parser_version": PARSER_VERSION,
            "asset_class_summary": {},
            "holdings": [],
            "warnings": [
                "PDF metin katmanı içermiyor (taranmış görsel); deterministik tablo ayrıştırma yapılamadı."
            ],
        }

    report_date = _extract_report_date(pages)
    fill_rate_pct = _extract_fill_rate(pages)

    in_section = False
    current_asset_class = "other"
    template_a_hits = 0
    template_b_hits = 0
    raw_items: list[dict[str, Any]] = []
    has_pct_suffix = False
    table_group_total_pct_mode = False

    for page in pages:
        for raw_line in page.splitlines():
            line = raw_line.strip()
            if not line:
                continue
            upper_line = _upper_tr(line)

            if not in_section:
                if "PORTFÖY DEĞER" in upper_line and (
                    "TABLOSU" in upper_line or re.search(r"^\s*(?:III|3)\s*[-.)]", upper_line)
                ):
                    in_section = True
                continue

            if _STOP_SECTION_RE.search(upper_line):
                in_section = False
                break

            if _SKIP_ROW_RE.search(upper_line):
                continue

            cells = [c.strip() for c in line.split("|") if c.strip()] if "|" in line else []
            is_header_row = bool(_HEADER_ROW_RE.search(upper_line))

            # Update table layout flag on column header rows (e.g. Ziraat: GRUP (%) Toplam (%))
            if is_header_row and "GRUP" in upper_line and "TOPLAM" in upper_line:
                table_group_total_pct_mode = "FPD" not in upper_line

            # Section / sub-category heading detection
            header_candidate = cells[0] if cells else line
            matched_ac = _match_section_header(header_candidate)
            if matched_ac is not None:
                is_wrapped_other_col = (
                    matched_ac == "other"
                    and len(cells) > 2
                    and not re.match(r"^\s*[A-ZÇĞİÖŞÜ][.)]", header_candidate)
                )
                is_label_only = (
                    not cells
                    or is_header_row
                    or len(cells) <= 2
                    or line.rstrip().endswith(":")
                    or len(_extract_trailing_numbers(cells)) < 3
                )
                if is_label_only:
                    if not is_wrapped_other_col:
                        current_asset_class = matched_ac
                    continue

            if not cells or len(cells) < 3:
                continue

            if is_header_row:
                continue

            # Skip wrapped numeric continuation rows (e.g., Ziraat: "0 | 77000 | 26 | 195400 | 73,41")
            if not _LETTER_RE.search(cells[0]):
                continue

            # In Ziraat GRUP(%)/TOPLAM(%) tables, wrapped continuation rows end with integer | decimal
            # instead of two 2-decimal percentages (e.g., "GAYRİMENKUL | 00 | 24 | 0 | 3,06").
            if (
                table_group_total_pct_mode
                and "%" not in cells[-1]
                and not (
                    re.fullmatch(r"-?\d{1,3},\d{2}", cells[-2])
                    and re.fullmatch(r"-?\d{1,3},\d{2}", cells[-1])
                )
            ):
                continue

            nums = _extract_trailing_numbers(cells)
            if len(nums) >= 3 and nums[-1][1] and nums[-2][1]:
                # Two trailing '%' columns (e.g. MAC: "... 8.604.888,00 0,29% 0,28%")
                market_value_tl: float | None = nums[-3][0]
                weight_val, had_pct = nums[-1]
                if weight_val < -105 or weight_val > 105:
                    continue
                template_a_hits += 1
            elif len(nums) >= 4 and not nums[-1][1]:
                # Template A (4 trailing: market_val, group%, fpd%, ftd%)
                market_value_tl = nums[-4][0]
                weight_val, had_pct = nums[-1]
                if weight_val < -105 or weight_val > 105:
                    continue
                template_a_hits += 1
            elif len(nums) == 3:
                # Template B (3 trailing: nominal, market_val, % or ratio)
                market_value_tl = nums[-2][0]
                weight_val, had_pct = nums[-1]
                if had_pct:
                    has_pct_suffix = True
                template_b_hits += 1
            elif len(nums) == 2 and table_group_total_pct_mode and len(cells) >= 5:
                # Wrapped Ziraat SPK row where market value cell broke across lines
                market_value_tl = None
                weight_val, had_pct = nums[-1]
                if weight_val < -105 or weight_val > 105:
                    continue
                template_a_hits += 1
            else:
                continue

            canonical_id, isin, ticker, raw_name, eff_ac = _normalize_instrument(
                cells, current_asset_class
            )
            currency = _detect_currency(cells, isin)

            raw_items.append(
                {
                    "canonical_id": canonical_id,
                    "isin": isin,
                    "ticker": ticker,
                    "raw_name": raw_name,
                    "asset_class": eff_ac,
                    "currency": currency,
                    "market_value_tl": (
                        round(float(market_value_tl), 2) if market_value_tl is not None else None
                    ),
                    "weight_raw": float(weight_val),
                    "had_pct": had_pct,
                }
            )
        if not in_section and raw_items:
            break

    # Fix Template B fraction weights (e.g., DFI TERS REPO: 0.01415287 -> 1.4153%)
    aggregated: dict[tuple[str, str], dict[str, Any]] = {}
    for it in raw_items:
        w = it["weight_raw"]
        if (
            has_pct_suffix
            and not it["had_pct"]
            and 0 < w < 1.0
            and (it["market_value_tl"] or 0) > 1000
        ):
            w = w * 100.0
        if w < -105 or w > 105:
            continue

        key = (it["canonical_id"], it["asset_class"])
        if key in aggregated:
            existing = aggregated[key]
            if it["market_value_tl"] is not None:
                existing["market_value_tl"] = round(
                    (existing["market_value_tl"] or 0.0) + (it["market_value_tl"] or 0.0), 2
                )
            existing["weight_pct"] = round(existing["weight_pct"] + w, 4)
        else:
            aggregated[key] = {
                "canonical_id": it["canonical_id"],
                "isin": it["isin"],
                "ticker": it["ticker"],
                "raw_name": it["raw_name"],
                "asset_class": it["asset_class"],
                "currency": it["currency"],
                "market_value_tl": it["market_value_tl"],
                "weight_pct": round(w, 4),
            }

    items = [
        it
        for it in aggregated.values()
        if abs(it["weight_pct"]) >= 0.005 and abs(it["weight_pct"]) <= 105
    ]
    items.sort(key=lambda x: x["weight_pct"], reverse=True)
    for it in items:
        it["weight_pct"] = round(it["weight_pct"], 2)

    sum_weight = round(sum(it["weight_pct"] for it in items), 2)
    if items and 85.0 <= sum_weight <= 115.0:
        confidence = "high"
    elif items and 50.0 <= sum_weight < 85.0:
        confidence = "medium"
    else:
        confidence = "low"

    asset_summary: dict[str, float] = {}
    for it in items:
        ac = it["asset_class"]
        asset_summary[ac] = round(asset_summary.get(ac, 0.0) + it["weight_pct"], 2)

    template = "template_a" if template_a_hits >= template_b_hits else "template_b"
    return {
        "fund_code": code,
        "report_date": report_date,
        "parse_method": f"deterministic_spk_{template}",
        "sum_weight_pct": sum_weight,
        "item_count": len(items),
        "confidence": confidence,
        "fill_rate_pct": fill_rate_pct,
        "parser_version": PARSER_VERSION,
        "asset_class_summary": dict(
            sorted(asset_summary.items(), key=lambda kv: kv[1], reverse=True)
        ),
        "holdings": items,
    }


def extract_section_iii_text(pages: list[str], *, max_chars: int = 12_000) -> str:
    """Extract Section III (Portföy Değeri Tablosu) raw text for LLM fallback."""
    lines_out: list[str] = []
    in_section = False
    found_section = False

    for page_no, page in enumerate(pages, 1):
        page_lines: list[str] = []
        for raw_line in page.splitlines():
            line = raw_line.strip()
            if not line:
                continue
            upper_line = _upper_tr(line)
            if not in_section:
                if "PORTFÖY DEĞER" in upper_line and (
                    "TABLOSU" in upper_line or re.search(r"^\s*(?:III|3)\s*[-.)]", upper_line)
                ):
                    in_section = True
                    found_section = True
                    page_lines.append(line)
                continue
            if _STOP_SECTION_RE.search(upper_line):
                in_section = False
                break
            page_lines.append(line)
        if page_lines:
            lines_out.append(f"<!-- Sayfa {page_no} -->\n" + "\n".join(page_lines))
        if found_section and not in_section:
            break

    if found_section and lines_out:
        text = "\n\n".join(lines_out)
    else:
        non_empty = [
            f"<!-- Sayfa {i} -->\n{p.strip()}" for i, p in enumerate(pages, 1) if p.strip()
        ]
        text = "\n\n".join(non_empty)

    if len(text) > max_chars:
        return text[:max_chars] + "\n... [kesildi]"
    return text


def compute_fund_overlap(
    holdings_by_fund: dict[str, list[dict[str, Any]]],
    weights: dict[str, float] | None = None,
) -> dict[str, Any]:
    """Compute pairwise overlap matrix and combined look-through exposure across funds."""
    codes = sorted({c.strip().upper() for c in holdings_by_fund})
    if len(codes) < 2:
        raise ValueError("At least 2 funds are required for overlap analysis")

    # Normalize fund weights
    if weights:
        raw_w = {c: max(0.0, float(weights.get(c, weights.get(c.lower(), 0.0)))) for c in codes}
        total_w = sum(raw_w.values())
        norm_w = {c: (raw_w[c] / total_w) if total_w > 0 else 1.0 / len(codes) for c in codes}
    else:
        norm_w = {c: 1.0 / len(codes) for c in codes}

    # Index per-fund holdings by canonical_id
    by_fund: dict[str, dict[str, float]] = {}
    meta: dict[str, dict[str, Any]] = {}
    for c in codes:
        fmap: dict[str, float] = {}
        for it in holdings_by_fund.get(c, []):
            cid = str(it["canonical_id"])
            w = float(it.get("weight_pct") or 0.0)
            fmap[cid] = fmap.get(cid, 0.0) + w
            if cid not in meta:
                meta[cid] = {
                    "canonical_id": cid,
                    "isin": it.get("isin"),
                    "ticker": it.get("ticker"),
                    "name": it.get("raw_name") or cid,
                    "asset_class": it.get("asset_class") or "other",
                }
        by_fund[c] = fmap

    # Pairwise overlap matrix & top shared positions
    matrix: dict[str, dict[str, float]] = {c: {c: 100.0} for c in codes}
    pairs: list[dict[str, Any]] = []
    for i, a in enumerate(codes):
        for b in codes[i + 1 :]:
            wa, wb = by_fund[a], by_fund[b]
            shared_ids = set(wa.keys()) & set(wb.keys())
            shared_items: list[dict[str, Any]] = []
            total_overlap = 0.0
            for cid in shared_ids:
                ov = min(wa[cid], wb[cid])
                total_overlap += ov
                m = meta[cid]
                shared_items.append(
                    {
                        "canonical_id": cid,
                        "ticker": m["ticker"],
                        "name": m["name"],
                        "weight_a": round(wa[cid], 2),
                        "weight_b": round(wb[cid], 2),
                        "overlap_pct": round(ov, 2),
                    }
                )
            shared_items.sort(key=lambda x: x["overlap_pct"], reverse=True)
            ov_rounded = round(total_overlap, 2)
            matrix[a][b] = ov_rounded
            matrix[b][a] = ov_rounded
            pairs.append(
                {
                    "fund_a": a,
                    "fund_b": b,
                    "overlap_pct": ov_rounded,
                    "shared_count": len(shared_items),
                    "top_shared": shared_items[:10],
                }
            )
    pairs.sort(key=lambda p: p["overlap_pct"], reverse=True)

    # Combined look-through exposure
    combined: dict[str, dict[str, Any]] = {}
    asset_exposure: dict[str, float] = {}
    for c in codes:
        pw = norm_w[c]
        for cid, fw in by_fund[c].items():
            eff = pw * fw
            if cid not in combined:
                m = meta[cid]
                combined[cid] = {
                    **m,
                    "effective_weight_pct": 0.0,
                    "held_by": {},
                }
            combined[cid]["effective_weight_pct"] += eff
            combined[cid]["held_by"][c] = round(fw, 2)
            ac = meta[cid]["asset_class"]
            asset_exposure[ac] = asset_exposure.get(ac, 0.0) + eff

    top_instruments = sorted(
        combined.values(), key=lambda x: x["effective_weight_pct"], reverse=True
    )[:25]
    for it in top_instruments:
        it["effective_weight_pct"] = round(it["effective_weight_pct"], 2)

    return {
        "funds": codes,
        "weights_pct": {c: round(norm_w[c] * 100.0, 2) for c in codes},
        "overlap_matrix": matrix,
        "pairs": pairs,
        "top_instruments": top_instruments,
        "asset_class_exposure": {
            k: round(v, 2)
            for k, v in sorted(asset_exposure.items(), key=lambda kv: kv[1], reverse=True)
        },
    }
