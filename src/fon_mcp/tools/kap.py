"""KAP MCP tools — 9 tools wrapping kap-client with DuckDB cache and page-indexed extraction."""

from __future__ import annotations

import concurrent.futures
import hashlib
import json
import logging
import os
import re
import tempfile
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from kap_client import FundGroup, FundSubject, Kap
from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations

from fon_mcp import _db as db
from fon_mcp import _documents as docs
from fon_mcp import _holdings as holdings
from fon_mcp import warmup as _warmup_mod
from fon_mcp._engine import get_engine
from fon_mcp._settings import get as settings

logger = logging.getLogger(__name__)

_READ_ONLY = ToolAnnotations(readOnlyHint=True, idempotentHint=True, openWorldHint=True)
_WRITE_LOCAL = ToolAnnotations(
    readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=True
)

# KAP subject OID → human-readable label (subset of most useful)
SUBJECT_LABELS: dict[str, str] = {
    FundSubject.FINANSAL_RAPOR.value: "Finansal Rapor",
    FundSubject.FINANSAL_TABLO_BILDIRIMI.value: "Finansal Tablo Bildirimi",
    FundSubject.FON_GIDER_BILGILERI.value: "Fon Gider Bilgileri",
    FundSubject.FON_SUREKLI_BILGILENDIRME_FORMU.value: "Fon Sürekli Bilgilendirme Formu",
    FundSubject.FONA_ILISKIN_BILGILER.value: "Fona İlişkin Bilgiler",
    FundSubject.IZAHNAME.value: "İzahname",
    FundSubject.KESINLESEN_PORTFOY_BILGILERI.value: "Kesinleşen Portföy Bilgileri",
    FundSubject.OZEL_DURUM_ACIKLAMASI.value: "Özel Durum Açıklaması",
    FundSubject.PERFORMANS_SUNUM_RAPORU.value: "Performans Sunum Raporu",
    FundSubject.PORTFOY_DAGILIM_RAPORU.value: "Portföy Dağılım Raporu",
    FundSubject.FON_TOPLAM_GIDER_ORANI.value: "Fon Toplam Gider Oranı",
    FundSubject.SORUMLULUK_BEYANI.value: "Sorumluluk Beyanı",
}

FUND_GROUP_LABELS: dict[str, str] = {g.value: g.name.replace("_", " ").title() for g in FundGroup}

# Human-friendly aliases → FundSubject enum name (küçük harf anahtar, tam eşleşme)
# Hem get_fund_document hem get_fund_disclosures tarafından kullanılır.
SUBJECT_ALIASES: dict[str, str] = {
    # --- Portföy Dağılım Raporu (aylık standart portföy raporu) ---
    "portföy": "PORTFOY_DAGILIM_RAPORU",
    "portfolyo": "PORTFOY_DAGILIM_RAPORU",
    "portfolio": "PORTFOY_DAGILIM_RAPORU",
    "portföy dağılım raporu": "PORTFOY_DAGILIM_RAPORU",
    "portfoy dagilim raporu": "PORTFOY_DAGILIM_RAPORU",
    "dağılım raporu": "PORTFOY_DAGILIM_RAPORU",
    "dagilim raporu": "PORTFOY_DAGILIM_RAPORU",
    "portfoy_dagilim_raporu": "PORTFOY_DAGILIM_RAPORU",
    # --- Kesinleşen Portföy Bilgileri (BYF/özel fonlar için ayrı bildirim türü) ---
    "kesinlesen portfoy": "KESINLESEN_PORTFOY_BILGILERI",
    "kesinleşen portföy": "KESINLESEN_PORTFOY_BILGILERI",
    "kesinleşen portföy bilgileri": "KESINLESEN_PORTFOY_BILGILERI",
    "kesinlesen portfoy bilgileri": "KESINLESEN_PORTFOY_BILGILERI",
    "portföy bilgileri": "KESINLESEN_PORTFOY_BILGILERI",
    "kesinlesen_portfoy_bilgileri": "KESINLESEN_PORTFOY_BILGILERI",
    # --- İzahname ---
    "izahname": "IZAHNAME",
    "prospectus": "IZAHNAME",
    "izahname_": "IZAHNAME",
    # --- Yatırımcı Bilgi Formu (YBF) ---
    "yatirimci bilgi formu": "YATIRIMCI_BILGI_FORMU",
    "yatırımcı bilgi formu": "YATIRIMCI_BILGI_FORMU",
    "ybf": "YATIRIMCI_BILGI_FORMU",
    "yatirimci_bilgi_formu": "YATIRIMCI_BILGI_FORMU",
    # --- Sürekli Bilgilendirme Formu / KID ---
    "bilgilendirme formu": "FON_SUREKLI_BILGILENDIRME_FORMU",
    "surekli bilgilendirme": "FON_SUREKLI_BILGILENDIRME_FORMU",
    "sürekli bilgilendirme": "FON_SUREKLI_BILGILENDIRME_FORMU",
    "fon surekli bilgilendirme formu": "FON_SUREKLI_BILGILENDIRME_FORMU",
    "fon sürekli bilgilendirme formu": "FON_SUREKLI_BILGILENDIRME_FORMU",
    "kid": "FON_SUREKLI_BILGILENDIRME_FORMU",
    "fon_surekli_bilgilendirme_formu": "FON_SUREKLI_BILGILENDIRME_FORMU",
    # strateji/amaç/risk soruları da KID'e yönlendirilir
    "strateji": "FON_SUREKLI_BILGILENDIRME_FORMU",
    "fon stratejisi": "FON_SUREKLI_BILGILENDIRME_FORMU",
    "yatırım stratejisi": "FON_SUREKLI_BILGILENDIRME_FORMU",
    "yatirim stratejisi": "FON_SUREKLI_BILGILENDIRME_FORMU",
    "yatırım amacı": "FON_SUREKLI_BILGILENDIRME_FORMU",
    "yatirim amaci": "FON_SUREKLI_BILGILENDIRME_FORMU",
    "fon amacı": "FON_SUREKLI_BILGILENDIRME_FORMU",
    "fon amaci": "FON_SUREKLI_BILGILENDIRME_FORMU",
    "risk profili": "FON_SUREKLI_BILGILENDIRME_FORMU",
    "risk": "FON_SUREKLI_BILGILENDIRME_FORMU",
    "hedef kitle": "FON_SUREKLI_BILGILENDIRME_FORMU",
    # --- Performans Sunum Raporu ---
    "performans": "PERFORMANS_SUNUM_RAPORU",
    "performans raporu": "PERFORMANS_SUNUM_RAPORU",
    "performans sunum raporu": "PERFORMANS_SUNUM_RAPORU",
    "performance": "PERFORMANS_SUNUM_RAPORU",
    "performans_sunum_raporu": "PERFORMANS_SUNUM_RAPORU",
    # --- Finansal Rapor ---
    "finansal": "FINANSAL_RAPOR",
    "finansal rapor": "FINANSAL_RAPOR",
    "financial": "FINANSAL_RAPOR",
    "finansal_rapor": "FINANSAL_RAPOR",
    # --- Fon Gider Bilgileri ---
    "gider": "FON_GIDER_BILGILERI",
    "gider bilgileri": "FON_GIDER_BILGILERI",
    "fon gider bilgileri": "FON_GIDER_BILGILERI",
    "fon_gider_bilgileri": "FON_GIDER_BILGILERI",
    # --- Fon Toplam Gider Oranı ---
    "gider oranı": "FON_TOPLAM_GIDER_ORANI",
    "gider orani": "FON_TOPLAM_GIDER_ORANI",
    "fon toplam gider orani": "FON_TOPLAM_GIDER_ORANI",
    "fon toplam gider oranı": "FON_TOPLAM_GIDER_ORANI",
    "fon_toplam_gider_orani": "FON_TOPLAM_GIDER_ORANI",
    # --- Fona İlişkin Bilgiler ---
    "fona iliskin": "FONA_ILISKIN_BILGILER",
    "fona ilişkin": "FONA_ILISKIN_BILGILER",
    "fona iliskin bilgiler": "FONA_ILISKIN_BILGILER",
    "fona ilişkin bilgiler": "FONA_ILISKIN_BILGILER",
    "fon bilgileri": "FONA_ILISKIN_BILGILER",
    "fona_iliskin_bilgiler": "FONA_ILISKIN_BILGILER",
    # --- Özel Durum Açıklaması ---
    "özel durum": "OZEL_DURUM_ACIKLAMASI",
    "ozel durum": "OZEL_DURUM_ACIKLAMASI",
    "özel durum açıklaması": "OZEL_DURUM_ACIKLAMASI",
    "ozel durum aciklamasi": "OZEL_DURUM_ACIKLAMASI",
    "ozel_durum_aciklamasi": "OZEL_DURUM_ACIKLAMASI",
    # --- Sorumluluk Beyanı ---
    "sorumluluk beyanı": "SORUMLULUK_BEYANI",
    "sorumluluk beyani": "SORUMLULUK_BEYANI",
    "sorumluluk": "SORUMLULUK_BEYANI",
    "sorumluluk_beyani": "SORUMLULUK_BEYANI",
    # --- Yıllık Rapor ---
    "yıllık rapor": "YILLIK_RAPOR",
    "yillik rapor": "YILLIK_RAPOR",
    "yillik_rapor": "YILLIK_RAPOR",
    # --- Finansal Tablo Bildirimi ---
    "finansal tablo": "FINANSAL_TABLO_BILDIRIMI",
    "finansal tablo bildirimi": "FINANSAL_TABLO_BILDIRIMI",
    "finansal_tablo_bildirimi": "FINANSAL_TABLO_BILDIRIMI",
    # --- Genel Açıklama ---
    "genel açıklama": "GENEL_ACIKLAMA",
    "genel aciklama": "GENEL_ACIKLAMA",
    "genel_aciklama": "GENEL_ACIKLAMA",
    # --- Yatırımcı Raporu ---
    "yatırımcı raporu": "YATIRIMCI_RAPORU",
    "yatirimci raporu": "YATIRIMCI_RAPORU",
    "yatirimci_raporu": "YATIRIMCI_RAPORU",
    # --- Tanıtım Formu ---
    "tanıtım formu": "TANITIM_FORMU",
    "tanitim formu": "TANITIM_FORMU",
    "tanitim_formu": "TANITIM_FORMU",
}

# Geriye dönük uyumluluk için alias
DOC_TYPE_ALIASES = SUBJECT_ALIASES


_MAX_MD_CHARS = 200_000  # yanıta eklenecek varsayılan maksimum karakter


def _safe_attachment_path(attachments_dir: Path, url: str, filename: str = "") -> tuple[str, Path]:
    """Ek dosya adını path traversal ve çakışmalara karşı temizler.

    Returns:
        (clean_display_name, unique_disk_path)
    """
    raw_source = (filename or url.split("/")[-1] or "attachment.bin").replace("\\", "/")
    raw_name = raw_source.split("/")[-1]
    clean_name = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", raw_name).lstrip(".").strip()
    if not clean_name:
        clean_name = "attachment.bin"
    url_hash = hashlib.sha256(url.encode("utf-8")).hexdigest()[:10]
    return clean_name, attachments_dir / f"{url_hash}_{clean_name}"


def _file_to_markdown(path: str, full_text: bool = False) -> tuple[str, int]:
    """Geriye uyumluluk wrapper'ı: `_documents.extract_document` çıktısını döndürür."""
    extracted = docs.extract_document(path)
    text = extracted["content"]
    total_chars = extracted["total_chars"]
    if not full_text and total_chars > docs.DEFAULT_MAX_CHARS:
        text = text[: docs.DEFAULT_MAX_CHARS]
    return text, total_chars


def _ensure_document_cached(url: str, cfg, filename: str = "") -> tuple[dict, str]:
    """Belgeyi `document_cache`'den getirir; yoksa indirip sayfa/outline ile indeksler.

    Returns:
        (doc_dict, source)  source ∈ {"cache", "api"}
    """
    cached = db.document_cache_get(url, cfg.cache_ttl_document, min_version=docs.EXTRACTOR_VERSION)
    if cached is not None:
        if filename:
            cached = {**cached, "filename": filename}
        return cached, "cache"

    safe_name, _unused_path = _safe_attachment_path(Path(cfg.attachments_dir), url, filename)

    def _download_and_extract() -> dict:
        recheck = db.document_cache_get(
            url, cfg.cache_ttl_document, min_version=docs.EXTRACTOR_VERSION
        )
        if recheck is not None:
            if filename:
                recheck = {**recheck, "filename": filename}
            return recheck

        raw_bytes = get_engine().call_kap(
            lambda k: k.download_attachment(url),
            client_cls=Kap,
            timeout=60.0,
        )
        # Extract via short-lived temp file so raw multi-MB PDFs are never accumulated on disk;
        # table-aligned extracted pages & outline live compressed inside DuckDB document_cache.
        with tempfile.TemporaryDirectory(prefix="fon_doc_") as tmpdir:
            tmp_path = Path(tmpdir) / safe_name
            tmp_path.write_bytes(raw_bytes)
            extracted = docs.extract_document(str(tmp_path))

        db.document_cache_set(
            url,
            safe_name,
            extracted["content"],
            extracted["total_chars"],
            pages=extracted["pages"],
            outline=extracted["outline"],
            extractor_version=extracted["extractor_version"],
        )
        return {
            "filename": safe_name,
            **extracted,
        }

    doc = get_engine().singleflight.do(f"doc:{url}", _download_and_extract)
    return doc, "api"


def _resolve_subject(subject: str) -> str | None:
    """Doğal dil veya enum adını FundSubject enum adına çevirir. Bulunamazsa None döner."""
    # 1) Tam küçük harf eşleşmesi (doğal dil)
    key = subject.strip().lower()
    if key in SUBJECT_ALIASES:
        return SUBJECT_ALIASES[key]
    # 2) Büyük harf → doğrudan FundSubject enum adı (KESINLESEN_PORTFOY_BILGILERI gibi)
    upper = subject.strip().upper()
    if hasattr(FundSubject, upper):
        return upper
    # 3) Underscore ile normalize edilmiş küçük harf eşleşmesi
    normalized = upper.replace(" ", "_")
    if hasattr(FundSubject, normalized):
        return normalized
    return None


def register(mcp: FastMCP) -> None:
    cfg = settings()

    @mcp.tool(annotations=_READ_ONLY)
    def list_kap_funds(fund_group: str, include_liquidated: bool = False) -> dict:
        """KAP'ta kayıtlı fonları grup koduna göre listeler.

        Args:
            fund_group: Fon grubu kodu. Geçerli değerler:
                BYF (Borsa Yatırım Fonları), YF (Yatırım Fonları),
                EYF (Emeklilik Yatırım Fonları), OKS (OKS EYF),
                YYF (Yabancı Yatırım Fonları), VFF (Varlık Finansman),
                KFF (Konut Finansman), GMF (Gayrimenkul), GSF (Girişim Sermayesi),
                PFF (Proje Finansman), TEYF (Tasfiye Edilen).
            include_liquidated: True ise tasfiye edilen fonlar da dahil edilir.

        Returns:
            {fund_group, funds: [{oid, code, title, fund_type, is_active}]}
        """
        group_str = fund_group.strip().upper()
        cache_key = f"kap_funds:{group_str}:{'all' if include_liquidated else 'active'}"
        cached_json = db.cache_get(
            "fund_list_cache", "cache_key", cache_key, cfg.cache_ttl_fund_list
        )
        if cached_json:
            return {"fund_group": group_str, "funds": json.loads(cached_json), "source": "cache"}

        funds = get_engine().call_kap(
            lambda kap: kap.fetch_funds(group_str, include_liquidated=include_liquidated),
            client_cls=Kap,
        )

        result = [
            {
                "oid": f.oid,
                "code": f.code,
                "title": f.title,
                "fund_type": f.fund_type,
                "is_active": f.is_active,
                "permalink": getattr(f, "permalink", ""),
            }
            for f in funds
        ]
        db.cache_set("fund_list_cache", "cache_key", cache_key, result)
        return {"fund_group": group_str, "funds": result, "count": len(result), "source": "api"}

    @mcp.tool(annotations=_READ_ONLY)
    def get_fund_disclosures(
        fund_code: str,
        start_date: str,
        end_date: str,
        fund_group: str | None = None,
        subject: str | None = None,
        important_only: bool = False,
    ) -> dict:
        """Bir fona ait KAP bildirimlerini getirir.

        Args:
            fund_code: Fon kodu (örn. "THF", "AFA"). Büyük/küçük harf duyarsız.
            start_date: Başlangıç tarihi (YYYY-MM-DD).
            end_date: Bitiş tarihi (YYYY-MM-DD).
            fund_group: Opsiyonel fon grubu kodu (BYF, YF, EYF vb.) — sorguyu hızlandırır.
            subject: Opsiyonel konu filtresi. Hem Türkçe doğal dil ("portföy",
                "kesinleşen portföy bilgileri", "performans", "izahname", "gider",
                "finansal", "özel durum", "yatırımcı bilgi formu" vb.) hem de
                tam enum adı (KESINLESEN_PORTFOY_BILGILERI, PERFORMANS_SUNUM_RAPORU,
                FINANSAL_RAPOR, IZAHNAME, FON_GIDER_BILGILERI, FON_SUREKLI_BILGILENDIRME_FORMU,
                OZEL_DURUM_ACIKLAMASI, SORUMLULUK_BEYANI, YILLIK_RAPOR vb.) kabul edilir.
            important_only: True ise gürültülü günlük Borsa Dışı Repo/Ters Repo/Vaad
                bildirimlerini gizler.

        Returns:
            {disclosures: [{index, publish_datetime, company_name, fund_code, subject, summary, has_attachment, url}]}
        """
        code = fund_code.strip().upper()
        cache_key = f"disclosures:{code}:{start_date}:{end_date}:{fund_group or ''}:{subject or ''}"
        cached_json = db.cache_get(
            "disclosure_cache", "cache_key", cache_key, cfg.cache_ttl_disclosure
        )
        if cached_json:
            cached_list = json.loads(cached_json)
            if important_only:
                cached_list = [d for d in cached_list if not _is_noise_disclosure(d.get("subject"))]
            return {"disclosures": cached_list, "count": len(cached_list), "source": "cache"}

        subject_oids: list[str] | None = None
        if subject:
            enum_name = _resolve_subject(subject)
            if enum_name and hasattr(FundSubject, enum_name):
                subject_oids = [getattr(FundSubject, enum_name).value]
            else:
                logger.warning("Bilinmeyen subject: %r — konu filtresi uygulanmıyor", subject)

        # KAP API fundTypeList=[]-yi desteklemiyor → 500 döndürür.
        # fund_group bilinmiyorsa önce cache'den bak, yoksa warmup ile prefetch et.
        resolved_group = fund_group
        if not resolved_group:
            resolved_group = db.lookup_fund_group(code)
            if not resolved_group:
                _warmup_mod._warmup_kap_fund_groups(cfg)
                resolved_group = db.lookup_fund_group(code)

        # --- Strateji 1: fund OID + tek subject → filter endpoint (sınır yok) ---
        days_total = (date.fromisoformat(end_date) - date.fromisoformat(start_date)).days
        fund_oid = db.lookup_fund_oid(code)
        used_filter = False

        if fund_oid and subject_oids and len(subject_oids) == 1 and days_total <= 365:
            try:
                disclosures = get_engine().call_kap(
                    lambda kap: kap.fetch_fund_disclosures_by_filter(
                        fund_oid=fund_oid,
                        subject_oid=subject_oids[0],
                        days=days_total + 1,
                    ),
                    client_cls=Kap,
                )
                # Eski endpoint aralık dışını dahil etmez, biz de başlangıç tarihini uygulayalım
                start_dt = date.fromisoformat(start_date)
                disclosures = [d for d in disclosures if d.publish_datetime.date() >= start_dt]
                used_filter = True
            except Exception as exc:
                logger.warning(
                    "Filter endpoint başarısız (%s), byCriteria'ya geçiliyor: %s", code, exc
                )
                used_filter = False

        if not used_filter:
            if resolved_group:
                oid = get_engine().resolve_fund_oid(code, resolved_group, client_cls=Kap)
                disclosures = get_engine().call_kap(
                    lambda kap: _fetch_disclosures_chunked(
                        kap,
                        start_date=start_date,
                        end_date=end_date,
                        fund_code=code,
                        fund_group=resolved_group,
                        subject_oids=subject_oids,
                        fund_oid=oid,
                    ),
                    client_cls=Kap,
                )
            else:
                # Son çare: tüm grupları tara (nadir durum)
                logger.warning("Fon grubu bulunamadı (%s), tüm gruplar taranıyor", code)
                seen: set[int] = set()
                disclosures = []
                for grp in _warmup_mod._KAP_FUND_GROUPS:
                    try:
                        batch = get_engine().call_kap(
                            lambda kap, _g=grp: _fetch_disclosures_chunked(
                                kap,
                                start_date=start_date,
                                end_date=end_date,
                                fund_code=code,
                                fund_group=_g,
                                subject_oids=subject_oids,
                            ),
                            client_cls=Kap,
                        )
                    except Exception:
                        continue
                    for d in batch:
                        if d.index not in seen:
                            seen.add(d.index)
                            disclosures.append(d)
                disclosures.sort(key=lambda d: d.publish_datetime, reverse=True)

        result = [
            {
                "index": d.index,
                "publish_datetime": d.publish_datetime.isoformat(),
                "company_name": d.company_name,
                "fund_code": d.fund_code,
                "subject": d.subject,
                "summary": d.summary,
                "has_attachment": d.has_attachment,
                "is_corrective": d.is_corrective,
                "url": d.url,
            }
            for d in disclosures
        ]

        db.cache_set("disclosure_cache", "cache_key", cache_key, result)

        # Index into FTS table
        for item in result:
            db.fts_index_disclosure(
                {
                    "index": item["index"],
                    "fund_code": item["fund_code"],
                    "company_name": item["company_name"],
                    "subject": item["subject"],
                    "summary": item["summary"],
                    "publish_date": item["publish_datetime"][:10],
                    "url": item["url"],
                }
            )

        if important_only:
            result = [d for d in result if not _is_noise_disclosure(d.get("subject"))]
        return {"disclosures": result, "count": len(result), "source": "api"}

    @mcp.tool(annotations=_READ_ONLY)
    def search_disclosures(
        query: str,
        fund_code: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int = 20,
    ) -> dict:
        """Daha önce çekilmiş KAP bildirimlerini konu ve özet içeriğinde tam metin arama yapar.

        NOT: Bu araç yalnızca get_fund_disclosures ile daha önce cache'lenmiş bildirimlerde arama yapar.
        Arama yapmadan önce ilgili fonun bildirimlerini get_fund_disclosures ile çekmeniz gerekir.

        Args:
            query: Aranacak metin (büyük/küçük harf duyarsız).
            fund_code: Opsiyonel fon kodu filtresi.
            start_date: Opsiyonel başlangıç tarihi filtresi (YYYY-MM-DD).
            end_date: Opsiyonel bitiş tarihi filtresi (YYYY-MM-DD).
            limit: Maksimum sonuç sayısı (default 20).

        Returns:
            {results: [{index, fund_code, company_name, subject, summary, publish_date, url}]}
        """
        results = db.fts_search(query, fund_code, start_date, end_date, limit)
        return {"results": results, "count": len(results), "query": query}

    @mcp.tool(annotations=_READ_ONLY)
    def get_disclosure_detail(url: str) -> dict:
        """Bir KAP bildiriminin tam içeriğini getirir (HTML parse edilmiş metin olarak).

        Bu bildirim içeriği 30 gün boyunca cache'lenir çünkü yayımlanmış bildirimler değişmez.

        Args:
            url: Bildirimin URL'si (get_fund_disclosures sonucundaki her bildirimde 'url' alanı olarak gelir).

        Returns:
            {url, content}
        """
        cached = db.cache_get(
            "disclosure_detail_cache", "url", url, cfg.cache_ttl_disclosure_detail
        )
        if cached:
            return {"url": url, "content": json.loads(cached), "source": "cache"}

        use_export = bool(
            url.strip().isdigit() or re.search(r"/Bildirim/\d+\b", url, re.IGNORECASE)
        )
        content = ""
        if use_export:
            try:
                content = get_engine().call_kap(
                    lambda k: k.fetch_disclosure_detail(url, as_text=True, use_export=True),
                    client_cls=Kap,
                )
            except ValueError:
                content = ""
        if not content:
            content = get_engine().call_kap(
                lambda k: k.fetch_disclosure_detail(url, as_text=True),
                client_cls=Kap,
            )
        db.cache_set("disclosure_detail_cache", "url", url, content)
        return {"url": url, "content": content, "source": "api"}

    @mcp.tool(annotations=_READ_ONLY)
    def get_disclosure_attachments(disclosure_index: int) -> dict:
        """Bir KAP bildirimine ait dosya eklerinin listesini döndürür.

        Args:
            disclosure_index: Bildirimin KAP index numarası.

        Returns:
            {index, attachments: [{filename, url}]}
        """
        attachments = get_engine().call_kap(
            lambda kap: kap.fetch_attachments(disclosure_index),
            client_cls=Kap,
        )

        result = [{"filename": att.filename, "url": att.url} for att in attachments]
        return {"index": disclosure_index, "attachments": result, "count": len(result)}

    @mcp.tool(annotations=_WRITE_LOCAL)
    def download_attachment(
        url: str,
        filename: str = "",
        as_markdown: bool | None = None,
        full_text: bool = False,
        max_chars: int | None = None,
    ) -> dict:
        """Bir KAP bildirim ekini indirir ve tablo-korumalı sayfa bazlı metne çevirir.

        PDF dosyalarında sütunlar ` | ` ayırıcıyla hizalanır, bölüm başlıkları (`outline`)
        çıkarılır ve sonuç `document_cache`'de saklanır. Büyük belgelerde ilk
        `max_chars` (varsayılan 40.000) karakterlik tam sayfalar döndürülür; devamı için
        `read_document_pages` veya `search_document` kullanın.

        Args:
            url: Dosyanın indirme URL'si (get_disclosure_attachments'dan gelen `url` alanı).
            filename: Dosya adı (opsiyonel). Belirtilmezse URL'den türetilir.
            as_markdown: True ise metin döndürülür; False ise yalnızca diske kaydedilir.
                Belirtilmezse `convert_on_download` ayarı kullanılır (varsayılan True).
            full_text: True ise karakter sınırı uygulanmaz, tüm sayfalar döndürülür.
            max_chars: Varsayılan 40.000 karakter. `full_text=True` ise yok sayılır.

        Returns:
            as_markdown=True ise: {filename, source_url, markdown_content, page_count, pages_returned, outline, source, content_source}
            as_markdown=False ise: {filename, source_url, saved_path, source}
        """
        use_markdown = cfg.convert_on_download if as_markdown is None else as_markdown
        budget = max_chars if max_chars is not None else docs.DEFAULT_MAX_CHARS

        if use_markdown:
            try:
                doc, source = _ensure_document_cached(url, cfg, filename)
            except Exception as e:
                logger.warning("Belge indirme/dönüşüm hatası (%s): %s", filename or url, e)
                return {
                    "filename": filename or url.split("/")[-1] or "attachment.bin",
                    "source_url": url,
                    "error": f"Dönüşüm hatası: {e}",
                }

            pages = doc["pages"]
            if full_text:
                text = doc["content"]
                start_pg, end_pg, truncated = 1, doc["page_count"], False
            else:
                text, start_pg, end_pg, truncated = docs.slice_pages_by_budget(pages, budget)

            result: dict = {
                "filename": doc["filename"],
                "source_url": url,
                "markdown_content": text,
                "page_count": doc["page_count"],
                "pages_returned": f"{start_pg}-{end_pg}" if doc["page_count"] else "0",
                "outline": doc["outline"],
                "source": source,
                "content_source": "external_kap_document",
            }
            if truncated:
                result["content_truncated"] = True
                result["total_chars"] = doc["total_chars"]
                result["truncation_warning"] = (
                    f"Belge {doc['page_count']} sayfa ({doc['total_chars']:,} kar.); "
                    f"ilk {start_pg}-{end_pg}. sayfalar döndürüldü. "
                    f"Devamı için read_document_pages(url, start_page={end_pg + 1}) "
                    f"veya search_document(url, query=...) kullanın."
                )
            return result

        attachments_dir = Path(cfg.attachments_dir)
        attachments_dir.mkdir(parents=True, exist_ok=True)
        safe_name, save_path = _safe_attachment_path(attachments_dir, url, filename)

        raw_bytes = get_engine().call_kap(
            lambda k: k.download_attachment(url),
            client_cls=Kap,
            timeout=60.0,
        )
        save_path.write_bytes(raw_bytes)

        return {
            "filename": safe_name,
            "source_url": url,
            "saved_path": str(save_path),
            "source": "api",
        }

    @mcp.tool(annotations=_READ_ONLY)
    def read_document_pages(
        url: str,
        start_page: int = 1,
        end_page: int | None = None,
        filename: str = "",
    ) -> dict:
        """İndirilmiş (veya URL'den indirilecek) KAP belgesinin belirli sayfa aralığını okur.

        Büyük PDF belgelerinde (60–800+ sayfa) tüm metni yüklemeden `outline` üzerinden
        ilgili sayfaları seçerek okumak için kullanılır. Tek çağrıda en fazla 20 sayfa döner.

        Args:
            url: Dosyanın KAP indirme URL'si (`get_fund_document` çıktısındaki `source_urls`).
            start_page: Başlangıç sayfa numarası (1-indexed).
            end_page: Bitiş sayfa numarası (dahil). Verilmezse 5 sayfa döndürülür.
            filename: Opsiyonel dosya adı (yalnızca cache miss durumunda kullanılır).

        Returns:
            {source_url, filename, page_count, start_page, end_page, has_more_pages, outline, content, source, content_source}
        """
        doc, source = _ensure_document_cached(url, cfg, filename)
        content, actual_start, actual_end = docs.slice_page_range(
            doc["pages"], start_page=start_page, end_page=end_page
        )
        return {
            "source_url": url,
            "filename": doc["filename"],
            "page_count": doc["page_count"],
            "start_page": actual_start,
            "end_page": actual_end,
            "has_more_pages": actual_end < doc["page_count"],
            "outline": doc["outline"],
            "content": content,
            "source": source,
            "content_source": "external_kap_document",
        }

    @mcp.tool(annotations=_READ_ONLY)
    def search_document(
        url: str,
        query: str,
        context_lines: int = 2,
        max_matches: int = 20,
        filename: str = "",
    ) -> dict:
        """Bir KAP belgesi içinde Türkçe büyük/küçük harf duyarsız arama yapar.

        Büyük portföy raporlarında belirli bir hisse kodu (örn. "NVDA", "THYAO"),
        ISIN veya gider kalemi (örn. "Yönetim Ücreti") geçen satırları bağlamıyla döndürür.

        Args:
            url: Dosyanın KAP indirme URL'si (`get_fund_document` çıktısındaki `source_urls`).
            query: Aranacak metin (Türkçe büyük/küçük harf duyarsız).
            context_lines: Her eşleşmenin üstünden ve altından alınacak satır sayısı (0–5, varsayılan 2).
            max_matches: Döndürülecek maksimum eşleşme sayısı (1–50, varsayılan 20).
            filename: Opsiyonel dosya adı (yalnızca cache miss durumunda kullanılır).

        Returns:
            {source_url, filename, query, page_count, total_matches, matches, source, content_source}
        """
        doc, source = _ensure_document_cached(url, cfg, filename)
        res = docs.search_pages(
            doc["pages"], query, context_lines=context_lines, max_matches=max_matches
        )
        return {
            "source_url": url,
            "filename": doc["filename"],
            "query": query,
            "page_count": doc["page_count"],
            "total_matches": res["total_matches"],
            "matches": res["matches"],
            "source": source,
            "content_source": "external_kap_document",
        }

    @mcp.tool(annotations=_READ_ONLY)
    def get_fund_document(
        fund_code: str,
        document_type: str,
        fund_group: str | None = None,
        days_back: int | None = None,
        full_text: bool = False,
        report_index: int = 0,
        max_chars: int | None = None,
    ) -> dict:
        """Bir fonun belirli türdeki KAP belgesini bulup tablo-korumalı metin olarak döndürür.

        Haftalık veya aylık rapor açıklayan fonlarda `report_index` ile önceki dönem
        raporlarına erişip karşılaştırma yapabilirsiniz (`0`=en son, `1`=bir önceki, ...).
        Büyük raporlarda ilk `max_chars` (varsayılan 40.000) karakterlik tam sayfalar ve
        `outline` (içindekiler) döner; devamı için `read_document_pages` veya
        `search_document` kullanın.

        Args:
            fund_code: Fon kodu (örn. "THF", "AFA", "AAK"). Büyük/küçük harf duyarsız.
            document_type: Belge türü. Kabul edilen değerler:
                "portföy" / "portfolio" / "PORTFOY_DAGILIM_RAPORU"
                "kesinleşen portföy" / "KESINLESEN_PORTFOY_BILGILERI"
                "izahname" / "IZAHNAME"
                "yatırımcı bilgi formu" / "kid" / "FON_SUREKLI_BILGILENDIRME_FORMU"
                "performans" / "PERFORMANS_SUNUM_RAPORU"
                "finansal" / "FINANSAL_RAPOR"
                "gider" / "FON_GIDER_BILGILERI"
            fund_group: Opsiyonel fon grubu (BYF, YF, EYF vb.) — sorguyu hızlandırır.
            days_back: Kaç gün geriye bakılacağı. Verilmezse otomatik 60 → 180 → 365 gün.
            full_text: True ise karakter sınırı uygulanmaz, tüm sayfalar döndürülür.
            report_index: 0 = en son rapor, 1 = bir önceki rapor, 2 = iki önceki rapor.
            max_chars: Varsayılan 40.000 karakter. `full_text=True` ise yok sayılır.

        Returns:
            {fund_code, document_type, report_index, available_reports, disclosure_date,
             disclosure_url, source_urls, filenames, page_count, pages_returned, outline,
             markdown_content, content_source}
        """
        code = fund_code.strip().upper()
        subject_enum_name = _resolve_subject(document_type)
        if not subject_enum_name:
            return {
                "error": (
                    f"Bilinmeyen belge türü: '{document_type}'. "
                    f"Örnekler: portföy, izahname, performans, finansal, gider, "
                    f"yatırımcı bilgi formu, özel durum, sorumluluk beyanı, yıllık rapor"
                ),
                "fund_code": code,
            }

        # Aranacak gün aralıkları: açıkça verilmişse tek seferlik, yoksa otomatik genişlet
        search_ranges = [days_back] if days_back is not None else [60, 180, 365]

        subject_oid_value: str | None = None
        subject_oids: list[str] | None = None
        if hasattr(FundSubject, subject_enum_name):
            subject_oid_value = getattr(FundSubject, subject_enum_name).value
            subject_oids = [subject_oid_value]

        # fund_group bilinmiyorsa cache'den bak, yoksa warmup ile çek (bir kez)
        resolved_group = fund_group
        if not resolved_group:
            resolved_group = db.lookup_fund_group(code)
            if not resolved_group:
                _warmup_mod._warmup_kap_fund_groups(cfg)
                resolved_group = db.lookup_fund_group(code)

        end_dt = date.today()
        with_attachment: list = []
        actual_days = search_ranges[-1]

        # --- Strateji 1: fund OID + subject OID → filter endpoint (360 gün, sınır yok) ---
        fund_oid = db.lookup_fund_oid(code)
        if fund_oid and subject_oid_value:
            try:
                filter_days = max(search_ranges)
                disclosures = get_engine().call_kap(
                    lambda kap: kap.fetch_fund_disclosures_by_filter(
                        fund_oid=fund_oid,
                        subject_oid=subject_oid_value,
                        days=filter_days,
                    ),
                    client_cls=Kap,
                )
                with_attachment = [d for d in disclosures if d.has_attachment]
                actual_days = filter_days
                logger.info(
                    "Filter endpoint kullanıldı (%s/%s): %d sonuç, %d ekli",
                    code,
                    subject_enum_name,
                    len(disclosures),
                    len(with_attachment),
                )
            except Exception as exc:
                logger.warning(
                    "Filter endpoint başarısız (%s/%s): %s — byCriteria'ya geçiliyor",
                    code,
                    subject_enum_name,
                    exc,
                )
                with_attachment = []  # fall-back tetiklensin

        # --- Strateji 2: byCriteria endpoint (chunked, date-range) ---
        if not with_attachment:
            oid = (
                get_engine().resolve_fund_oid(code, resolved_group, client_cls=Kap)
                if resolved_group
                else None
            )
            for days in search_ranges:
                actual_days = days
                start_dt = end_dt - timedelta(days=days)
                if days != search_ranges[0]:
                    logger.info(
                        "Belge bulunamadı (%s/%s), arama aralığı genişletiliyor: %d gün",
                        code,
                        subject_enum_name,
                        days,
                    )

                if resolved_group:
                    disclosures = get_engine().call_kap(
                        lambda kap, _s=start_dt, _e=end_dt: _fetch_disclosures_chunked(
                            kap,
                            start_date=_s.isoformat(),
                            end_date=_e.isoformat(),
                            fund_code=code,
                            fund_group=resolved_group,
                            subject_oids=subject_oids,
                            fund_oid=oid,
                        ),
                        client_cls=Kap,
                    )
                else:
                    # Son çare: tüm grupları tara (warmup başarısız olduysa)
                    logger.warning("Fon grubu bulunamadı (%s), tüm gruplar taranıyor", code)
                    seen: set[int] = set()
                    disclosures = []
                    for grp in _warmup_mod._KAP_FUND_GROUPS:
                        try:
                            batch = get_engine().call_kap(
                                lambda kap, _g=grp, _s=start_dt, _e=end_dt: (
                                    _fetch_disclosures_chunked(
                                        kap,
                                        start_date=_s.isoformat(),
                                        end_date=_e.isoformat(),
                                        fund_code=code,
                                        fund_group=_g,
                                        subject_oids=subject_oids,
                                    )
                                ),
                                client_cls=Kap,
                            )
                        except Exception:
                            continue
                        for d in batch:
                            if d.index not in seen:
                                seen.add(d.index)
                                disclosures.append(d)
                    disclosures.sort(key=lambda d: d.publish_datetime, reverse=True)

                with_attachment = [d for d in disclosures if d.has_attachment]
                if with_attachment:
                    break  # Belge bulundu, genişletmeye gerek yok

        if not with_attachment:
            # --- Strateji 3: Sabit güncel resmi belge (KAP /fon-bilgileri/ozet/<slug>) ---
            summary_keys = _SUMMARY_DOC_BUCKETS.get(subject_enum_name)
            if report_index == 0 and summary_keys:
                permalink = db.lookup_fund_permalink(code)
                if permalink:
                    try:
                        summary = get_engine().call_kap(
                            lambda kap, _p=permalink: kap.fetch_fund_summary(_p),
                            client_cls=Kap,
                        )
                        pinned_doc = None
                        for sk in summary_keys:
                            pinned_doc = summary.latest_document(sk)
                            if pinned_doc is not None and pinned_doc.url:
                                break
                        if pinned_doc is not None and pinned_doc.url:
                            doc_data, _src = _ensure_document_cached(
                                pinned_doc.url, cfg, pinned_doc.filename
                            )
                            budget = max_chars if max_chars is not None else docs.DEFAULT_MAX_CHARS
                            if full_text:
                                text = doc_data["content"]
                                sp, ep, truncated = 1, doc_data["page_count"], False
                            else:
                                text, sp, ep, truncated = docs.slice_pages_by_budget(
                                    doc_data["pages"], budget
                                )
                            resp: dict = {
                                "fund_code": code,
                                "document_type": subject_enum_name,
                                "report_index": 0,
                                "available_reports": [
                                    {
                                        "index": 0,
                                        "disclosure_index": pinned_doc.disclosure_index,
                                        "filename": pinned_doc.filename,
                                    }
                                ],
                                "source_urls": [pinned_doc.url],
                                "filenames": [doc_data["filename"]],
                                "attachment_count": 1,
                                "page_count": doc_data["page_count"],
                                "pages_returned": f"{sp}-{ep}" if doc_data["page_count"] else "0",
                                "outline": doc_data["outline"],
                                "content_source": "external_kap_document",
                                "source_strategy": "kap_fund_summary",
                                "markdown_content": text,
                            }
                            if truncated:
                                resp["content_truncated"] = True
                                resp["total_chars"] = doc_data["total_chars"]
                                resp["truncation_warning"] = (
                                    f"Belge {doc_data['page_count']} sayfa ({doc_data['total_chars']:,} kar.); "
                                    f"ilk {sp}-{ep}. sayfalar döndürüldü. "
                                    f"Devamı için read_document_pages(url='{pinned_doc.url}', start_page={ep + 1}) "
                                    f"veya search_document(url='{pinned_doc.url}', query=...) kullanın."
                                )
                            return resp
                    except Exception as exc:
                        logger.warning(
                            "Fund summary fallback başarısız (%s/%s): %s",
                            code,
                            subject_enum_name,
                            exc,
                        )

            all_count = len(disclosures)
            return {
                "error": (
                    f"Son {actual_days} günde '{subject_enum_name}' türünde ek içeren bildirim bulunamadı. "
                    f"Toplam bulunan bildirim: {all_count}."
                ),
                "fund_code": code,
                "document_type": subject_enum_name,
                "searched_days": actual_days,
            }

        if report_index < 0 or report_index >= len(with_attachment):
            return {
                "error": (
                    f"report_index={report_index} geçersiz. Son {actual_days} günde "
                    f"'{subject_enum_name}' türünde {len(with_attachment)} ekli bildirim bulundu "
                    f"(geçerli aralık: 0..{len(with_attachment) - 1})."
                ),
                "fund_code": code,
                "document_type": subject_enum_name,
                "searched_days": actual_days,
                "available_reports": [
                    {
                        "report_index": i,
                        "disclosure_date": d.publish_datetime.isoformat(),
                        "disclosure_index": d.index,
                        "url": d.url,
                    }
                    for i, d in enumerate(with_attachment[:5])
                ],
            }

        available_reports = [
            {
                "report_index": i,
                "disclosure_date": d.publish_datetime.isoformat(),
                "disclosure_index": d.index,
                "url": d.url,
            }
            for i, d in enumerate(with_attachment[:5])
        ]
        latest = with_attachment[report_index]

        attachments = get_engine().call_kap(
            lambda kap: kap.fetch_attachments(latest.index),
            client_cls=Kap,
        )

        if not attachments:
            return {
                "error": f"Bildirim bulundu (index={latest.index}) ancak ek listesi boş geldi.",
                "fund_code": code,
                "disclosure_url": latest.url,
            }

        # Dönüştürülebilir ekleri filtrele (PDF/DOCX/XLSX); hiç yoksa hepsini al
        convertible = [
            a for a in attachments if re.search(r"\.(pdf|docx|xlsx)$", a.filename, re.IGNORECASE)
        ] or attachments

        budget = max_chars if max_chars is not None else docs.DEFAULT_MAX_CHARS
        sections: list[str] = []
        filenames: list[str] = []
        truncated_files: list[dict] = []
        outline_items: list[dict] = []
        total_pages = 0
        pages_returned_parts: list[str] = []

        def _download_and_convert(att) -> tuple[str, str, dict | None, dict | None]:
            """(safe_name, section_text, doc_meta_or_None, truncated_info) döndürür."""
            try:
                doc, _source = _ensure_document_cached(att.url, cfg, att.filename)
            except Exception as e:
                sname = Path((att.filename or att.url.split("/")[-1]).replace("\\", "/")).name
                logger.warning("Ek indirilemedi/dönüştürülemedi (%s): %s", sname, e)
                return sname, f"### {sname}\n[Dönüştürme hatası: {e}]", None, None

            sname = doc["filename"]
            pages = doc["pages"]
            if full_text:
                md_text = doc["content"]
                sp, ep, is_trunc = 1, doc["page_count"], False
            else:
                md_text, sp, ep, is_trunc = docs.slice_pages_by_budget(pages, budget)

            trunc = (
                {
                    "filename": sname,
                    "source_url": att.url,
                    "page_count": doc["page_count"],
                    "pages_returned": f"{sp}-{ep}",
                    "next_start_page": ep + 1,
                    "total_chars": doc["total_chars"],
                }
                if is_trunc
                else None
            )
            meta = {
                "page_count": doc["page_count"],
                "pages_returned": f"{sp}-{ep}" if doc["page_count"] else "0",
                "outline": doc["outline"],
            }
            return sname, f"### {sname}\n{md_text}", meta, trunc

        workers = min(len(convertible), (os.cpu_count() or 4) * 2)
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(_download_and_convert, att) for att in convertible]
            for fut in concurrent.futures.as_completed(futures):
                sname, section, meta, trunc = fut.result()
                sections.append(section)
                filenames.append(sname)
                if meta is not None:
                    total_pages += meta["page_count"]
                    pages_returned_parts.append(f"{sname}:{meta['pages_returned']}")
                    for item in meta["outline"]:
                        if len(outline_items) < 60:
                            outline_items.append(
                                {
                                    "filename": sname,
                                    "page": item["page"],
                                    "heading": item["heading"],
                                }
                            )
                if trunc is not None:
                    truncated_files.append(trunc)

        markdown_content = "\n\n---\n\n".join(sections)

        response: dict = {
            "fund_code": code,
            "document_type": subject_enum_name,
            "report_index": report_index,
            "available_reports": available_reports,
            "disclosure_date": latest.publish_datetime.isoformat(),
            "disclosure_url": latest.url,
            "source_urls": [att.url for att in convertible],
            "filenames": filenames,
            "attachment_count": len(filenames),
            "page_count": total_pages,
            "pages_returned": pages_returned_parts[0].split(":", 1)[1]
            if len(pages_returned_parts) == 1
            else ", ".join(pages_returned_parts),
            "outline": outline_items,
            "content_source": "external_kap_document",
            "markdown_content": markdown_content,
        }
        if truncated_files:
            response["content_truncated"] = True
            response["truncated_files"] = truncated_files
            first = truncated_files[0]
            response["truncation_warning"] = (
                f"{len(truncated_files)} dosya sayfa bütçesinde kesildi: "
                + ", ".join(
                    f"{t['filename']} ({t['pages_returned']}/{t['page_count']} sayfa, {t['total_chars']:,} kar.)"
                    for t in truncated_files
                )
                + f" — Devamı için read_document_pages(url='{first['source_url']}', "
                f"start_page={first['next_start_page']}) veya search_document(url='{first['source_url']}', "
                f"query=...) kullanın."
            )
        return response

    @mcp.tool(annotations=_READ_ONLY)
    def get_fund_holdings(
        fund_code: str,
        report_index: int = 0,
        fund_group: str | None = None,
        refresh: bool = False,
    ) -> dict:
        """Bir fonun KAP Portföy Dağılım Raporu PDF'ini yapısal pozisyon tablosuna çevirir.

        Her enstrüman ISIN / BIST kodu üzerinden normalize edilir (`canonical_id`) ve
        `fund_holdings_report` + `fund_holding_item` tablolarında kalıcı saklanır.

        Args:
            fund_code: Fon kodu (örn. "AFT", "CPT", "BCK").
            report_index: 0 = en son rapor, 1 = bir önceki rapor.
            fund_group: Opsiyonel KAP fon grubu (YF, BYF, EYF vb.).
            refresh: True ise önbellekteki parse sonucunu yeniler.
        """
        return _resolve_and_parse_holdings(
            fund_code,
            cfg,
            report_index=report_index,
            fund_group=fund_group,
            refresh=refresh,
        )

    @mcp.tool(annotations=_READ_ONLY)
    def analyze_fund_overlap(
        fund_codes: list[str],
        weights: dict[str, float] | None = None,
        report_index: int = 0,
    ) -> dict:
        """Birden fazla fonun enstrüman bazlı çakışmasını (overlap) ve dolaylı maruziyetini hesaplar.

        Her fonun en son KAP Portföy Dağılım Raporu yapısal verisini kullanır (önbellekte
        yoksa otomatik çekip parse eder).

        Args:
            fund_codes: Karşılaştırılacak fon kodları (2–15 adet, örn. ["AFT", "CPT"]).
            weights: Opsiyonel portföy ağırlıkları (örn. {"AFT": 60, "CPT": 40}).
                Verilmezse eşit ağırlık kullanılır.
            report_index: 0 = en son rapor.
        """
        codes = list(dict.fromkeys(c.strip().upper() for c in fund_codes if c and c.strip()))
        if len(codes) < 2:
            return {"error": "Çakışma analizi için en az 2 fon kodu gereklidir."}
        if len(codes) > 15:
            return {"error": "Tek çağrıda en fazla 15 fon analiz edilebilir."}

        holdings_by_fund: dict[str, list[dict]] = {}
        report_meta: dict[str, dict] = {}
        errors: dict[str, str] = {}

        for code in codes:
            parsed = _resolve_and_parse_holdings(code, cfg, report_index=report_index)
            if "error" in parsed or not parsed.get("holdings"):
                errors[code] = parsed.get("error", "Yapısal pozisyon bulunamadı.")
                continue
            holdings_by_fund[code] = parsed["holdings"]
            report_meta[code] = {
                "report_date": parsed.get("report_date"),
                "sum_weight_pct": parsed.get("sum_weight_pct"),
                "confidence": parsed.get("confidence"),
                "item_count": parsed.get("item_count"),
            }

        if len(holdings_by_fund) < 2:
            return {
                "error": "Çakışma analizi için en az 2 fonun portföy raporu parse edilebilmeli.",
                "errors": errors,
            }

        result = holdings.compute_fund_overlap(holdings_by_fund, weights=weights)
        result["report_meta"] = report_meta
        if errors:
            result["skipped_funds"] = errors
        return result

    @mcp.tool(annotations=_READ_ONLY)
    def get_fund_expenses(
        fund_code: str,
        report_index: int = 0,
        fund_group: str | None = None,
        refresh: bool = False,
    ) -> dict:
        """Bir fonun çeyreklik KAP Fon Toplam Gider Oranı (gerçekleşen TER) ve gider dağılımını getirir.

        PDF indirmeden KAP'ın temiz HTML tablo export uç noktasını kullanır.

        Args:
            fund_code: Fon kodu (örn. "TLY", "MAC", "AFT").
            report_index: 0 = en son rapor, 1 = bir önceki dönem.
            fund_group: Opsiyonel KAP fon grubu (YF, BYF, EYF vb.).
            refresh: True ise önbelleği atlayıp yeniden çeker.
        """
        code = fund_code.strip().upper()
        subject_oid = FundSubject.FON_TOPLAM_GIDER_ORANI.value
        resolved_group = fund_group or db.lookup_fund_group(code)
        if not resolved_group:
            _warmup_mod._warmup_kap_fund_groups(cfg)
            resolved_group = db.lookup_fund_group(code)

        fund_oid = db.lookup_fund_oid(code)
        discs: list = []
        if fund_oid:
            try:
                discs = get_engine().call_kap(
                    lambda k: k.fetch_fund_disclosures_by_filter(
                        fund_oid=fund_oid, subject_oid=subject_oid, days=365
                    ),
                    client_cls=Kap,
                )
            except Exception as exc:
                logger.warning("Expenses filter failed (%s): %s", code, exc)

        if not discs and resolved_group:
            end_dt = date.today()
            start_dt = end_dt - timedelta(days=365)
            oid = get_engine().resolve_fund_oid(code, resolved_group, client_cls=Kap)
            discs = get_engine().call_kap(
                lambda k: _fetch_disclosures_chunked(
                    k,
                    start_date=start_dt.isoformat(),
                    end_date=end_dt.isoformat(),
                    fund_code=code,
                    fund_group=resolved_group,
                    subject_oids=[subject_oid],
                    fund_oid=oid,
                ),
                client_cls=Kap,
            )

        if not discs:
            return {
                "error": f"'{code}' için son 365 günde Fon Toplam Gider Oranı bildirimi bulunamadı.",
                "fund_code": code,
            }
        if report_index < 0 or report_index >= len(discs):
            return {
                "error": f"report_index={report_index} geçersiz (0..{len(discs) - 1}).",
                "fund_code": code,
            }

        target = discs[report_index]
        cache_key = f"expenses:{target.index}"
        if not refresh:
            cached = db.cache_get(
                "disclosure_detail_cache", "url", cache_key, cfg.cache_ttl_disclosure_detail
            )
            if cached:
                return {**json.loads(cached), "source": "cache"}

        tables = get_engine().call_kap(
            lambda k: k.fetch_disclosure_tables(target.index),
            client_cls=Kap,
        )
        parsed = _parse_expense_tables(tables)
        payload = {
            "fund_code": code,
            "disclosure_index": target.index,
            "publish_date": target.publish_datetime.isoformat(),
            "disclosure_url": target.url,
            "report_index": report_index,
            "available_reports": len(discs),
            **parsed,
        }
        db.cache_set("disclosure_detail_cache", "url", cache_key, payload)
        return {**payload, "source": "api"}

    @mcp.tool(annotations=_READ_ONLY)
    def get_expected_disclosures(
        fund_codes: list[str] | None = None,
        fund_group: str = "YF",
    ) -> dict:
        """Fonların KAP'taki beklenen (planlanan) bildirim takvimini döndürür.

        `fund_codes` verilmezse yerel watchlist'teki fonları kullanır; watchlist de
        boşsa ilgili `fund_group` için genel takvimi sorgular. KAP OID'i bulunamayan
        kodlar `unresolved_funds` alanında döner; hiçbiri bulunamazsa sonuç boştur.

        Args:
            fund_codes: Opsiyonel fon kodu listesi (örn. ["AFT", "MAC"]).
            fund_group: KAP fon grubu kodu (varsayılan "YF").
        """
        group = fund_group.strip().upper()
        codes: list[str] = []
        if fund_codes:
            codes = list(dict.fromkeys(c.strip().upper() for c in fund_codes if c and c.strip()))
        else:
            watched = db.watchlist_list()
            codes = [w["fund_code"] for w in watched]

        fund_oids: list[str] = []
        unresolved: list[str] = []
        for code in codes:
            oid = db.lookup_fund_oid(code)
            if not oid:
                _warmup_mod._warmup_kap_fund_groups(cfg)
                oid = db.lookup_fund_oid(code)
            if oid:
                fund_oids.append(oid)
            else:
                unresolved.append(code)

        # OID'siz sorgu grubun tamamını döndürür; fon istendiyse buna düşme.
        items = []
        if fund_oids or not codes:
            items = get_engine().call_kap(
                lambda k: k.fetch_expected_fund_disclosures(
                    fund_group=group,
                    fund_oids=fund_oids or None,
                ),
                client_cls=Kap,
            )
        rows = [
            {
                "fund_code": it.fund_code,
                "fund_name": it.fund_name,
                "subject": it.subject,
                "rule_type": it.rule_type,
                "year": it.year,
                "start_date": it.start_date,
                "end_date": it.end_date,
            }
            for it in items
        ]
        return {
            "fund_group": group,
            "requested_funds": codes,
            "unresolved_funds": unresolved,
            "items": rows,
            "count": len(rows),
        }


_NOISE_SUBJECT_RE = re.compile(r"borsa\s+d[ıi][şs][ıi]\s+(?:repo|ters\s+repo|vaad)", re.IGNORECASE)
_SUMMARY_DOC_BUCKETS: dict[str, tuple[str, ...]] = {
    "IZAHNAME": ("IZAHNAME",),
    "YATIRIMCI_BILGI_FORMU": ("BILGI_FORMU",),
    "FON_SUREKLI_BILGILENDIRME_FORMU": ("BILGI_FORMU",),
    "IC_TUZUK": ("ICTUZUK", "SEMSIYE_ICTUZUK"),
    "YF_IC_TUZUK": ("ICTUZUK", "SEMSIYE_ICTUZUK"),
    "BYF_IC_TUZUK": ("ICTUZUK", "SEMSIYE_ICTUZUK"),
    "TANITIM_FORMU": ("TANITIM_FORMU",),
    "IHRAC_BELGESI": ("IHRAC_BELGESI",),
}


def _is_noise_disclosure(subject: str | None) -> bool:
    return bool(subject and _NOISE_SUBJECT_RE.search(subject))


def _parse_kap_number(raw: Any) -> float | None:
    if raw is None:
        return None
    s = str(raw).strip().replace("%", "").strip()
    if not s or s == "-":
        return None
    if "." in s and "," in s:
        s = (
            s.replace(".", "").replace(",", ".")
            if s.rfind(",") > s.rfind(".")
            else s.replace(",", "")
        )
    elif "," in s:
        s = s.replace(",", ".")
    try:
        return float(s)
    except ValueError:
        return None


def _parse_expense_tables(tables: list[list[list[str]]]) -> dict[str, Any]:
    """Extract realized TER, TGO ceiling, refunds, and expense distribution from KAP tables."""
    out: dict[str, Any] = {
        "max_expense_ratio_annual_pct": None,
        "max_expense_ratio_period_pct": None,
        "realized_expense_ratio_pct": None,
        "realized_net_expense_ratio_pct": None,
        "refund_amount_tl": None,
        "manager_share_tl": None,
        "manager_share_pct": None,
        "distribution_pct": {
            "management_fee": None,
            "brokerage_commissions": None,
            "depository_fee": None,
            "other_expenses": None,
        },
    }
    for tbl in tables:
        for row in tbl:
            cleaned = [c.strip() for c in row if c and c.strip()]
            if len(cleaned) < 2:
                continue
            label = cleaned[0].replace("İ", "i").replace("I", "ı").lower()
            val = _parse_kap_number(cleaned[1])
            if val is None:
                continue
            if "yıllık azami fon toplam gider oranı" in label:
                out["max_expense_ratio_annual_pct"] = val
            elif "ilgili döneme denk gelen azami" in label:
                out["max_expense_ratio_period_pct"] = val
            elif "gerçekleşen net fon toplam gider oranı" in label:
                out["realized_net_expense_ratio_pct"] = val
            elif "gerçekleşen fon toplam gider oranı" in label:
                out["realized_expense_ratio_pct"] = val
            elif "varsa iade tutarı" in label:
                out["refund_amount_tl"] = val
            elif "portföy yöneticisinin fon toplam giderlerinden aldığı payın tutarı" in label:
                out["manager_share_tl"] = val
            elif "portföy yöneticisinin fon toplam giderlerinden aldığı payın oranı" in label:
                out["manager_share_pct"] = val
            elif label.startswith("a) yönetim ücreti"):
                out["distribution_pct"]["management_fee"] = val
            elif label.startswith("b) aracılık komisyon"):
                out["distribution_pct"]["brokerage_commissions"] = val
            elif label.startswith("c) saklama ücreti"):
                out["distribution_pct"]["depository_fee"] = val
            elif label.startswith("d) diğer giderler"):
                out["distribution_pct"]["other_expenses"] = val
    return out


_ANNEX_FILENAME_RE = re.compile(r"(?:\d[A-Za-z]\.pdf$|(?:alis|satis|islem|ek)\b)", re.IGNORECASE)


def _rank_pdf_attachments(pdf_atts: list) -> list:
    """Rank disclosure PDF attachments so main portfolio report candidates come first."""
    return sorted(
        pdf_atts,
        key=lambda a: (
            1 if _ANNEX_FILENAME_RE.search(a.filename) else 0,
            len(a.filename),
        ),
    )


def _resolve_and_parse_holdings(
    fund_code: str,
    cfg,
    *,
    report_index: int = 0,
    fund_group: str | None = None,
    refresh: bool = False,
) -> dict:
    """Locate latest KAP Portföy Dağılım Raporu PDF, parse deterministically, and cache in DuckDB."""
    code = fund_code.strip().upper()
    subject_oid = FundSubject.PORTFOY_DAGILIM_RAPORU.value

    resolved_group = fund_group or db.lookup_fund_group(code)
    if not resolved_group:
        _warmup_mod._warmup_kap_fund_groups(cfg)
        resolved_group = db.lookup_fund_group(code)

    end_dt = date.today()
    with_attachment: list = []
    fund_oid = db.lookup_fund_oid(code)

    if fund_oid:
        try:
            discs = get_engine().call_kap(
                lambda k: k.fetch_fund_disclosures_by_filter(
                    fund_oid=fund_oid, subject_oid=subject_oid, days=365
                ),
                client_cls=Kap,
            )
            with_attachment = [d for d in discs if d.has_attachment]
        except Exception as exc:
            logger.warning("Holdings filter endpoint failed (%s): %s", code, exc)

    if not with_attachment:
        oid = (
            get_engine().resolve_fund_oid(code, resolved_group, client_cls=Kap)
            if resolved_group
            else None
        )
        for days in (60, 180, 365):
            start_dt = end_dt - timedelta(days=days)
            if resolved_group:
                discs = get_engine().call_kap(
                    lambda k, _s=start_dt: _fetch_disclosures_chunked(
                        k,
                        start_date=_s.isoformat(),
                        end_date=end_dt.isoformat(),
                        fund_code=code,
                        fund_group=resolved_group,
                        subject_oids=[subject_oid],
                        fund_oid=oid,
                    ),
                    client_cls=Kap,
                )
            else:
                discs = []
            with_attachment = [d for d in discs if d.has_attachment]
            if with_attachment:
                break

    if not with_attachment:
        return {
            "error": f"'{code}' için son 365 günde ekli Portföy Dağılım Raporu bulunamadı.",
            "fund_code": code,
        }

    if report_index < 0 or report_index >= len(with_attachment):
        return {
            "error": (
                f"report_index={report_index} geçersiz (geçerli aralık: 0..{len(with_attachment) - 1})."
            ),
            "fund_code": code,
        }

    target_disc = with_attachment[report_index]
    attachments = get_engine().call_kap(
        lambda k: k.fetch_attachments(target_disc.index),
        client_cls=Kap,
    )
    pdf_atts = [a for a in attachments if re.search(r"\.pdf$", a.filename, re.IGNORECASE)]
    candidates = (
        _rank_pdf_attachments(pdf_atts) if pdf_atts else (attachments[:1] if attachments else [])
    )
    if not candidates:
        return {
            "error": f"Bildirimde ({target_disc.index}) indirilebilir PDF eki bulunamadı.",
            "fund_code": code,
        }

    chosen = None
    doc = None
    parsed = None
    for idx, cand in enumerate(candidates):
        if not refresh:
            cached_report = db.holdings_report_get_by_url(cand.url)
            if cached_report is not None:
                stale_low = (
                    cached_report.get("confidence") != "high"
                    and (cached_report.get("parser_version") or 1) < holdings.PARSER_VERSION
                )
                if not stale_low:
                    return {**cached_report, "source": "cache"}

        cand_doc, _src = _ensure_document_cached(cand.url, cfg, cand.filename)
        cand_parsed = holdings.parse_holdings_from_pages(cand_doc["pages"], fund_code=code)
        chosen, doc, parsed = cand, cand_doc, cand_parsed
        if cand_parsed["item_count"] > 0 or idx == len(candidates) - 1:
            break

    assert chosen is not None and doc is not None and parsed is not None
    report_id = hashlib.sha256(chosen.url.encode("utf-8")).hexdigest()[:16]
    report_record = {
        "report_id": report_id,
        "fund_code": code,
        "report_date": parsed["report_date"] or target_disc.publish_datetime.strftime("%Y-%m"),
        "disclosure_index": target_disc.index,
        "source_url": chosen.url,
        "filename": doc["filename"],
        "parse_method": parsed["parse_method"],
        "sum_weight_pct": parsed["sum_weight_pct"],
        "confidence": parsed["confidence"],
        "fill_rate_pct": parsed["fill_rate_pct"],
        "parser_version": parsed.get("parser_version", holdings.PARSER_VERSION),
    }
    db.holdings_report_save(report_record, parsed["holdings"])
    result = {
        **report_record,
        "item_count": parsed["item_count"],
        "asset_class_summary": parsed["asset_class_summary"],
        "holdings": parsed["holdings"],
        "disclosure_url": target_disc.url,
        "source": "api",
    }
    if parsed.get("warnings"):
        result["warnings"] = parsed["warnings"]
    if parsed["confidence"] != "high" and parsed["parse_method"] != "scanned_pdf_no_text":
        result["raw_section_text"] = holdings.extract_section_iii_text(
            doc["pages"], max_chars=12_000
        )
        result["fallback_hint"] = (
            "Deterministik tablo ayrıştırma güveni düşük/orta; Bölüm III ham metni eklendi. "
            "Pozisyonları doğrudan bu ham tablodan okuyabilirsiniz."
        )
    return result


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

# KAP API rejects date ranges longer than this with HTTP 500 (wrapped 400).
_KAP_MAX_CHUNK_DAYS = 90


def _fetch_disclosures_chunked(
    kap: Kap,
    start_date: str,
    end_date: str,
    fund_code: str,
    fund_group: str,
    subject_oids: list[str] | None = None,
    fund_oid: str | None = None,
) -> list:
    """KAP API'sinin aynı takvim yılı ve 90-gün sınırlarını aşmamak için aralığı böler.

    Önce takvim yılı sınırından böler (yıl geçişinde KAP HTTP 500 döndürür),
    ardından her yıl içi aralığı en fazla 90 günlük parçalara ayırır.

    ``fund_oid`` verilirse süzme sunucuda yapılır. Verilmezse grubun tamamı
    indirilip ``fund_code`` ile istemcide süzülür; KAP yanıtı 2000 kayıtta
    kestiği için eski bildirimler eksik kalabilir.
    """
    from datetime import date as _date

    # KAP, fund_oids'i fund_group olmadan gönderince HTTP 500 döndürür.
    fund_filter: dict = {"fund_oids": [fund_oid]} if fund_oid else {"fund_code": fund_code}

    start_dt = _date.fromisoformat(start_date)
    end_dt = _date.fromisoformat(end_date)

    if start_dt.year == end_dt.year and (end_dt - start_dt).days <= _KAP_MAX_CHUNK_DAYS:
        return kap.fetch_fund_disclosures(
            start_date=start_date,
            end_date=end_date,
            fund_group=fund_group,
            subject_oids=subject_oids,
            **fund_filter,
        )

    seen: set[int] = set()
    results: list = []

    for year in range(start_dt.year, end_dt.year + 1):
        y_start = max(start_dt, _date(year, 1, 1))
        y_end = min(end_dt, _date(year, 12, 31))
        chunk_start = y_start
        while chunk_start <= y_end:
            chunk_end = min(y_end, chunk_start + timedelta(days=_KAP_MAX_CHUNK_DAYS))
            batch = kap.fetch_fund_disclosures(
                start_date=chunk_start.isoformat(),
                end_date=chunk_end.isoformat(),
                fund_group=fund_group,
                subject_oids=subject_oids,
                **fund_filter,
            )
            for d in batch:
                if d.index not in seen:
                    seen.add(d.index)
                    results.append(d)
            chunk_start = chunk_end + timedelta(days=1)

    results.sort(key=lambda d: d.publish_datetime, reverse=True)
    return results
