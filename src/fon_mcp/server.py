"""fon-mcp FastMCP server — Türk yatırım fonları için MCP araç sunucusu."""

from __future__ import annotations

import json
import logging
import sys

from mcp.server.fastmcp import FastMCP

from fon_mcp import _db as db
from fon_mcp import warmup
from fon_mcp._settings import get as settings
from fon_mcp._version_check import check_in_background
from fon_mcp.tools import admin, analytics, kap, tefas

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    stream=sys.stderr,
)
logger = logging.getLogger(__name__)

mcp = FastMCP(
    "fon-mcp",
    instructions="""
Bu sunucu Türkiye'deki yatırım fonlarına (TEFAS) ve KAP bildirimlerine erişim sağlar.

## VERİ KAYNAKLARI

**TEFAS** → canlı fiyat, getiri, portföy dağılımı (anlık/güncel sayısal veri)
**KAP** → resmi bildirimler, PDF belgeler (portföy raporu, izahname, performans raporu vb.)

## ARAÇ SEÇİM KILAVUZU

### Fon kodu bilinmiyorsa
1. TEFAS fonu için → `search_funds(name_filter="...")` veya `list_fund_types` + `list_founders`
2. KAP fonu için → `list_kap_funds(fund_group="YF")` (BYF/EYF/YF vb.)

### Canlı fiyat / getiri / sıralama
→ `get_fund_snapshot(fund_code)` — güncel NAV, getiri, sıralama

### Fiyat geçmişi, çoklu dönem özeti ve performans metrikleri
1. `get_fund_performance_summary(fund_code)` — tek çağrıda 1M/3M/6M/YTD/1Y, aylık getiriler, drawdown toparlanması
2. `get_fund_price_history(fund_code, start_date, end_date)`
3. `calculate_metrics(fund_code, start_date, end_date)` — CAGR, Sharpe, Sortino, Calmar, drawdown toparlanma
4. `compare_with_benchmark(fund_code, benchmark_code, start_date, end_date)` — Beta, Alpha, R², tracking error, capture
5. `analyze_portfolio(holdings, start_date, end_date, benchmark_code=...)` — ağırlık/TL tutarıyla portföy risk & çeşitlendirme analizi

### Portföy dağılımı (canlı sayısal veri)
→ `get_fund_allocation(fund_code)` — hisse/bono/altın/döviz dağılımı, TEFAS'tan

### KAP'tan resmi PDF belge (tek adım + sayfa/arama)
→ `get_fund_document(fund_code, document_type, report_index=0)` — belgeyi bulur, tablo sütunlarını ` | ` ile koruyarak çıkarır, `outline` (içindekiler) ve ilk sayfaları döndürür.

  Haftalık/aylık rapor karşılaştırması için:
  - `report_index=0` → en son rapor
  - `report_index=1` → bir önceki rapor (dönemler `available_reports` alanında listelenir)

  Büyük belgelerde (60–800+ sayfa) tüm metni yüklemek yerine:
  - `search_document(url, query)` → hisse kodu, ISIN veya gider kalemi ara (Türkçe duyarsız)
  - `read_document_pages(url, start_page, end_page)` → `outline`'daki ilgili sayfaları oku (en fazla 20 sayfa/çağrı)

  Kabul edilen `document_type` değerleri:
  - "portföy" → Portföy Dağılım Raporu (BYF/özel fonlar için "kesinleşen portföy")
  - "izahname" → Fon izahnamesi
  - "yatırımcı bilgi formu" veya "kid" → Sürekli Bilgilendirme Formu
  - "performans" → Performans Sunum Raporu
  - "finansal" → Finansal Rapor
  - "gider" → Fon Gider Bilgileri

### Son bildirimler listesi
→ `get_fund_disclosures(fund_code, start_date, end_date)` — son 30/90/365 gün

### Bildirim içeriği okuma (2 adım)
1. `get_fund_disclosures(...)` → URL'leri al
2. `get_disclosure_detail(url)` → HTML metnini oku (ek olmayan bildirimler için)

### Bildirim eki okuma (3 adım — manuel olarak yapmak gerektiğinde)
1. `get_fund_disclosures(...)` → `index` ve `has_attachment` alanlarını al
2. `get_disclosure_attachments(disclosure_index)` → ek URL'lerini al
3. `download_attachment(url)` → PDF/DOCX içeriğini Markdown olarak al

### Yatırımcı akış analizi
→ `analyze_investor_flow(fund_code, start_date, end_date)` — AUM ve yatırımcı değişimi
→ `rank_by_investor_flow(period_days=30)` — en çok/az kazanan fonlar

## DOĞRU ARAÇ SEÇİMİ

| Kullanıcı sorusu | Doğru araç |
|---|---|
| "X fonunun fiyatı ne?" | `get_fund_snapshot` |
| "X fonu son 1 yılda ne kadar kazandırdı?" | `get_fund_performance_summary` veya `calculate_metrics` |
| "X fonunu Y (benchmark) fonuna göre değerlendir" | `compare_with_benchmark` |
| "Elimdeki fon portföyünün riski/çeşitlendirmesi nasıl?" | `analyze_portfolio` |
| "X fonunun portföy dağılımı?" | `get_fund_allocation` (TEFAS, canlı) |
| "X fonunun KAP portföy raporu?" | `get_fund_document(…, "portföy")` |
| "X fonunun izahnamesi?" | `get_fund_document(…, "izahname")` |
| "X fonunun yatırımcı bilgi formu?" | `get_fund_document(…, "yatırımcı bilgi formu")` |
| "X fonunun son bildirimleri?" | `get_fund_disclosures` son 90 gün |
| "X fonunun en son performans raporu?" | `get_fund_document(…, "performans")` |
| "Son 30 günde en çok yatırımcı kazanan fonlar?" | `rank_by_investor_flow` |
| "X ve Y fonlarını karşılaştır" | `compare_funds` |

## ÖNEMLİ NOTLAR

- Tarihler her zaman YYYY-MM-DD formatında verilmeli.
- `get_fund_document` başarısız olursa (belge bulunamadı), `days_back` parametresini artırın.
- KAP fon kodu (örn. "THF") ile TEFAS fon kodu (örn. "THF") genellikle aynıdır.
- Veriler DuckDB cache'inde saklanır; aynı sorgu tekrarlandığında API'ye gidilmez.
""",
)


def _register_resources(target_mcp: FastMCP, cfg) -> None:
    """Salt-okunur MCP resource'larını kaydeder."""

    @target_mcp.resource(
        "fon://cache/status",
        name="cache_status",
        description="DuckDB cache tablo satır sayıları ve dosya boyutu.",
        mime_type="application/json",
    )
    def cache_status_resource() -> str:
        return json.dumps(db.cache_status(), ensure_ascii=False, indent=2)

    @target_mcp.resource(
        "fon://kap/subjects",
        name="kap_subjects",
        description="KAP bildirim konusu etiketleri ve kabul edilen doğal dil takma adları.",
        mime_type="application/json",
    )
    def kap_subjects_resource() -> str:
        payload = {
            "subjects": kap.SUBJECT_LABELS,
            "aliases": kap.SUBJECT_ALIASES,
        }
        return json.dumps(payload, ensure_ascii=False, indent=2)

    @target_mcp.resource(
        "fon://tefas/fund-types/{fund_type}",
        name="tefas_fund_types",
        description="Cache'deki TEFAS şemsiye fon türleri (YAT, EMK veya BYF).",
        mime_type="application/json",
    )
    def tefas_fund_types_resource(fund_type: str) -> str:
        ft = fund_type.strip().upper()
        cached_json = db.cache_get(
            "fund_list_cache", "cache_key", f"fund_types:{ft}", cfg.cache_ttl_fund_list
        )
        if cached_json:
            payload = {"fund_type": ft, "types": json.loads(cached_json), "source": "cache"}
        else:
            payload = {
                "fund_type": ft,
                "types": [],
                "source": "cache_miss",
                "note": f"'{ft}' için cache henüz ısınmamış; list_fund_types aracını çağırın.",
            }
        return json.dumps(payload, ensure_ascii=False, indent=2)


def main() -> None:
    cfg = settings()

    logger.info("fon-mcp başlatılıyor — DB: %s", cfg.db_file)
    db.init(cfg.db_file)

    check_in_background(cfg.github_repo)

    tefas.register(mcp)
    kap.register(mcp)
    analytics.register(mcp)
    admin.register(mcp)
    _register_resources(mcp, cfg)

    warmup.run_in_background(cfg)

    logger.info(
        "Araçlar yüklendi. TEFAS: 6 | KAP: 9 | Analitik: 9 | Admin: 2 | Toplam: 26 | Resources: 3"
    )

    # --- MCP Prompts: common workflow templates ---
    @mcp.prompt()
    def portfoy_raporu(fon_kodu: str) -> str:
        """Bir fonun en son KAP portföy dağılım raporunu getirip yorumlar."""
        return (
            f"{fon_kodu} fonunun en son resmi portföy dağılım raporunu KAP'tan getir ve içeriğini "
            f"analiz et. get_fund_document aracını document_type='portföy' ile kullan. "
            f"Rapordaki varlık sınıfları, ağırlıklar ve dikkat çeken değişiklikler hakkında yorum yap."
        )

    @mcp.prompt()
    def izahname_ozet(fon_kodu: str) -> str:
        """Bir fonun KAP izahnamesini getirir ve temel maddeleri özetler."""
        return (
            f"{fon_kodu} fonunun izahnamesini KAP'tan getir (get_fund_document, document_type='izahname'). "
            f"Yatırım stratejisi, risk profili, yönetim ücreti, hedef kitle ve kısıtlamalar hakkında "
            f"kısa bir özet çıkar."
        )

    @mcp.prompt()
    def son_bildirimler(fon_kodu: str, gun: int = 90) -> str:
        """Bir fonun son N günlük KAP bildirimlerini listeler ve önemli olanları öne çıkarır."""
        from datetime import date, timedelta

        end = date.today().isoformat()
        start = (date.today() - timedelta(days=gun)).isoformat()
        return (
            f"{fon_kodu} fonunun {start} ile {end} tarihleri arasındaki KAP bildirimlerini "
            f"get_fund_disclosures ile getir. Özel durum açıklamaları, yönetim değişiklikleri "
            f"ve portföy bildirimleri gibi önemli gelişmeleri vurgula."
        )

    @mcp.prompt()
    def performans_analizi(fon_kodu: str, baslangic: str, bitis: str) -> str:
        """Bir fon için kapsamlı performans analizi yapar."""
        return (
            f"{fon_kodu} fonunun {baslangic}–{bitis} dönemindeki performansını analiz et. "
            f"Şu adımları takip et:\n"
            f"1. get_fund_performance_summary ile 1M/3M/6M/YTD/1Y ve aylık getiri özetini al\n"
            f"2. calculate_metrics ile {baslangic}–{bitis} dönemi için CAGR, Sharpe, Sortino, Calmar ve max drawdown toparlanmasını hesapla\n"
            f"3. get_fund_snapshot ile güncel durumu kontrol et\n"
            f"Sonuçları yorumla ve risk-getiri dengesi hakkında değerlendirme yap."
        )

    mcp.run()


if __name__ == "__main__":
    main()
