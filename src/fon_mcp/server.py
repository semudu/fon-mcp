"""fon-mcp FastMCP server, factory, and CLI (stdio / bridge / serve / status / sync)."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import date, timedelta
from typing import Any

import httpx
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

from fon_mcp import _db as db
from fon_mcp import warmup
from fon_mcp._bridge import daemon_base_url, probe_daemon, run_stdio_bridge
from fon_mcp._engine import FonEngine, get_engine, set_engine
from fon_mcp._settings import get as settings
from fon_mcp._version_check import check_in_background
from fon_mcp.tools import admin, analytics, kap, tefas

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    stream=sys.stderr,
)
logger = logging.getLogger(__name__)

_SERVER_INSTRUCTIONS = """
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

### Portföy dağılımı ve fon profili (canlı sayısal veri)
→ `get_fund_allocation(fund_code)` — hisse/bono/altın/döviz dağılımı, TEFAS'tan
→ `get_fund_profile(fund_code)` — ISIN, yönetim ücreti, risk değeri (1–7), valör, kurucu, yönetici, karşılaştırma ölçütü

### Yapısal portföy içeriği ve fon çakışma analizi (X-Ray)
→ `get_fund_holdings(fund_code, report_index=0)` — KAP Portföy Dağılım Raporu PDF'ini yapısal pozisyon listesine çevirir
→ `analyze_fund_overlap(fund_codes, weights=None)` — fonlar arası enstrüman çakışma matrisi ve dolaylı maruziyet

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

### Veri ambarı senkronizasyon ve takip listesi
→ `get_sync_status()` — veri ambarı güncellik durumu, backfill yüzdesi ve rate-limit durumu
→ `trigger_sync(mode="tail", fund_code=None, background=False)` — manuel tazeleme veya tek fon senkronizasyonu
→ `manage_watchlist(action="list|add|remove", fund_code=...)` — takip edilen fonların geçmiş dağılım ve KAP bildirimlerini taze tutar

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
- Veriler DuckDB veri ambarında (`market.duckdb`) saklanır; aynı sorgu tekrarlandığında API'ye gidilmez.
"""

# Backward-compatible module-level FastMCP instance
mcp = FastMCP("fon-mcp", instructions=_SERVER_INSTRUCTIONS)


def _register_resources(target_mcp: FastMCP, cfg: Any) -> None:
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

    @target_mcp.resource(
        "fon://sync/status",
        name="sync_status",
        description="SyncEngine güncellik durumu, backfill ilerlemesi ve rate-limiter metrikleri.",
        mime_type="application/json",
    )
    def sync_status_resource() -> str:
        return json.dumps(get_engine().sync.status(), ensure_ascii=False, indent=2)


def _register_prompts(target_mcp: FastMCP) -> None:
    """Yaygın iş akışı şablonlarını MCP prompt olarak kaydeder."""

    @target_mcp.prompt()
    def portfoy_raporu(fon_kodu: str) -> str:
        """Bir fonun en son KAP portföy dağılım raporunu getirip yorumlar."""
        return (
            f"{fon_kodu} fonunun en son resmi portföy dağılım raporunu KAP'tan getir ve içeriğini "
            f"analiz et. get_fund_document aracını document_type='portföy' ile kullan. "
            f"Rapordaki varlık sınıfları, ağırlıklar ve dikkat çeken değişiklikler hakkında yorum yap."
        )

    @target_mcp.prompt()
    def izahname_ozet(fon_kodu: str) -> str:
        """Bir fonun KAP izahnamesini getirir ve temel maddeleri özetler."""
        return (
            f"{fon_kodu} fonunun izahnamesini KAP'tan getir (get_fund_document, document_type='izahname'). "
            f"Yatırım stratejisi, risk profili, yönetim ücreti, hedef kitle ve kısıtlamalar hakkında "
            f"kısa bir özet çıkar."
        )

    @target_mcp.prompt()
    def son_bildirimler(fon_kodu: str, gun: int = 90) -> str:
        """Bir fonun son N günlük KAP bildirimlerini listeler ve önemli olanları öne çıkarır."""
        end = date.today().isoformat()
        start = (date.today() - timedelta(days=gun)).isoformat()
        return (
            f"{fon_kodu} fonunun {start} ile {end} tarihleri arasındaki KAP bildirimlerini "
            f"get_fund_disclosures ile getir. Özel durum açıklamaları, yönetim değişiklikleri "
            f"ve portföy bildirimleri gibi önemli gelişmeleri vurgula."
        )

    @target_mcp.prompt()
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


def create_mcp_server(
    engine: FonEngine | None = None,
    *,
    host: str | None = None,
    port: int | None = None,
) -> FastMCP:
    """Create a configured ``FastMCP`` instance bound to *engine*.

    Reusable both by standalone ``fon-mcp`` and by companion apps (e.g.
    ``fonekstra``) embedding ``fon-mcp`` in-process.
    """
    eng = engine or get_engine()
    if engine is not None:
        set_engine(eng)

    allowed_hosts = ["127.0.0.1:*", "localhost:*", "[::1]:*", *eng.cfg.allowed_hosts]
    allowed_origins = ["http://127.0.0.1:*", "http://localhost:*", "http://[::1]:*"]
    security = TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=allowed_hosts,
        allowed_origins=allowed_origins,
    )

    target = FastMCP(
        "fon-mcp",
        instructions=_SERVER_INSTRUCTIONS,
        host=host or eng.cfg.host,
        port=port or eng.cfg.port,
        transport_security=security,
    )
    tefas.register(target)
    kap.register(target)
    analytics.register(target)
    admin.register(target)
    _register_resources(target, eng.cfg)
    _register_prompts(target)
    logger.info(
        "Araçlar yüklendi. TEFAS: 7 | KAP: 13 | Analitik: 9 | Admin: 5 | Toplam: 34 | Resources: 4"
    )
    return target


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="fon-mcp",
        description="Türk yatırım fonları (TEFAS + KAP) yerel veri ambarı ve MCP sunucusu.",
    )
    sub = parser.add_subparsers(dest="command")

    p_stdio = sub.add_parser("stdio", help="stdio MCP (daemon açıksa HTTP köprüsü olarak çalışır)")
    p_stdio.add_argument(
        "--standalone", action="store_true", help="Daemon köprüsünü atla, yerel DB ile çalış"
    )
    p_stdio.add_argument(
        "--url", default=None, help="Daemon temel URL (örn. http://127.0.0.1:8765)"
    )

    p_serve = sub.add_parser("serve", help="Streamable HTTP arka plan servisini başlat")
    p_serve.add_argument("--host", default=None, help="Dinleme adresi (varsayılan config.host)")
    p_serve.add_argument("--port", type=int, default=None, help="Port (varsayılan config.port)")
    p_serve.add_argument("--no-sync", action="store_true", help="Arka plan SyncEngine başlatma")
    p_serve.add_argument("--no-warmup", action="store_true", help="Başlangıç lookup warmup atla")

    p_status = sub.add_parser("status", help="Veri ambarı ve daemon durumunu JSON olarak yazdır")
    p_status.add_argument("--url", default=None, help="Daemon temel URL")

    p_sync = sub.add_parser("sync", help="Manuel senkronizasyon tetikle")
    p_sync.add_argument(
        "--mode",
        choices=("tail", "watchlist", "backfill", "all"),
        default="tail",
        help="Senkronizasyon modu (varsayılan: tail)",
    )
    p_sync.add_argument("--fund", default=None, help="Tek bir fon kodu için hedefli senkronizasyon")
    p_sync.add_argument(
        "--background", action="store_true", help="Daemon arka planında çalıştırıp hemen dön"
    )
    p_sync.add_argument("--url", default=None, help="Daemon temel URL")

    p_export = sub.add_parser(
        "export", help="Piyasa veri ambarını taşınabilir Parquet ZIP paketi olarak dışa aktar"
    )
    p_export.add_argument("--output", required=True, help="Hedef ZIP dosya yolu")
    p_export.add_argument(
        "--tables", default=None, help="Virgülle ayrılmış tablo adları (opsiyonel)"
    )
    p_export.add_argument(
        "--include-watchlist", action="store_true", help="Watchlist tablosunu da dahil et"
    )

    p_import = sub.add_parser(
        "import", help="Taşınabilir Parquet ZIP paketini yerel DuckDB ambarına içe aktar"
    )
    p_import.add_argument("input_zip", help="Kaynak ZIP dosya yolu")
    p_import.add_argument(
        "--mode",
        choices=("merge", "replace"),
        default="merge",
        help="Birleştir (merge) veya tabloyu sıfırlayıp yaz (replace)",
    )
    p_import.add_argument(
        "--tables", default=None, help="Virgülle ayrılmış tablo adları (opsiyonel)"
    )

    return parser


def main(argv: list[str] | None = None) -> None:
    raw_args = list(sys.argv[1:] if argv is None else argv)
    if not raw_args or (raw_args[0].startswith("-") and raw_args[0] not in {"-h", "--help"}):
        raw_args = ["stdio", *raw_args]

    parser = _build_parser()
    args = parser.parse_args(raw_args)

    cfg = settings()
    base_url = (getattr(args, "url", None) or daemon_base_url(cfg.host, cfg.port)).rstrip("/")

    if args.command == "serve":
        import uvicorn

        from fon_mcp._http import create_http_app

        eff_host = args.host or cfg.host
        eff_port = args.port or cfg.port
        engine = get_engine()
        logger.info("fon-mcp daemon başlatılıyor — http://%s:%d/mcp", eff_host, eff_port)
        app = create_http_app(
            engine,
            start_sync=not args.no_sync,
            run_warmup=not args.no_warmup,
        )
        uvicorn.run(app, host=eff_host, port=eff_port, log_level="info")
        return

    if args.command == "status":
        if probe_daemon(base_url, timeout=1.0) is not None:
            resp = httpx.get(f"{base_url}/api/status", timeout=15.0)
            resp.raise_for_status()
            payload = {**resp.json(), "daemon_running": True, "daemon_url": base_url}
        else:
            engine = get_engine()
            try:
                engine.open()
            except Exception as exc:
                print(
                    json.dumps(
                        {
                            "daemon_running": False,
                            "daemon_url": base_url,
                            "error": f"Veritabanı şu an kilitli (daemon açılıyor olabilir): {exc}",
                        },
                        ensure_ascii=False,
                        indent=2,
                    )
                )
                sys.exit(1)
            try:
                payload = {**engine.status(), "daemon_running": False, "daemon_url": base_url}
            finally:
                engine.close()
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return

    if args.command in ("export", "import"):
        from fon_mcp._portable import export_warehouse, import_warehouse

        table_list = (
            [t.strip() for t in args.tables.split(",") if t.strip()] if args.tables else None
        )
        engine = get_engine()
        try:
            engine.open()
        except Exception as exc:
            print(
                json.dumps(
                    {
                        "error": f"Veritabanı şu an kilitli (önce daemon'u durdurun): {exc}",
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
            sys.exit(1)
        try:
            if args.command == "export":
                res = export_warehouse(
                    args.output,
                    tables=table_list,
                    include_watchlist=bool(args.include_watchlist),
                )
            else:
                res = import_warehouse(
                    args.input_zip,
                    mode=args.mode,
                    tables=table_list,
                )
        finally:
            engine.close()
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return

    if args.command == "sync":
        if probe_daemon(base_url, timeout=1.0) is not None:
            body = {
                "mode": args.mode,
                "fund_code": args.fund,
                "background": bool(args.background),
            }
            resp = httpx.post(f"{base_url}/api/sync/trigger", json=body, timeout=120.0)
            resp.raise_for_status()
            print(json.dumps(resp.json(), ensure_ascii=False, indent=2))
        else:
            engine = get_engine()
            try:
                engine.open()
            except Exception as exc:
                print(
                    json.dumps(
                        {
                            "daemon_running": False,
                            "daemon_url": base_url,
                            "error": f"Veritabanı şu an kilitli (daemon açılıyor olabilir): {exc}",
                        },
                        ensure_ascii=False,
                        indent=2,
                    )
                )
                sys.exit(1)
            try:
                max_chunks = 1 if args.mode in {"backfill", "all"} else None
                result = engine.sync.run_once(
                    mode=args.mode,
                    fund_code=args.fund,
                    max_backfill_chunks=max_chunks,
                )
            finally:
                engine.close()
            print(json.dumps(result, ensure_ascii=False, indent=2))
        return

    # Default: stdio (smart bridge if daemon is alive, else standalone)
    if not args.standalone and probe_daemon(base_url) is not None:
        mcp_url = f"{base_url}/mcp"
        logger.info("Çalışan fon-mcp daemon tespit edildi; stdio köprüsü kuruluyor → %s", mcp_url)
        run_stdio_bridge(mcp_url)
        return

    engine = get_engine()
    logger.info("fon-mcp standalone başlatılıyor — DB: %s", engine.cfg.db_file)
    engine.open()
    try:
        check_in_background(engine.cfg.github_repo)
        server_mcp = create_mcp_server(engine)
        warmup.run_in_background(engine.cfg)
        server_mcp.run(transport="stdio")
    finally:
        engine.close()


if __name__ == "__main__":
    main()
