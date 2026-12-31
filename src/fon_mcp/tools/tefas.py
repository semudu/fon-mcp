"""TEFAS MCP tools — 6 tools wrapping tefas-client with DuckDB cache."""

from __future__ import annotations

import logging
import time
from datetime import date, timedelta
from typing import Any

from kap_client import Kap
from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from tefas_client import Tefas, TefasError
from tefas_client.exceptions import EmptyResponseError

from fon_mcp import _db as db
from fon_mcp._engine import get_engine
from fon_mcp._price_view import shape_price_result
from fon_mcp._settings import get as settings
from fon_mcp._tefas_utils import fetch_with_fallback, to_business_day

logger = logging.getLogger(__name__)

_READ_ONLY = ToolAnnotations(readOnlyHint=True, idempotentHint=True, openWorldHint=True)


def _today() -> str:
    return date.today().isoformat()


def _normalize_tr(text: str) -> str:
    """Türkçe büyük/küçük harf duyarsız karşılaştırma için normalize eder."""
    return text.replace("İ", "i").replace("I", "ı").lower()


def _parse_tr_float(raw: Any) -> float | None:
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        return float(raw)
    s = str(raw).strip().replace("%", "").strip()
    if not s:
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


def _clean_text(raw: Any, max_len: int) -> str | None:
    if raw is None:
        return None
    s = " ".join(str(raw).split()).strip()
    if not s or (s.startswith("$") and len(s) <= 5):
        return None
    return s[:max_len]


def _extract_kap_metadata(info: dict[str, Any]) -> dict[str, Any]:
    """Extract normalized fee, benchmark, strategy, and manager fields from KAP general info."""
    out: dict[str, Any] = {
        "founder": None,
        "manager": None,
        "management_fee_annual": None,
        "management_fee_daily": None,
        "performance_fee_pct": None,
        "entry_commission_pct": None,
        "exit_commission_pct": None,
        "benchmark": None,
        "threshold": None,
        "strategy": None,
        "trading_hours": None,
        "interest_content": None,
        "portfolio_managers": [],
    }
    if not info:
        return out

    founder_obj = info.get("Kurucunun Ünvanı")
    if isinstance(founder_obj, dict) and founder_obj.get("value"):
        out["founder"] = str(founder_obj["value"]).strip()

    mgr_org_obj = info.get("Portföy Yöneticisi Kuruluş")
    if isinstance(mgr_org_obj, dict) and isinstance(mgr_org_obj.get("value"), list):
        first = mgr_org_obj["value"][0] if mgr_org_obj["value"] else None
        if isinstance(first, dict) and first.get("portfoyYoneticisiKurulusunTicaretUnvani"):
            out["manager"] = str(first["portfoyYoneticisiKurulusunTicaretUnvani"]).strip()

    fee_obj = info.get("Fon Yönetim Ücreti Oranı ve Giriş-Çıkış Komisyonları")
    if isinstance(fee_obj, dict) and isinstance(fee_obj.get("value"), list) and fee_obj["value"]:
        fv = fee_obj["value"][0]
        if isinstance(fv, dict):
            annual = (
                fv.get("uygulananYonetimUcretiOranYillikYuzde")
                or fv.get("uygulananYonetimUcretiOraniYillikYuzde")
                or fv.get("ictuzukteYerAlanYonetimUcretiOraniYillikYuzde")
            )
            daily = fv.get("uygulananYonetimUcretiOraniGunlukYuzde") or fv.get(
                "ictuzukteYerAlanYonetimUcretiOraniGunlukYuzde"
            )
            out["management_fee_annual"] = _parse_tr_float(annual)
            out["management_fee_daily"] = _parse_tr_float(daily)
            out["performance_fee_pct"] = _parse_tr_float(fv.get("performansUcretiOrani"))
            out["entry_commission_pct"] = _parse_tr_float(fv.get("girisKomisyonu"))
            out["exit_commission_pct"] = _parse_tr_float(fv.get("cikisKomisyonu"))

    bm_obj = info.get("Fon Karşılaştırma Ölçütü")
    if isinstance(bm_obj, dict) and isinstance(bm_obj.get("value"), list) and bm_obj["value"]:
        parts = []
        for b in bm_obj["value"]:
            if isinstance(b, dict) and b.get("karsilastirmaOlcutu"):
                ratio = b.get("karsilastirmaOlcutununOrani")
                label = str(b["karsilastirmaOlcutu"]).strip()
                parts.append(f"{label} (%{ratio})" if ratio else label)
        if parts:
            out["benchmark"] = " + ".join(parts)

    th_obj = info.get("Eşik Değer")
    if isinstance(th_obj, dict):
        tv = th_obj.get("value")
        if isinstance(tv, str):
            out["threshold"] = _clean_text(tv, 500)
        elif isinstance(tv, list) and tv:
            th_parts = []
            for item in tv:
                if isinstance(item, dict):
                    label = (
                        item.get("esikDeger")
                        or item.get("karsilastirmaOlcutu")
                        or item.get("aciklama")
                    )
                    ratio = item.get("esikDegerOrani") or item.get("oran")
                    if label:
                        lbl = str(label).strip()
                        th_parts.append(f"{lbl} (%{ratio})" if ratio else lbl)
            if th_parts:
                out["threshold"] = " + ".join(th_parts)

    strat_obj = info.get("Fonun Yatırım Amacı veya Stratejisi")
    if (
        isinstance(strat_obj, dict)
        and isinstance(strat_obj.get("value"), list)
        and strat_obj["value"]
    ):
        sv = strat_obj["value"][0]
        if isinstance(sv, dict):
            out["strategy"] = _clean_text(sv.get("fonunYatirimAmaci"), 2000)

    tr_obj = info.get("Temel Alım Satım Bilgileri")
    if isinstance(tr_obj, dict) and isinstance(tr_obj.get("value"), list) and tr_obj["value"]:
        tv0 = tr_obj["value"][0]
        if isinstance(tv0, dict):
            out["trading_hours"] = _clean_text(tv0.get("alimSatimSaatleri"), 1000)

    int_obj = info.get("Fonun Faiz İçeriği")
    if isinstance(int_obj, dict):
        out["interest_content"] = _clean_text(int_obj.get("value"), 200)

    pm_obj = info.get("Fon Portföy Yöneticileri")
    if isinstance(pm_obj, dict) and isinstance(pm_obj.get("value"), list):
        managers = []
        for m in pm_obj["value"]:
            if isinstance(m, dict) and m.get("adSoyad"):
                entry: dict[str, Any] = {
                    "name": str(m["adSoyad"]).strip(),
                    "appointed_date": m.get("goreveAtanmaTarihi"),
                    "experience_years": m.get("spTecrubesi"),
                }
                if m.get("sonYaptigiIsler"):
                    entry["recent_roles"] = _clean_text(m.get("sonYaptigiIsler"), 400)
                if m.get("sahipOlunanLisanslar"):
                    entry["licenses"] = _clean_text(m.get("sahipOlunanLisanslar"), 200)
                managers.append(entry)
        out["portfolio_managers"] = managers

    return out


def _history_to_dict(h: Any) -> dict:
    return {
        "date": h.date.isoformat(),
        "price": h.price,
        "portfolio_size": h.market_cap,
        "share_count": h.number_of_shares,
        "person_count": h.number_of_investors,
    }


_FETCH_BUDGET_SECONDS = 25.0
_FETCH_CHUNK_DAYS = 120


def _chunk_ranges(ranges: list[tuple[str, str]], days: int) -> list[tuple[str, str]]:
    """Split ISO date ranges into <= *days* pieces, newest first (recent data matters most)."""
    chunks: list[tuple[str, str]] = []
    for r_start, r_end in ranges:
        cur = date.fromisoformat(r_start)
        stop = date.fromisoformat(r_end)
        while cur <= stop:
            nxt = min(cur + timedelta(days=days - 1), stop)
            chunks.append((cur.isoformat(), nxt.isoformat()))
            cur = nxt + timedelta(days=1)
    chunks.reverse()
    return chunks


def register(mcp: FastMCP) -> None:
    cfg = settings()

    @mcp.tool(annotations=_READ_ONLY)
    def get_fund_price_history(
        fund_code: str,
        start_date: str,
        end_date: str | None = None,
        include_allocation: bool = False,
        resolution: str = "auto",
        max_points: int = 120,
    ) -> dict:
        """Bir yatırım fonunun belirli tarih aralığındaki NAV (pay değeri) geçmişini döndürür.

        Veri önce yerel DuckDB cache'inden okunur; eksik kısımlar TEFAS'tan en fazla ~25 sn
        bütçeyle çekilir. Bütçe aşılırsa eldeki veri `partial: true` ile hemen döner ve
        aynı çağrı tekrarlanınca kalan kısım tamamlanır.

        Uzun aralıklar token tasarrufu için otomatik seyreltilir (günlük → haftalık → aylık,
        dönem sonu fiyatı). `summary` bloğu (getiri, min/max, maks. düşüş, yıllık oynaklık)
        her zaman TÜM günlük veriden hesaplanır.

        ⚠️ Fon kodu bilinmiyorsa önce search_funds kullanın.
        Yanıtta error="fund_not_found" gelirse farklı kodlar tahmin etmeyin — search_funds ile doğrulayın.

        Args:
            fund_code: TEFAS fon kodu (örn. "AAK", "TI2", "GOLD").
            start_date: Başlangıç tarihi ISO formatında (YYYY-MM-DD).
            end_date: Bitiş tarihi ISO formatında. Belirtilmezse bugün kullanılır.
            include_allocation: True ise her güne ait portföy dağılımı da getirilir.
            resolution: "auto" (varsayılan; max_points'e sığacak en sık çözünürlük),
                "daily", "weekly" veya "monthly".
            max_points: Döndürülecek en fazla nokta sayısı (varsayılan 120, üst sınır 500).

        Returns:
            {fund_code, entries: [{date, price, portfolio_size, share_count, person_count}],
             summary, resolution, total_available_points, partial?}
            Fon bulunamazsa: {fund_code, entries: [], error: "fund_not_found", message: ...}
        """
        code = fund_code.strip().upper()
        end = end_date or _today()
        known_ft = db.lookup_tefas_fund_type(code)
        ft_kwargs: dict[str, Any] = {"fund_type": known_ft} if known_ft else {}

        if not include_allocation:
            missing = db.price_cache_missing_ranges(code, start_date, end, cfg.cache_ttl_price)
            if not missing:
                cached = db.price_cache_get(code, start_date, end, cfg.cache_ttl_price)
                if cached is not None:
                    logger.debug("Cache hit: price_cache %s %s–%s", code, start_date, end)
                    return shape_price_result(
                        {"fund_code": code, "entries": cached, "source": "cache"},
                        resolution=resolution,
                        max_points=max_points,
                    )

            fetched_any = False
            partial = False
            deadline = time.monotonic() + _FETCH_BUDGET_SECONDS
            for m_start, m_end in _chunk_ranges(missing, _FETCH_CHUNK_DAYS):
                if time.monotonic() >= deadline:
                    partial = True
                    break
                s_dt = to_business_day(date.fromisoformat(m_start))
                e_dt = to_business_day(date.fromisoformat(m_end))
                funds = fetch_with_fallback(code, s_dt, e_dt, **ft_kwargs)
                if code in funds and funds[code].history:
                    part_entries = [_history_to_dict(h) for h in funds[code].history]
                    db.price_cache_set(
                        code,
                        part_entries,
                        start_date=m_start,
                        end_date=m_end,
                        fund_type=known_ft,
                    )
                    fetched_any = True

            # Tam aralığı DuckDB'den oku ve kapsama kaydını güncelle
            with db.cursor() as con:
                db_rows = con.execute(
                    """
                    SELECT fund_code, date::VARCHAR, price, portfolio_size, share_count, person_count
                    FROM price_cache
                    WHERE fund_code = ? AND date BETWEEN ? AND ?
                    ORDER BY date
                    """,
                    [code, start_date, end],
                ).fetchall()

            if not db_rows and not fetched_any and not partial:
                return {
                    "fund_code": code,
                    "entries": [],
                    "error": "fund_not_found",
                    "message": f"'{code}' fon kodu bulunamadı. Fon kodunu doğrulamak için search_funds aracını kullanın — farklı kodlar tahmin etmeyin.",
                    "source": "api",
                }

            entries = [
                {
                    "fund_code": r[0],
                    "date": r[1],
                    "price": r[2],
                    "portfolio_size": r[3],
                    "share_count": r[4],
                    "person_count": r[5],
                }
                for r in db_rows
            ]
            if entries and not partial:
                db.price_cache_set(code, [], start_date=start_date, end_date=end)

            today_str = _today()
            result_entries: dict[str, Any] = {
                "fund_code": code,
                "entries": entries,
                "source": "api",
            }
            if partial:
                result_entries["partial"] = True
                result_entries["note"] = (
                    "TEFAS'tan eksik aralık henüz tamamlanamadı; eldeki yerel veri döndürüldü. "
                    "Kalan kısmı tamamlamak için aynı çağrıyı tekrarlayın."
                )
            if entries:
                latest = entries[-1]["date"]
                result_entries["latest_entry_date"] = latest
                if latest < today_str:
                    result_entries["note"] = (
                        f"Bugün ({today_str}) için fiyat henüz yayımlanmamış. "
                        f"En son kayıt {latest} tarihlidir (tatil veya erken saat)."
                    )
            return shape_price_result(result_entries, resolution=resolution, max_points=max_points)

        start_dt = to_business_day(date.fromisoformat(start_date))
        end_dt = to_business_day(date.fromisoformat(end))

        funds = fetch_with_fallback(code, start_dt, end_dt, include_allocation=True, **ft_kwargs)

        if code not in funds:
            return {
                "fund_code": code,
                "entries": [],
                "error": "fund_not_found",
                "message": f"'{code}' fon kodu bulunamadı. Fon kodunu doğrulamak için search_funds aracını kullanın — farklı kodlar tahmin etmeyin.",
                "source": "api",
            }

        fund = funds[code]
        entries = [_history_to_dict(h) for h in fund.history]
        db.price_cache_set(code, entries, start_date=start_date, end_date=end, fund_type=known_ft)
        for h in fund.history:
            if h.allocation:
                db.allocation_cache_set(
                    code,
                    h.date.isoformat(),
                    {"assets": h.allocation.assets, "asset_names": h.allocation.asset_names},
                )
        entries = [
            {
                **_history_to_dict(h),
                "allocation": {
                    "assets": h.allocation.assets,
                    "asset_names": h.allocation.asset_names,
                }
                if h.allocation
                else None,
            }
            for h in fund.history
        ]

        today_str = _today()
        result_entries = {"fund_code": code, "entries": entries, "source": "api"}
        if entries:
            latest = entries[-1]["date"]
            result_entries["latest_entry_date"] = latest
            if latest < today_str:
                result_entries["note"] = (
                    f"Bugün ({today_str}) için fiyat henüz yayımlanmamış. "
                    f"En son kayıt {latest} tarihlidir (tatil veya erken saat)."
                )
        return result_entries

    @mcp.tool(annotations=_READ_ONLY)
    def get_fund_snapshot(fund_code: str) -> dict:
        """Bir fonun anlık görünümünü döndürür: güncel fiyat, günlük getiri, portföy büyüklüğü,
        kategori sıralaması ve pazar payı.

        Veri 15 dakika boyunca cache'lenir (config ile ayarlanabilir).

        ⚠️ Fon kodu bilinmiyorsa önce search_funds kullanın.
        Yanıtta error="fund_not_found" gelirse farklı kodlar tahmin etmeyin — search_funds ile doğrulayın.

        Args:
            fund_code: TEFAS fon kodu (örn. "IPB").

        Returns:
            Fon anlık verilerini içeren sözlük.
            Fon bulunamazsa: {fund_code, error: "fund_not_found", message: ...}
        """
        code = fund_code.strip().upper()

        cached = db.snapshot_cache_get(code, cfg.cache_ttl_snapshot)
        if cached is not None:
            logger.debug("Cache hit: snapshot_cache %s", code)
            return {**cached, "source": "cache"}

        today_str = _today()
        today_dt = date.fromisoformat(today_str)

        engine = get_engine()
        try:
            overview = engine.singleflight.do(
                f"overview:{code}",
                lambda: engine.call_tefas(
                    lambda tefas: tefas.fetch_overview(code), client_cls=Tefas
                ),
            )
        except (EmptyResponseError, TefasError):
            return {
                "fund_code": code,
                "error": "fund_not_found",
                "message": f"'{code}' fon kodu TEFAS'ta bulunamadı. Fon kodunu doğrulamak için search_funds aracını kullanın — farklı kodlar tahmin etmeyin.",
                "source": "api",
            }

        # Fiyat geçmişine bak: hem price_date hem de overview fiyatı 0/None ise
        # son geçerli fiyatı bulmak için fetch_with_fallback kullan
        hist = fetch_with_fallback(code, today_dt - timedelta(days=10), today_dt)

        price_date: str | None = None
        hist_price: float | None = None
        if code in hist and hist[code].history:
            last_h = hist[code].history[-1]
            price_date = last_h.date.isoformat()
            hist_price = last_h.price if (last_h.price is not None and last_h.price > 0) else None

        # overview.price 0 ya da None ise son geçerli tarihsel fiyatı kullan
        effective_price = (
            overview.price if (overview.price is not None and overview.price > 0) else hist_price
        )

        result: dict = {
            "fund_code": code,
            "title": overview.title,
            "price": effective_price,
            "price_date": price_date,
            "daily_return_pct": overview.daily_return,
            "portfolio_size": overview.market_cap,
            "share_count": overview.shares,
            "person_count": overview.number_of_investors,
            "market_share_pct": overview.market_share,
            "category": overview.category,
            "category_rank": overview.category_rank,
            "category_fund_count": overview.category_fund_count,
        }
        if price_date and price_date < today_str:
            result["stale_data"] = True
            result["note"] = (
                f"Bugün ({today_str}) için fiyat henüz yayımlanmamış. "
                f"Gösterilen fiyat {price_date} tarihlidir (tatil veya erken saat)."
            )

        db.snapshot_cache_set(code, result)
        return {**result, "source": "api"}

    @mcp.tool(annotations=_READ_ONLY)
    def get_fund_allocation(fund_code: str, target_date: str | None = None) -> dict:
        """Bir fonun portföy dağılımını döndürür — hisse senedi, tahvil, repo, altın,
        döviz mevduatı vb. 60'tan fazla varlık sınıfı.

        Args:
            fund_code: TEFAS fon kodu.
            target_date: İstenen tarih (YYYY-MM-DD). Belirtilmezse bugün kullanılır.

        Returns:
            {fund_code, date, assets: {asset_code: pct}, asset_names: {asset_code: name}}
        """
        code = fund_code.strip().upper()
        date_str = target_date or _today()

        if target_date is None:
            latest_cached = db.allocation_cache_latest(code, cfg.cache_ttl_allocation)
            if latest_cached is not None:
                actual_dt, alloc_data = latest_cached
                logger.debug("Cache hit: allocation_cache_latest %s %s", code, actual_dt)
                return {"fund_code": code, "date": actual_dt, **alloc_data, "source": "cache"}

        cached = db.allocation_cache_get(code, date_str, cfg.cache_ttl_allocation)
        if cached is not None:
            logger.debug("Cache hit: allocation_cache %s %s", code, date_str)
            return {"fund_code": code, "date": date_str, **cached, "source": "cache"}

        target_dt = date.fromisoformat(date_str)
        # Hem TefasError hem de boş veri için son 7 güne fallback yapan tek çağrı
        funds = fetch_with_fallback(
            code,
            target_dt - timedelta(days=7),
            target_dt,
            include_allocation=True,
        )

        if code not in funds:
            return {
                "fund_code": code,
                "date": date_str,
                "assets": {},
                "asset_names": {},
                "note": "Belirtilen tarih ve önceki 7 gün için portföy dağılımı bulunamadı.",
                "source": "api",
            }

        fund = funds[code]
        # En son allocation'ı bul (history ascending sıralı → sondan başa bak)
        alloc = None
        actual_date = date_str
        for h in reversed(fund.history):
            if h.allocation:
                alloc = h.allocation
                actual_date = h.date.isoformat()
                break

        if alloc is None:
            return {
                "fund_code": code,
                "date": date_str,
                "assets": {},
                "asset_names": {},
                "note": "Belirtilen tarih ve önceki 7 gün için portföy dağılımı bulunamadı.",
                "source": "api",
            }

        data = {"assets": alloc.assets, "asset_names": alloc.asset_names}
        db.allocation_cache_set(code, actual_date, data)
        result = {"fund_code": code, "date": actual_date, **data, "source": "api"}
        if actual_date < date_str:
            result["note"] = (
                f"İstenen tarih ({date_str}) için veri yok. "
                f"Gösterilen portföy dağılımı {actual_date} tarihlidir (tatil veya erken saat)."
            )
        return result

    @mcp.tool(annotations=_READ_ONLY)
    def list_fund_types(fund_type: str = "YAT") -> dict:
        """TEFAS üst fon türlerini (şemsiye fon kategorileri) listeler.

        Args:
            fund_type: "YAT" (yatırım fonları), "EMK" (emeklilik/BES) veya "BYF" (borsa yatırım fonları).

        Returns:
            {fund_type, types: [{code, name}]}
        """
        cache_key = f"fund_types:{fund_type}"
        cached_json = db.cache_get(
            "fund_list_cache", "cache_key", cache_key, cfg.cache_ttl_fund_list
        )
        if cached_json:
            import json

            return {"fund_type": fund_type, "types": json.loads(cached_json), "source": "cache"}

        types = get_engine().call_tefas(
            lambda tefas: tefas.fetch_fund_types(fund_type),  # type: ignore[arg-type]
            client_cls=Tefas,
        )

        result = [{"code": t.code, "name": t.name} for t in types]
        db.cache_set("fund_list_cache", "cache_key", cache_key, result)
        return {"fund_type": fund_type, "types": result, "source": "api"}

    @mcp.tool(annotations=_READ_ONLY)
    def list_founders(fund_type: str = "YAT") -> dict:
        """TEFAS'ta kayıtlı kurucu kurumları listeler (portföy yönetim şirketleri).

        Args:
            fund_type: "YAT" veya "EMK".

        Returns:
            {fund_type, founders: [{code, name}]}
        """
        cache_key = f"founders:{fund_type}"
        cached_json = db.cache_get(
            "fund_list_cache", "cache_key", cache_key, cfg.cache_ttl_fund_list
        )
        if cached_json:
            import json

            return {"fund_type": fund_type, "founders": json.loads(cached_json), "source": "cache"}

        founders = get_engine().call_tefas(
            lambda tefas: tefas.fetch_founders(fund_type),  # type: ignore[arg-type]
            client_cls=Tefas,
        )

        result = [{"code": f.code, "name": f.name} for f in founders]
        db.cache_set("fund_list_cache", "cache_key", cache_key, result)
        return {"fund_type": fund_type, "founders": result, "source": "api"}

    @mcp.tool(annotations=_READ_ONLY)
    def search_funds(
        fund_type: str = "YAT",
        founder_code: str | None = None,
        umbrella_type: int | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        name_filter: str | None = None,
    ) -> dict:
        """TEFAS'taki fonları kurucu, tür, şemsiye kategorisi veya isim filtresine göre filtreler.

        Genel sorgular (kurucu, şemsiye tipi ve tarih verilmeden) yerel `fund_catalog`
        cache'inden servis edilir; tekrar aramalarda TEFAS API'sine gidilmez.

        Args:
            fund_type: "YAT", "EMK" veya "BYF".
            founder_code: Kurucu kodu (örn. "AKP"). list_founders ile bulunabilir.
            umbrella_type: Şemsiye fon tipi kodu (örn. 104 = hisse senedi fonu). list_fund_types ile bulunabilir.
            start_date: Veri başlangıç tarihi (YYYY-MM-DD). Belirtilmezse bugün.
            end_date: Veri bitiş tarihi (YYYY-MM-DD). Belirtilmezse bugün.
            name_filter: Fon adında aranacak metin (Türkçe büyük/küçük harf duyarsız). Örn. "altın", "hisse", "iş".

        Returns:
            {funds: [{fund_code, title, price, portfolio_size, date}], count, source}
        """
        ft = fund_type.strip().upper()
        is_generic = (
            founder_code is None
            and umbrella_type is None
            and start_date is None
            and end_date is None
        )

        source = "api"
        result: list[dict]
        if is_generic:
            cached = db.fund_catalog_get(ft, cfg.cache_ttl_price)
            if cached is not None:
                logger.debug("Cache hit: fund_catalog %s", ft)
                result = cached
                source = "cache"
            else:
                result = []
        else:
            result = []

        if source == "api":
            end = end_date or _today()
            start = start_date or end

            start_dt = to_business_day(date.fromisoformat(start))
            end_dt = to_business_day(date.fromisoformat(end))

            funds = fetch_with_fallback(
                None,
                start_dt,
                end_dt,
                fund_type=ft,  # type: ignore[arg-type]
                founder_code=founder_code,
                umbrella_type=umbrella_type,
            )

            result = []
            for code, fund in funds.items():
                latest = fund.latest() if fund.history else None
                result.append(
                    {
                        "fund_code": code,
                        "title": fund.title,
                        "price": latest.price if latest else None,
                        "portfolio_size": latest.market_cap if latest else None,
                        "date": latest.date.isoformat() if latest else None,
                    }
                )

            if is_generic and result:
                db.fund_catalog_upsert(ft, result)

        if name_filter:
            needle = _normalize_tr(name_filter)
            result = [f for f in result if needle in _normalize_tr(f["title"])]

        result.sort(key=lambda x: x.get("portfolio_size") or 0, reverse=True)
        return {"funds": result, "count": len(result), "source": source}

    @mcp.tool(annotations=_READ_ONLY)
    def get_fund_profile(fund_code: str, refresh: bool = False) -> dict:
        """Bir fonun profil ve KAP genel bilgilerini birleştirerek döndürür.

        TEFAS profilinden ISIN, risk değeri (1–7), alış/satış valörü ve KAP linki;
        KAP genel bilgilerinden yıllık/günlük yönetim ücreti, kurucu, yönetici,
        karşılaştırma ölçütü ve portföy yöneticileri alınarak `fund_metadata`
        tablosunda önbelleklenir.

        Args:
            fund_code: TEFAS fon kodu (örn. "AFT", "MAC", "PPN").
            refresh: True ise cache'i atlayıp yeniden çeker.
        """
        code = fund_code.strip().upper()
        if not refresh:
            cached = db.fund_metadata_get(code, cfg.cache_ttl_fund_list)
            if cached is not None:
                return {**cached, "source": "cache"}

        engine = get_engine()
        details = None
        overview = None
        try:
            details = engine.call_tefas(lambda t: t.fetch_details(code), client_cls=Tefas)
        except Exception as exc:
            logger.warning("TEFAS fetch_details failed for %s: %s", code, exc)

        try:
            overview = engine.call_tefas(lambda t: t.fetch_overview(code), client_cls=Tefas)
        except Exception as exc:
            logger.warning("TEFAS fetch_overview failed for %s: %s", code, exc)

        if details is None and overview is None:
            return {
                "fund_code": code,
                "error": "fund_not_found",
                "message": f"'{code}' fonu için TEFAS profil veya özet bilgisi alınamadı.",
                "source": "api",
            }

        title = getattr(overview, "title", None) or getattr(details, "title", None) or ""
        kap_link = getattr(details, "kap_link", None) if details is not None else None
        raw_risk = getattr(details, "risk_value", None) if details is not None else None
        try:
            risk_value = int(raw_risk) if raw_risk not in (None, "") else None
        except (TypeError, ValueError):
            risk_value = None

        kap_meta: dict[str, Any] = {
            "founder": None,
            "manager": None,
            "management_fee_annual": None,
            "management_fee_daily": None,
            "performance_fee_pct": None,
            "entry_commission_pct": None,
            "exit_commission_pct": None,
            "benchmark": None,
            "threshold": None,
            "strategy": None,
            "trading_hours": None,
            "interest_content": None,
            "portfolio_managers": [],
        }
        slug = ""
        if kap_link and "/genel/" in str(kap_link):
            slug = str(kap_link).split("/genel/", 1)[1].strip("/")
        if not slug:
            slug = db.lookup_fund_permalink(code) or ""
        if slug:
            try:
                info = engine.call_kap(
                    lambda k, _s=slug: k.fetch_fund_general_info(_s),
                    client_cls=Kap,
                )
                kap_meta = _extract_kap_metadata(info)
            except Exception as exc:
                logger.warning("KAP general info failed for %s (%s): %s", code, slug, exc)

        profile: dict[str, Any] = {
            "fund_code": code,
            "isin": getattr(details, "isin", None) if details is not None else None,
            "title": title,
            "category": getattr(overview, "category", None) if overview is not None else None,
            "is_equity_intensive": "HİSSE SENEDİ YOĞUN" in title.upper(),
            "risk_value": risk_value,
            "buy_valor": getattr(details, "buy_valor", None) if details is not None else None,
            "sell_valor": getattr(details, "sell_valor", None) if details is not None else None,
            "tefas_status": getattr(details, "tefas_status", None) if details is not None else None,
            "kap_link": kap_link,
            **kap_meta,
        }
        db.fund_metadata_set(code, profile)
        return {**profile, "source": "api"}
