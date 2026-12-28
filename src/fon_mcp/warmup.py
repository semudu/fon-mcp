"""Startup cache warmup — statik lookup verilerini önceden çeker.

Sunucu başlarken çağrılır.  Herhangi bir hata sunucuyu durdurmaz; sadece
loglara yazılır.  Cache TTL dolmadıkça aynı veri tekrar çekilmez.
"""

from __future__ import annotations

import logging
import threading

from kap_client import Kap
from tefas_client import Tefas

from fon_mcp import _db as db
from fon_mcp._engine import get_engine
from fon_mcp._rate_limit import Priority

logger = logging.getLogger(__name__)

# TEFAS lookup parametreleri
_TEFAS_FUND_TYPES = ["YAT", "EMK", "BYF"]
_TEFAS_FOUNDER_TYPES = ["YAT", "EMK"]

# KAP fon grupları
_KAP_FUND_GROUPS = ["BYF", "YF", "EYF", "OKS", "YYF"]

# Startup thread'i ile ilk KAP tool çağrısının aynı anda API'ye gitmesini önler
_kap_warmup_lock = threading.Lock()


def run(cfg) -> None:
    """Tüm statik lookup verilerini cache'e yükler.

    Zaten taze cache varsa o grubu atlar.
    """
    logger.info("Cache warmup başlıyor…")
    _warmup_tefas_fund_types(cfg)
    _warmup_tefas_founders(cfg)
    _warmup_kap_fund_groups(cfg)
    logger.info("Cache warmup tamamlandı.")


def run_in_background(cfg) -> threading.Thread:
    """Cache warmup'ı arka plan daemon thread'inde başlatır.

    MCP `initialize` el sıkışmasının ağ istekleri nedeniyle bloklanmasını önler.
    """

    def _target() -> None:
        try:
            run(cfg)
        except Exception:
            logger.warning(
                "Arka plan cache warmup tamamlanamadı; sunucu çalışmaya devam ediyor.",
                exc_info=True,
            )

    t = threading.Thread(target=_target, daemon=True, name="cache-warmup")
    t.start()
    return t


# ---------------------------------------------------------------------------
# TEFAS
# ---------------------------------------------------------------------------


def _warmup_tefas_fund_types(cfg) -> None:
    needs = [
        ft
        for ft in _TEFAS_FUND_TYPES
        if db.cache_get("fund_list_cache", "cache_key", f"fund_types:{ft}", cfg.cache_ttl_fund_list)
        is None
    ]
    if not needs:
        return
    logger.info("TEFAS fon türleri çekiliyor: %s", needs)
    engine = get_engine()
    for ft in needs:
        try:
            types = engine.call_tefas(
                lambda tefas, _ft=ft: tefas.fetch_fund_types(_ft),  # type: ignore[arg-type]
                client_cls=Tefas,
                priority=Priority.LOW,
            )
            result = [{"code": t.code, "name": t.name} for t in types]
            db.cache_set("fund_list_cache", "cache_key", f"fund_types:{ft}", result)
            logger.info("TEFAS fon türleri (%s): %d tür cache'e yazıldı", ft, len(result))
        except Exception:
            logger.warning("TEFAS fon türleri çekilemedi (%s)", ft, exc_info=True)


def _warmup_tefas_founders(cfg) -> None:
    needs = [
        ft
        for ft in _TEFAS_FOUNDER_TYPES
        if db.cache_get("fund_list_cache", "cache_key", f"founders:{ft}", cfg.cache_ttl_fund_list)
        is None
    ]
    if not needs:
        return
    logger.info("TEFAS kurucular çekiliyor: %s", needs)
    engine = get_engine()
    for ft in needs:
        try:
            founders = engine.call_tefas(
                lambda tefas, _ft=ft: tefas.fetch_founders(_ft),  # type: ignore[arg-type]
                client_cls=Tefas,
                priority=Priority.LOW,
            )
            result = [{"code": f.code, "name": f.name} for f in founders]
            db.cache_set("fund_list_cache", "cache_key", f"founders:{ft}", result)
            logger.info("TEFAS kurucular (%s): %d kurucu cache'e yazıldı", ft, len(result))
        except Exception:
            logger.warning("TEFAS kurucular çekilemedi (%s)", ft, exc_info=True)


# ---------------------------------------------------------------------------
# KAP
# ---------------------------------------------------------------------------


def _warmup_kap_fund_groups(cfg) -> None:
    with _kap_warmup_lock:
        needs = [
            grp
            for grp in _KAP_FUND_GROUPS
            if db.cache_get(
                "fund_list_cache", "cache_key", f"kap_funds:{grp}:active", cfg.cache_ttl_fund_list
            )
            is None
        ]
        if not needs:
            return
        logger.info("KAP fon listeleri çekiliyor: %s", needs)
        engine = get_engine()
        for grp in needs:
            try:
                funds = engine.call_kap(
                    lambda kap, _grp=grp: kap.fetch_funds(_grp, include_liquidated=False),
                    client_cls=Kap,
                    priority=Priority.LOW,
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
                db.cache_set("fund_list_cache", "cache_key", f"kap_funds:{grp}:active", result)
                logger.info("KAP %s: %d fon cache'e yazıldı", grp, len(result))
            except Exception:
                logger.warning("KAP fon listesi çekilemedi (%s)", grp, exc_info=True)
