"""Shared TEFAS fetch utilities with holiday/weekend date fallback."""

from __future__ import annotations

import logging
from datetime import date, timedelta
from typing import Any

from tefas_client import Tefas, TefasError

from fon_mcp._engine import get_engine
from fon_mcp._rate_limit import Priority

logger = logging.getLogger(__name__)

_MAX_DATE_ROLLBACK = 5  # gün (bayram tatilleri için yeterli, aşırı tekrarı önler)


def to_business_day(d: date) -> date:
    """Cumartesi/Pazar ise önceki Cuma'ya çeker."""
    while d.weekday() >= 5:  # 5=Sat, 6=Sun
        d -= timedelta(days=1)
    return d


def prev_business_day(d: date) -> date:
    """Bir önceki iş gününe geçer; haftasonu varsa doğrudan Cuma'ya atlar.

    Örnekler:
        Pazartesi → Cuma   (haftasonunu atlıyor)
        Salı      → Pazartesi
        Cuma      → Perşembe
    """
    d -= timedelta(days=1)
    return to_business_day(d)


def _last_price_is_valid(result: dict, fund_code: str) -> bool:
    """Fonun son geçmiş kaydında sıfırdan büyük geçerli bir fiyat var mı?

    Yabancı piyasaların kapalı olduğu günlerde veya bazı resmi tatillerde TEFAS
    veriyi döndürebilir ama fiyat 0 ya da None olarak gelir — bu da geçersiz sayılır.
    """
    if fund_code not in result:
        return False
    history = result[fund_code].history
    if not history:
        return False
    # history ascending sıralı → son kayıt en güncel
    last = history[-1]
    return last.price is not None and last.price > 0


def _has_any_valid_price(result: dict, fund_code: str) -> bool:
    """Fonun geçmiş kayıtlarında sıfırdan büyük en az bir geçerli fiyat var mı?"""
    if fund_code not in result:
        return False
    history = result[fund_code].history
    return any(h.price is not None and h.price > 0 for h in history)


def fetch_with_fallback(
    fund_code: str | None,
    start_dt: date,
    end_dt: date,
    *,
    priority: Priority = Priority.HIGH,
    **fetch_kwargs: Any,
) -> dict:
    """TEFAS'tan veri çeker; boş yanıt veya sıfır fiyat durumunda end_dt'yi geriye çekerek dener.

    Çok günlük aralıkta (`span_days > 10`) boş dönen bilinmeyen fonlar için 10x tam aralık
    tekrarını önler; `span_days > 5` iken son gün sıfır fiyat ama önceki günler geçerliyse
    tüm aralığı yeniden çekmek yerine mevcut geçerli geçmişi döndürür.

    Returns:
        ``tefas.fetch()`` çıktısıyla aynı yapıda dict (fund_code → Fund).
        Tüm denemeler başarısız olursa boş dict döner.
    """
    end_dt = to_business_day(end_dt)
    start_dt = to_business_day(start_dt)
    span_days = (end_dt - start_dt).days

    label = fund_code or "<all>"
    engine = get_engine()
    sorted_kw = tuple(sorted((k, repr(v)) for k, v in fetch_kwargs.items()))
    sf_key = f"tefas_fetch:{label}:{start_dt.isoformat()}:{end_dt.isoformat()}:{sorted_kw}"

    def _do_fetch() -> dict:
        cur_end = end_dt
        for attempt in range(_MAX_DATE_ROLLBACK):
            if cur_end < start_dt:
                logger.warning(
                    "No trading days found for %s in [%s, %s]",
                    label,
                    start_dt,
                    cur_end,
                )
                return {}
            try:

                def _call(tefas: Tefas, _end: date = cur_end) -> dict:
                    if fund_code is not None:
                        return tefas.fetch(
                            fund_code, start_date=start_dt, end_date=_end, **fetch_kwargs
                        )
                    return tefas.fetch(start_date=start_dt, end_date=_end, **fetch_kwargs)

                result = engine.call_tefas(_call, client_cls=Tefas, priority=priority)
            except TefasError:
                logger.warning(
                    "TEFAS error for %s on end_dt=%s (tatil/bayram olabilir), bir gün geri çekiliyor.",
                    label,
                    cur_end,
                )
                cur_end = prev_business_day(cur_end)
                continue

            # Tüm fon sorgusunda (fund_code=None): boş sonuç ve güncel tarih → tatil olabilir, geri çek
            if fund_code is None and not result:
                days_from_today = (date.today() - cur_end).days
                if days_from_today <= 5:
                    logger.warning(
                        "Bos sonuc: <all> end_dt=%s (tatil/bayram olabilir), bir gun geri cekiliyor.",
                        cur_end,
                    )
                    cur_end = prev_business_day(cur_end)
                    continue
                return result

            # Belirli bir fon sorgulandığında:
            if fund_code is not None:
                # 10+ günlük aralıkta hiç veri dönmediyse fon yok demektir — geri sarma yapma!
                if fund_code not in result and span_days > 10:
                    return {}
                if _last_price_is_valid(result, fund_code):
                    return result
                # Çok günlük aralıkta önceki günler geçerliyse tüm 1 yıllık aralığı baştan çekme
                if span_days > 5 and _has_any_valid_price(result, fund_code):
                    return result
                logger.warning(
                    "Sifir/gecersiz fiyat: %s end_dt=%s (yabanci piyasa kapali veya yayimlanmamis), "
                    "bir gun geri cekiliyor. (deneme %d/%d)",
                    fund_code,
                    cur_end,
                    attempt + 1,
                    _MAX_DATE_ROLLBACK,
                )
                cur_end = prev_business_day(cur_end)
                continue

            return result

        return {}

    return engine.singleflight.do(sf_key, _do_fetch)
