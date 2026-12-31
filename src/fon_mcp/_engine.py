"""Composable core engine owning DB lifecycle, rate limiters, and singleflight."""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, TypeVar

from kap_client import Kap
from kap_client import RateLimitError as KapRateLimitError
from tefas_client import RateLimitError as TefasRateLimitError
from tefas_client import Tefas

from fon_mcp import _db as db
from fon_mcp import _settings as settings_mod
from fon_mcp._rate_limit import Priority, PriorityRateLimiter, Singleflight
from fon_mcp._settings import Settings

if TYPE_CHECKING:
    from fon_mcp._sync import SyncEngine

logger = logging.getLogger(__name__)
T = TypeVar("T")

_DEFAULT_TEFAS_COOLDOWN = 45.0
_DEFAULT_KAP_COOLDOWN = 15.0


class FonEngine:
    """Reusable Turkish fund market intelligence engine.

    Designed to be instantiated directly by standalone ``fon-mcp`` or embedded
    in-process inside companion apps (e.g. ``fonekstra``) so both layers share
    one DuckDB connection, one rate-limiter queue, and one singleflight map.
    """

    def __init__(self, cfg: Settings | None = None) -> None:
        self.cfg = cfg or settings_mod.get()
        self.tefas_limiter = PriorityRateLimiter(
            "tefas", min_interval=self.cfg.tefas_min_interval_seconds
        )
        self.kap_limiter = PriorityRateLimiter(
            "kap", min_interval=self.cfg.kap_min_interval_seconds
        )
        self.singleflight = Singleflight()
        self._fund_oids_lock = threading.Lock()
        self._fund_oids: dict[str, dict[str, str]] = {}  # group -> {code: oid}
        self._sync: SyncEngine | None = None

    @property
    def sync(self) -> SyncEngine:
        """Lazily return the :class:`SyncEngine` bound to this engine."""
        if self._sync is None:
            from fon_mcp._sync import SyncEngine

            self._sync = SyncEngine(self)
        return self._sync

    def start_sync(self) -> bool:
        """Start background catch-up synchronization."""
        return self.sync.start()

    def stop_sync(self, timeout: float = 5.0) -> None:
        """Stop background synchronization if running."""
        if self._sync is not None:
            self._sync.stop(timeout=timeout)

    def open(self) -> None:
        """Open (and migrate if needed) the configured DuckDB warehouse."""
        db.init(self.cfg.db_file)

    def close(self) -> None:
        """Stop background sync and close the underlying DuckDB connection."""
        self.stop_sync()
        db.close()

    def tefas_kwargs(
        self,
        priority: Priority = Priority.HIGH,
        *,
        timeout: float = 30.0,
        stop_event: threading.Event | None = None,
    ) -> dict[str, Any]:
        """Return daemon-safe kwargs for constructing ``tefas_client.Tefas``."""

        def _before_request() -> None:
            if not self.tefas_limiter.acquire(priority, stop_event=stop_event):
                raise RuntimeError("TEFAS rate limiter acquisition cancelled")

        return {
            "timeout": timeout,
            "max_retries": 1,
            "sleep_on_rate_limit": False,
            "before_request": _before_request,
            "jitter": (0.0, 0.0),
        }

    def kap_kwargs(
        self,
        priority: Priority = Priority.HIGH,
        *,
        timeout: float = 30.0,
        stop_event: threading.Event | None = None,
    ) -> dict[str, Any]:
        """Return daemon-safe kwargs for constructing ``kap_client.Kap``."""

        def _before_request() -> None:
            if not self.kap_limiter.acquire(priority, stop_event=stop_event):
                raise RuntimeError("KAP rate limiter acquisition cancelled")

        return {
            "timeout": timeout,
            "max_retries": 1,
            "sleep_on_rate_limit": False,
            "before_request": _before_request,
            "jitter": (0.0, 0.0),
        }

    def call_tefas(
        self,
        fn: Callable[[Any], T],
        *,
        client_cls: Any = Tefas,
        priority: Priority = Priority.HIGH,
        timeout: float = 30.0,
        stop_event: threading.Event | None = None,
        max_rate_limit_retries: int = 1,
    ) -> T:
        """Execute *fn(client)* through the priority TEFAS rate limiter."""
        attempts = (max_rate_limit_retries + 1) if priority == Priority.HIGH else 1
        for attempt in range(attempts):
            kwargs = self.tefas_kwargs(priority, timeout=timeout, stop_event=stop_event)
            try:
                with client_cls(**kwargs) as client:
                    return fn(client)
            except TefasRateLimitError as exc:
                delay = exc.retry_after if exc.retry_after is not None else _DEFAULT_TEFAS_COOLDOWN
                logger.warning("TEFAS 429 received; applying %.1fs shared cooldown", delay)
                self.tefas_limiter.cooldown(delay)
                if attempt + 1 >= attempts:
                    raise
        raise RuntimeError("Unreachable TEFAS retry state")

    def call_kap(
        self,
        fn: Callable[[Any], T],
        *,
        client_cls: Any = Kap,
        priority: Priority = Priority.HIGH,
        timeout: float = 30.0,
        stop_event: threading.Event | None = None,
        max_rate_limit_retries: int = 1,
    ) -> T:
        """Execute *fn(client)* through the priority KAP rate limiter."""
        attempts = (max_rate_limit_retries + 1) if priority == Priority.HIGH else 1
        for attempt in range(attempts):
            kwargs = self.kap_kwargs(priority, timeout=timeout, stop_event=stop_event)
            try:
                with client_cls(**kwargs) as client:
                    return fn(client)
            except KapRateLimitError as exc:
                delay = exc.retry_after if exc.retry_after is not None else _DEFAULT_KAP_COOLDOWN
                logger.warning("KAP 429 received; applying %.1fs shared cooldown", delay)
                self.kap_limiter.cooldown(delay)
                if attempt + 1 >= attempts:
                    raise
        raise RuntimeError("Unreachable KAP retry state")

    def resolve_fund_oid(
        self,
        fund_code: str,
        fund_group: str,
        *,
        client_cls: Any = Kap,
        priority: Priority = Priority.HIGH,
        stop_event: threading.Event | None = None,
    ) -> str | None:
        """Return the KAP OID of *fund_code*, or ``None`` if it cannot be determined.

        The persisted fund list is checked first. On a miss the list of
        *fund_group* is fetched once and kept for the lifetime of this engine.
        Rate-limit errors propagate; other failures return ``None`` so callers
        can fall back to the group-wide query.
        """
        code = fund_code.strip().upper()
        oid = db.lookup_fund_oid(code)
        if oid:
            return oid

        group = fund_group.strip().upper()
        with self._fund_oids_lock:
            oids = self._fund_oids.get(group)
        if oids is None:
            try:
                funds = self.call_kap(
                    lambda k: k.fetch_funds(group),
                    client_cls=client_cls,
                    priority=priority,
                    stop_event=stop_event,
                )
                oids = {f.code.strip().upper(): f.oid for f in funds if f.oid}
            except KapRateLimitError:
                raise
            except Exception as exc:
                logger.warning("KAP fund list fetch failed (%s): %s", group, exc)
                return None
            with self._fund_oids_lock:
                self._fund_oids[group] = oids
        return oids.get(code)

    def status(self) -> dict[str, Any]:
        """Return operational status for DB, rate limiters, singleflight, and sync."""
        return {
            "db": db.cache_status(),
            "rate_limiters": {
                "tefas": self.tefas_limiter.status(),
                "kap": self.kap_limiter.status(),
            },
            "singleflight_in_flight": self.singleflight.in_flight_count(),
            "sync_state": db.sync_state_list(),
            "watchlist_count": len(db.watchlist_list()),
            "sync": self.sync.status(),
        }


_engine_lock = threading.Lock()
_default_engine: FonEngine | None = None


def get_engine() -> FonEngine:
    """Return the process-default :class:`FonEngine`, creating it lazily."""
    global _default_engine
    with _engine_lock:
        if _default_engine is None:
            _default_engine = FonEngine(settings_mod.get())
        return _default_engine


def set_engine(engine: FonEngine | None) -> None:
    """Override the process-default engine (for embedding apps or tests)."""
    global _default_engine
    with _engine_lock:
        _default_engine = engine


def reset_engine() -> None:
    """Clear the process-default engine so it is recreated on next access."""
    set_engine(None)
