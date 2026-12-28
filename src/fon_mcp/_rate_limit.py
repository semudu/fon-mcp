"""Priority-aware rate limiting and singleflight request coalescing."""

from __future__ import annotations

import heapq
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import IntEnum
from typing import Any, TypeVar

T = TypeVar("T")


class Priority(IntEnum):
    """Scheduling priority for upstream API requests."""

    HIGH = 0  # Live interactive MCP tool calls
    LOW = 1  # Background sync / backfill jobs


@dataclass
class _Waiter:
    priority: int
    seq: int
    cancelled: bool = False


class PriorityRateLimiter:
    """Thread-safe priority rate limiter with shared cooldown support.

    ``HIGH`` priority waiters always run before queued ``LOW`` waiters.
    When an upstream HTTP 429 occurs, callers invoke :meth:`cooldown` so both
    interactive and background callers pause together for the requested window.
    """

    def __init__(
        self,
        name: str,
        *,
        min_interval: float = 0.0,
        clock: Callable[[], float] | None = None,
    ) -> None:
        if min_interval < 0:
            raise ValueError("min_interval must be >= 0")
        self.name = name
        self._min_interval = float(min_interval)
        self._clock = clock or time.monotonic

        self._cond = threading.Condition()
        self._queue: list[tuple[int, int, _Waiter]] = []
        self._seq = 0
        self._next_allowed_at = 0.0
        self._cooldown_until = 0.0
        self._total_requests = 0
        self._total_rate_limits = 0

    def _prune_head(self) -> None:
        while self._queue and self._queue[0][2].cancelled:
            heapq.heappop(self._queue)

    def acquire(
        self,
        priority: Priority = Priority.HIGH,
        *,
        stop_event: threading.Event | None = None,
        timeout: float | None = None,
    ) -> bool:
        """Block until a request slot is granted, cancelled, or timed out.

        Returns ``True`` when the caller is cleared to issue one request, or
        ``False`` if *stop_event* fired or *timeout* elapsed before granting.
        """
        wall_deadline = (time.monotonic() + timeout) if timeout is not None else None

        with self._cond:
            if stop_event is not None and stop_event.is_set():
                return False

            waiter = _Waiter(priority=int(priority), seq=self._seq)
            self._seq += 1
            heapq.heappush(self._queue, (waiter.priority, waiter.seq, waiter))

            while True:
                if stop_event is not None and stop_event.is_set():
                    waiter.cancelled = True
                    self._prune_head()
                    self._cond.notify_all()
                    return False

                wall_now = time.monotonic()
                if wall_deadline is not None and wall_now >= wall_deadline:
                    waiter.cancelled = True
                    self._prune_head()
                    self._cond.notify_all()
                    return False

                now = self._clock()
                self._prune_head()
                is_head = bool(self._queue and self._queue[0][2] is waiter)
                ready_at = max(self._next_allowed_at, self._cooldown_until)

                if is_head and now >= ready_at:
                    heapq.heappop(self._queue)
                    self._next_allowed_at = now + self._min_interval
                    self._total_requests += 1
                    self._cond.notify_all()
                    return True

                wait_s: float | None = None
                if is_head:
                    wait_s = max(0.0, ready_at - now)
                if wall_deadline is not None:
                    rem = max(0.0, wall_deadline - wall_now)
                    wait_s = rem if wait_s is None else min(wait_s, rem)
                if stop_event is not None:
                    wait_s = 0.2 if wait_s is None else min(wait_s, 0.2)

                self._cond.wait(timeout=wait_s)

    def cooldown(self, seconds: float) -> None:
        """Pause all queued and future requests for at least *seconds*."""
        delay = max(0.0, float(seconds))
        with self._cond:
            target = self._clock() + delay
            if target > self._cooldown_until:
                self._cooldown_until = target
            self._total_rate_limits += 1
            self._cond.notify_all()

    def has_high_priority_waiters(self) -> bool:
        """Return ``True`` if any non-cancelled ``HIGH`` priority waiter is queued."""
        with self._cond:
            return any(
                not w.cancelled and w.priority == int(Priority.HIGH) for _, _, w in self._queue
            )

    def status(self) -> dict[str, Any]:
        """Return a snapshot of limiter counters and active waits."""
        with self._cond:
            now = self._clock()
            cooldown_rem = max(0.0, self._cooldown_until - now)
            waiting_high = sum(
                1 for _, _, w in self._queue if not w.cancelled and w.priority == int(Priority.HIGH)
            )
            waiting_low = sum(
                1 for _, _, w in self._queue if not w.cancelled and w.priority == int(Priority.LOW)
            )
            return {
                "name": self.name,
                "min_interval": self._min_interval,
                "cooldown_remaining_s": round(cooldown_rem, 2),
                "waiting_high": waiting_high,
                "waiting_low": waiting_low,
                "total_requests": self._total_requests,
                "total_rate_limits": self._total_rate_limits,
            }


@dataclass
class _FlightCall:
    event: threading.Event = field(default_factory=threading.Event)
    result: Any = None
    error: BaseException | None = None


class Singleflight:
    """Coalesce concurrent calls sharing the same string key into one execution."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._calls: dict[str, _FlightCall] = {}

    def do(self, key: str, fn: Callable[[], T]) -> T:
        """Execute *fn* once for concurrent callers with the same *key*."""
        with self._lock:
            existing = self._calls.get(key)
            if existing is None:
                call = _FlightCall()
                self._calls[key] = call
                leader = True
            else:
                call = existing
                leader = False

        if not leader:
            call.event.wait()
            if call.error is not None:
                raise call.error
            return call.result  # type: ignore[no-any-return]

        try:
            call.result = fn()
            return call.result  # type: ignore[no-any-return]
        except BaseException as exc:
            call.error = exc
            raise
        finally:
            with self._lock:
                self._calls.pop(key, None)
            call.event.set()

    def in_flight_count(self) -> int:
        with self._lock:
            return len(self._calls)
