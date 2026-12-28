"""Streamable HTTP ASGI server & localhost control API for fon-mcp daemon."""

from __future__ import annotations

import json
import logging
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import anyio
from mcp.server.fastmcp import FastMCP
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse

from fon_mcp import __version__, warmup
from fon_mcp import _db as db
from fon_mcp._engine import FonEngine, get_engine, set_engine

logger = logging.getLogger(__name__)

_VALID_SYNC_MODES = frozenset({"tail", "watchlist", "backfill", "all"})


async def _read_json_body(request: Request) -> tuple[dict[str, Any] | None, bool]:
    """Read optional JSON object body. Returns ``(payload, was_empty)`` or ``(None, False)`` on error."""
    raw = await request.body()
    if not raw.strip():
        return {}, True
    try:
        parsed = json.loads(raw)
    except Exception:
        return None, False
    if not isinstance(parsed, dict):
        return None, False
    return parsed, False


def create_http_app(
    engine: FonEngine | None = None,
    *,
    mcp_server: FastMCP | None = None,
    start_sync: bool = True,
    run_warmup: bool = True,
) -> Starlette:
    """Create the Starlette ASGI app exposing ``/mcp``, ``/health``, and ``/api/*``."""
    from fon_mcp.server import create_mcp_server

    eng = engine or get_engine()
    if engine is not None:
        set_engine(eng)

    target_mcp = mcp_server or create_mcp_server(eng)
    started_at = time.monotonic()

    @target_mcp.custom_route("/health", methods=["GET"])
    async def health(_request: Request) -> JSONResponse:
        return JSONResponse(
            {
                "status": "ok",
                "service": "fon-mcp",
                "version": __version__,
                "uptime_seconds": round(time.monotonic() - started_at, 1),
                "db_file": eng.cfg.db_file,
                "sync_running": eng.sync.is_running(),
                "rate_limiters": {
                    "tefas": eng.tefas_limiter.status(),
                    "kap": eng.kap_limiter.status(),
                },
            }
        )

    @target_mcp.custom_route("/api/status", methods=["GET"])
    async def api_status(_request: Request) -> JSONResponse:
        return JSONResponse(await anyio.to_thread.run_sync(eng.status))

    @target_mcp.custom_route("/api/sync/status", methods=["GET"])
    async def api_sync_status(_request: Request) -> JSONResponse:
        return JSONResponse(await anyio.to_thread.run_sync(eng.sync.status))

    @target_mcp.custom_route("/api/sync/trigger", methods=["POST"])
    async def api_sync_trigger(request: Request) -> JSONResponse:
        body, was_empty = await _read_json_body(request)
        if body is None:
            return JSONResponse({"error": "Invalid JSON object body"}, status_code=400)

        mode = str(body.get("mode", "tail")).strip().lower()
        if mode not in _VALID_SYNC_MODES:
            return JSONResponse(
                {"error": f"Invalid mode {mode!r}; expected one of {sorted(_VALID_SYNC_MODES)}"},
                status_code=400,
            )

        raw_fund = body.get("fund_code")
        fund_code = str(raw_fund).strip().upper() if raw_fund else None
        background = True if was_empty else bool(body.get("background", False))

        if background and fund_code is None:
            started = eng.sync.start()
            if not started:
                eng.sync.wake()
            return JSONResponse(
                {
                    "triggered": True,
                    "background": True,
                    "mode": mode,
                    "running": eng.sync.is_running(),
                }
            )

        max_chunks = 1 if mode in {"backfill", "all"} else None
        result = await anyio.to_thread.run_sync(
            lambda: eng.sync.run_once(
                mode=mode,
                fund_code=fund_code,
                max_backfill_chunks=max_chunks,
            )
        )
        return JSONResponse(result)

    @target_mcp.custom_route("/api/watchlist", methods=["GET"])
    async def api_watchlist_list(_request: Request) -> JSONResponse:
        items = await anyio.to_thread.run_sync(db.watchlist_list)
        return JSONResponse({"watchlist": items, "count": len(items)})

    @target_mcp.custom_route("/api/watchlist", methods=["POST"])
    async def api_watchlist_add(request: Request) -> JSONResponse:
        body, _ = await _read_json_body(request)
        if body is None:
            return JSONResponse({"error": "Invalid JSON object body"}, status_code=400)

        raw_code = str(body.get("fund_code") or "").strip().upper()
        if not raw_code:
            return JSONResponse({"error": "fund_code is required"}, status_code=400)

        priority = int(body.get("priority", 1))
        notes = str(body.get("notes", ""))

        def _add() -> tuple[dict[str, Any], int]:
            item = db.watchlist_add(raw_code, priority=priority, notes=notes)
            return item, len(db.watchlist_list())

        item, count = await anyio.to_thread.run_sync(_add)
        if eng.sync.is_running():
            eng.sync.wake()
        return JSONResponse({"item": item, "count": count})

    @target_mcp.custom_route("/api/watchlist/{fund_code}", methods=["DELETE"])
    async def api_watchlist_remove(request: Request) -> JSONResponse:
        code = str(request.path_params["fund_code"]).strip().upper()

        def _remove() -> tuple[bool, int]:
            removed = db.watchlist_remove(code)
            return removed, len(db.watchlist_list())

        removed, count = await anyio.to_thread.run_sync(_remove)
        return JSONResponse(
            {
                "fund_code": code,
                "removed": removed,
                "count": count,
            }
        )

    app = target_mcp.streamable_http_app()

    @asynccontextmanager
    async def _lifespan(_app: Starlette) -> AsyncIterator[None]:
        eng.open()
        try:
            if run_warmup:
                warmup.run_in_background(eng.cfg)
            if start_sync:
                eng.start_sync()
            async with target_mcp.session_manager.run():
                yield
        finally:
            eng.close()

    app.router.lifespan_context = _lifespan
    return app
