"""Transparent stdio ↔ Streamable HTTP bridge for reusing a running fon-mcp daemon."""

from __future__ import annotations

import contextlib
import logging
from typing import Any

import anyio
import httpx
from mcp.client.streamable_http import streamable_http_client
from mcp.server.stdio import stdio_server

logger = logging.getLogger(__name__)


def daemon_base_url(host: str, port: int) -> str:
    """Return the base HTTP URL for a local ``fon-mcp serve`` daemon."""
    connect_host = "127.0.0.1" if host in {"0.0.0.0", "::", ""} else host
    return f"http://{connect_host}:{port}"


def probe_daemon(base_url: str, *, timeout: float = 0.5) -> dict[str, Any] | None:
    """Return daemon ``/health`` JSON if a ``fon-mcp`` daemon is reachable, else ``None``."""
    url = f"{base_url.rstrip('/')}/health"
    try:
        resp = httpx.get(url, timeout=timeout)
        if resp.status_code != 200:
            return None
        data = resp.json()
        if isinstance(data, dict) and data.get("service") == "fon-mcp":
            return data
        return None
    except Exception:
        return None


async def bridge_stdio_to_http(
    mcp_url: str,
    *,
    stdio_streams: tuple[Any, Any] | None = None,
    http_client: httpx.AsyncClient | None = None,
) -> None:
    """Bidirectionally proxy MCP ``SessionMessage`` objects between stdio and Streamable HTTP."""
    async with contextlib.AsyncExitStack() as stack:
        http_read, http_write, _get_session_id = await stack.enter_async_context(
            streamable_http_client(mcp_url, http_client=http_client)
        )
        if stdio_streams is None:
            stdio_read, stdio_write = await stack.enter_async_context(stdio_server())
        else:
            stdio_read, stdio_write = stdio_streams

        async with anyio.create_task_group() as tg:

            async def _stdio_to_http() -> None:
                try:
                    async for message in stdio_read:
                        if isinstance(message, Exception):
                            logger.warning("stdio bridge received error message: %s", message)
                            continue
                        await http_write.send(message)
                finally:
                    tg.cancel_scope.cancel()

            async def _http_to_stdio() -> None:
                try:
                    async for message in http_read:
                        if isinstance(message, Exception):
                            logger.warning("HTTP bridge received error message: %s", message)
                            continue
                        await stdio_write.send(message)
                finally:
                    tg.cancel_scope.cancel()

            tg.start_soon(_stdio_to_http)
            tg.start_soon(_http_to_stdio)


def run_stdio_bridge(mcp_url: str) -> None:
    """Run the stdio ↔ Streamable HTTP bridge until stdin/stream closes."""
    anyio.run(bridge_stdio_to_http, mcp_url)
