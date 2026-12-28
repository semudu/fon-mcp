"""Tests for Streamable HTTP daemon, control API, stdio↔HTTP bridge, and CLI."""

from __future__ import annotations

import json
from unittest.mock import patch

import anyio
import httpx
import pytest
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client
from mcp.shared.message import SessionMessage
from starlette.testclient import TestClient

from fon_mcp import __version__, server
from fon_mcp._bridge import bridge_stdio_to_http, daemon_base_url, probe_daemon
from fon_mcp._engine import FonEngine
from fon_mcp._http import create_http_app
from fon_mcp._settings import Settings


def _make_cfg(tmp_path, **overrides) -> Settings:
    base = {
        "db_file": str(tmp_path / "daemon.duckdb"),
        "attachments_dir": str(tmp_path / "attachments"),
        "host": "127.0.0.1",
        "port": 8765,
        "tefas_min_interval_seconds": 0.0,
        "kap_min_interval_seconds": 0.0,
        "sync_enabled": True,
        "sync_fund_types": ["YAT"],
        "sync_backfill_days": 30,
        "sync_bulk_chunk_days": 10,
    }
    base.update(overrides)
    return Settings(**base)


# ---------------------------------------------------------------------------
# Control HTTP API
# ---------------------------------------------------------------------------


def test_http_control_endpoints(tmp_path) -> None:
    cfg = _make_cfg(tmp_path)
    engine = FonEngine(cfg)
    app = create_http_app(engine, start_sync=False, run_warmup=False)

    with TestClient(app, base_url="http://127.0.0.1:8765") as client:
        health = client.get("/health")
        assert health.status_code == 200
        hdata = health.json()
        assert hdata["status"] == "ok"
        assert hdata["service"] == "fon-mcp"
        assert hdata["version"] == __version__
        assert hdata["sync_running"] is False

        status = client.get("/api/status")
        assert status.status_code == 200
        assert "rate_limiters" in status.json()
        assert "sync" in status.json()

        sync_status = client.get("/api/sync/status")
        assert sync_status.status_code == 200
        assert "coverage" in sync_status.json()

        # Watchlist CRUD
        assert client.post("/api/watchlist", json={}).status_code == 400
        added = client.post(
            "/api/watchlist", json={"fund_code": "aak", "priority": 2, "notes": "Ana"}
        )
        assert added.status_code == 200
        assert added.json()["item"]["fund_code"] == "AAK"

        listed = client.get("/api/watchlist")
        assert listed.status_code == 200
        assert listed.json()["count"] == 1

        deleted = client.delete("/api/watchlist/AAK")
        assert deleted.status_code == 200
        assert deleted.json()["removed"] is True

        # Trigger sync validation & execution
        bad_sync = client.post("/api/sync/trigger", json={"mode": "invalid"})
        assert bad_sync.status_code == 400

        with patch.object(
            engine.sync, "run_once", return_value={"mode": "tail", "ok": True}
        ) as mock_run:
            trig = client.post("/api/sync/trigger", json={"mode": "tail", "background": False})
        assert trig.status_code == 200
        assert trig.json() == {"mode": "tail", "ok": True}
        mock_run.assert_called_once()


# ---------------------------------------------------------------------------
# Streamable HTTP MCP end-to-end
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_streamable_http_mcp_end_to_end(tmp_path) -> None:
    cfg = _make_cfg(tmp_path)
    engine = FonEngine(cfg)
    app = create_http_app(engine, start_sync=False, run_warmup=False)

    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with (
            httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8765") as http_client,
            streamable_http_client("http://127.0.0.1:8765/mcp", http_client=http_client) as (
                read_stream,
                write_stream,
                _get_session_id,
            ),
            ClientSession(read_stream, write_stream) as session,
        ):
            init = await session.initialize()
            assert init.serverInfo.name == "fon-mcp"

            tools_res = await session.list_tools()
            assert len(tools_res.tools) == 34

            resources_res = await session.list_resources()
            uris = {str(r.uri) for r in resources_res.resources}
            assert "fon://sync/status" in uris

            call_res = await session.call_tool("get_cache_status", {})
            assert call_res.isError is False
            payload = json.loads(call_res.content[0].text)
            assert "sync_state" in payload


# ---------------------------------------------------------------------------
# stdio ↔ Streamable HTTP bridge end-to-end
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_stdio_to_http_bridge_end_to_end(tmp_path) -> None:
    cfg = _make_cfg(tmp_path)
    engine = FonEngine(cfg)
    app = create_http_app(engine, start_sync=False, run_warmup=False)

    # In-memory stdio pair: ClientSession <-> bridge_stdio_to_http <-> Streamable HTTP app
    c2b_send, c2b_recv = anyio.create_memory_object_stream[SessionMessage | Exception](16)
    b2c_send, b2c_recv = anyio.create_memory_object_stream[SessionMessage](16)

    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with (
            httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8765") as http_client,
            anyio.create_task_group() as tg,
        ):
            tg.start_soon(
                lambda: bridge_stdio_to_http(
                    "http://127.0.0.1:8765/mcp",
                    stdio_streams=(c2b_recv, b2c_send),
                    http_client=http_client,
                )
            )
            async with ClientSession(b2c_recv, c2b_send) as session:
                await session.initialize()
                tools_res = await session.list_tools()
                assert len(tools_res.tools) == 34

                wl_res = await session.call_tool(
                    "manage_watchlist", {"action": "add", "fund_code": "aak", "priority": 2}
                )
                assert wl_res.isError is False
                wl_payload = json.loads(wl_res.content[0].text)
                assert wl_payload["item"]["fund_code"] == "AAK"

            await c2b_send.aclose()
            tg.cancel_scope.cancel()

    # Verify the write landed in the daemon's database
    engine.open()
    try:
        items = engine.sync.status()["watchlist"]
        assert [i["fund_code"] for i in items] == ["AAK"]
    finally:
        engine.close()


# ---------------------------------------------------------------------------
# Probe & CLI dispatch
# ---------------------------------------------------------------------------


def test_probe_daemon_behavior() -> None:
    assert daemon_base_url("127.0.0.1", 8765) == "http://127.0.0.1:8765"
    assert daemon_base_url("0.0.0.0", 8765) == "http://127.0.0.1:8765"
    assert daemon_base_url("::", 8765) == "http://127.0.0.1:8765"

    class _OkResp:
        status_code = 200

        def json(self):
            return {"status": "ok", "service": "fon-mcp"}

    class _WrongResp:
        status_code = 200

        def json(self):
            return {"status": "ok", "service": "other-app"}

    with patch("fon_mcp._bridge.httpx.get", return_value=_OkResp()):
        assert probe_daemon("http://127.0.0.1:8765") == {"status": "ok", "service": "fon-mcp"}

    with patch("fon_mcp._bridge.httpx.get", return_value=_WrongResp()):
        assert probe_daemon("http://127.0.0.1:8765") is None

    with patch("fon_mcp._bridge.httpx.get", side_effect=httpx.ConnectError("refused")):
        assert probe_daemon("http://127.0.0.1:8765") is None


def test_cli_status_offline_and_stdio_bridge_dispatch(capsys, test_settings) -> None:
    with patch("fon_mcp.server.probe_daemon", return_value=None):
        server.main(["status"])
    out = capsys.readouterr().out
    payload = json.loads(out)
    assert payload["daemon_running"] is False
    assert "sync" in payload

    with (
        patch("fon_mcp.server.probe_daemon", return_value={"service": "fon-mcp"}),
        patch("fon_mcp.server.run_stdio_bridge") as mock_bridge,
    ):
        server.main(["stdio"])
    mock_bridge.assert_called_once_with("http://127.0.0.1:8765/mcp")


def test_zero_host_keeps_dns_rebinding_protection_and_allows_localhost(tmp_path) -> None:
    cfg = _make_cfg(tmp_path, host="0.0.0.0", allowed_hosts=["nas.local:*"])
    engine = FonEngine(cfg)
    mcp_srv = server.create_mcp_server(engine)
    sec = mcp_srv.settings.transport_security

    assert sec is not None
    assert sec.enable_dns_rebinding_protection is True
    assert "127.0.0.1:*" in sec.allowed_hosts
    assert "localhost:*" in sec.allowed_hosts
    assert "nas.local:*" in sec.allowed_hosts

    app = create_http_app(engine, mcp_server=mcp_srv, start_sync=False, run_warmup=False)
    with TestClient(app, base_url="http://127.0.0.1:8765") as client:
        assert client.get("/health").status_code == 200
