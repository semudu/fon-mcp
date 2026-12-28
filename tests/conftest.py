"""Shared pytest fixtures for fon-mcp unit tests."""

from __future__ import annotations

import kap_client._client as _kap_client_module
import pytest
import tefas_client._client as _tefas_client_module

from fon_mcp import _db as db
from fon_mcp._engine import reset_engine
from fon_mcp._settings import Settings

# ---------------------------------------------------------------------------
# Minimal mock for FastMCP — captures registered tools as plain callables
# ---------------------------------------------------------------------------


class MockMCP:
    """Captures @mcp.tool(), @mcp.prompt(), and @mcp.resource() decorated functions."""

    def __init__(self):
        self.tools: dict = {}
        self.annotations: dict = {}
        self.resources: dict = {}

    def tool(self, *args, **kwargs):
        def decorator(fn):
            name = kwargs.get("name") or fn.__name__
            self.tools[name] = fn
            self.annotations[name] = kwargs.get("annotations")
            return fn

        return decorator

    def prompt(self, *args, **kwargs):
        def decorator(fn):
            return fn

        return decorator

    def resource(self, uri: str, *args, **kwargs):
        def decorator(fn):
            self.resources[uri] = fn
            return fn

        return decorator


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    """Patch time.sleep in both HTTP clients to a no-op so jitter/back-offs are instant."""
    _noop_time = type("_T", (), {"sleep": staticmethod(lambda s: None)})()
    monkeypatch.setattr(_tefas_client_module, "time", _noop_time)
    monkeypatch.setattr(_kap_client_module, "time", _noop_time)


@pytest.fixture(autouse=True)
def isolated_db(tmp_path):
    """Each test gets a fresh DuckDB in a temp directory."""
    db_file = str(tmp_path / "test.duckdb")
    db.init(db_file)
    yield
    db.close()


@pytest.fixture(autouse=True)
def reset_engine_fixture() -> object:
    """Ensure every test gets a fresh FonEngine bound to its Settings."""
    reset_engine()
    yield
    reset_engine()


@pytest.fixture
def test_settings(tmp_path, monkeypatch):
    """Provide a Settings instance with fast TTLs pointing to tmp_path."""
    cfg = Settings(
        db_file=str(tmp_path / "test.duckdb"),
        attachments_dir=str(tmp_path / "attachments"),
        tefas_min_interval_seconds=0.0,
        kap_min_interval_seconds=0.0,
        risk_free_rate=0.40,
        cache_ttl_price=3600,
        cache_ttl_snapshot=900,
        cache_ttl_fund_list=3600,
        cache_ttl_disclosure=3600,
        cache_ttl_disclosure_detail=3600,
        cache_ttl_document=3600,
        cache_ttl_allocation=3600,
        cache_ttl_metrics=3600,
    )
    monkeypatch.setattr("fon_mcp._settings._settings", cfg)
    reset_engine()
    return cfg


@pytest.fixture
def mcp(test_settings):
    """Return a MockMCP that captures registered tools."""
    return MockMCP()
