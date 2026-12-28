"""fon-mcp: Local Turkish fund market intelligence server & MCP."""

__version__ = "0.3.0"

from fon_mcp._bridge import daemon_base_url, probe_daemon, run_stdio_bridge
from fon_mcp._engine import FonEngine, get_engine, reset_engine, set_engine
from fon_mcp._http import create_http_app
from fon_mcp._rate_limit import Priority, PriorityRateLimiter, Singleflight
from fon_mcp._sync import SyncEngine
from fon_mcp.server import create_mcp_server

__all__ = [
    "__version__",
    "FonEngine",
    "Priority",
    "PriorityRateLimiter",
    "Singleflight",
    "SyncEngine",
    "create_http_app",
    "create_mcp_server",
    "daemon_base_url",
    "get_engine",
    "probe_daemon",
    "reset_engine",
    "run_stdio_bridge",
    "set_engine",
]
