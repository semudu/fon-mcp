# fon-mcp

**🇬🇧 English** | [🇹🇷 Türkçe](README.tr.md)

[![PyPI - Version](https://img.shields.io/pypi/v/fon-mcp.svg)](https://pypi.org/project/fon-mcp/)
[![PyPI - Python Version](https://img.shields.io/pypi/pyversions/fon-mcp.svg)](https://pypi.org/project/fon-mcp/)
[![License](https://img.shields.io/github/license/semudu/fon-mcp.svg)](LICENSE)
[![CI](https://github.com/semudu/fon-mcp/actions/workflows/ci.yml/badge.svg)](https://github.com/semudu/fon-mcp/actions/workflows/ci.yml)
[![Container](https://img.shields.io/badge/ghcr.io-semudu%2Ffon--mcp-blue?logo=docker)](https://github.com/semudu/fon-mcp/pkgs/container/fon-mcp)

**fon-mcp** is a local-first **Turkish investment fund market intelligence server & MCP** combining [TEFAS](https://www.tefas.gov.tr) (mutual funds, BEFAS pension funds, ETFs) and [KAP](https://www.kap.org.tr) (official disclosures & PDF reports) with a persistent DuckDB warehouse (`market.duckdb`).

It exposes **34 MCP tools**, **4 MCP resources**, **4 workflow prompts**, a **Streamable HTTP daemon** (`fon-mcp serve`), an automatic **`stdio ↔ HTTP` bridge**, portable ZSTD Parquet warehouse `export`/`import`, and a composable Python library API (`FonEngine`) for embedding into custom agents or companion apps.

---

## ✨ Highlights

- **🏠 Local-first DuckDB warehouse (`market.duckdb`)** — stores TEFAS/BEFAS prices, bulk allocations, fund catalog, KAP disclosures, and page-indexed PDF documents locally for millisecond SQL analytics
- **🔄 Sleep-resilient Catch-Up `SyncEngine`** — derives missing ranges from `sync_state` (tail prices + latest bulk allocations → watched funds deep history → `LOW`-priority 1-year backfill); yields immediately to live user queries
- **🚦 `PriorityRateLimiter` + `Singleflight`** — `HIGH`-priority interactive MCP calls jump ahead of background sync; concurrent duplicate queries coalesce into one upstream request
- **🌐 Streamable HTTP daemon + automatic `stdio` bridge** — run `fon-mcp serve` (or Docker/Podman) once on `127.0.0.1:8765`; multiple Claude/Cursor/IDE chats share one DB connection with zero Windows file-lock conflicts
- **📄 Table-preserving KAP PDF indexing** — coordinate-based extraction with ` | ` columns, `outline` navigation, `read_document_pages`, `search_document`, and weekly/monthly `report_index` comparison
- **📊 Quantitative analytics** — 1M/3M/6M/YTD/1Y summaries, CAGR, Sharpe, Sortino, Calmar, drawdown recovery, benchmark Beta/Alpha/capture, portfolio risk contribution, and investor flow rankings
- **🧩 Embeddable Python library** — import `FonEngine`, `create_mcp_server`, and `create_http_app` directly in-process

---

## 📦 Installation & Running

### Option 1 — Docker / Podman (Recommended for always-on local daemon)

Multi-arch image (`linux/amd64` + `linux/arm64`) published to GitHub Container Registry:

```bash
# Podman or Docker (loopback-only on 127.0.0.1:8765)
podman run -d --name fon-mcp --restart unless-stopped \
  -p 127.0.0.1:8765:8765 \
  -v fon_mcp_data:/data \
  ghcr.io/semudu/fon-mcp:latest
```

Or with Compose from source:

```bash
git clone https://github.com/semudu/fon-mcp
cd fon-mcp
podman compose up -d --build   # or: docker compose up -d --build
```

Check health & sync progress:

```bash
curl http://127.0.0.1:8765/health
podman exec fon-mcp uv run --no-sync fon-mcp status
podman exec fon-mcp uv run --no-sync fon-mcp sync --mode tail
```

> **Note (WAF / IP policy):** TEFAS and KAP may block cloud datacenter IPs (AWS, Hetzner, GCP, etc.) with `403`/`503`. Run the container on your personal computer, home server, or NAS rather than a cloud VPS. For home LAN hostnames, set `FON_MCP_ALLOWED_HOSTS='["nas.local:*"]'`.

---

### Option 2 — `uvx` / `uv tool` / `pipx` (No Docker required)

```bash
# Zero-install stdio (auto-bridges to running daemon if 127.0.0.1:8765 is up)
uvx fon-mcp

# Persistent local installation
uv tool install fon-mcp   # or: pipx install fon-mcp

# Start local Streamable HTTP daemon + background sync
fon-mcp serve

# Inspect status or trigger sync
fon-mcp status
fon-mcp sync --mode tail
fon-mcp sync --fund AAK
```

---

### Option 3 — Embed as a Python Library

```python
from fon_mcp import FonEngine, create_http_app, create_mcp_server

engine = FonEngine()
mcp_server = create_mcp_server(engine)

# Register your own domain/portfolio MCP tools on the same FastMCP instance
@mcp_server.tool()
def my_custom_tool() -> dict:
    return {"status": "ok"}

app = create_http_app(engine, mcp_server=mcp_server)
```

---

## 🔌 MCP Client Configuration

### Streamable HTTP (Claude Desktop / Cursor / Antigravity / custom agents)

```json
{
  "mcpServers": {
    "fon-mcp": {
      "url": "http://127.0.0.1:8765/mcp"
    }
  }
}
```

### `stdio` Clients (Automatic Daemon Bridge)

```json
{
  "mcpServers": {
    "fon-mcp": {
      "command": "uvx",
      "args": ["fon-mcp"]
    }
  }
}
```

When `fon-mcp serve` (or the Podman/Docker container) is running on `127.0.0.1:8765`, `fon-mcp` automatically acts as a transparent `stdio ↔ Streamable HTTP` bridge; if no daemon is running, it falls back cleanly to standalone mode (`--standalone` forces standalone).

---

## 🛠️ MCP Tools (34) & Resources (4)

| Category | Count | Tools |
|----------|-------|-------|
| **TEFAS** | 7 | `get_fund_price_history`, `get_fund_snapshot`, `get_fund_allocation`, `get_fund_profile`, `list_fund_types`, `list_founders`, `search_funds` |
| **KAP** | 13 | `list_kap_funds`, `get_fund_disclosures`, `search_disclosures`, `get_disclosure_detail`, `get_disclosure_attachments`, `download_attachment`, `get_fund_document`, `read_document_pages`, `search_document`, `get_fund_holdings`, `analyze_fund_overlap`, `get_fund_expenses`, `get_expected_disclosures` |
| **Analytics** | 9 | `calculate_metrics`, `get_fund_performance_summary`, `compare_with_benchmark`, `analyze_portfolio`, `compare_funds`, `correlate_funds`, `rank_funds`, `analyze_investor_flow`, `rank_by_investor_flow` |
| **Admin & Sync** | 5 | `get_cache_status`, `refresh_fund`, `get_sync_status`, `trigger_sync`, `manage_watchlist` |

**MCP Resources:** `fon://cache/status`, `fon://sync/status`, `fon://kap/subjects`, `fon://tefas/fund-types/{fund_type}`

**Localhost Control Endpoints:** `GET /health`, `GET /api/status`, `GET /api/sync/status`, `POST /api/sync/trigger`, `GET|POST /api/watchlist`, `DELETE /api/watchlist/{fund_code}`

**Portable Warehouse Export / Import (ZSTD Parquet ZIP):**
```bash
fon-mcp export --output market-backup.zip
fon-mcp import market-backup.zip --mode merge
```

---

## ⚙️ Configuration

Priority order: `FON_MCP_*` environment variables → `./config.toml` → `~/.fon-mcp/config.toml` → built-in defaults. See [`config.example.toml`](config.example.toml) for all options (`db_file`, `host`, `port`, `allowed_hosts`, `sync_backfill_days`, `tefas_min_interval_seconds`, `risk_free_rate`, TTLs).

---

## 🔗 Ecosystem

- **[tefas-client](https://github.com/semudu/tefas-client)** — Type-safe Python client for TEFAS & BEFAS fund prices, sizes, and allocations
- **[kap-client](https://github.com/semudu/kap-client)** — Type-safe Python client for KAP BIST company & investment fund disclosures

## 🧑‍💻 Development

```bash
git clone https://github.com/semudu/fon-mcp
cd fon-mcp
uv sync --extra dev
uv run ruff check src tests
uv run ruff format --check src tests
uv run pytest -v
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines.

## License

MIT
