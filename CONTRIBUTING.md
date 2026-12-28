# Contributing to `fon-mcp`

Thank you for your interest in contributing to `fon-mcp`!

## Development Setup

```bash
git clone https://github.com/semudu/fon-mcp.git
cd fon-mcp
uv sync --extra dev
```

## Checks Before Opening a PR

All unit tests run offline using isolated temporary DuckDB instances and mocked TEFAS/KAP clients.

```bash
uv run ruff check src tests
uv run ruff format --check src tests
uv run pytest -v
```

## Guidelines

- Keep `fon-mcp` focused on public Turkish fund market data (TEFAS/BEFAS/KAP) and composable engine APIs (`FonEngine`, `create_mcp_server`, `create_http_app`).
- Keep all MCP tools annotated with `ToolAnnotations` and covered by unit tests.
- Never commit live user data, `.duckdb` files, or credentials.
- Update both `README.md` and `README.tr.md` when adding tools, CLI commands, or settings.
