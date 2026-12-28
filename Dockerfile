FROM python:3.12-slim

WORKDIR /app

# Install uv
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

# Copy project metadata and source
COPY pyproject.toml uv.lock* README.md LICENSE ./
COPY src/ ./src/

# Install runtime dependencies
RUN uv sync --no-dev

# Default v2 daemon settings (bind 0.0.0.0 inside container; publish to 127.0.0.1 on host)
ENV FON_MCP_DB_FILE=/data/market.duckdb
ENV FON_MCP_ATTACHMENTS_DIR=/data/attachments
ENV FON_MCP_HOST=0.0.0.0
ENV FON_MCP_PORT=8765

EXPOSE 8765
VOLUME ["/data"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8765/health', timeout=3)"

ENTRYPOINT ["uv", "run", "--no-sync", "fon-mcp"]
CMD ["serve"]
