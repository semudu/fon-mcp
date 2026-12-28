# fon-mcp

[🇬🇧 English](README.md) | **🇹🇷 Türkçe**

[![PyPI - Version](https://img.shields.io/pypi/v/fon-mcp.svg)](https://pypi.org/project/fon-mcp/)
[![PyPI - Python Version](https://img.shields.io/pypi/pyversions/fon-mcp.svg)](https://pypi.org/project/fon-mcp/)
[![License](https://img.shields.io/github/license/semudu/fon-mcp.svg)](LICENSE)
[![CI](https://github.com/semudu/fon-mcp/actions/workflows/ci.yml/badge.svg)](https://github.com/semudu/fon-mcp/actions/workflows/ci.yml)
[![Container](https://img.shields.io/badge/ghcr.io-semudu%2Ffon--mcp-blue?logo=docker)](https://github.com/semudu/fon-mcp/pkgs/container/fon-mcp)

**fon-mcp**, Türkiye'deki yatırım fonları ([TEFAS](https://www.tefas.gov.tr) — YAT, BEFAS/EMK, BYF) ve resmi bildirimler ([KAP](https://www.kap.org.tr)) için yerel çalışan DuckDB tabanlı (`market.duckdb`) bir **piyasa veri sunucusu ve MCP (Model Context Protocol)** altyapısıdır.

**34 MCP aracı**, **4 MCP resource**, **4 iş akışı prompt'u**, kalıcı **Streamable HTTP daemon** (`fon-mcp serve`), otomatik **`stdio ↔ HTTP` köprüsü**, portföyden bağımsız taşınabilir ZSTD Parquet `export`/`import` ve özel ajanlara/uygulamalara gömülebilir Python kütüphane API'si (`FonEngine`) sunar.

---

## ✨ Öne Çıkan Özellikler

- **🏠 Yerel DuckDB veri ambarı (`market.duckdb`)** — TEFAS/BEFAS fiyatları, toplu portföy dağılımları, fon kataloğu, KAP bildirimleri ve sayfa indeksli PDF belgeler yerel diskte saklanır; analitik sorgular milisaniyeler içinde döner
- **🔄 Uyku/kapanma dayanıklı `SyncEngine`** — sabit saatli cron yerine `sync_state` üzerinden eksik aralıkları tamamlar (eksik son günler + toplu dağılım → takip listesi derin geçmiş → `LOW` öncelikli 1 yıllık backfill)
- **🚦 `PriorityRateLimiter` + `Singleflight`** — canlı kullanıcı MCP çağrıları (`HIGH`) arka plan senkronizasyonunun (`LOW`) önüne geçer; eşzamanlı aynı istekler tek çağrıda birleştirilir
- **🌐 Streamable HTTP daemon & akıllı `stdio` köprüsü** — `fon-mcp serve` (veya Podman/Docker) `127.0.0.1:8765` üzerinde tek süreç çalışır; aynı anda açık birden fazla sohbet penceresi tek DuckDB bağlantısını kilit hatası olmadan paylaşır
- **📄 Tablo korumalı KAP PDF indeksleme** — ` | ` sütun ayırıcılı koordinat tabanlı çıkarım, `outline` (içindekiler), `read_document_pages`, `search_document` ve haftalık/aylık `report_index` karşılaştırması
- **📊 Kantitatif analiz araçları** — 1A/3A/6A/YTD/1Y özeti, CAGR, Sharpe, Sortino, Calmar, drawdown toparlanma süresi, benchmark Beta/Alpha/capture, portföy risk katkısı ve yatırımcı/AUM akış sıralaması
- **🧩 Python kütüphanesi olarak gömülebilir** — `FonEngine`, `create_mcp_server` ve `create_http_app` ile kendi uygulamanıza aynı süreç içinde dahil edilebilir

---

## 📦 Kurulum ve Çalıştırma

### Yöntem 1 — Podman / Docker (Kalıcı arka plan servisi için önerilen)

GitHub Container Registry üzerinden multi-arch (`linux/amd64` + `linux/arm64`) imaj:

```bash
# Podman veya Docker (yalnızca yerel 127.0.0.1:8765 portuna açılır)
podman run -d --name fon-mcp --restart unless-stopped \
  -p 127.0.0.1:8765:8765 \
  -v fon_mcp_data:/data \
  ghcr.io/semudu/fon-mcp:latest
```

Veya kaynak koddan Compose ile:

```bash
git clone https://github.com/semudu/fon-mcp
cd fon-mcp
podman compose up -d --build   # veya: docker compose up -d --build
```

Sağlık ve senkronizasyon kontrolü:

```bash
curl http://127.0.0.1:8765/health
podman exec fon-mcp uv run --no-sync fon-mcp status
podman exec fon-mcp uv run --no-sync fon-mcp sync --mode tail
```

> **Not (WAF / IP politikası):** TEFAS ve KAP, bulut veri merkezi IP'lerine (AWS, Hetzner, GCP vb.) `403`/`503` engeli uygulayabilir. Container'ı bulut VPS yerine kişisel bilgisayarınızda, ev sunucunuzda veya NAS cihazınızda çalıştırmanız önerilir. Ev ağında farklı bir hostname kullanacaksanız `FON_MCP_ALLOWED_HOSTS='["nas.local:*"]'` ekleyebilirsiniz.

---

### Yöntem 2 — `uvx` / `uv tool` / `pipx` (Docker olmadan)

```bash
# Kurulumsuz doğrudan çalıştırma (daemon açıksa otomatik köprü kurar)
uvx fon-mcp

# Kalıcı yerel kurulum
uv tool install fon-mcp   # veya: pipx install fon-mcp

# Arka plan Streamable HTTP daemon'unu başlat
fon-mcp serve

# Durum kontrolü ve manuel senkronizasyon
fon-mcp status
fon-mcp sync --mode tail
fon-mcp sync --fund AAK
```

---

### Yöntem 3 — Python Kütüphanesi Olarak Kullanım

```python
from fon_mcp import FonEngine, create_http_app, create_mcp_server

engine = FonEngine()
mcp_server = create_mcp_server(engine)

# Kendi özel araçlarınızı aynı FastMCP sunucusuna ekleyin
@mcp_server.tool()
def ozel_arac() -> dict:
    return {"durum": "hazir"}

app = create_http_app(engine, mcp_server=mcp_server)
```

---

## 🔌 MCP İstemci Ayarları

### Streamable HTTP (Claude Desktop / Cursor / Antigravity / Özel Ajanlar)

```json
{
  "mcpServers": {
    "fon-mcp": {
      "url": "http://127.0.0.1:8765/mcp"
    }
  }
}
```

### `stdio` İstemciler (Otomatik Daemon Köprüsü)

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

`127.0.0.1:8765` üzerinde `fon-mcp serve` (veya Podman/Docker container'ı) çalışıyorsa `fon-mcp` şeffaf bir `stdio ↔ Streamable HTTP` köprüsü olarak bağlanır; kapalıysa standalone modda çalışır (`--standalone` ile zorlanabilir).

---

## 🛠️ Araçlar (34) ve Kaynaklar (4)

### TEFAS (7 araç)
`get_fund_price_history`, `get_fund_snapshot`, `get_fund_allocation`, `get_fund_profile`, `list_fund_types`, `list_founders`, `search_funds`

### KAP (13 araç)
`list_kap_funds`, `get_fund_disclosures`, `search_disclosures`, `get_disclosure_detail`, `get_disclosure_attachments`, `download_attachment`, `get_fund_document`, `read_document_pages`, `search_document`, `get_fund_holdings`, `analyze_fund_overlap`, `get_fund_expenses`, `get_expected_disclosures`

### Analitik (9 araç)
`calculate_metrics`, `get_fund_performance_summary`, `compare_with_benchmark`, `analyze_portfolio`, `compare_funds`, `correlate_funds`, `rank_funds`, `analyze_investor_flow`, `rank_by_investor_flow`

### Admin & Senkronizasyon (5 araç)
`get_cache_status`, `refresh_fund`, `get_sync_status`, `trigger_sync`, `manage_watchlist`

**MCP Resources:** `fon://cache/status`, `fon://sync/status`, `fon://kap/subjects`, `fon://tefas/fund-types/{fund_type}`

**Yerel Kontrol Uçları:** `GET /health`, `GET /api/status`, `GET /api/sync/status`, `POST /api/sync/trigger`, `GET|POST /api/watchlist`, `DELETE /api/watchlist/{fund_code}`

**Taşınabilir Veri Ambarı Dışa/İçe Aktarım (ZSTD Parquet ZIP):**
```bash
fon-mcp export --output market-backup.zip
fon-mcp import market-backup.zip --mode merge
```

---

## ⚙️ Yapılandırma

Öncelik sırası: `FON_MCP_*` ortam değişkenleri → `./config.toml` → `~/.fon-mcp/config.toml` → varsayılanlar. Tüm seçenekler için [`config.example.toml`](config.example.toml) dosyasına bakabilirsiniz.

---

## 🔗 Ekosistem

- **[tefas-client](https://github.com/semudu/tefas-client)** — TEFAS ve BEFAS yatırım fonu fiyatları, büyüklükleri ve dağılımları için Python istemcisi
- **[kap-client](https://github.com/semudu/kap-client)** — KAP BIST şirket ve yatırım fonu bildirimleri için Python istemcisi

## 🧑‍💻 Geliştirme

```bash
git clone https://github.com/semudu/fon-mcp
cd fon-mcp
uv sync --extra dev
uv run ruff check src tests
uv run ruff format --check src tests
uv run pytest -v
```

Katkı kuralları için [CONTRIBUTING.md](CONTRIBUTING.md) dosyasına bakabilirsiniz.

## Lisans

MIT
