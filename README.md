# fon-mcp

**Model Context Protocol (MCP) sunucusu — Türk yatırım fonu verileri (TEFAS + KAP)**

LLM'lerin [TEFAS](https://www.tefas.gov.tr) ve [KAP](https://www.kap.org.tr) verilerine doğrudan erişmesini sağlar. Fon fiyat geçmişi, portföy dağılımı, performans metrikleri, yatırımcı akış analizi, KAP bildirimleri ve arka plan veri ambarı senkronizasyonu için **29 MCP aracı** ve **4 MCP resource** içerir. Tüm veriler yerel DuckDB veri ambarında (`~/.fon-mcp/market.duckdb`) saklanır.

---

## Araçlar

### TEFAS (6 araç)
| Araç | Açıklama |
|------|----------|
| `get_fund_price_history` | NAV (pay değeri) geçmişi, portföy büyüklüğü, yatırımcı sayısı |
| `get_fund_snapshot` | Güncel anlık görünüm: getiri, sıralama, pazar payı |
| `get_fund_allocation` | Portföy dağılımı (hisse, bono, altın, döviz…) |
| `list_fund_types` | Şemsiye fon türleri |
| `list_founders` | Fon kurucuları |
| `search_funds` | Fon kodu, şemsiye türü veya isim filtresiyle arama |

### KAP (9 araç)
| Araç | Açıklama |
|------|----------|
| `list_kap_funds` | KAP'ta kayıtlı fonlar (BYF, YF, EYF…) |
| `get_fund_disclosures` | Fona ait KAP bildirimleri, konu filtresiyle |
| `search_disclosures` | Cache'lenmiş bildirimlerde tam metin arama |
| `get_disclosure_detail` | Bildirim sayfasının tam metin içeriği |
| `get_disclosure_attachments` | Bildirimin dosya eklerini listele |
| `download_attachment` | KAP bildirim ekini indir (tablo-korumalı sayfa bazlı çıkarım + `outline`) |
| `get_fund_document` | Fonun son veya önceki (`report_index`) KAP belgesini getir |
| `read_document_pages` | Büyük KAP belgesinin belirli sayfa aralığını oku (max 20 sayfa) |
| `search_document` | KAP belgesi içinde Türkçe büyük/küçük harf duyarsız arama |

### Analitik (9 araç)
| Araç | Açıklama |
|------|----------|
| `calculate_metrics` | CAGR, volatilite, max drawdown + toparlanma, Sharpe, Sortino, Calmar |
| `get_fund_performance_summary` | Tek çağrıda 1M/3M/6M/YTD/1Y özeti, aylık getiriler ve risk özeti |
| `compare_with_benchmark` | Referans TEFAS fonuna göre Beta, Alpha, R², tracking error, capture |
| `analyze_portfolio` | Çoklu fon portföyünün risk/getiri, çeşitlendirme ve risk katkısı analizi |
| `compare_funds` | Birden fazla fon arasında metrik karşılaştırması |
| `correlate_funds` | Fonların günlük getiri korelasyon matrisi |
| `rank_funds` | Fonları metriğe göre sıralama (opsiyonel şemsiye/kurucu filtreli) |
| `analyze_investor_flow` | Dönemsel yatırımcı sayısı ve AUM değişim analizi |
| `rank_by_investor_flow` | Fonları yatırımcı/AUM akışına göre sıralama |

### Admin & Senkronizasyon (5 araç)
| Araç | Açıklama |
|------|----------|
| `get_cache_status` | DuckDB tablo satır sayıları ve dosya boyutu |
| `refresh_fund` | Bir fonun cache verisini temizle ve yeniden çek |
| `get_sync_status` | Veri ambarı güncellik durumu, backfill yüzdesi ve rate-limiter metrikleri |
| `trigger_sync` | Manuel senkronizasyon tetikle (`tail`, `watchlist`, `backfill`, `all` veya tek fon) |
| `manage_watchlist` | Takip listesini yönet (`list`, `add`, `remove`) — geçmiş dağılım ve KAP bildirimleri otomatik taze tutulur |

### MCP Resources (4 resource)
- `fon://cache/status` — tablo satır sayıları ve dosya boyutu
- `fon://sync/status` — `SyncEngine` ilerleme ve rate-limiter durumu
- `fon://kap/subjects` — KAP bildirim konuları ve doğal dil takma adları
- `fon://tefas/fund-types/{fund_type}` — önbellekteki TEFAS şemsiye fon türleri

---

## Yerel Daemon Modu (v2) — Streamable HTTP & Akıllı `stdio` Köprüsü

Aynı anda birden fazla sohbet/IDE penceresinin **tek DuckDB bağlantısını** kilit çakışması olmadan paylaşması ve verilerin arka planda güncel tutulması için `fon-mcp` artık yerel bir daemon olarak çalışabilir:

```bash
# Streamable HTTP servisini başlat (varsayılan: http://127.0.0.1:8765/mcp)
fon-mcp serve

# Durumu kontrol et (daemon açıksa HTTP üzerinden, kapalıysa yerelden)
fon-mcp status

# Manuel senkronizasyon tetikle
fon-mcp sync --mode tail
fon-mcp sync --fund AAK
```

- **Otomatik `stdio ↔ HTTP` köprüsü:** `fon-mcp` (veya `fon-mcp stdio`) başlatıldığında önce `http://127.0.0.1:8765/health` kontrolü yapar. Daemon açıksa şeffaf bir `stdio ↔ Streamable HTTP` köprüsü olarak bağlanır; kapalıysa otomatik standalone modda çalışır (`--standalone` ile zorlanabilir).
- **Durum güdümlü catch-up (`SyncEngine`):** Bilgisayar uzun süre kapalı kalsa bile açıldığında eksik son günleri (`tail`) ve son gün toplu dağılımları çeker, ardından takip listesini (`watchlist`) günceller ve boşta kaldığında `LOW` öncelikle 1 yıllık geçmişi adım adım doldurur.
- **Kontrol uçları (localhost):** `GET /health`, `GET /api/status`, `GET /api/sync/status`, `POST /api/sync/trigger`, `GET|POST /api/watchlist`, `DELETE /api/watchlist/{fund_code}`.

Streamable HTTP destekleyen istemcilerde doğrudan URL de kullanılabilir:

```json
{
  "mcpServers": {
    "fon-mcp": {
      "url": "http://127.0.0.1:8765/mcp"
    }
  }
}
```

---

## Kurulum

### Ön Gereksinimler
- [uv](https://docs.astral.sh/uv/getting-started/installation/) (önerilen) **veya** pip / pipx

`kap-client` ve `tefas-client` PyPI üzerinden otomatik olarak kurulur; ayrıca klonlanması gerekmez.

---

### Yöntem 1 — uvx (önerilen, kurulum gerektirmez)

`uvx` komutu paketi indirip izole bir ortamda çalıştırır. Herhangi bir `pip install` veya klonlama adımı gerekmez.

```bash
# Doğrudan çalıştır
uvx fon-mcp
```

MCP istemcileri bu yöntemi kullanarak fon-mcp'yi otomatik güncel tutar.

---

### Yöntem 2 — pip / pipx

```bash
pip install fon-mcp
fon-mcp

# veya
pipx install fon-mcp
fon-mcp
```

---

### Yöntem 3 — Kaynak koddan (geliştirici)

```bash
git clone https://github.com/semudu/fon-mcp
cd fon-mcp
uv sync
uv run fon-mcp
```

### Yöntem 4 — Docker / Podman (Arka Plan Servisi)

v2 Streamable HTTP daemon'u **kişisel bilgisayar, ev sunucusu veya NAS** üzerinde kalıcı olarak çalıştırmak için en temiz yoldur. Port yalnızca yerel `127.0.0.1`'e bağlanır; tüm MCP istemcileri tek bir `market.duckdb` veri ambarını kilit çakışması olmadan paylaşır.

#### Docker Compose / Podman Compose (önerilen)

```bash
git clone https://github.com/semudu/fon-mcp
cd fon-mcp

# Docker
docker compose up -d --build

# veya Podman
podman compose up -d --build
```

#### Tek komutla Docker / Podman

```bash
docker run -d --name fon-mcp --restart unless-stopped \
  -p 127.0.0.1:8765:8765 \
  -v fon_mcp_data:/data \
  ghcr.io/semudu/fon-mcp
```

Servis kalktığında:
- **MCP uç noktası:** `http://127.0.0.1:8765/mcp`
- **Sağlık kontrolü:** `http://127.0.0.1:8765/health`
- **Durum & manuel sync:**
  ```bash
  docker exec fon-mcp uv run --no-sync fon-mcp status
  docker exec fon-mcp uv run --no-sync fon-mcp sync --mode tail
  ```

> **Not (WAF / IP sınırı):** TEFAS ve KAP veri merkezi IP'lerine (AWS, Hetzner, GCP vb.) `403`/`503` engeli uygulayabilir. Docker/Podman kurulumunu bulut VPS yerine kişisel bilgisayarınızda veya ev ağınızdaki bir cihazda çalıştırmanız önerilir. Ev ağı içindeki farklı bir hostname ile erişecekseniz `FON_MCP_ALLOWED_HOSTS='["nas.local:*"]'` ayarını ekleyebilirsiniz.

`docker-compose.yml` içinde ortam değişkenleriyle yapılandırabilirsiniz:

```yaml
environment:
  FON_MCP_RISK_FREE_RATE: "0.40"
  FON_MCP_CACHE_TTL_PRICE: "86400"
```

---

## Yapılandırma

Tüm ayarlar üç kanaldan verilebilir (öncelik sırası):

1. **Ortam değişkenleri** — `FON_MCP_` ön ekiyle
2. **`config.toml`** — `FON_MCP_CONFIG_FILE` ile belirtilen yol, çalışma dizini veya `~/.fon-mcp/config.toml`
3. **Varsayılanlar**

### Ortam Değişkenleri Referansı

| Değişken | Tür | Varsayılan | Açıklama |
|----------|-----|-----------|----------|
| `FON_MCP_CONFIG_FILE` | `string` | — | `config.toml` için özel yol. Belirtilmezse çalışma dizini ve `~/.fon-mcp/` sırayla denenir. |
| `FON_MCP_DB_FILE` | `string` | `~/.fon-mcp/cache.duckdb` | DuckDB veritabanı dosyasının tam yolu. Docker'da genellikle `/data/cache.duckdb` yapılır. |
| `FON_MCP_ATTACHMENTS_DIR` | `string` | `~/.fon-mcp/attachments` | KAP eklerinin indirileceği dizin. |
| `FON_MCP_CONVERT_ON_DOWNLOAD` | `bool` | `true` | `true` — PDF/DOCX/XLSX ekleri indirilirken otomatik Markdown'a dönüştürülür. `false` — ham dosya saklanır. |
| `FON_MCP_RISK_FREE_RATE` | `float` | `0.40` | Sharpe oranı hesabında kullanılan **yıllık** risksiz getiri oranı (ondalık). `0.40` = %40. TCMB politika faizine yakın bir değer kullanın. |
| `FON_MCP_CACHE_TTL_SNAPSHOT` | `int` | `900` | `get_fund_snapshot` sonuçlarının cache'de tutulma süresi (saniye). Varsayılan: 15 dakika. |
| `FON_MCP_CACHE_TTL_PRICE` | `int` | `86400` | `get_fund_price_history` verilerinin cache süresi (saniye). Varsayılan: 1 gün. |
| `FON_MCP_CACHE_TTL_ALLOCATION` | `int` | `86400` | `get_fund_allocation` verilerinin cache süresi (saniye). Varsayılan: 1 gün. |
| `FON_MCP_CACHE_TTL_FUND_LIST` | `int` | `604800` | `list_kap_funds`, `search_funds` gibi fon listelerinin cache süresi (saniye). Varsayılan: 7 gün. |
| `FON_MCP_CACHE_TTL_DISCLOSURE` | `int` | `3600` | `get_fund_disclosures` sonuçlarının cache süresi (saniye). Varsayılan: 1 saat. |
| `FON_MCP_CACHE_TTL_DISCLOSURE_DETAIL` | `int` | `2592000` | `get_disclosure_detail` içeriğinin cache süresi (saniye). Yayımlanan bildirimler değişmediği için varsayılan: 30 gün. |
| `FON_MCP_CACHE_TTL_DOCUMENT` | `int` | `2592000` | İndirilen KAP eklerinin (`download_attachment`, `get_fund_document`) Markdown cache süresi (saniye). Varsayılan: 30 gün. |
| `FON_MCP_CACHE_TTL_METRICS` | `int` | `86400` | `calculate_metrics` sonuçlarının cache süresi (saniye). Varsayılan: 1 gün. |

### config.toml

```toml
# config.toml — config.example.toml'u kopyalayarak oluşturun
# cp config.example.toml ~/.fon-mcp/config.toml

db_file               = "~/.fon-mcp/cache.duckdb"
attachments_dir       = "~/.fon-mcp/attachments"
convert_on_download   = true
risk_free_rate        = 0.40   # %40 → 0.40 | %45 → 0.45

# Cache TTL (saniye) — ihtiyaç duymadığınız satırları silebilirsiniz
cache_ttl_snapshot           = 900        # 15 dk
cache_ttl_price              = 86400      # 1 gün
cache_ttl_allocation         = 86400      # 1 gün
cache_ttl_fund_list          = 604800     # 7 gün
cache_ttl_disclosure         = 3600       # 1 saat
cache_ttl_disclosure_detail  = 2592000    # 30 gün
cache_ttl_document           = 2592000    # 30 gün
cache_ttl_metrics            = 86400      # 1 gün
```

---

## İstemci Yapılandırması

Her istemci için iki yöntem gösterilmiştir: **uvx** (önerilen — kurulum/klonlama gerektirmez) ve **Docker**.

> **Config dosyası:** Tüm istemciler ortam değişkeni (`FON_MCP_*`) veya yapılandırma dosyası (`~/.fon-mcp/config.toml`) ile özelleştirilebilir.

---

### Claude Desktop

`~/Library/Application Support/Claude/claude_desktop_config.json` (macOS)
`%APPDATA%\Claude\claude_desktop_config.json` (Windows)

**uvx (önerilen — kurulum gerektirmez):**

```json
{
  "mcpServers": {
    "fon-mcp": {
      "command": "uvx",
      "args": ["fon-mcp"],
      "env": {
        "FON_MCP_RISK_FREE_RATE": "0.40"
      }
    }
  }
}
```

**Docker:**

```json
{
  "mcpServers": {
    "fon-mcp": {
      "command": "docker",
      "args": [
        "run", "-i", "--rm",
        "-v", "fon_mcp_data:/data",
        "-e", "FON_MCP_RISK_FREE_RATE=0.40",
        "ghcr.io/semudu/fon-mcp"
      ]
    }
  }
}
```

---

### Cursor

`~/.cursor/mcp.json` veya proje kökünde `.cursor/mcp.json`:

**uvx (önerilen):**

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

**Docker:**

```json
{
  "mcpServers": {
    "fon-mcp": {
      "command": "docker",
      "args": [
        "run", "-i", "--rm",
        "-v", "fon_mcp_data:/data",
        "ghcr.io/semudu/fon-mcp"
      ]
    }
  }
}
```

---

### VS Code / GitHub Copilot

`.vscode/mcp.json` (proje kökünde):

**uvx (önerilen):**

```json
{
  "servers": {
    "fon-mcp": {
      "type": "stdio",
      "command": "uvx",
      "args": ["fon-mcp"],
      "env": {
        "FON_MCP_RISK_FREE_RATE": "0.40"
      }
    }
  }
}
```

**Docker:**

```json
{
  "servers": {
    "fon-mcp": {
      "type": "stdio",
      "command": "docker",
      "args": [
        "run", "-i", "--rm",
        "-v", "fon_mcp_data:/data",
        "ghcr.io/semudu/fon-mcp"
      ]
    }
  }
}
```

---

### Zed

`~/.config/zed/settings.json` içine ekleyin:

**uvx (önerilen):**

```json
{
  "context_servers": {
    "fon-mcp": {
      "command": {
        "path": "uvx",
        "args": ["fon-mcp"]
      }
    }
  }
}
```

**Docker:**

```json
{
  "context_servers": {
    "fon-mcp": {
      "command": {
        "path": "docker",
        "args": [
          "run", "-i", "--rm",
          "-v", "fon_mcp_data:/data",
          "ghcr.io/semudu/fon-mcp"
        ]
      }
    }
  }
}
```

---

### Windsurf

`~/.codeium/windsurf/mcp_config.json`:

**uvx (önerilen):**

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

**Docker:**

```json
{
  "mcpServers": {
    "fon-mcp": {
      "command": "docker",
      "args": [
        "run", "-i", "--rm",
        "-v", "fon_mcp_data:/data",
        "ghcr.io/semudu/fon-mcp"
      ]
    }
  }
}
```

---

### MCP CLI (test / geliştirici)

```bash
# uvx ile doğrudan test
uvx fon-mcp

# Veya kaynak koddan
pip install "mcp[cli]"
mcp dev src/fon_mcp/server.py
```

---

## Örnek Sorgular

Yapılandırma tamamlandıktan sonra LLM'e şunları sorabilirsiniz:

```
Son 1 yılda en yüksek Sharpe oranına sahip 5 hisse fonu hangileri?

AAK fonunun Ocak–Mart 2025 dönemindeki portföy dağılımını göster.

THF fonu için son 6 aydaki KAP bildirimlerini listele.

Son 30 günde en çok yatırımcı kazanan 10 fon hangisi?

TI2 ile GOLD fonlarının fiyat korelasyonu nedir?

AFA fonunun son açıkladığı performans sunum raporunun içeriğini özetle.

AFT fonunun son iki haftalık/aylık KAP portföy dağılım raporunu (report_index=0 ve 1) karşılaştır.

AK3 portföy dağılım raporunda "Yönetim Ücreti" geçen sayfaları search_document ile bul.

AFT fonunu YAY fonuna göre son 1 yılda Beta, Alpha ve capture oranlarıyla kıyasla.

{"AFT": 40, "IPB": 35, "ALT": 25} portföyünün çeşitlendirme oranını ve fon bazlı risk katkısını analiz et.
```

---

## Mimari

```
fon-mcp (FastMCP)
├── tools/tefas.py      # TEFAS API → DuckDB cache
├── tools/kap.py        # KAP API → DuckDB cache + markitdown
├── tools/analytics.py  # DuckDB SQL window functions
├── tools/admin.py      # Cache yönetimi
├── _db.py              # DuckDB şema + generic cache helpers
└── _settings.py        # Pydantic Settings (env + toml)
```

- **Transport:** stdio (MCP standart)
- **Cache:** DuckDB (embedded, dosya tabanlı, sıfır bağımlılık)
- **Belge dönüşümü:** markitdown (PDF, DOCX, XLSX → Markdown)

---

## Lisans

MIT
