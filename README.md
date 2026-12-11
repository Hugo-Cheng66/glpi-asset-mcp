# GLPI Asset MCP

Production-ready, read-only **Model Context Protocol (MCP)** server and PostgreSQL cache sync worker for **GLPI 12** CMDB asset management.

Built for enterprise intranet / air-gapped environments (1,800–3,000+ computers/VMs, 700+ network devices, ~900k installed software records) connected to **Open WebUI + LiteLLM** (or any Streamable HTTP / stdio MCP client).

---

## Key Capabilities

- **Cache-First Two-Container Architecture**:
  - `glpi-asset-mcp` (`http_server.py`): Stateless Streamable HTTP MCP server (`mcp>=2.0`) reading from a PostgreSQL 16 asset cache using a dedicated read-only role (`ASSET_CACHE_DSN_RO`).
  - `sync-worker` (`sync_worker.py`): Independent sync container using PostgreSQL advisory locks, GLPI 12 relational batch sync, `IS DISTINCT FROM` zero-bloat upsert-then-delete, split software sync cadence, separate `429` vs `5xx` backoff, and Prometheus metrics (`:9101/metrics`).
- **Real GLPI 12 Compatibility**:
  - Bulk relational sync for `/Item_OperatingSystem`, `/Item_Disk`, `/Filesystem`, `/Agent` (raw integer IDs via `expand_dropdowns=false`), and `/Item_SoftwareVersion` (streamed at 5,000 rows/page).
  - `/IPAddress` fallback to preserve VM IP addresses even when GLPI marks `glpi_networknames.is_deleted=1`.
  - Automatic cleanup of unassigned `0` foreign keys and `Owner` / `Owner Group` / `Owner Email` enrichment.
- **4-Bucket Inventory Provenance (`inventory_source`)**:
  - Classifies every computer into `local_agent`, `remote_inventory` (e.g. vCenter/ESX agentless tasks), `manual`, or `orphaned_inventory` so operations teams can distinguish true GLPI Agent health from manually maintained or agentless hosts.
- **Deterministic Contracts & Degradation Safety**:
  - Every tool response (including errors) carries a canonical 7-field `meta` block (`source`, `source_watermark`, `last_completed_at`, `lag_seconds`, `entity_coverage`, `stale`, `warning`) and 4-state lifecycle (`fresh`, `stale`, `initializing`, `unavailable`).
  - Hard **20 KB** inline chat response budget (`GLPI_MAX_RESPONSE_BYTES`) to prevent LLM context overflow; large exports generate CSV/XLSX reports served via `/reports/{filename}` with automatic 24h TTL cleanup.
  - Honest upstream degradation: when GLPI is unreachable, `glpi-mcp` stays healthy and serves cached tools marked `stale=true` (for interactive clients via `X-MCP-Interactive`), while live upstream tool `asset_full_details` explicitly returns `error.code="upstream_unavailable"`.
- **Enterprise Intranet & Air-Gapped Ready**:
  - Custom internal CA bundle support (`GLPI_CA_BUNDLE`) with TLS verification enabled by default (`GLPI_VERIFY_SSL=true`).
  - Compatible with both **Docker** and **Podman** (including reverse-proxy setups via Caddy/Nginx).
  - Strictly read-only: performs zero write operations against GLPI; legacy raw passthrough (`glpi_raw_get`) is disabled by default.

---

## Architecture

```text
Open WebUI / MCP Client
        │  HTTPS + Bearer Auth (Caddy / Nginx Reverse Proxy)
        ▼
┌─────────────────────────────────────────┐
│  glpi-mcp  (:8000)                      │
│  python -m glpi_asset_mcp.http_server   │
│  ├─ /mcp                   (MCP JSON)   │
│  ├─ /health                (Liveness)   │
│  ├─ /_selftest/meta-contract (CI Gate)  │
│  └─ /reports/{file}        (CSV/XLSX)   │
└──────────────┬───────────────┬──────────┘
               │ Read-Only DSN │ Live single-asset lookup
               │ (glpi_mcp)    │ (asset_full_details / /status)
               ▼               ▼
      ┌────────────────┐   ┌───────────────────────┐
      │ PostgreSQL 16  │   │  GLPI 12 REST API     │
      │ (asset_cache)  │   │  (/apirest.php)       │
      └────────▲───────┘   └──────────▲────────────┘
               │ Read-Write DSN       │ Throttled GET sync
               │ (glpi_sync)          │ (Advisory Lock + Backoff)
      ┌────────┴──────────────────────┴────────────┐
      │  sync-worker  (:9101/metrics)              │
      │  python -m glpi_asset_mcp.sync_worker      │
      └────────────────────────────────────────────┘
```

---

## MCP Tools (9 Read-Only Tools)

| Tool | Source | Purpose |
| :--- | :--- | :--- |
| `asset_summary` | Cache | Exact counts and distributions of computers (by OS family, `inventory_source`, and 30d health), network devices, agents, and software. |
| `glpi_agent_list` | Cache | List GLPI computers with hostname, IP, OS, agent version, last inventory time, `inventory_source`, and health `status` (`ok` / `stale` / `missing_agent_date`). Supports `agent_version`, `inventory_source`, `status`, and `stale_days` filters. |
| `asset_inventory_query` | Cache | Search Windows/Linux/ESXi computers by text, IP, software, `os_family`, or `inventory_source`. Returns Owner / Owner Group / Owner Email within the 20 KB budget. |
| `software_inventory_query` | Cache | Fast host-level aggregated software search across all synced computers. Returns `no_matches=true` deterministically when absent to stop LLM retry loops. |
| `asset_inventory_report` | Cache | Export filtered computer inventory to CSV/XLSX (`name`, `serial_number`, `hostname`, `operating_system`, `os_version`, `ip_address`, `mac_address`, `location`, `manufacturer`, `model`, `asset_tag`, `owner`, `owner_group`, `owner_email`, `inventory_source`, `update_source`, `software_count`, `updated`) with inline preview. |
| `network_device_report` | Cache | Export network devices (`NetworkEquipment`) to CSV/XLSX including `ip_address`, `mac_address`, `manufacturer`, `model`, `location`, `status`, `owner`, and `network_ports`. |
| `software_inventory_report` | Cache | Export computer-to-software mappings to CSV/XLSX with preview rows and download path. |
| `asset_full_details` | Live GLPI | Fetch complete real-time normalized details (software, IP/MAC, disks) for a single `computer` or `network_device` by ID directly from GLPI. |
| `health_check` | Cache + GLPI | Report cache sync watermark/lag, GLPI upstream reachability, and reports directory writability. |

### `inventory_source` Classification

| Bucket | Meaning |
| :--- | :--- |
| `local_agent` | Dynamic asset with a linked GLPI Agent record and reported agent version (e.g. GLPI Agent 1.20–1.22). |
| `remote_inventory` | Agentless/remote inventory (e.g. vCenter/ESX task: linked remote Agent without local version, or `ESX` / `Remote` update source). |
| `manual` | Manually maintained or never-inventoried assets (`is_dynamic=0`, manual update source, or no agent and no inventory timestamp). |
| `orphaned_inventory` | Dynamic asset with a historical `last_inventory_update` whose linked GLPI Agent record is missing. |

### Example Natural-Language Prompts

```text
Summarize all GLPI computers by OS family, inventory_source, and 30-day agent health.
List computers running GLPI Agent 1.20 or with stale inventory older than 30 days.
Find the server with IP 10.20.30.40 and show its OS, owner, and owner email.
Which Linux servers have OpenSSL 1.1 or PHP 7 installed?
Export all manual or orphaned_inventory computers to XLSX.
Show live disks, NICs, and installed software for computer ID 42.
```

---

## Pre-Flight Compatibility Probe (Read-Only & Zero-Leak)

Before deploying against a GLPI 12 server, run the standalone read-only probe to verify network reachability, enterprise CA trust, API tokens, and endpoint schema without printing any sensitive data:

```bash
export GLPI_BASE_URL="https://glpi.corp.example/apirest.php"
export GLPI_APP_TOKEN="your-app-token"
export GLPI_USER_TOKEN="your-readonly-user-token"

python3 scripts/probe_glpi12_api.py --ca /path/to/corp-ca.crt
unset GLPI_APP_TOKEN GLPI_USER_TOKEN
```

The probe executes HTTP `GET` only (`/status`, `/initSession`, sampled itemtypes, `/killSession`) and prints only HTTP codes, `Content-Range` totals, and JSON key/type metadata.

---

## Configuration

### Core GLPI & MCP Server Variables (`http_server`)

| Variable | Default | Description |
| :--- | :--- | :--- |
| `GLPI_BASE_URL` | *(required)* | GLPI REST API URL, e.g. `https://glpi.corp.example/apirest.php` |
| `GLPI_APP_TOKEN` | *(recommended)* | GLPI API Client `App-Token` |
| `GLPI_USER_TOKEN` | *(required\*)* | Dedicated read-only GLPI user API token (`\*`or set `GLPI_USERNAME` + `GLPI_PASSWORD`) |
| `GLPI_CA_BUNDLE` | `""` | Path to internal enterprise CA bundle PEM file inside the container |
| `GLPI_VERIFY_SSL` | `true` | Keep `true` in production; use `GLPI_CA_BUNDLE` for internal CAs |
| `ASSET_CACHE_DSN_RO` | `""` | Read-only PostgreSQL DSN for `glpi-mcp` (intentionally separate from sync-worker's `ASSET_CACHE_DSN`). If omitted, falls back to direct GLPI API mode |
| `GLPI_REPORTS_DIR` | `/app/reports` | Shared directory for generated CSV/XLSX reports |
| `GLPI_REPORT_RETENTION_SECONDS` | `86400` | Report file TTL before automatic cleanup (24 hours) |
| `GLPI_MAX_RESPONSE_BYTES` | `20480` | Hard inline JSON payload cap per MCP response (20 KB) |
| `GLPI_STALE_LAG_SECONDS` | `3600` | Cache lag threshold before marking `meta.stale=true` |
| `GLPI_REQUEST_TIMEOUT_SECONDS` | `60` | Upstream GLPI HTTP timeout |
| `GLPI_ENABLE_SELFTEST` | `true` | Enable `GET /_selftest/meta-contract` CI gate (can set `false` to disable) |
| `GLPI_ENABLE_LEGACY_RAW` | `false` | Keep `false` to quarantine legacy raw API passthrough |

### Sync Worker Variables (`sync_worker`)

| Variable | Default | Description |
| :--- | :--- | :--- |
| `ASSET_CACHE_DSN` | *(required)* | Read-write PostgreSQL DSN (`glpi_sync` role) used only by `sync-worker` |
| `SYNC_INTERVAL_SECONDS` | `1800` | Incremental sync cycle interval (30 min) |
| `SYNC_SOFTWARE_INTERVAL_SECONDS` | `7200` | Split cadence for full `Item_SoftwareVersion` refresh (2 hours; `0` = every cycle) |
| `SYNC_BATCH_SIZE` | `200` | Primary asset page size per request |
| `SYNC_BATCH_SLEEP` | `2` | Integer throttle sleep (seconds) between pages (keep `SLEEP >= BATCH/100` to protect shared GLPI) |
| `SYNC_RELATIONAL_BATCH_SIZE` | `2000` | Batch size for relational tables (disks, OS, agents) |
| `SYNC_MAX_BACKOFF_SECONDS` | `300` | Upper bound for exponential backoff on 5xx / 429 |
| `SYNC_RATE_LIMIT_BACKOFF_BASE_SECONDS` | `30` | Starting backoff seconds when GLPI returns HTTP 429 without `Retry-After` |
| `SYNC_RATE_LIMIT_MAX_CONSECUTIVE` | `3` | Abort cycle after N consecutive 429 responses without advancing watermark |
| `SYNC_METRICS_PORT` | `9101` | Prometheus metrics endpoint (`http://127.0.0.1:9101/metrics`) |

---

## Container Build & Deployment (Docker / Podman)

### Build Image

```bash
# Docker
docker build -t glpi-asset-mcp:0.2.0 .

# Podman (use --format docker to preserve HEALTHCHECK metadata)
podman build --format docker -t glpi-asset-mcp:0.2.0 .
```

### Run Cache-Backed MCP Server + Sync Worker

Both services use the same image with different entrypoints and **separate PostgreSQL roles**:

```bash
mkdir -p ./reports

# 1. Sync worker (writes GLPI 12 snapshot to PostgreSQL, exposes :9101/metrics)
docker run -d --name glpi-sync-worker --restart unless-stopped \
  -e GLPI_BASE_URL="https://glpi.corp.example/apirest.php" \
  -e GLPI_APP_TOKEN="your-app-token" \
  -e GLPI_USER_TOKEN="your-readonly-user-token" \
  -e GLPI_CA_BUNDLE="/opt/ca/corp-ca.crt" \
  -e ASSET_CACHE_DSN="postgresql://glpi_sync:SYNC_PASS@postgres:5432/aiops" \
  -e GLPI_REPORTS_DIR="/reports" \
  -v "$PWD/reports:/reports" \
  -v "/path/to/ca:/opt/ca:ro" \
  -p 127.0.0.1:9101:9101 \
  glpi-asset-mcp:0.2.0 \
  python -m glpi_asset_mcp.sync_worker

# 2. MCP HTTP server (read-only cache role; place behind authenticated reverse proxy)
docker run -d --name glpi-mcp --restart unless-stopped \
  -e GLPI_BASE_URL="https://glpi.corp.example/apirest.php" \
  -e GLPI_APP_TOKEN="your-app-token" \
  -e GLPI_USER_TOKEN="your-readonly-user-token" \
  -e GLPI_CA_BUNDLE="/opt/ca/corp-ca.crt" \
  -e ASSET_CACHE_DSN_RO="postgresql://glpi_mcp:RO_PASS@postgres:5432/aiops" \
  -e GLPI_REPORTS_DIR="/reports" \
  -v "$PWD/reports:/reports" \
  -v "/path/to/ca:/opt/ca:ro" \
  glpi-asset-mcp:0.2.0
```

> **Security Note**: `glpi-mcp` intentionally delegates authentication to an edge reverse proxy (such as Caddy or Nginx with Bearer token enforcement and IP allowlisting). Never expose port `8000` directly to untrusted networks. When proxying with Caddy, include `header_up Host 127.0.0.1:8000` for clean compatibility with `mcp>=2.0`.

### Open WebUI Integration (v0.6.31+)

In **Admin Panel → Settings → External Tools**:

```text
Type: MCP (Streamable HTTP)
URL:  https://<your-reverse-proxy>/glpi/mcp
Auth: Bearer <GATEWAY_TOKEN>
```

Then edit your target model (e.g. `ai-analyst`) under **Admin Panel → Settings → Models**:
- Set **Function Calling** to **`Native`**
- Enable the **GLPI Asset CMDB** tool server

### Direct Stdio Mode (Desktop MCP Hosts)

For lightweight desktop usage without PostgreSQL cache:

```json
{
  "mcpServers": {
    "glpi-asset": {
      "command": "python",
      "args": ["-m", "glpi_asset_mcp.server"],
      "env": {
        "GLPI_BASE_URL": "https://glpi.corp.example/apirest.php",
        "GLPI_APP_TOKEN": "your-app-token",
        "GLPI_USER_TOKEN": "your-readonly-user-token",
        "GLPI_CA_BUNDLE": "/path/to/corp-ca.crt",
        "GLPI_REPORTS_DIR": "reports"
      }
    }
  }
}
```

### Kubernetes

Reference manifests are provided in [`k8s/`](./k8s/). Edit `k8s/secret.example.yaml` (never commit real tokens) and apply via:

```bash
kubectl apply -k k8s/
```

---

## Testing & Verification

Run the unit and contract test suite (15 tests covering normalization, `inventory_source` classification, 4-state `meta` contracts, 20 KB response budget, pagination stop rules, and upstream degradation):

```bash
python -m unittest discover -s tests -v
```

Verify the running HTTP server's 7-field `meta` contract across all 9 tools:

```bash
curl -sS -H "Authorization: Bearer <GATEWAY_TOKEN>" \
  https://<your-reverse-proxy>/glpi/_selftest/meta-contract | python3 -m json.tool
```
