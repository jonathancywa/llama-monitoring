# llama.cpp monitoring on « tower » — permanent token counters, Prometheus, Grafana and Home Assistant

**Document written on 15 December 2026, updated on 18 December 2026** (meter.py **v6**: multi-backend llama.cpp + maya with automatic backend detection, neutral `ai:*` metric prefix, `ai:backend` gauge; v5.1 + 3-day GPU payback, "formatted" k/M/Md sensors of the HA integration installed via the Home Assistant Marketplace (GitHub mirror), Gitea/GitHub release automation, **llama-tokmeter automatic update chain (§3.7)**, Unraid templates). All data was re-checked live on *tower* (Unraid server, `<TOWER_LAN_IP>`) on 14–16/12/2026 (UTC): scripts, configurations, containers (`docker inspect`) and live metrics. Metrics snapshot: **2026-12-16T00:22:09Z**.

## 1. Executive summary

llama.cpp's native counters (`llamacpp:*_total`) are reset to zero on **every container restart**: they cannot serve as a « lifetime » total. The project therefore installs a tiny persistent counter, **llama-tokmeter** (`meter.py`, Python stdlib only, **v5.1 since 17/12/2026**), which accumulates deltas in a state file and re-exposes counters that **never reset**, including an **« money saved » amount in euros** (avoided API equivalent) and, since v4, **three GPU payback gauges** (`llamacpp:gpu_payback_days_24h` / `_3d` / `_7d`: how many days of savings it takes to amortize the GPU card; the 3 d since v5.1). Prometheus scrapes everything every 5 s, Grafana displays the permanent curves and the money panel, and Home Assistant shows it all through the **custom `llama_meter` integration** (v1.0.0, installed via the **Home Assistant Marketplace** from the **GitHub mirror** `https://github.com/jonathancywa/llama-meter-ha` — the working source being the **local Gitea server** `http://<GITEA_IP>:3000`, auto-mirrored to GitHub — §7, §8), which replaces the old `rest:` sensors. Everything lives on tower's macvlan Docker network `br1.5` (DMZ `<DMZ_SUBNET>/24`), **with no published ports at all** — a verified Docker constraint, not a comfort choice (§2.2). Every container is now managed by an **Unraid template** (standing rule, §6.7).

---

## 2. Architecture

### 2.1 Overview

```
┌──────────────────────────────────────────────────────────────────────────────┐
│ tower (Unraid) — LAN IP <TOWER_LAN_IP> — Docker Engine 29.8.2                  │
│                                                                              │
│  Docker macvlan network « br1.5 »: <DMZ_SUBNET>/24 (gateway <GATEWAY_IP>)        │
│  No ports published on the host (macvlan limitation — see §2.2)              │
│                                                                              │
│  ┌──────────────────────┐  /metrics (raw counters)     ┌────────────────────┐ │
│  │ llama.cpp-glm        │ ──────────────────────────▶ │ llama-tokmeter     │ │
│  │ <LLAMACPP_IP>:8080     │      poll every 5 s         │ <TOKMETER_IP>:9101   │ │
│  │ Qwen4-35B-A3B Vulkan │                             │ meter.py v4        │ │
│  │ --metrics            │                             │ state/state.json   │ │
│  └──────────┬───────────┘                             └─────────┬──────────┘ │
│             │ scrape 5 s                              seeding 1x │           │
│             │                              (PROM_URL, API)      │           │
│             ▼                                       ▲           │           │
│  ┌──────────────────────────────────────────────────┴───────────┼─────────┐ │
│  │ Prometheus — <PROMETHEUS_IP>:9090 — v3.17.0                      │ scrape  │ │
│  │ jobs : llama-cpp + llama-tokmeter — retention 120 d / 30 GB  ◀┘ 5 s    │ │
│  └─────────────────────────────────┬──────────────────────────────────────┘ │
│                                    │ PromQL queries                         │
│                                    ▼                                        │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │ Grafana 13.4.0 — <GRAFANA_IP>:3000                                      │  │
│  │ dashboard « llama.cpp - Tower LLM » (file provisioning, ≤ 30 s)        │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │ Gitea 28.4.0 — <GITEA_IP>:3000 — local git server (HTTP + SSH)        │  │
│  │ public repos : cywa/llama-monitoring, cywa/llama-meter-ha (→GitHub)    │  │
│  └────────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────────┘
                 ▲
                 │  LAN → DMZ (<DMZ_SUBNET>/24) routing confirmed by the user
┌────────────────┴───────────────────────────────┐
│ Home Assistant (Raspberry Pi, elsewhere on     │
│ the LAN) — custom « llama_meter » integration  │
│ (Marketplace ← GitHub), DIRECT scrape of meter │
│ http://<TOKMETER_IP>:9101/metrics (scan 60 s)    │
└────────────────────────────────────────────────┘
```

### 2.2 Addresses, ports, access — summary table

Host: **tower**, Unraid, LAN IP **<TOWER_LAN_IP>**, root SSH access with the workshop key: `<SSH_KEY_PATH>`. Docker Engine **29.8.2** (verified via `docker version`). Network **br1.5** = macvlan `<DMZ_SUBNET>/24`, gateway `<GATEWAY_IP>` (+ IPv6 `<IPv6_PREFIX>/64`).

| Component | Container | Image | IP : port (br1.5) | Role |
|---|---|---|---|---|
| LLM server | `llama.cpp-glm` | `ghcr.io/ggml-org/llama.cpp:server-vulkan` | **<LLAMACPP_IP>:8080** | inference + `/metrics` (raw counters) |
| Permanent counter | `llama-tokmeter` | `python:3.12-alpine` | **<TOKMETER_IP>:9101** | permanent totals + derived metrics |
| Time-series database | `Prometheus` | `prom/prometheus` (**v3.17.0**) | **<PROMETHEUS_IP>:9090** | scrape 5 s, retention 120 d / 30 GB |
| Dashboards | `Grafana` | `grafana/grafana:latest` (**13.4.0**) | **<GRAFANA_IP>:3000** | dashboard « llama.cpp - Tower LLM » |
| Local git server | `gitea` | `gitea/gitea:latest` (**28.4.0**) | **<GITEA_IP>:3000** | HTTP/SSH git repos — `cywa/llama-monitoring`, `cywa/llama-meter-ha` (public, §8) |
| Home Assistant | (Raspberry Pi, LAN) | — | Pi's LAN IP | `llama_meter` integration (Marketplace ← GitHub mirror) toward the meter |
| *(reference)* reverse proxy | `swag` | `lscr.io/linuxserver/swag` | <SWAG_IP> | **out of scope**; does **not** proxy Grafana |

Useful URLs:

| What | URL |
|---|---|
| Raw llama.cpp metrics | `http://<LLAMACPP_IP>:8080/metrics` |
| Permanent metrics (meter) | `http://<TOKMETER_IP>:9101/metrics` |
| Prometheus (API/UI) | `http://<PROMETHEUS_IP>:9090` |
| Grafana | `http://<GRAFANA_IP>:3000` (dashboard: « Tower Monitoring » menu) |
| Gitea (local git) | `http://<GITEA_IP>:3000` (anonymous clones: `http://<GITEA_IP>:3000/cywa/<repo>.git`) |
| GitHub mirror (Marketplace install) | `https://github.com/jonathancywa/llama-meter-ha` (automatic replica of the Gitea repo — §7, §8) |

**Key fact — port publishing is impossible on macvlan.** On this Docker Engine (29.8.2), the `-p` option is **silently ignored** as soon as a container is attached to a macvlan network. The six experiments run on 12/14 (run4) confirm it: on bridge alone, `-p <TOWER_LAN_IP>:9101:9101` works (ESTABLISHED connection, iptables DNAT rule present); as soon as `br1.5` is attached (in any order), `Ports` stays `null`. Direct verification: **all five containers above have `Ports={}`** in `docker inspect`. Consequence: all services live on their DMZ IPs, with no host port mapping. Access from the LAN works via **LAN → DMZ routing** (confirmed by the user; this is also why the relay was removed, §4).

**Grafana access.** Grafana has **no published port** and is **not behind swag** (verified: no active proxy config for Grafana in `/mnt/user/appdata/swag/nginx/proxy-confs/`, only inactive `.sample` templates; the active swag subdomains are internal (list not published)). Access: `http://<GRAFANA_IP>:3000` from the LAN (LAN → DMZ routing), or via your reverse proxy / usual URL if you add one later.

### 2.3 The llama.cpp server (`llama.cpp-glm`)

- Image `ghcr.io/ggml-org/llama.cpp:server-vulkan`, started on **2026-12-14T19:46:15Z** (current boot of the raw counters).
- Active model (per `docker inspect`, Cmd): **Qwen4-35B-A3B-Q4_K_M** (`/models/Qwen4-35B-A3B-Q4_K_M-00001-of-00003.gguf`) + multimodal projector `mmproj-Qwen4-35B-A3B-Q8_0.gguf`, `--device Vulkan0,Vulkan1`, `-ngl 99`, context `-c 524288`, `-fa on`, quantized KV cache `-ctk q8_0 -ctv q8_0`, `--jinja`, and above all **`--metrics`** (that is the flag exposing `/metrics`).
- Models: bind `/mnt/disks/ai_500/models` → `/models` (rw).
- Note: the container is called « glm » but the model loaded today is Qwen4-35B-A3B — the container name did not follow the model changes.

Counters exposed by llama.cpp (the « raw » ones):

| Counter | Meaning |
|---|---|
| `llamacpp:prompt_tokens_total` | input tokens **without** cache (excludes cached tokens) |
| `llamacpp:prompt_tokens_cached_total` | input tokens served **from cache** (prompt caching) |
| `llamacpp:tokens_predicted_total` | **generated** (output) tokens |

**All three reset on every container restart.** That is the central problem this project solves: without it, any « total since the beginning » curve is wrong at every restart, and Prometheus — even with 120 days of retention — cannot recover from a counter reset.

Live value at the snapshot (2026-12-14T23:29Z, boot of 14/12 19:46Z): `prompt_tokens_total 575 877`, `prompt_tokens_cached_total 9,18207e+06`, `tokens_predicted_total 172 211`.

---
## 3. How each component works

### 3.1 llama-tokmeter (`meter.py` v7) — the heart of the setup

Container `llama-tokmeter`: image `python:3.12-alpine`, IP **<TOKMETER_IP>** on br1.5, `meter.py` bind-mounted read-only at `/meter.py:ro`, state directory `/state` → `/mnt/user/appdata/llama-tokmeter/state/`. Command: `python /meter.py`. Python **stdlib only** (no dependencies). Live script: `/mnt/user/appdata/llama-tokmeter/meter.py` (**v4**, 22.8 KB, deployed on 15/12/2026). Docker log limits set by the template: `--log-opt max-size=50m --log-opt max-file=1`.

Lifecycle:

1. **Poll**: every 5 s (`POLL_INTERVAL`, default lowered from 30 s to 5 s in v5), it scrapes `LLAMA_METRICS_URL` (default `http://<LLAMACPP_IP>:8080/metrics`) and reads the three raw counters.
2. **Delta/reset accumulation**: if the raw counter increased, `delta = new - old`; if it went **backwards** (llama.cpp restart), `delta = new` (the counter restarted from zero, so its new value *is* the delta). The permanent totals **never decrease** (defensive `max`).
3. **Persistence**: `state/state.json` written **atomically** after every change (`.tmp` file + `fsync` + `os.replace`) — survives container restarts, recreations and host reboots. A flush also happens on **SIGTERM/SIGINT** (graceful stop).
4. **One-shot seeding**: on the very first start (no state file), the permanent totals are seeded from Prometheus: `sum(increase(<metric>[120d]))` per metric, with `permanent = max(seed, raw value)`; if Prometheus is unreachable, fall back to the raw value. `SEED_RANGE` is configurable (default `120d`).
5. **Exposure**: a stdlib HTTP server serves the **Prometheus text format** on `0.0.0.0:9101` (`/metrics` and `/`).

Metrics exposed by the meter:

| Metric | Type | Content |
|---|---|---|
| `ai:prompt_tokens_permanent_total` | counter | cumulative uncached input tokens since meter install (survives restarts) |
| `ai:tokens_predicted_permanent_total` | counter | cumulative generated tokens |
| `ai:prompt_tokens_cached_permanent_total` | counter | cumulative cached input tokens (added in v2) |
| `ai:money_saved_eur_total` | counter | avoided API equivalent in EUR (v3, derived) |
| `ai:all_tokens_permanent_total` | counter | sum of the three permanent counters (v3, derived) |
| `ai:input_tokens_permanent_total` | counter | **all** input tokens = prompt + cached (v4 alias, derived) |
| `ai:output_tokens_permanent_total` | counter | clearer alias of `tokens_predicted_permanent_total` (v4, derived) |
| `ai:gpu_payback_days_24h` | gauge | days to amortize the GPU at the last-24-hours savings rate (**v4**, see §3.6; −1 = unknown/not profitable) |
| `ai:gpu_payback_days_3d` | gauge | days to amortize the GPU at the last-3-days savings rate (**v5.1**, §3.6; −1 = unknown/not profitable) |
| `ai:gpu_payback_days_7d` | gauge | same, 7-day average (**v4**, §3.6; −1 until enough history) |
| `ai:server_state` | gauge | live backend server state: 0 = idle, 1 = reading the prompt, 2 = writing, 3 = queued, 4 = thinking, 5 = writing a tool call, 6 = reloading the context (4–6 are maya; 1–2 also cover llama.cpp prompt processing / generating), −1 = unknown (**v5**; maya mapping **v6**, extended enum **v6.1**) |
| `ai:avg_tokens_per_day_3d` | gauge | average permanent tokens per day over a rolling 3-day window (**v5**; −1 = unknown) |
| `ai:avg_money_eur_per_day_3d` | gauge | average EUR saved per day over a rolling 3-day window (**v5**; −1 = unknown) |
| `ai:cache_hit_ratio` | gauge | input-token cache hit rate = cached / (prompt + cached), 0..1 (**v5**; −1 if no input tokens yet) |
| `ai:cache_hit_ratio_24h` | gauge | input-token cache hit rate over the **last 24 h** (sliding window) = increase(cached[24h]) / increase(input[24h]) from the permanent counters via Prometheus (**v7.4**; −1 if no input tokens in the window or unknown) |
| `ai:backend` | gauge | active inference backend: 0 = unknown, 1 = llama.cpp, 2 = maya (**v6**) |
| `ai:backends_count` | gauge | number of distinct backends currently monitored (multi-source; 1 for single-source) (**v7**) |
| `ai:backends_types` | gauge (info) | one series per monitored backend type, value 0/1, type in the `type` label (e.g. `ai:backends_types{type="maya"} 1`) (**v7**; info-metric format since **v7.1.1** — a plain string value broke the Prometheus parser) |
| `ai:tokmeter_version` | gauge (info) | meter version, value always 1, version in the `version` label (e.g. `ai:tokmeter_version{version="7.1.2"} 1`) (**v7.1**) |
| `ai:tokmeter_up` | gauge | 1 if the last poll succeeded, 0 otherwise |
| `llamacpp:caller_info` | gauge | attribution of the in-flight request, labels `caller` / `detail` / `model` (value 1 while active; series **absent when idle**) (**v7.5**; alias `ai:caller_info`). Since **v7.5.1**, for `openwebui-ui` callers the `detail` label is the account's display name (pseudo, from the audit `user.name`) instead of the email; since **v7.5.2** the pseudo applies to **every** audit-labeled caller, and the in-flight `detail` may carry a ` (supposé)` suffix when the caller comes from the conversation-continuity guess (`GET /attribution` then sets `"guess": true`) — **no new label**. |
| `llamacpp:caller_recent_info` | gauge | attribution of the recent completed requests, labels `caller` / `detail` / `model` / `index` (`index="0"` = most recent, up to 9 — bounded cardinality) (**v7.5**; alias `ai:caller_recent_info`). Since **v7.5.1**, same `detail` change for `openwebui-ui` callers; since **v7.5.2** the pseudo (email fallback) applies to every audit-labeled caller. `recent` keeps the audit certainty: **never** guessed, never suffixed. |

(Since v6 the exposed prefix is the neutral `ai:` instead of `llamacpp:` — consumers such as the Home Assistant integration and the Grafana dashboard were adapted accordingly.)

Behavior details:

- **Tariffs configurable via environment variables**: `PRICES_PROMPT_PER_MTOK` (0.0595), `PRICES_CACHED_PER_MTOK` (0.0108), `PRICES_OUTPUT_PER_MTOK` (0.3567) — EUR per million tokens. The script's default values match the Unraid template values.
- **Additive migration v1→v2**: old state files (without the cached bucket) are kept as-is; the cached bucket is seeded on the first successful poll with the same seeding logic.
- **Graceful degradation**: if llama.cpp stops exposing `prompt_tokens_cached_total`, the cached totals are **frozen** (a WARN is logged once), prompt/predicted continue, `up` stays 1.
- **v3**: the derived metrics (money, all_tokens) are computed **at render time** from the **rounded, exposed** values of the three counters — a consumer can therefore re-verify them exactly (`all_tokens` = exact sum of the three; money bit-identical to the Prometheus expression, measured gap `0.000e+00`).
- **v4 (15/12/2026)**: input/output aliases + **GPU payback gauges** (§3.6), recomputed in the background every 60 s by a dedicated thread (`payback_loop`) querying the Prometheus API (`PROMETHEUS_URL`, default `http://<PROMETHEUS_IP>:9090`); the `/metrics` handler only **reads cached values** — a scrape can never wait on Prometheus nor crash. GPU cost: `GPU_COST_EUR` (default **600**). Backups: `meter.py.v1.bak`, `meter.py.v2.bak`, `meter.py.v3.bak`.
- **v5 (16/12/2026)**: **live server state** (`llamacpp:server_state`: 0 idle / 1 prompt processing / 2 generating / −1 unknown), derived from `llamacpp:requests_processing` plus the inter-poll deltas of `prompt_tokens_total` and `n_decode_total` (live measurements on 16/12: the llama.cpp throughput gauges stay at 0 for a whole request and `tokens_predicted_total` only moves when the request completes — both unused); **rolling 3-day averages** (`avg_tokens_per_day_3d`, `avg_money_eur_per_day_3d`, window configurable via `AVG_WINDOW`, default `3d`, recomputed every 5 min by `average_loop` from the Prometheus history of the permanent counters — under-report until the window is fully filled); **cache hit ratio** (`cache_hit_ratio` = cached / (prompt + cached) over the permanent totals — the raw cached total has existed since v2 as `prompt_tokens_cached_permanent_total`). Validated live on 2026-12-16 (1→2→0 transitions observed during a real request). The default poll interval drops from 30 s to **5 s** (more responsive `server_state`) ; disk/log footprint stays small: `state.json` is only rewritten when a permanent total actually changed (existing behaviour) and the « totals updated » log is throttled to **1 line / 60 s** (`LOG_MIN_INTERVAL`), while a llama.cpp counter restart is always logged immediately.
- **v6 (18/12/2026)**: **multi-backend** — llama.cpp (OpenMetrics body) and maya (JSON engine-status body) are both supported, with **automatic backend detection** per poll from the response format; `BACKEND=auto|llamacpp|maya` pins the backend (a mismatched body fails the poll and keeps the totals). Maya mapping: `totals.prompt_tokens` → prompt, `totals.reused` → cached, `totals.output_tokens` → output; `live.state` → `server_state` (idle→0, prefill/prompt_processing→1, decode/generating/writing→2, queued→3). The permanent engine (state.json, money, payback, averages, cache hit ratio) is unchanged and backend-agnostic. Exposed metrics moved to the neutral `ai:` prefix and a new `ai:backend` gauge reports the active engine. Offline tests: `meter/test_meter_v6.py` (8 scenarios) plus a live `/metrics` smoke test against a maya stub.
- **v6.1 (19/12/2026)**: **precise maya server states**. From maya's own web monitor the `server_state` enum is extended with maya-specific codes: `reading` → 1 (reading the prompt), `generating` + free-form `live.phase` refined — `thinking`/`reasoning` → 4, `tools`/`tool` → 5 (unknown phases stay at 2 = writing), `live.queued > 0` while idle → 3, and the context `reload` block (`waiting`/`running`) → 6. The llamacpp-compatible values (0/1/2/3, −1) are unchanged, so existing consumers keep working; consumers wanting the finer states just read the new codes.
- **v7 (20/12/2026)**: **multi-source monitoring**. `LLAMA_METRICS_URLS` (comma-separated list of endpoints) lets the meter poll several backends at once; `LLAMA_METRICS_URL` (single URL) is kept for v6 compatibility. Each source is polled independently, its backend auto-detected (llama.cpp or maya), and the **permanent totals are cumulated across all sources** (the delta/reset engine is unchanged). The global `server_state` is the **most active** state among all sources (generating > prompt > queued > idle). Two new gauges report what is monitored: `ai:backends_count` (number of distinct backends) and `ai:backends_types` (the types). Per-source deltas are tracked in `prev_poll_by_url` so a restart on one source does not corrupt the others.
- **v7.1 (20/12/2026)**: the meter **exposes its own version** via the info metric `ai:tokmeter_version{version="X.Y.Z"} 1` (standard OpenMetrics info-metric pattern: value always 1, the version in a label). The Home Assistant integration reads this label to display the meter version.
- **v7.1.1 (20/12/2026)**: **fix** — `ai:backends_types` was first exposed as a gauge with a **string value** (e.g. `maya`), which broke the Prometheus parser (`strconv.ParseFloat: parsing "maya"`) and took the whole scrape **down** (no metric updated). It is now an **info metric** with a `type` label and 0/1 values (one series per type), which Prometheus parses correctly. Scrape health restored.
- **v7.1.2 (20/12/2026)**: **fix** — the `VERSION` constant was not bumped in v7.1.1, so the meter still reported `7.1.0` in its version label. Bumped to `7.1.2`.
- **v7.2 (21/12/2026)**: the **GPU payback** gauges now tolerate Prometheus gaps — when the exact 24 h/3 d/7 d-ago sample is missing, the meter falls back to the **nearest available sample** and divides by the **real elapsed time** (instead of assuming exactly 1/3/7 days), with **per-window warnings**. This keeps the payback figures meaningful across scrape outages (such as the v7.1.1 string-metric incident).
- **v7.4 (21/12/2026)**: **24 h sliding-window cache hit ratio** — new gauge `ai:cache_hit_ratio_24h` = increase(cached[24h]) / increase(input[24h]), computed from the permanent counters via Prometheus (same pattern as the rolling averages, refreshed by `average_loop` every 5 min; the `/metrics` handler only reads the cached value). Unlike the lifetime `ai:cache_hit_ratio` it measures the **last 24 hours only**. 0..1, −1 = unknown (no input tokens in the window, or Prometheus query failed — warned once per failure episode). Window configurable via `CACHE_RATIO_WINDOW` (default `24h`).
- **v7.5 (25/12/2026)**: **attribution des appelants** — chaque requête du moteur (tableau `requests` de la source maya) est corrélée à son appelant via deux sources montées en **lecture seule** : le **log d'audit open-webui** (`AUDIT_LOG_PATH`, défaut `/audit/audit.log` — les entrées `chat/completions` avec `usage` sont appariées par `output_tokens` + `input_tokens` ≈ `prompt_tokens`, timestamp dans `[time − 30 s, fin + 120 s]` ; le timestamp d'audit = **fin** de la requête, calibré empiriquement le 25/12/2026) et la **DB SQLite n8n** (`N8N_DB_PATH`, défaut `/n8n-db/database.sqlite`, mode WAL → le dossier doit être monté ; ouverte en `mode=ro`) : `agents_observation_locks` → `n8n:memory:reflector` / `n8n:memory:observer`, `agent_execution` → `n8n:builder` (thread builder) ou `n8n:workflow:<tg-id>` (threads `workflow:...`) ; les timestamps DB sont des chaînes **UTC** naïves (calibrées contre les epoch-ms des timelines). Routage par user-agent : `opencode*` → `opencode-cli`, `Mozilla*` → `openwebui-ui`, tout autre UA API → `n8n-api` puis affinement via la DB n8n, aucun appariement → `inconnu`. Exposition : `GET /attribution` (JSON `{"enabled", "current", "recent"}` — `recent` = 50 dernières requêtes labelisées, `current` = requête en vol d'après `live`) + métriques `llamacpp:caller_info` / `llamacpp:caller_recent_info` (index 0..9) avec alias `ai:`. Env : `ATTRIB_ENABLED` (défaut `true` ; `false` = comportement v7.4 inchangé), `AUDIT_LOG_PATH`, `N8N_DB_PATH`. Performance : le log d'audit est lu en **tail** (offset octet en mémoire + buffer borné à 2000 entrées, rotation gérée), la DB n8n est requêtée au plus toutes les 15 s, le tout dans la boucle de poll — le handler `/metrics` ne fait que lire des caches (pattern payback). Fichiers absents → attribution dégradée sans crash (WARN au démarrage, remontée automatique si le mount apparaît plus tard). Limite connue : les exécutions n8n du builder durent parfois plusieurs heures (attente HITL), le matching temporel peut donc sur-attribuer `n8n:builder` pendant ces fenêtres.
- **v7.5.1 (25/12/2026)**: pour les appelants `openwebui-ui`, le label `detail` affiche désormais le **pseudo du compte** (`user.name` de l'audit open-webui) au lieu de l'email ; l'email reste le repli si le compte n'a pas de nom. Aucun changement de format de métrique ni d'environnement.
- **v7.5.2 (25/12/2026)**: **devinette d'attribution par continuité de conversation** + **pseudo généralisé**. (1) *Devinette du `current`* : quand la requête en vol (d'après `live` : state actif, `prompt_tokens`) ne matche **ni** les verrous/executions n8n (qui gardent la priorité) **ni** une entrée audit (normal : l'audit n'est écrit qu'en **fin** de requête), la dernière entrée audit **déjà labelisée** terminée dans les 15 dernières minutes (`GUESS_MAX_AGE_S` = 900) est candidate si le prompt en vol ∈ [`prompt_prec` + `output_prec` − 512, `prompt_prec` + `output_prec` + 4000] (`GUESS_MARGE_BASSE` / `GUESS_MARGE_HAUTE` — la requête suivante d'une conversation = prompt précédent + output précédent + nouveau message ; cas réel validé le 25/12/2026 : 156251 + 1900 = 158151 attendu vs 158312 en vol, écart +161). Le `current` porte alors le caller de la source avec le detail suffixé ` (supposé)` et `"guess": true` dans `GET /attribution` ; **aucun nouveau label Prometheus** (panneaux Grafana figés sur caller/detail/model/index) — la série `llamacpp:caller_info` pendant la génération porte simplement le detail suffixé. `recent` (requêtes terminées) reste **inchangé** : certitude audit, jamais de suffixe, jamais de devinette. (2) *Pseudo généralisé* : le `detail` des appelants labelisés via audit est désormais le **pseudo du compte** (`user.name` prioritaire, repli `user.email`) pour **tous** les appelants (`opencode-cli`, `n8n-api`, `openwebui-ui`) — généralisation de la règle v7.5.1 (alors limitée à `openwebui-ui`) ; le suffixe ` (supposé)` de la devinette s'applique par-dessus (ex. `cywa (supposé)`). Le `model_id` reste un label `model` distinct, jamais mélangé au detail. Aucun changement de format de métrique ni d'environnement ; `ATTRIB_ENABLED=false` inchangé. Tests hors-ligne : `meter/test_attribution.py` (7 scénarios : continuité valide, écart hors bornes, priorité n8n, entrée trop vieille, shape JSON `guess`, pseudo prioritaire, repli email).
- Clock: every log line is prefixed with a local ISO timestamp; totals are logged on every update, with the mention « (llama.cpp counter restarted) » when a reset is detected.

### 3.2 Prometheus

- Container `Prometheus`, image `prom/prometheus` (**version 3.17.0** verified via `prometheus --version`), IP **<PROMETHEUS_IP>:9090**.
- Started on 2026-12-14T22:12:24Z (run2 backfill recreation; this is the **second and last** restart — see §5).
- Arguments (as in the template and `docker inspect`): `--config.file=/etc/prometheus/prometheus.yml --storage.tsdb.path=/prometheus --storage.tsdb.retention.time=120d --storage.tsdb.retention.size=30GB --web.enable-lifecycle`.
- Data: `/mnt/user/appdata/prometheus/data`; config: `/mnt/user/appdata/prometheus/prometheus.yml` (ro).
- **Global scrape every 5 s**, evaluation 30 s.
- Configured jobs: `prometheus` (itself), `node-exporter` (<NODE_EXPORTER_IP>:9100), `intel-gpu-exporter` (<GPU_EXPORTER_IP>:8080), **`llama-cpp`** (<LLAMACPP_IP>:8080, instance `tower-llamacpp`), **`llama-tokmeter`** (<TOKMETER_IP>:9101, instance `tower-llamacpp`), `xemaya` (<XEMAYA_IP>:8095, instance `tower-xemaya` — target powered off, pre-existing `up=0`), `otel-collector` (<OTEL_IP>:8889).
- **v3.17 pitfall, documented**: the flag `--storage.tsdb.allow-overlapping-blocks` **no longer exists** (removed upstream; since v3, overlapping blocks are always allowed). Adding it would make startup fail (« unknown long flag ») — a fact discovered during the backfill and immortalized in `recreate_prometheus.sh`.
- Prometheus **hot-loads** new block directories at runtime (used by backfill run3) and its compactor aggressively merges overlapping blocks (hence the surgery via admin API during runs 1 and 2).
- The admin API (`--web.enable-admin-api`) is **only enabled on the temporary maintenance instance** isolated from the network, never on prod (§9.4).

### 3.3 Grafana

- Container `Grafana`, image `grafana/grafana:latest` (**13.4.0** verified via `/api/health`), IP **<GRAFANA_IP>:3000**, started on 2026-12-08T22:04:51Z (never restarted since).
- Admin credentials set via env variables (`GF_SECURITY_ADMIN_USER`/`GF_SECURITY_ADMIN_PASSWORD`).
- **File-based provisioning** (read-only mount of `/mnt/user/appdata/grafana-monitoring/provisioning`): provider `tower-monitoring`, folder « Tower Monitoring », path `/var/lib/grafana/dashboards` (→ `/mnt/user/appdata/grafana-monitoring/dashboards/`), **`updateIntervalSeconds: 30`** — any JSON file change is picked up in ≤ 30 s **without restarting Grafana** (that is how panels 11/12 were patched in place).
- Dashboard **`llama.cpp - Tower LLM`** (uid `tower-llamacpp`, file `llama-cpp.json`, 14 panels):

| Panel | Type | Content |
|---|---|---|
| 1–6 | stat | Generation, Prompt processing, Cache hit, Requests processing, Deferred, Max seq length (real-time server health) |
| 7 | timeseries | Token throughput |
| 8 | timeseries | Requests & busy slots |
| 9 | timeseries | **« Cumulative tokens »** — **raw per-boot counters** (`llamacpp:prompt_tokens_total`, `llamacpp:tokens_predicted_total`): they reset on every restart. **Kept as-is on purpose** (« current boot » view). |
| 11 | timeseries | **« Cumulative tokens (permanent) »** — the meter's permanent series, with **`spanNulls: true`** in `fieldConfig.defaults.custom` to chain micro-gaps (run2 addition, diff = exactly 1 line) |
| 12 | stat | **« Money saved (total) »** — see §3.4 and §6.3 |
| 13–14 | stat / table | **Attribution (v7.5.2)** — id 13 « Appelant en cours » (`llamacpp:caller_info`, repli `idle`), id 14 « 10 dernières requêtes » (`llamacpp:caller_recent_info`, transformations organize/convertFieldType/sortBy) ; resyncés dans le fichier du repo `grafana/llama-cpp.json` |

### 3.4 The « Money saved » panel (Grafana, id 12)

`stat`-type panel: unit `currencyEUR`, **3 decimals** (the total being < 1 EUR, 3 decimals for readable resolution), `colorMode: value`, `graphMode: area` (sparkline), continuous green color, `lastNotNull` reduction. Exact expression (file `llama-cpp.json`):

```
(llamacpp:prompt_tokens_permanent_total{job="llama-tokmeter"} * 0.0595 + llamacpp:prompt_tokens_cached_permanent_total{job="llama-tokmeter"} * 0.0108 + llamacpp:tokens_predicted_permanent_total{job="llama-tokmeter"} * 0.3567) / 1000000
```

Tariffs: input €0.0595/M, cached €0.0108/M, output €0.3567/M. This expression is **identical** to the one computed by the meter itself (`llamacpp:money_saved_eur_total`) — both paths were cross-checked (gap `0.000e+00`, run4).

### 3.5 Home Assistant

- Home Assistant runs on a **Raspberry Pi**, elsewhere on the LAN. LAN → `<DMZ_SUBNET>/24` routing exists (confirmed by the user), so the Pi scrapes the meter **directly**, without relay or proxy.
- **Key limitation (2026)**: the Home Assistant **built-in** `prometheus:` integration is **export-only** — it *pushes* HA states **toward** Prometheus; it cannot *import* metrics from a bare exporter. First answer: **`rest:`** sensors (built-in, inbound direction). Final answer: the **custom `llama_meter` integration** (§7), installed via the **Home Assistant Marketplace** from the **GitHub mirror** `https://github.com/jonathancywa/llama-meter-ha` (working source: the local Gitea §8, auto-mirrored — §7), which replaces the `rest:` sensors — same data, no YAML, 7 entities (6 sensors + 1 binary) including GPU payback.
- Documented alternative (not retained): the **« Prometheus Sensors »** integration (alessandroste/prometheus-sensors, Marketplace — ex-HACS), PromQL-based — but it requires a full Prometheus API (e.g. `http://<PROMETHEUS_IP>:9090`), not our simple exporter.
- Marketplace installation, entities and migration from `rest:`: §7.

### 3.6 meter.py v4 & GPU payback

v4 (15/12/2026) adds two **payback gauges**: how long it takes, at the current savings rate, for the GPU card (purchase price `GPU_COST_EUR`, default **600 €**) to be amortized by the avoided API money.

**Formulas** (as actually implemented in `compute_payback()`, code in §6.8):

- `avg24 = (meter's current money − llamacpp:money_saved_eur_total in Prometheus at T−86,400 s) / 1` → **€ per day** over the last 24 h;
- `avg3 = (meter's current money − llamacpp:money_saved_eur_total in Prometheus at T−259,200 s) / 3` → **€ per day** averaged over 3 days (**v5.1**);
- `avg7 = (meter's current money − llamacpp:money_saved_eur_total in Prometheus at T−604,800 s) / 7` → **€ per day** averaged over 7 days;
- `payback_days = GPU_COST_EUR / avg` if `avg > 0`, otherwise **−1**.

Historical values are read via the Prometheus API (`/api/v1/query?...&time=<epoch>`, `PROMETHEUS_URL`, default `http://<PROMETHEUS_IP>:9090`). The computation is **refreshed at most every 60 s** by a dedicated thread; the `/metrics` handler only reads the cache — **Prometheus down → −1, the scrape never crashes** (a WARN is logged once per failure episode, then on recovery).

**−1 semantics**: « not yet profitable » / insufficient history. That is: either the average is non-positive (no recent traffic), or the instant T−86,400 s / T−259,200 s / T−604,800 s does not exist yet in Prometheus (the `llama-tokmeter` job only dates from 14/12/2026). The HA integration translates −1 into an **unavailable** entity — normal behavior, not a bug (§7).

**Measured values**:

| Timestamp | `gpu_payback_days_24h` | `gpu_payback_days_7d` | Reading |
|---|---|---|---|
| 15/12/2026 (first measurement, v4 deployment) | ≈ **1,290 days** (avg ≈ €0.465/day) | **−1** | insufficient 7-day history |
| **16/12/2026T00:22:09Z** (snapshot §9.6) | **1,262.76 days** (avg ≈ €0.475/day) | **−1** | same |

In other words: at the current rate (~€0.475/day saved), a €600 GPU pays back in ~3.5 years; the 24 h gauge moves with traffic, and the 7 d gauge will stay at −1 until Prometheus has 7 days of meter history (i.e. around 21/12/2026, barring outages).

---

### 3.7 CI pipeline — Docker image published on tag (Gitea Actions → registry <REGISTRY_IP>)

Since 2026-12-16 the repository carries a Gitea Actions pipeline (`.gitea/workflows/publish-image.yml`) that builds the **llama-tokmeter** image (`meter/Dockerfile`: `python:3.12-alpine` + `meter.py`, healthcheck included) and publishes it to the **local registry `<REGISTRY_IP>:5000`** (plain HTTP, anonymous push accepted — verified 2026-12-16):

- **Trigger**: push of a `v*` tag (or manual dispatch). Published images: `<REGISTRY_IP>:5000/llama-tokmeter:<tag>` and `:latest`.
- **Builder**: [buildah](https://buildah.io) (`quay.io/buildah/stable`; **global** `--storage-driver vfs` flag — bud and push must share the same store, else "push: image not known" — and `--tls-verify=false` for the plain-HTTP push; the image ships `curl`, not `wget`) — **no Docker daemon required**; the source is fetched as a tarball of the tag (public repository), so no checkout nor node either. The job container runs **privileged** (see runner prerequisite below).
- **Unraid side**: simply `docker pull <REGISTRY_IP>:5000/llama-tokmeter:latest` — the registry must first be declared insecure in dockerd (`<REGISTRY_IP>:5000` in `insecure-registries`, then restart the Docker daemon). Environment variables and state volume (`/state`) unchanged compared to the current template (§6.7).
- **Prerequisite — runner**: Gitea Actions requires an online runner. Template provided: `templates/my-gitea-runner.xml` (image `gitea/runner:6.2.1` — the binary was renamed from `act_runner` in v5, v6.x requires Gitea ≥ 1.26.2; Docker socket mounted, persistent state in `/data`, IP <RUNNER_IP>, label `ubuntu-latest`). Configuration: `/mnt/user/appdata/gitea-runner/config.yaml` (variable `CONFIG_FILE`) sets `container.privileged: true` — required because `buildah bud` needs CAP_SYS_ADMIN inside the job container. Setup: registration token from Gitea (repo → Settings → Actions → Runners, API endpoint `POST …/actions/runners/registration-token`), pasted into the template variable, then start (self-registration on first boot). ⚠️ The Docker socket + privileged job containers grant root-equivalent host access: trusted-DMZ container only.
- **Release procedure**: `git tag -a vNEXT -m "…" && git push origin vNEXT` → the image is published automatically. (2026-12-17: first successful run — run 12 on tag v5.0.1; `v5.0.1` + `latest` published to <REGISTRY_IP>:5000 and `docker pull` verified on tower.)

#### Automatic update on tower — script + scheduler + CI deploy (2026-12-17)

**Why this chain exists**: Unraid's native update mechanism (Docker tab "Check for updates", Community Applications auto-update) **does not consult private registries** — `<REGISTRY_IP>:5000` (plain HTTP) is invisible to them, and a template-managed container's `:latest` tag never updates itself. Hence a dedicated chain, deployed on 2026-12-17 (first target: **v5.1.0**).

- **Script**: `/boot/config/scripts/update-tokmeter.sh` — **persistent** location (USB flash `boot/config`; `/usr/local/bin` and `/root` are RAM on Unraid). Minimal deps: bash, jq, docker, flock — **no curl** on the host, HTTP goes through `/dev/tcp`. Logic:
  1. `flock` lock (no overlap possible);
  2. registry `:latest` digest via the `Docker-Content-Digest` header (Accept: OCI + Docker manifest mediatypes);
  3. comparison with the **actual** digest of the running container's image (`docker inspect` → RepoDigests) and with the local `:latest` — equal → log "up-to-date", exit 0 (idempotence verified);
  4. otherwise: `docker pull` (+ extra tags via `--tag vX.Y.Z`), then **verify** the pulled digest == registry digest;
  5. **recreate**: the full `docker run` command is derived live from the current container's `docker inspect` (jq) — image, network `br1.5` + IP `<TOKMETER_IP>` + MAC, `/state` bind, **all** environment variables, **all** labels incl. `net.unraid.docker.*` (icon/managed/webui — the `my-llama-Tokmeter.xml` template is not used for recreation), log opts, restart policy, entrypoint/cmd, workdir → stop/rm/run. **Safety**: if the run fails, one retry with the **old** (still-local) image + CRITICAL log — the container must never end up absent;
  6. **verify**: container Up + `http://<TOKMETER_IP>:9101/metrics` answering `tokmeter_up` (`/dev/tcp` probes, 60 s max).

  Modes: `--check` (digest comparison only — exit 2 on drift), `--dry-run` (prints the planned `docker run` command, changes nothing), `--tag vX.Y.Z` (pull an extra tag), default = full. Exit codes: **0** = up-to-date or success, **1** = error, **2** = drift detected (check/dry-run). Persistent log: `/mnt/user/appdata/llama-tokmeter/update.log` (timestamp, old/new digests, action, verification).
- **Scheduler**: cron **every 15 minutes**. On Unraid the crontab (`/var/spool/cron`) lives in RAM and does not survive reboots: the entry is stored in `/boot/config/scripts/tokmeter.cron` and reinstalled idempotently at every boot by `/boot/config/scripts/tokmeter-cron-install.sh`, invoked by a **single line** appended to `/boot/config/go` (backed up as `go.bak-<date>` first). The same hook also restores the deploy key into `/root/.ssh` (RAM).
- **CI deploy**: the workflow's `deploy` job (§3.7, `needs: build-push`, `v*` tags only — skipped on `workflow_dispatch`): after the image is published it SSHes to tower with a dedicated ed25519 key stored in the Gitea Actions secret **`DEPLOY_SSH_KEY`** (created via the API `PUT /repos/{owner}/{repo}/actions/secrets/{name}` with `{"data": …}` — Gitea 28.4 accepts the plaintext value, sealed server-side). On tower, that key carries a **forced command** in `authorized_keys`: `command="/boot/config/scripts/update-tokmeter.sh",no-port-forwarding,no-X11-forwarding,no-agent-forwarding,restrict` — whatever the workflow sends (even `ssh … 'ls'`), **only the update script runs** (restriction proven on 2026-12-17). The private key is generated and stored **on tower only** (`/boot/config/ssh/deploy_tokmeter`, never in the repository nor off tower); if the secret is empty, the job skips cleanly with a warning.
- **First automated deployment**: v5.1.0 (digest `11a13f22…`) — `state.json` preserved (no reset: money **€2.3745**, **135,446,190** permanent tokens unchanged), Unraid labels intact, IP `.50` kept, Prometheus scrape still OK.

## 4. Chronological deployment history (UTC)

| Date/time (UTC) | Event |
|---|---|
| **2026-12-08 ~21:48–21:50Z** | Creation of the `llama-cpp` scrape job in Prometheus: **first raw data kept**. (The monitoring container's Grafana starts at 22:04:51Z.) |
| **2026-12-10 ~20:45Z → 2026-12-14 ~12:50Z** | **llama.cpp-glm outage**: the server is down ~3 days 16 h. The raw counters do not move; the backfill represents it as a plateau (§5). |
| **2026-12-14 ~21:27Z** | Creation of the **llama-tokmeter** container (`llama-tokmeter` job added to prometheus.yml). First live sample: **21:27:51.060Z**, prompt = 1,391,796, predicted = 401,301. One-shot seeding from `sum(increase(...[120d]))`. |
| **2026-12-14 21:3x–21:5xZ** | **Backfill run1** (grid of raw marks, with gaps) then **correction**: the initial anchor was wrong (first *mark* of `query_range` at 21:28:15 instead of the first real *scrape* at 21:27:51.060Z). Surgery via admin API on an isolated maintenance Prometheus instance (`delete_series` + `clean_tombstones`), then injection of the corrected blocks. **1 Prometheus stop: 21:54:08Z → 21:56:10Z.** |
| **2026-12-14 22:11:28Z → 22:12:28Z** | **Backfill run2**: continuous 300 s grid with carry-forward during outage ranges (1,724 points/metric, 73 ULID blocks injected). Grafana dashboard patched by file: `spanNulls: true` on panel 11 (picked up in ≤ 30 s by provisioning, no Grafana restart). |
| **2026-12-14 22:26:24Z** | **meter.py v2** (cached bucket) — the only approved llama-tokmeter restart. First live cached sample: **22:26:27.973Z = 28,646,611**. Cached seeding: `raw cached=6,629,110 | prometheus seed cached=28,646,611 | permanent cached=28,646,611`. |
| **2026-12-14 22:2x–22:31Z** | **Backfill run3** (cached series): **hot, no Prometheus restart, no delete_series** — 74 blocks injected via `cp -a`, loaded in ~1 min. Grafana money panel (id 12) added by file (backup `.bak-20261214-money`). Money at 22:31:04Z: **€0.561956**. |
| **2026-12-14 ~22:4xZ** | **run4**: LAN publishing attempt `-p <TOWER_LAN_IP>:9101:9101` → **proven impossible** on macvlan (6 experiments, §2.2), container definition rolled back. **meter.py v3** (derived money + all_tokens metrics). Container recreated at **22:49:51Z** — state survives every cycle (prompt 1,497,021 → 1,499,691, never below). |
| **2026-12-14 22:53:48Z** | **llama-tokmeter-relay** deployed (socat, `<TOWER_LAN_IP>:9101` → `<TOKMETER_IP>:9101`, default bridge network). |
| **2026-12-14 22:58Z** | **Relay removed**: the user confirms their LAN reaches **directly** `<DMZ_SUBNET>/24`. The relay became useless. Rollback executed: `docker rm -f llama-tokmeter-relay` + `docker rmi alpine/socat:latest`; closure verified (no more listener on 9101 on the LAN side, meter and Prometheus scrape intact). |
| **2026-12-15** | Home Assistant integration finalized as a first approach (direct `rest:` sensors; see §7 for the replacing version). Writing of this documentation. |
| **2026-12-15 ~23:2x–23:5xZ** | **meter.py v4** (input/output aliases + `gpu_payback_days_24h`/`_7d` gauges, §3.6): backups `meter.py.v3.bak` + dated state backup. Container **recreated twice** during deployment (last start **23:35:40Z**) — **counters verified continuous** (permanent totals never went backwards). Prometheus already scrapes the new metrics (end-to-end verified). |
| **2026-12-15 22:42:18Z** | **gitea** container deployed (§8): `gitea/gitea:latest` (**28.4.0**), <GITEA_IP>:3000 on br1.5, data `/mnt/user/appdata/gitea`, admin user `cywa`. Public repos `cywa/llama-monitoring` and `cywa/llama-meter-ha` created — anonymous HTTP clone verified (working source; the HA install would later go through the GitHub mirror, §7). Template `my-Gitea.xml`. |
| **2026-12-15/16** | **HA integration `llama_meter` v1.0.0** (§7): developed, translated (FR/EN), pushed to Gitea (working source), replicated to the GitHub mirror `https://github.com/jonathancywa/llama-meter-ha`, installed via the Home Assistant **Marketplace** (HA 2026.11+, ex-HACS — GitHub repos only, §7); replaces the `rest:` sensors. Unraid templates updated/created: `my-llama-Tokmeter.xml` (GPU_COST_EUR, PROMETHEUS_URL, log-opt), `my-Gitea.xml`, `my-fwupd-arc.xml`, `my-xestrata-lab.xml` (§6.7). |
| **2026-12-16 00:22:09Z** | Documentation snapshot (§9.6): money **€1.1269**, 24 h payback **1,262.76 d**, 7 d **−1**. Update of this documentation (v4, Gitea, HA, templates). |
| **2026-12-18** | **meter.py v6**: multi-backend (llama.cpp + maya), automatic backend detection, neutral `ai:*` metric prefix, `ai:backend` gauge, `BACKEND` env var; Home Assistant integration adapted. Branch `feature/multi-backend` merged to main, tagged `v6.0.0`. |
| **2026-12-17** | **meter.py v5.1**: third payback gauge `llamacpp:gpu_payback_days_3d` (3-day window = 259,200 s, same computation as the 24 h / 7 d ones, §3.6). On the Home Assistant `llama_meter` integration side: six "(formatted)" sensors (readable string state, adaptive k/M/Md unit) + "GPU payback (3 d)" entity. Container still to deploy (tag `v5.1.0` → kaniko image → Unraid template); end-to-end verification to record after deployment. |
| **2026-12-17** | **v5.1.0 deployed** (registry digest `11a13f22…`) via the new **automatic update chain** (§3.7): script `/boot/config/scripts/update-tokmeter.sh` + 15-min cron reinstalled at boot via `/boot/config/go` + CI `deploy` job (ed25519 forced-command key, Gitea secret `DEPLOY_SSH_KEY`). Counters **preserved with no reset** (money €2.3745, 135,446,190 tokens), Unraid labels + IP `.50` + Prometheus scrape intact. Minor incident during bring-up: the docker CLI did not accept `--mac` (→ `--mac-address`, handled by detection); service restored ~40 s on the old image pending the fix. |

**The LAN relay (history).** Created on 14/12 22:53:48Z because run4 had just proven that no `-p` port publishing is possible for a macvlan container. Exact command used:

```
docker run -d --name llama-tokmeter-relay --restart unless-stopped \
  -p <TOWER_LAN_IP>:9101:9101 \
  alpine/socat TCP-LISTEN:9101,fork,reuseaddr TCP:<TOKMETER_IP>:9101
```

Removed 5 minutes later (22:58Z): the existing LAN → DMZ routing made the relay redundant. Its full documentation (with verification outputs) remains in `backfill/run4/README_relay.md`. Its rollback had no other effect than `docker rm -f llama-tokmeter-relay` (nothing else to clean: no state, no config).

---

## 5. The backfill: why, how, limits

### 5.1 Why

The meter only exists since **2026-12-14 ~21:27Z**. Before that, no permanent series existed in Prometheus, and llama.cpp's raw counters reset on every restart (including a ~3-day-16-h outage on 10–14/12). Goal: a « lifetime total » curve that is **continuous and jump-free**, from the oldest kept data up to the live meter, with an exact seam.

### 5.2 What « 120 days » means here (important limit)

Prometheus' raw history only goes back to **2026-12-08T21:50:00Z** — the creation date of the `llama-cpp` scrape job, i.e. ~6 days, **not 120 days**. Retention (120 d / 30 GB) is **irrelevant** here: the limit is the job's age, not retention. Measured consequence: ~96 % of the total accumulated by the meter accumulated **within this kept window** — hence small seam offsets (§5.4).

### 5.3 Method (common to the three runs)

1. **Raw marks retrieval**: `query_range` on the raw counters at 60 s steps, in 7-day chunks sharing their boundary marks (equality assertion at boundaries — zero loss between chunks).
2. **Telescoping cumulative reconstruction with reset detection**: `cum += (v - prev)` if growing, else `cum += v` (the counter was reset). Same principle as the meter, applied offline.
3. **300 s output grid** with **carry-forward** (run2/run3): each 300 s mark receives either the reconstructed value or the last known value (plateau during outages) — no more gaps.
4. **Constant-offset seam**: `offset = meter's first live value - last reconstructed value`, applied to the whole series; the last emitted point is set **exactly** on the first live value (whole snap by construction), head clamped to 0, monotonicity assertion.
5. **OpenMetrics emission** (timestamps in **seconds**, verified) → `promtool tsdb create-blocks-from openmetrics` → ULID blocks (ownership `65534:65534`) → `cp -a` into `/mnt/user/appdata/prometheus/data/` (run1/run2, with restart) or hot load (run3, no restart).

### 5.4 The three runs and the correction

| Run | Scope | Grid | Injection | Prometheus restart |
|---|---|---|---|---|
| run1 (+ correction) | prompt + predicted | raw marks (with gaps) | 30 blocks, then corrected blocks | **1 stop: 21:54:08 → 21:56:10Z** (tombstone surgery) |
| run2 | prompt + predicted | continuous 300 s + carry-forward (1,724 pts/metric) | 73 blocks, 3,448 samples | **1 stop: 22:11:28 → 22:12:28Z** |
| run3 | cached | continuous 300 s + carry-forward (1,736 pts: 638 raw + 1,098 carried) | 74 blocks, 1,736 samples | **none** (hot load ~1 min) |

**Seam offsets** (all below the 2 % alert threshold):

| Metric | Offset | % of the 1st live sample |
|---|---|---|
| permanent prompt | **+21,901** | 1.57 % |
| permanent predicted | **+1,193** | 0.30 % |
| permanent cached | **+149,450** | 0.52 % |

**Exact seam**: last backfill point (anchor 21:25:00Z, run1/run2) = **1,391,796 / 401,301** = the meter's first live sample (**21:27:51.060Z**). For the cached series: anchor = largest multiple of 300 s strictly **below** the first live sample (22:26:27.973Z, 87 s earlier), anchor value = **28,646,611** = first live sample.

**Outage plateaus** (carry-forward during the llama.cpp outage of 10/12 20:45Z → 14/12 12:50Z): prompt **681,424**, predicted **233,192**, cached **20,930,460** — flat sections, not gaps.

**Verifications**: run1 `bf_verify.py` 20/20 PASS (including after compaction); run2 `bf_verify2.py` (1,733 marks at 300 s, all deltas exactly 300 s, monotone, raw counters bit-identical on 25 random marks/metric); run3 `bf_verify3.py` 11/11 PASS (continuous grid across the seam, exact snap, raw counters bit-identical on 20 marks).

### 5.5 The detail that broke run1: marks ≠ scrapes

`query_range` at 60 s only returns clock **marks**. The first visible mark (21:28:15Z, value 1,429,855) is ~38,000 tokens **after** the first real **scrape** of the meter (21:27:51.060Z, value 1,391,796 — the meter was starting up at ~700 tok/s). Seaming on the first mark would have created a visible dip. The correction located the real first sample via **binary search on series existence + `timestamp()`**, then all of run2 was rebuilt around it.

### 5.6 Engineering lessons (not to be forgotten)

1. **OpenMetrics/promtool: timestamps in SECONDS** (verified: 1760000000 → stored 1760000000000 ms).
2. **promtool's stdout must go to a file, never through a pipe** — `| head` causes a SIGPIPE that aborts/races the process (hence `run2/promtool_out.txt`).
3. Prometheus v3 **hot-loads** injected blocks and its compactor **aggressively merges** overlapping blocks: an erroneous injection can be « melted » into the on-disk blocks before being detected. Surgical removal goes through the admin API (`delete_series` + `clean_tombstones`) on a **temporary maintenance instance isolated from the network** — prod has no admin API.
4. **v3.17 has no `--storage.tsdb.allow-overlapping-blocks`** (see §3.2); the Prometheus template was therefore not modified, and `recreate_prometheus.sh` freezes the original arguments.

---

## 6. The important code

### 6.1 meter.py (v3→v4) — delta/reset accumulation (core)

Excerpt from `poll_once()` in `/mnt/user/appdata/llama-tokmeter/meter.py` (identical in v3 and v4):

```python
    with LOCK:
        if not state["seeded"]:
            seed_from_prom(raw_p, raw_d, raw_c)
            return
        # Delta per metric: normal increase, or the whole new (post-restart)
        # value if the raw counter went backwards (container restarted).
        if raw_p >= state["last_prompt"]:
            dp = raw_p - state["last_prompt"]
        else:
            dp = raw_p                      # reset : le nouveau compteur EST le delta
        if raw_d >= state["last_predicted"]:
            dd = raw_d - state["last_predicted"]
        else:
            dd = raw_d

        perm_p = state["permanent_prompt"] + dp
        perm_d = state["permanent_predicted"] + dd
        # Totals never decrease.
        perm_p = max(perm_p, state["permanent_prompt"])
        perm_d = max(perm_d, state["permanent_predicted"])
```

The cached bucket applies the **same** logic (v2 addition). If the cached counter disappears from the `/metrics` body, `raw_c` is `None`: cached totals are frozen for this poll, the others continue (the WARN is logged only once).

Atomic persistence (after every change, and on SIGTERM via `handle_shutdown`):

```python
def save_state_locked():
    """Atomically persist state. Caller must hold LOCK."""
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, STATE_FILE)
```

### 6.2 meter.py (v3→v4) — one-shot seeding from Prometheus

```python
SEED_RANGE = os.environ.get("SEED_RANGE", "120d")

def prom_query(expr):
    """One-shot Prometheus instant query; returns the summed value or raises."""
    url = PROM_URL + "/api/v1/query?" + urllib.parse.urlencode({"query": expr})
    data = json.loads(fetch(url))
    ...
    return sum(float(item["value"][1]) for item in result)

def seed_from_prom(raw_prompt, raw_pred, raw_cached=None):
    """One-time seeding of permanent totals. Caller must hold LOCK."""
    try:
        seed_p = prom_query("sum(increase(%s[%s]))" % (PROMPT_METRIC, SEED_RANGE))
    except Exception as exc:
        log("seed: prometheus query failed ... using raw value")
    ...
    perm_p = raw_prompt if seed_p is None else max(seed_p, raw_prompt)
    perm_d = raw_pred if seed_d is None else max(seed_d, raw_pred)
    # idem pour cached ; puis:
    state.update({"seeded": True, "last_prompt": raw_prompt,
                  "last_predicted": raw_pred,
                  "permanent_prompt": perm_p, "permanent_predicted": perm_d})
    save_state_locked()
```

`max(seed, raw)` guarantees we never under-count; the fallback to `raw` covers unreachable Prometheus.

### 6.3 meter.py v3 — money + all_tokens (render, unchanged in v4)

Tariffs (env-configurable) then computation at render time, from the **exposed** (rounded) values so consumers can re-verify exactly:

```python
# Tarifs (EUR par million de jetons), configurables par env. v3 (2026-12-14).
PRICES_PROMPT_PER_MTOK = float(os.environ.get("PRICES_PROMPT_PER_MTOK", "0.0595"))
PRICES_CACHED_PER_MTOK = float(os.environ.get("PRICES_CACHED_PER_MTOK", "0.0108"))
PRICES_OUTPUT_PER_MTOK = float(os.environ.get("PRICES_OUTPUT_PER_MTOK", "0.3567"))

# Dans MetricsHandler.do_GET :
with LOCK:
    p = state["permanent_prompt"]
    d = state["permanent_predicted"]
    c = state["permanent_cached"]
    # Derived counters (v3): computed from the permanent totals at render
    # time, using the *exposed* (rounded) counter values so that consumers
    # cross-check them exactly against the three counters above.
    pi = int(round(p))
    di = int(round(d))
    ci = int(round(c))
    money_eur = (
        pi * PRICES_PROMPT_PER_MTOK
        + ci * PRICES_CACHED_PER_MTOK
        + di * PRICES_OUTPUT_PER_MTOK
    ) / 1000000.0
    all_tokens = pi + di + ci
```

That is: **money = (prompt × 0.0595 + cached × 0.0108 + predicted × 0.3567) / 1,000,000** and **all_tokens = prompt + cached + predicted**.

### 6.4 prometheus.yml — the llama-tokmeter job

From `/mnt/user/appdata/prometheus/prometheus.yml` (the job was added on 14/12; the backup `prometheus.yml.bak-20261214` does not contain it):

```yaml
  - job_name: llama-tokmeter
    metrics_path: /metrics
    static_configs:
      - targets: ["<TOKMETER_IP>:9101"]
        labels:
          instance: tower-llamacpp
```

The `llama-cpp` job (raw) is structurally identical, with `targets: ["<LLAMACPP_IP>:8080"]` and the same instance `tower-llamacpp`.

### 6.5 Grafana dashboard — panel 12

```json
{
  "type": "stat",
  "title": "Argent économisé (total)",
  "fieldConfig": { "defaults": { "unit": "currencyEUR", "decimals": 3,
    "color": { "mode": "continuous-Greens" } } },
  "options": { "reduceOptions": { "calcs": ["lastNotNull"] },
    "colorMode": "value", "graphMode": "area" },
  "targets": [ { "expr": "(llamacpp:prompt_tokens_permanent_total{job=\"llama-tokmeter\"} * 0.0595 + llamacpp:prompt_tokens_cached_permanent_total{job=\"llama-tokmeter\"} * 0.0108 + llamacpp:tokens_predicted_permanent_total{job=\"llama-tokmeter\"} * 0.3567) / 1000000" } ]
}
```

Panel 11 (« Cumulative tokens (permanent) ») additionally carries, in `fieldConfig.defaults.custom`: `"spanNulls": true` (exact one-line diff on the file, panels 1–10 intact).

### 6.6 Backfill — reconstruction (real excerpts from the scripts)

`backfill/bf_run.py` — telescoping cumulative + reset detection:

```python
def reconstruct(d):
    pts = sorted(d.items())
    cum = [(pts[0][0], 0.0)]
    prev_v = pts[0][1]
    for ts, v in pts[1:]:
        if v >= prev_v:
            delta = v - prev_v
        else:
            delta = v          # counter reset (llama.cpp restart)
            resets += 1
        cum.append((ts, cum[-1][1] + delta))
        prev_v = v
    return cum, resets
```

`backfill/bf_run3.py` — continuous 300 s grid with carry-forward + constant-offset seam:

```python
# ---------- 3. continuous 300s grid with carry-forward ----------
for k in PERM:
    cummap = dict(cums[k])
    off = first[k]["value"] - cums[k][-1][1]     # offset de couture constant
    carry = None
    t = GRID_START_EXPECT                        # 2026-12-08T21:50:00Z
    while t <= anchor:                           # ... jusqu'à 2026-12-14T21:25:00Z
        if t in cummap:
            carry = cummap[t]                    # point reconstitué depuis les bruts
        assert carry is not None
        v = int(round(carry + off))              # sinon : plateau (carry-forward)
        if v < 0:
            v = 0                                # clamp de la tête à 0
        pts.append((t, v))
        t += EMIT                                # EMIT = 300
    pts[-1] = (anchor, first[k]["value"])        # snap entier EXACT sur le 1er sample live
    assert all(pts[i][1] <= pts[i + 1][1] for i in range(len(pts) - 1)), "not monotonic"
```

OpenMetrics emission (timestamps in **seconds**) then blocks:

```
{m}{job="llama-tokmeter",instance="tower-llamacpp"} {v} {t}
...
promtool tsdb create-blocks-from openmetrics run2/hist2.omf run2/blocks   # stdout → fichier, jamais de pipe
```

### 6.7 Unraid template — representative excerpt

`/boot/config/plugins/dockerMan/templates-user/my-llama-Tokmeter.xml` (key fields, abbreviated):

```xml
<Container version="2">
  <Name>llama-tokmeter</Name>
  <Repository>python:3.12-alpine</Repository>
  <Network>br1.5</Network>
  <MyIP><TOKMETER_IP></MyIP>
  <ExtraParams>--log-opt max-size=50m --log-opt max-file=1</ExtraParams>
  <PostArgs>python /meter.py</PostArgs>
  <WebUI>http://<TOKMETER_IP>:9101/metrics</WebUI>

  <Config Name="llama.cpp metrics URL" Target="LLAMA_METRICS_URL"
          Default="http://<LLAMACPP_IP>:8080/metrics" Type="Variable"
          Display="always" Required="true">http://<LLAMACPP_IP>:8080/metrics</Config>
  <Config Name="Prometheus URL" Target="PROM_URL"
          Default="http://<PROMETHEUS_IP>:9090" Type="Variable"
          Display="always" Required="true">http://<PROMETHEUS_IP>:9090</Config>
  <Config Name="Tariff: prompt EUR/Mtok" Target="PRICES_PROMPT_PER_MTOK"
          Default="0.0595" Type="Variable" Display="advanced" Required="false">0.0595</Config>
  <!-- idem PRICES_CACHED_PER_MTOK (0.0108) et PRICES_OUTPUT_PER_MTOK (0.3567) -->
  <!-- ajout v4 (15/12) : -->
  <Config Name="GPU cost EUR" Target="GPU_COST_EUR" Default="600"
          Type="Variable" Display="advanced" Required="false">600</Config>
  <Config Name="Prometheus URL (payback)" Target="PROMETHEUS_URL"
          Default="http://<PROMETHEUS_IP>:9090" Type="Variable"
          Display="advanced" Required="false">http://<PROMETHEUS_IP>:9090</Config>

  <Config Name="Meter script (read-only)" Target="/meter.py"
          Default="/mnt/user/appdata/llama-tokmeter/meter.py" Mode="ro"
          Type="Path" Display="always">/mnt/user/appdata/llama-tokmeter/meter.py</Config>
  <Config Name="State" Target="/state"
          Default="/mnt/user/appdata/llama-tokmeter/state" Mode="rw"
          Type="Path" Display="always">/mnt/user/appdata/llama-tokmeter/state</Config>
</Container>
```

Behavior: **« Apply » from the Unraid Docker UI recreates the container from this template** (same dialogue as the other `my-*.xml` containers); the current container is untouched until an explicit Apply. **State survives recreation** (everything is in `state/state.json`, bind-mounted). Restart follows the Unraid convention (no docker `--restart` policy: the UI's Autostart toggle handles it — the template replaces the container's current `--restart unless-stopped` policy). **Tariffs, GPU cost and payback Prometheus URL are editable in the template** (« advanced » env fields, v4 additions: `GPU_COST_EUR`, `PROMETHEUS_URL`). **Logs are bounded** (`--log-opt max-size=50m --log-opt max-file=1`, added on 15/12). Every relevant template field was re-verified against `docker inspect` on 15/12 (full match: network, IP, binds, env, command).

**Unraid templates in service** (all in `/boot/config/plugins/dockerMan/templates-user/`, also copied into `templates/` of this repo):

| Template | Container | Specificities |
|---|---|---|
| `my-llama-Tokmeter.xml` | `llama-tokmeter` | IP <TOKMETER_IP>, `GPU_COST_EUR` + `PROMETHEUS_URL` (v4), log-opt, tariff env vars |
| `my-Gitea.xml` | `gitea` | IP <GITEA_IP>, UID/GID 1000 mandatory, ROOT_URL, registration disabled, anonymous view **required** (§8) |
| `my-fwupd-arc.xml` | `fwupd-arc` | **privileged**, bridge network, local image `fwupd-arc:snap` (Ubuntu 24.04, not pushed to a registry), `/dev` `/sys` `/run/udev` `/lib/firmware` `/var/lib/fwupd` mounted, `sleep infinity` for manual exec |
| `my-xestrata-lab.xml` | `xestrata-lab` | br1.5 IP **<LAB_IP>**, Ubuntu 26.04, `/dev/dri/*` devices (card0–2, renderD128–130), model mounted ro (`/models` + individual shards), writable lab `/data` |

**Standing rule**: **every container must be managed by an Unraid template** so it is controllable from the Unraid UI (creation, Apply, variables, autostart) — including utility containers like `fwupd-arc` or `xestrata-lab`.

### 6.8 meter.py v4 — GPU payback (real code)

Excerpts from `/mnt/user/appdata/llama-tokmeter/meter.py` (v4) — instant query at a given instant, then computation:

```python
def prom_query_at(expr, when):
    """Instant query at a specific unix timestamp (v4, payback lookups).

    Same contract as prom_query but against PROMETHEUS_URL and with an
    explicit &time= parameter; raises on error or empty result.
    """
    url = PROMETHEUS_URL + "/api/v1/query?" + urllib.parse.urlencode(
        {"query": expr, "time": str(int(when))}
    )
    data = json.loads(fetch(url))
    if data.get("status") != "success":
        raise ValueError("prometheus status=%r" % data.get("status"))
    result = (data.get("data") or {}).get("result") or []
    if not result:
        raise ValueError(
            "prometheus returned no series for %r at t=%d" % (expr, int(when))
        )
    return sum(float(item["value"][1]) for item in result)
```

```python
def compute_payback():
    """Refresh the GPU payback gauges (v4; v5.1 adds the 3-day gauge). Never raises.

    avg24 = (own current money - Prometheus money_saved_eur_total at
             now-86400s) / 1  (EUR/day over the last 24 h)
    avg3  = (own current money - Prometheus money_saved_eur_total at
             now-259200s) / 3  (EUR/day averaged over the last 3 days)
    avg7  = (own current money - Prometheus money_saved_eur_total at
             now-604800s) / 7  (EUR/day averaged over the last 7 days)
    payback_days = GPU_COST_EUR / avg if avg > 0 else -1.
    A query error or empty result yields -1 for that gauge and logs a warning
    (deduplicated v3-style: once per failure episode, plus on recovery).
    """
    global payback_24h, payback_3d, payback_7d, payback_warned
    now = time.time()
    with LOCK:
        own = current_money_locked()
    v24 = None
    v3 = None
    v7 = None
    errors = []
    try:
        v24 = prom_query_at(MONEY_METRIC, now - 86400)
    except Exception as exc:
        errors.append("24h: %r" % exc)
    try:
        v3 = prom_query_at(MONEY_METRIC, now - 259200)
    except Exception as exc:
        errors.append("3d: %r" % exc)
    try:
        v7 = prom_query_at(MONEY_METRIC, now - 604800)
    except Exception as exc:
        errors.append("7d: %r" % exc)
    if errors:
        if not payback_warned:
            log("WARN: payback query failed (%s); reporting %s=%s, %s=%s "
                "and/or %s=%s until it succeeds again"
                % ("; ".join(errors), PAYBACK_24H_METRIC, "-1",
                   PAYBACK_3D_METRIC, "-1", PAYBACK_7D_METRIC, "-1"))
        payback_warned = True
    elif payback_warned:
        log("payback: prometheus queries recovered")
        payback_warned = False
    avg24 = (own - v24) / 1.0 if v24 is not None else None
    avg3 = (own - v3) / 3.0 if v3 is not None else None
    avg7 = (own - v7) / 7.0 if v7 is not None else None
    p24 = GPU_COST_EUR / avg24 if avg24 is not None and avg24 > 0 else -1.0
    p3 = GPU_COST_EUR / avg3 if avg3 is not None and avg3 > 0 else -1.0
    p7 = GPU_COST_EUR / avg7 if avg7 is not None and avg7 > 0 else -1.0
    with LOCK:
        payback_24h = p24
        payback_3d = p3
        payback_7d = p7
```

The `payback_loop()` thread calls `compute_payback()` then sleeps `PAYBACK_REFRESH = 60.0` s; the `/metrics` handler only reads `payback_24h` / `payback_7d` (no network in the scrape path). v4 variables: `GPU_COST_EUR` (default `600`), `PROMETHEUS_URL` (default `http://<PROMETHEUS_IP>:9090`).

### 6.9 Home Assistant `llama_meter` integration — parse + config flow (excerpts)

From the `cywa/llama-meter-ha` repo (local clone: `llama-meter-ha/custom_components/llama_meter/`). The coordinator parses the OpenMetrics body with a tolerant regex (optional `{...}` labels and timestamp); any missing metric is `None` → *unavailable* entity:

```python
# coordinator.py
METRIC_LINE_RE = re.compile(
    r"^llamacpp:([A-Za-z0-9_]+)(?:\{[^}]*\})?[ \t]+(\S+)"
)

# Value returned by the tokmeter when the GPU has not reached
# break-even yet ("pas encore rentable").
NOT_PROFITABLE = -1.0


def parse_metrics(text: str) -> dict[str, float | None]:
    """Parse OpenMetrics text and return the 7 llama-tokmeter values.

    Every key of ALL_METRICS is always present; the value is None when
    the metric is missing from the payload or cannot be parsed.
    """
    data: dict[str, float | None] = {metric: None for metric in ALL_METRICS}

    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue  # comment / HELP / TYPE / EOF
        match = METRIC_LINE_RE.match(line)
        if match is None:
            continue
        name, raw_value = match.group(1), match.group(2)
        if name not in data:
            continue
        try:
            data[name] = float(raw_value)
        except ValueError:
            _LOGGER.debug("Valeur invalide pour %s: %r", name, raw_value)

    return data
```

The config flow tests the connection (`GET /metrics` → HTTP 200) before accepting the configuration; the defaults match the live deployment:

```python
# config_flow.py
USER_SCHEMA = vol.Schema(
    {
        vol.Required(CONF_HOST, default=DEFAULT_HOST): cv.string,          # <TOKMETER_IP>
        vol.Required(CONF_PORT, default=DEFAULT_PORT): vol.All(
            vol.Coerce(int), vol.Range(min=1, max=65535)
        ),                                                                   # 9101
        vol.Required(CONF_SCAN_INTERVAL, default=DEFAULT_SCAN_INTERVAL): vol.All(
            vol.Coerce(int), vol.Range(min=10, max=86400)
        ),                                                                   # 60 s
    }
)
```

The known metrics are fixed in `const.py` (`ALL_METRICS`): `money_saved_eur_total`, `all_tokens_permanent_total`, `input_tokens_permanent_total`, `output_tokens_permanent_total`, `gpu_payback_days_24h`, `gpu_payback_days_3d`, `gpu_payback_days_7d`, `server_state`, `avg_tokens_per_day_3d`, `avg_money_eur_per_day_3d`, `cache_hit_ratio`, `cache_hit_ratio_24h`, `tokmeter_up` (+ `backend`, `backends_count`, `backends_types`, `tokmeter_version` since v6/v7); two metrics derived locally (EUR/CHF rate, money in CHF) are added on the entity side. `config_flow: true`, `iot_class: local_polling`, no external dependencies.

### 6.10 Gitea — docker run command (equivalent of the `my-Gitea.xml` template)

Verified against `docker inspect gitea` (15/12/2026); in prod the **Unraid template** is authoritative (§6.7):

```
docker run -d --name gitea \
  --network br1.5 --ip <GITEA_IP> \
  -v /mnt/user/appdata/gitea:/data \
  -v /etc/localtime:/etc/localtime:ro \
  -v /etc/timezone:/etc/timezone:ro \
  -e USER_UID=1000 -e USER_GID=1000 \
  -e GITEA__server__ROOT_URL=http://<GITEA_IP>:3000/ \
  -e GITEA__service__DISABLE_REGISTRATION=true \
  -e GITEA__service__REQUIRE_SIGNIN_VIEW=false \
  gitea/gitea:latest
```

No `-p` (macvlan — §2.2): HTTP on port 3000 of the DMZ IP, SSH on the container's port 22. The host directory `/mnt/user/appdata/gitea` must belong to UID/GID **1000** (the image refuses root).

---

## 7. Home Assistant: the `llama_meter` integration (Marketplace), entities, migration

### 7.1 The `llama_meter` v1.0.0 integration

Source repo: **`cywa/llama-meter-ha`** on the local Gitea — `http://<GITEA_IP>:3000/cywa/llama-meter-ha.git` (self-hosted working source, public, anonymous clone verified; note: the Gitea owner is **`cywa`**, spell it exactly). This repo is **mirrored to GitHub**: `https://github.com/jonathancywa/llama-meter-ha` (automatic mirror — Gitea-side push-mirror or documented dual-push; either mechanism keeps the GitHub mirror up to date). The integration is released as version **1.0.0** (git tag **`v1.0.0`**). Code: `custom_components/llama_meter/` (aiohttp coordinator + OpenMetrics parse, config flow with connection test, sensors + binary sensor, FR/EN translations, `hacs.json`). Repo README in English, already pushed.

The integration **polls `http://<TOKMETER_IP>:9101/metrics` every 60 s** (configurable interval) and exposes the meter's 7 metrics (§3.1) as HA entities. It **replaces the old `rest:` sensors** (same data, zero YAML, plus GPU payback and meter status).

**Installation via the Home Assistant Marketplace (recommended)**:

Since Home Assistant **2026.11**, HACS becomes the **Home Assistant Marketplace** (ex-HACS) — and it accepts **only GitHub repositories** as custom repositories: any other URL (Gitea, GitLab, Forgejo…) fails with « Could not read a GitHub repository from `<url>` ». GitLab/Gitea/Forgejo support is requested in the official **home-assistant/discussions #5404** (not deployed yet); the contributors doc states that custom repositories « need a GitHub connection ». Hence the decision taken: **mirror the repo to GitHub**, and the Marketplace consumes the GitHub URL.

1. **Marketplace** (ex-HACS) → ⋮ menu → **Custom repositories**.
2. Add a **custom repository**:
   - URL: `https://github.com/jonathancywa/llama-meter-ha` (GitHub owner: **`jonathancywa`**, spell it exactly)
   - Category: **Integration**.
3. **Add**, then **« Llama Meter »** → Download (version **1.0.0**, tag `v1.0.0`).
4. **Restart Home Assistant.**
5. *Settings → Devices & services → Add integration* → **Llama Meter**; the form is pre-filled: **host `<TOKMETER_IP>`**, **port `9101`**, **interval `60` s**. The integration tests `GET /metrics` (HTTP 200 expected) before accepting.

Manual alternative (still valid): copy `custom_components/llama_meter/` into `/config/custom_components/`, restart, add the integration (same form).

### 7.2 Exposed entities (12 sensors + 1 binary)

A single « Llama Meter » device groups:

| Entity | Source metric | Unit / class | Notes |
|---|---|---|---|
| Money saved (local LLM) | `llamacpp:money_saved_eur_total` | € (`monetary`), `total_increasing` | 3 decimals |
| Money saved (CHF) | derived: money EUR × EUR/CHF rate | CHF, `total_increasing` | 3 decimals (integration ≥ 1.1.0) |
| EUR/CHF rate | public API (Frankfurter, er-api fallback) | ratio, `measurement` | refreshed every 12 h (integration ≥ 1.1.0) |
| LLM tokens (total) | `llamacpp:all_tokens_permanent_total` | tokens, `total_increasing` | |
| LLM tokens (input) | `llamacpp:input_tokens_permanent_total` | tokens, `total_increasing` | meter **v4** required |
| LLM tokens (output) | `llamacpp:output_tokens_permanent_total` | tokens, `total_increasing` | meter **v4** required |
| GPU payback (24 h) | `llamacpp:gpu_payback_days_24h` | days, `measurement` | value **−1 → entity unavailable** (normal, §3.6) |
| GPU payback (3 d) | `llamacpp:gpu_payback_days_3d` | days, `measurement` | same; meter **v5.1** required |
| GPU payback (7 d) | `llamacpp:gpu_payback_days_7d` | days, `measurement` | same; stays −1 while Prometheus history < 7 d |
| LLM server state | `llamacpp:server_state` | enum | "Idle" / "Prompt processing" / "Generating" / "Unknown"; **−1 → "Unknown"** (visible, not unavailable) ; meter **v5** required ; integration ≥ 1.2.0 |
| LLM tokens / day (3 d) | `llamacpp:avg_tokens_per_day_3d` | tok/day, `measurement` | **−1 → unavailable** ; meter **v5** required |
| Money saved / day (3 d) | `llamacpp:avg_money_eur_per_day_3d` | €/day, `measurement` | **−1 → unavailable** ; meter **v5** required |
| Prompt cache hit ratio | `llamacpp:cache_hit_ratio` | ratio 0..1, `measurement` | 0.967 = 96.7 % ; **−1 → unavailable** ; meter **v5** required |
| Prompt cache hit ratio (24 h) | `ai:cache_hit_ratio_24h` | ratio 0..1, `measurement` | **sliding 24 h window** (meter **v7.4** required); **−1 → unavailable** |
| Tokmeter online (binary sensor) | `llamacpp:tokmeter_up` | connectivity | `on` if value = 1 |

Any metric missing from the endpoint makes the entity **unavailable** (None), never an error. Display names are defined in `custom_components/llama_meter/translations/` (FR and EN).

Six "(formatted)" sensors (integration ≥ 1.2.0) show the same quantities with an adaptive unit — `850`, `1.2k`, `12.5k`, `1.5M`, `2.3Md`: their state is a **string**, meant for dashboards; the original sensors keep the exact value (history, automations, statistics).

### 7.3 Migration: remove the old `rest:` sensors

If `configuration.yaml` still contains the `rest:` block deployed on 15/12 (sensors « Argent économisé (LLM local) » and « Jetons LLM (total) », resource `http://<TOKMETER_IP>:9101/metrics`, scan 60 s, `value_template` with `select("search", "^llamacpp:...")`), **remove that block** then restart HA — the Marketplace integration takes over with the same data. Block to remove:

```yaml
# ===== À SUPPRIMER : anciens capteurs llama-tokmeter en rest: =====
rest:
  - resource: "http://<TOKMETER_IP>:9101/metrics"
    method: GET
    scan_interval: 60
    sensor:
      - name: Argent économisé (LLM local)
        unique_id: llamacpp_money_saved_eur
        ...
      - name: Jetons LLM (total)
        unique_id: llamacpp_all_tokens_total
        ...
```

(The full detail of this historical block appears in the « Migration from the old `rest:` sensors » section of the `llama-meter-ha` repo README.)

### 7.4 Verification

1. From the Pi (or any LAN host): open `http://<TOKMETER_IP>:9101/metrics` — the ten `llamacpp:` lines must answer (LAN → DMZ routing test).
2. In HA: *Settings → Devices & services* → « Llama Meter » device: 6 sensors + 1 binary; « Tokmeter online » state must be `on`.
3. Totals are **monotonically increasing** (`total_increasing`): any decrease indicates a problem. « GPU payback » `unavailable` = −1 on the meter side, not a failure (§3.6).
4. Logs: *Settings → Logs*, or `debug` level for the `custom_components.llama_meter` loader.

Reminder: the built-in HA `prometheus:` integration only **exports** HA states toward Prometheus (HA → Prometheus direction) — it cannot import those metrics; hence this custom integration scraping the meter directly. The HACS alternative « Prometheus Sensors » (PromQL, via the API of `<PROMETHEUS_IP>:9090`) remains documented as an option in `backfill/run4/README_run4.md`.

---

## 8. Gitea — local git server (`<GITEA_IP>:3000`)

### 8.1 The service

Container **`gitea`** on tower: image `gitea/gitea:latest` (**version 28.4.0**, verified via `docker exec gitea gitea --version`, go1.27.4 build), started on **2026-12-15T22:42:18Z**, IP **<GITEA_IP>:3000** on br1.5 (no published ports — macvlan, §2.2), HTTP git + SSH (22 on the container side). Data persisted in **`/mnt/user/appdata/gitea`** (mounted at `/data`). Admin user: **`cywa`** (the password is never documented here — it lives only in the administrator's vault).

Repos created (all **public**, anonymous HTTP clone verified — code 200 on `/info/refs?service=git-upload-pack`):

| Repo | Clone URL | Role |
|---|---|---|
| `cywa/llama-monitoring` | `http://<GITEA_IP>:3000/cywa/llama-monitoring.git` | this documentation + monitoring code repo (meter, prometheus, grafana, backfill, templates) |
| `cywa/llama-meter-ha` | `http://<GITEA_IP>:3000/cywa/llama-meter-ha.git` | Home Assistant `llama_meter` integration (§7) — self-hosted source, **GitHub mirror** `https://github.com/jonathancywa/llama-meter-ha` (URL consumed by the Marketplace, §7.1); release tagged **`v1.0.0`** |

### 8.2 Documented deviations from « standard Gitea »

1. **UID 1000 mandatory**: recent Gitea images **refuse to run as root** — the container runs with `USER_UID=1000` / `USER_GID=1000`, and the host directory `/mnt/user/appdata/gitea` must belong to UID/GID 1000.
2. **`REQUIRE_SIGNIN_VIEW=false`**: must **stay false** — at `true`, Gitea returns 401 on anonymous HTTP clones, which **breaks anonymous clones** — the working source must stay cloneable without credentials (the HA install itself goes through the GitHub mirror and the Marketplace, §7). That is the accepted trade-off of public repos on a DMZ reachable from the LAN.
3. **Registration disabled** (`DISABLE_REGISTRATION=true`): users are created by the admin only.

### 8.3 Update flow

- **HA repo**: commit + `git push` to Gitea → replication to the GitHub mirror `https://github.com/jonathancywa/llama-meter-ha` (Gitea-side push-mirror or documented dual-push — either mechanism keeps the mirror up to date) → in HA, Marketplace → **Llama Meter** → **« Upgrade »** (the Marketplace re-reads the GitHub repo and offers the new version). For a new release: `git tag vX.Y.Z && git push --tags` (the current release is **`v1.0.0`**). That's all.
- **This repo (`llama-monitoring`)**: no remote configured for now; future push: `git remote add origin http://<GITEA_IP>:3000/cywa/llama-monitoring.git && git push -u origin main`.
- Management template: **`my-Gitea.xml`** (§6.7) — any recreation goes through the Unraid UI.

---

## 9. Maintenance

### 9.1 Updating meter.py

1. Edit `/mnt/user/appdata/llama-tokmeter/meter.py` on the host (the container mounts it `:ro` — editing happens host-side, never inside the container).
2. `docker restart llama-tokmeter` (SIGTERM triggers the state flush; watch for the « state flushed » logs).
3. Verify: « state loaded: permanent ... » logs at startup, `llamacpp:tokmeter_up 1`, totals unchanged or growing.

Version backups kept next to the script: `meter.py.v1.bak` (before v2), `meter.py.v2.bak` (before v3), `meter.py.v3.bak` (before v4). Script rollback:

```
cp -p /mnt/user/appdata/llama-tokmeter/meter.py.v3.bak /mnt/user/appdata/llama-tokmeter/meter.py
docker restart llama-tokmeter
```

v4 note: an update that adds **environment variables** (like `GPU_COST_EUR` / `PROMETHEUS_URL`) requires **recreating the container** (env vars do not propagate on a simple restart) — go through the Unraid template's « Apply », as during the v4 deployment (container recreated twice, totals stayed continuous thanks to `state/state.json`). Also think of the **dated state backup** before the operation (see §9.2).

### 9.2 State (state.json)

`/mnt/user/appdata/llama-tokmeter/state/state.json` contains the current totals. Structure (values from the ~23:28Z snapshot, the file is rewritten continuously):

```json
{
  "seeded": true,
  "last_prompt": 574702.0,
  "last_predicted": 170704.0,
  "permanent_prompt": 1531209.0065770254,
  "permanent_predicted": 501916.94129393814,
  "last_cached": 9088900.0,
  "permanent_cached": 31106401.21819105
}
```

- `last_*`: last raw values seen from llama.cpp (basis of the next delta — that is what makes reset detection possible).
- `permanent_*`: lifetime totals (what the meter exposes). The fractional parts come from the float seeding `sum(increase(...))`; exposure rounds (`fmt`).
- `seeded`: one-shot seeding done.

Dated backups kept in `state/`: `state.json.bak-20261214` (before v2 — without cached fields), `state.json.bak-20261214-run4` (before v3), `state.json.bak-20261215-222305` (before v4). Restore: `cp -p state/state.json.bak-* state/state.json` then restart the container. **Never delete the state file without a backup**: it is the only trace of the permanent totals. Note: the file structure is **unchanged in v4** — the payback gauges are **not persisted** (in-memory values, recomputed every 60 s; after a restart they come back at −1 until the first computation).

### 9.3 Grafana dashboards

Backups in `/mnt/user/appdata/grafana-monitoring/dashboards/`:

| File | State before modification |
|---|---|
| `llama-cpp.json.bak-20261214` | before panel additions (14/12 work, owned root) |
| `llama-cpp.json.bak-20261214-spannulls` | before the `spanNulls` addition (panel 11) |
| `llama-cpp.json.bak-20261214-money` | before the money panel addition (id 12) |

Restore: `cp -p llama-cpp.json.bak-XXX llama-cpp.json` — picked up in ≤ 30 s by provisioning, no Grafana restart. (The full rollback procedure of each run is in `backfill/README_backfill.md`, `run2/README_run2.md`, `run3/README_run3.md`, `run4/README_run4.md`, `run4/README_relay.md`.)

### 9.4 Full backfill rollback (reference procedure)

The injected blocks having been merged by compaction, removal goes through the admin API on a **temporary maintenance instance isolated from the network** (prod has no admin API):

```
1. docker stop -t 60 Prometheus && docker rm Prometheus
2. docker run -d --name prom-maint --network none \
     -v /mnt/user/appdata/prometheus/data:/prometheus \
     -v /mnt/user/appdata/llama-tokmeter/backfill/maintenance.yml:/etc/prometheus/maintenance.yml:ro \
     --entrypoint /bin/prometheus prom/prometheus:latest \
     --config.file=/etc/prometheus/maintenance.yml --storage.tsdb.path=/prometheus \
     --storage.tsdb.retention.time=120d --storage.tsdb.retention.size=30GB \
     --web.enable-admin-api --web.listen-address=127.0.0.1:9099
3. # suppressions (timestamps en SECONDS) :
   delete_series?match[]=llamacpp:prompt_tokens_permanent_total&start=1796766000&end=1797283501
   delete_series?match[]=llamacpp:tokens_predicted_permanent_total (même plage)
   delete_series?match[]=llamacpp:prompt_tokens_cached_permanent_total (plage run3 : ...end=1797287101)
   puis POST /api/v1/admin/tsdb/clean_tombstones
4. docker stop -t 60 prom-maint && docker rm prom-maint
5. sh /mnt/user/appdata/llama-tokmeter/backfill/recreate_prometheus.sh
```

(The range [1796766000, 1797283501] = 2026-12-08T21:40Z → 2026-12-14T21:25:01Z, i.e. backfill start −10 min to 1 s after the anchor, **2 min 50 s before** the first live sample — the live series are never touched.)

### 9.5 Unraid template

`/boot/config/plugins/dockerMan/templates-user/my-llama-Tokmeter.xml` — see §6.7 (and the table of the four templates in service). Key points: recreation via « Apply » without state loss; tariffs, `GPU_COST_EUR` and `PROMETHEUS_URL` editable; bounded log-opt; Unraid convention for autostart; **standing rule: every container goes through an Unraid template to stay controllable from the UI**.

### 9.6 Snapshot of values at writing time

**Live** reading on **2026-12-16T00:22:09Z** via `docker run --rm --network br1.5 curlimages/curl:latest -s http://<TOKMETER_IP>:9101/metrics` (the tower host has neither curl nor python3 — always go through this container):

| Metric | Value |
|---|---|
| `llamacpp:prompt_tokens_permanent_total` | **2,543,443** |
| `llamacpp:tokens_predicted_permanent_total` | **897,385** |
| `llamacpp:prompt_tokens_cached_permanent_total` | **60,690,001** |
| `llamacpp:money_saved_eur_total` | **€1.1268840988** |
| `llamacpp:all_tokens_permanent_total` | **64,130,829** |
| `llamacpp:input_tokens_permanent_total` | **63,233,444** |
| `llamacpp:output_tokens_permanent_total` | **897,385** |
| `llamacpp:gpu_payback_days_24h` | **1,262.76** (avg ≈ €0.475/day) |
| `llamacpp:gpu_payback_days_7d` | **−1** (history < 7 d) |
| `llamacpp:tokmeter_up` | 1 |

Money decomposition (tariffs §3.1): prompt 2,543,443 × 0.0595/M = €0.151335 + cached 60,690,001 × 0.0108/M = €0.655452 + output 897,385 × 0.3567/M = €0.320097 → **€1.126884** (bit-consistent with the meter's value). `all_tokens` = exact sum of the three counters (2,543,443 + 60,690,001 + 897,385 = 64,130,829 ✓); `input_tokens` = prompt + cached (2,543,443 + 60,690,001 = 63,233,444 ✓); `output_tokens` = predicted (897,385 ✓). 24 h payback: €600 / €0.475/day ≈ 1,263 days (§3.6).

Raw counters of the current boot (llama.cpp still started on 2026-12-14T19:46:15Z), at the same instant: prompt 770,144 / cached 26,207,600 / predicted 345,019 — well below the permanent ones, proof that the permanent totals survive restarts (including the two meter container recreations during the v4 deployment).

---

## Annexe A — Sources verified on tower (14–16/12/2026)

| Source | Use in this document |
|---|---|
| `/mnt/user/appdata/llama-tokmeter/meter.py` (**v4**, + `.v1.bak`, `.v2.bak`, `.v3.bak`) | code §6.1–6.3, §6.8, behavior §3.1, §3.6 |
| `/mnt/user/appdata/llama-tokmeter/state/state.json` (+ `.bak-*` incl. `bak-20261215-222305` before v4) | structure §9.2 |
| `/mnt/user/appdata/llama-tokmeter/README.md` | overview, template, tariffs |
| `/mnt/user/appdata/llama-tokmeter/backfill/README_backfill.md`, `run2/README_run2.md`, `run3/README_run3.md`, `run4/README_run4.md`, `run4/README_relay.md` | history §4, backfill §5, rollback §9.4 |
| `backfill/bf_run.py`, `bf_run3.py`, `run3/bf_run4.py` | reconstruction code §6.6 |
| `/mnt/user/appdata/prometheus/prometheus.yml` (+ `.bak-20261214`) | jobs §3.2, §6.4 |
| `/mnt/user/appdata/grafana-monitoring/dashboards/llama-cpp.json` (+ 3 backups) | panels §3.3–3.4, §6.5 |
| `/mnt/user/appdata/grafana-monitoring/provisioning/dashboards/dashboards.yaml` | 30 s provisioning §3.3 |
| `/boot/config/plugins/dockerMan/templates-user/my-llama-Tokmeter.xml`, `my-Gitea.xml`, `my-fwupd-arc.xml`, `my-xestrata-lab.xml` | §6.7, §8.3, §9.5 |
| `docker inspect` / `docker version` / `docker network inspect br1.5` / `docker exec gitea gitea --version` | IP, images, flags, macvlan §2; Gitea §8 |
| swag: `/mnt/user/appdata/swag/nginx/proxy-confs/` | Grafana not proxied §2.2 |
| Repo `cywa/llama-meter-ha` (local Gitea, `custom_components/llama_meter/`) | integration code §6.9, entities §7 |
| Live metrics: meter `:9101/metrics`, llama.cpp `:8080/metrics`, Prometheus API `:9090` | snapshot §9.6, targets §3.2, payback §3.6 |

*Document written on 15/12/2026, updated on 17/12/2026. Source of truth: `README.md` (French); this file (`README.en.md`) is its faithful English translation; `README.html` and `README.pdf` are conversions of the French document.*
