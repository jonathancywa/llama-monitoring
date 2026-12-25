"""llama-tokmeter v7 — permanent token counter with multi-source monitoring.

Backends:
- llama.cpp : OpenMetrics /metrics body, llamacpp:* raw counter names;
- maya      : JSON body (engine status endpoint) with engine/live/totals
              sections (totals.prompt_tokens / totals.reused /
              totals.output_tokens, live.state).

v7 (2026-12-19): multi-source monitoring. LLAMA_METRICS_URLS accepts a
comma-separated list of endpoints; the meter polls each one, auto-detects
the backend per source, and CUMULATES the permanent totals across all
sources. A single URL (LLAMA_METRICS_URL) still works unchanged (v6
compat). New gauges ai:backends_count (number of distinct backends) and
ai:backends_types (comma-separated list, e.g. "llamacpp,maya") report
what is being monitored. The global server_state is the most active
state among all sources (generating > prompt > queued > idle).

v7.2 (2026-12-21): payback hardening against Prometheus data holes. The
historical money lookups go through prom_query_nearest(): an empty
exact-instant query falls back to the nearest sample within +/-12 h (one
query_range call) and the savings rate is divided by the REAL elapsed
time, so a fallback measures the window that actually exists (longer over
a scrape hole, shorter for a young series) instead of reporting -1 or
lying. Logging becomes per-window (24h/3d/7d): one INFO line per fallback
episode, one WARN per total-failure episode, one recovery line — a
failing 7-day window can no longer mask the 24-hour one.

v7.3 (2026-12-21): maya mapping fix — totals.prompt_tokens is the TOTAL
prompt read (reused included); permanent_prompt no longer double-counts
reused tokens (was deflating cache_hit_ratio and inflating
money_saved_eur_total for the maya era).

v7.4 (2026-12-21): 24 h sliding-window cache hit ratio. New gauge
ai:cache_hit_ratio_24h = increase(cached[24h]) / increase(input[24h])
(computed from the permanent counters via Prometheus, same pattern as
the rolling averages, refreshed by average_loop every AVG_REFRESH s).
Unlike the lifetime cache_hit_ratio it measures the LAST 24 hours only;
0..1, -1 = unknown (no input tokens in the window or Prometheus query
failed). Window fixed at 24 h (CACHE_RATIO_WINDOW).

v7.5 (2026-12-25): caller attribution. For every engine request seen in
the maya `requests` array, the meter attributes the caller by matching it
against two READ-ONLY sources: the open-webui audit log (chat/completions
entries carrying usage: output/input tokens + timestamp window — the audit
timestamp equals the engine request end, calibrated 2026-12-25) and the
n8n SQLite DB (agents_observation_locks for in-memory jobs, agent_execution
for builder/workflow agents; DB timestamps are naive UTC strings). UA
routing: opencode → opencode-cli, browser → openwebui-ui, any other API UA
→ n8n-api refined through the n8n DB. Exposed as GET /attribution (JSON)
and as llamacpp:caller_info / llamacpp:caller_recent_info metrics (with a
neutral ai: alias, the v6+ convention for meter-exposed metrics).
ATTRIB_ENABLED=false restores the exact v7.4 behaviour. The audit log is
tail-read (byte offset kept in memory, bounded 2000-entry buffer) and the
DB is queried at most every 15 s — both happen in the poll loop, the HTTP
handler only reads cached results (same pattern as the payback gauges).

v7.5.1 (2026-12-25): for openwebui-ui callers, the detail is the account's
display name (pseudo, audit user.name) instead of the email; the email is
kept as fallback when the account has no name.

v7.5.2 (2026-12-25): two attribution refinements. (1) Continuity guess for
the in-flight request (`current`): when it matches neither the n8n DB (locks
/ executions keep priority) nor the audit log (normal — the audit is written
at request END), the most recent ALREADY-LABELED audit entry (finished within
GUESS_MAX_AGE_S = 900 s) is a candidate when the in-flight prompt fits
[prev prompt + prev output - GUESS_MARGE_BASSE, prev prompt + prev output +
GUESS_MARGE_HAUTE] (the next request of a conversation = previous prompt +
previous output + new message). The guess keeps the source caller, suffixes
the detail with " (supposé)" and adds "guess": true to /attribution — NO new
Prometheus label (the Grafana panels are frozen on caller/detail/model/
index); `recent` (completed requests) never carries the suffix (audit
certainty). (2) The account pseudo (audit user.name, email fallback) is now
the detail of EVERY audit-labeled caller — generalizes the v7.5.1 rule
(openwebui-ui only) to opencode-cli / n8n-api.

The permanent-counter engine (deltas, state.json, money, GPU payback,
rolling averages, cache hit ratio) is backend-agnostic. The backend is
auto-detected per source (metrics response format), overridable with
BACKEND=llamacpp|maya (pins ALL sources). Exposed metrics use the
neutral ai:* prefix.

Python 3 stdlib only.
"""

import json
import os
import re
import signal
import sqlite3
import sys
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# v6 (2026-12-18): default lowered from 30 s to 5 s for a more responsive
# server_state gauge; state.json is still only written when a total changes.
POLL_INTERVAL = float(os.environ.get("POLL_INTERVAL", "5"))
# v6: the source URL can serve either an OpenMetrics body (llama.cpp) or a
# JSON engine-status body (maya); the format is auto-detected. BACKEND can
# pin the backend explicitly (llamacpp|maya), default "auto".
# v7: LLAMA_METRICS_URLS (comma-separated) enables multi-source monitoring;
# LLAMA_METRICS_URL (single) is kept for v6 compatibility. When both are
# set, LLAMA_METRICS_URLS wins.
_METRICS_URLS_RAW = os.environ.get(
    "LLAMA_METRICS_URLS",
    os.environ.get("LLAMA_METRICS_URL", os.environ.get("METRICS_URL",
                                                 "http://127.0.0.1:8080/metrics")),
)
METRICS_URLS = [u.strip() for u in _METRICS_URLS_RAW.split(",") if u.strip()]
MULTI_SOURCE = len(METRICS_URLS) > 1
BACKEND_MODE = os.environ.get("BACKEND", "auto").strip().lower()
PROM_URL = os.environ.get("PROM_URL", "http://127.0.0.1:9090")
STATE_DIR = os.environ.get("STATE_DIR", ".")
PORT = int(os.environ.get("PORT", "9101"))
STATE_FILE = os.path.join(STATE_DIR, "state.json")
HTTP_TIMEOUT = 10.0
SEED_RANGE = os.environ.get("SEED_RANGE", "120d")

# v7.5: caller attribution. ATTRIB_ENABLED=false disables everything and
# restores the exact v7.4 behaviour. AUDIT_LOG_PATH / N8N_DB_PATH default to
# the container mount points of the open-webui audit log and the n8n SQLite
# DB (both mounted read-only in production). Missing files degrade the
# attribution (WARN at startup, no crash); they may appear later (mount
# added) and are picked up automatically.
ATTRIB_ENABLED = os.environ.get(
    "ATTRIB_ENABLED", "true").strip().lower() not in ("false", "0", "no")
ATTRIB_AUDIT_LOG_PATH = os.environ.get("AUDIT_LOG_PATH", "/audit/audit.log")
ATTRIB_N8N_DB_PATH = os.environ.get("N8N_DB_PATH", "/n8n-db/database.sqlite")
# n8n DB refresh TTL: the SQLite file is queried at most every N seconds.
ATTRIB_DB_REFRESH = 15.0
# Bounded audit buffer: the N most recent chat/completions audit entries
# (with usage) are kept in memory; the file itself is only tail-read.
ATTRIB_BUFFER_MAX = 2000
# Number of recent engine requests labeled and exposed in /attribution.
ATTRIB_RECENT_N = 50
# Audit match window around the engine request: [time - BACK, end + FWD].
ATTRIB_MATCH_BACK_S = 30.0
ATTRIB_MATCH_FWD_S = 120.0
# n8n "builder" assistant thread id (agent_execution.threadId); workflow
# agent threads start with "workflow:project-...:tg-XXXX".
ATTRIB_BUILDER_THREAD = "860ff709-985e-4a83-abae-6bed10e83f40"
# v7.5.2: continuity guess for the in-flight request. The next request of a
# conversation carries prompt = previous prompt + previous output + new
# message, so when the in-flight request matches neither the n8n DB nor an
# audit entry yet, the most recent already-labeled audit entry (finished
# within GUESS_MAX_AGE_S) is a candidate when its expected prompt
# (input_tokens + output_tokens) falls within
# [expected - GUESS_MARGE_BASSE, expected + GUESS_MARGE_HAUTE] of the
# in-flight prompt_tokens. Real case validated 2026-12-25: 156251 + 1900 =
# 158151 expected vs 158312 in flight (gap +161). The guess is only a hint:
# the detail gets a " (supposé)" suffix and /attribution sets "guess": true;
# no new Prometheus label (Grafana panels frozen on caller/detail/model/
# index). Completed requests (recent) are never guessed — audit certainty.
GUESS_MAX_AGE_S = 900.0
GUESS_MARGE_BASSE = 512
GUESS_MARGE_HAUTE = 4000

# Raw llama.cpp metric names (v5 and earlier).
PROMPT_METRIC = "llamacpp:prompt_tokens_total"
PREDICTED_METRIC = "llamacpp:tokens_predicted_total"
CACHED_METRIC = "llamacpp:prompt_tokens_cached_total"
REQUESTS_PROCESSING_METRIC = "llamacpp:requests_processing"
N_DECODE_METRIC = "llamacpp:n_decode_total"

# Exposed metric names — neutral ai:* prefix since v6. The permanent
# counters keep the same key names as before, only the prefix changed.
PERM_PROMPT_METRIC = "ai:prompt_tokens_permanent_total"
PERM_PREDICTED_METRIC = "ai:tokens_predicted_permanent_total"
PERM_CACHED_METRIC = "ai:prompt_tokens_cached_permanent_total"
MONEY_METRIC = "ai:money_saved_eur_total"
ALL_TOKENS_METRIC = "ai:all_tokens_permanent_total"
INPUT_TOKENS_METRIC = "ai:input_tokens_permanent_total"
OUTPUT_TOKENS_METRIC = "ai:output_tokens_permanent_total"
PAYBACK_24H_METRIC = "ai:gpu_payback_days_24h"
PAYBACK_3D_METRIC = "ai:gpu_payback_days_3d"
PAYBACK_7D_METRIC = "ai:gpu_payback_days_7d"
SERVER_STATE_METRIC = "ai:server_state"
AVG_TOKENS_3D_METRIC = "ai:avg_tokens_per_day_3d"
AVG_MONEY_3D_METRIC = "ai:avg_money_eur_per_day_3d"
CACHE_HIT_RATIO_METRIC = "ai:cache_hit_ratio"
# v7.4: sliding-window cache hit ratio (fixed 24 h window).
CACHE_HIT_RATIO_24H_METRIC = "ai:cache_hit_ratio_24h"
CACHE_RATIO_WINDOW = os.environ.get("CACHE_RATIO_WINDOW", "24h")
BACKEND_METRIC = "ai:backend"
# Numeric encoding of the backend for the ai_backend gauge:
# 0 = unknown, 1 = llamacpp, 2 = maya.
BACKEND_CODES = {"unknown": 0, "llamacpp": 1, "maya": 2}
# v7 multi-source gauges:
BACKENDS_COUNT_METRIC = "ai:backends_count"
BACKENDS_TYPES_METRIC = "ai:backends_types"
UP_METRIC = "ai:tokmeter_up"
# v7.1: meter version exposed as an info metric (gauge with a version label).
VERSION = "7.5.2"
VERSION_METRIC = "ai:tokmeter_version"

AVG_WINDOW = os.environ.get("AVG_WINDOW", "3d")
AVG_REFRESH = 300.0  # recompute the 3-day averages at most every 5 min
# Minimum delay between two "totals updated" log lines (v5): with the 5 s
# poll, an active server would otherwise log a line every poll; a detected
# counter restart is always logged immediately.
LOG_MIN_INTERVAL = 60.0

# Tariffs (EUR per million tokens), env-configurable. v3 (2026-12-14).
PRICES_PROMPT_PER_MTOK = float(os.environ.get("PRICES_PROMPT_PER_MTOK", "0.0595"))
PRICES_CACHED_PER_MTOK = float(os.environ.get("PRICES_CACHED_PER_MTOK", "0.0108"))
PRICES_OUTPUT_PER_MTOK = float(os.environ.get("PRICES_OUTPUT_PER_MTOK", "0.3567"))

# GPU payback (v4, 2026-12-15): GPU cost in EUR and the Prometheus endpoint
# used to look up historical money_saved_eur_total values. PAYBACK_REFRESH is
# the cache TTL: the payback gauges are recomputed at most every 60 s by
# payback_loop, never inline in the /metrics handler.
GPU_COST_EUR = float(os.environ.get("GPU_COST_EUR", "600"))
PROMETHEUS_URL = os.environ.get("PROMETHEUS_URL", "http://127.0.0.1:9090")
PAYBACK_REFRESH = 60.0

# RLock so the SIGTERM handler can flush while a poll is in its critical
# section without deadlocking.
LOCK = threading.RLock()

# In-memory state; persisted to STATE_FILE atomically after every change.
state = {
    "seeded": False,
    "last_prompt": 0.0,
    "last_predicted": 0.0,
    "permanent_prompt": 0.0,
    "permanent_predicted": 0.0,
    # Added in meter v2 (2026-12-14): cached prompt bucket. Old state files
    # lack these keys; they are seeded on the first successful poll below.
    "last_cached": 0.0,
    "permanent_cached": 0.0,
}
# True when the loaded state file predates the cached-bucket support and the
# cached totals must be seeded (additive migration), exactly like the original
# seeding did.
cached_seed_needed = False
cached_missing_logged = False
up = 1  # gauge: 1 if the poll loop's last poll succeeded, 0 otherwise
# GPU payback gauges (v4): cached values recomputed by payback_loop at most
# every PAYBACK_REFRESH seconds; the /metrics handler only reads them, so a
# slow or failing Prometheus can never stall or crash a scrape.
# -1 = unknown (query failed/empty, even via the nearest-sample fallback)
# or non-positive average savings rate.
payback_24h = -1.0
payback_3d = -1.0
payback_7d = -1.0
# Historical payback windows, as (label, window_seconds) — v7.2.
PAYBACK_WINDOWS = (("24h", 86400), ("3d", 259200), ("7d", 604800))
# Per-window logging state (v7.2), replacing the single v3-style
# payback_warned flag: one window failing must not silence the others.
# Last known status per window: "ok" (exact query answered), "fallback"
# (nearest-sample fallback in use) or "failed" (no data at all).
payback_status = {"24h": "ok", "3d": "ok", "7d": "ok"}
# Live server state (v5): 0 = idle, 1 = prompt processing, 2 = generating,
# -1 = unknown (backend unreachable or the state is not exposed).
# Updated by poll_once on every poll; the /metrics handler only reads it.
server_state = -1.0
# Active backend (v6): "llamacpp", "maya" or "unknown" until the first
# successful poll. Auto-detected per poll; see detect_backend().
backend = "unknown"
# Raw counter values from the previous successful poll (per backend), used
# to compute the per-poll deltas that distinguish prompt processing from
# generation (llama.cpp). None until the first successful poll.
prev_poll = None
# v7 multi-source state:
# Per-source last raw counters (for per-poll deltas), keyed by URL:
#   {url: (raw_prompt, raw_predicted, raw_decode_or_none)}
prev_poll_by_url = {}
# Per-source detected backend (for ai:backends_types), keyed by URL:
backend_by_url = {}
# Per-source server state (most active wins), keyed by URL:
server_state_by_url = {}
# Backends currently monitored (v7): derived from backend_by_url on each
# successful poll; exposed as ai:backends_count / ai:backends_types.
backends_count = 0
backends_types = ""
# Timestamp of the last "totals updated" log line (v5 log throttling).
last_totals_log = 0.0
# 3-day averages (v5): cached values recomputed by average_loop; -1 =
# unknown (query failed). Like the payback gauges, the handler only reads
# them so a slow Prometheus can never stall a scrape.
avg_tokens_3d = -1.0
avg_money_3d = -1.0
avg_warned = False  # v3-style dedup: warn once per failure episode
# 24 h sliding-window cache hit ratio (v7.4): cached value recomputed by
# average_loop; -1 = unknown (query failed, or no input tokens in the
# window). The handler only reads it so a slow Prometheus can never
# stall a scrape.
cache_ratio_24h = -1.0
cache_ratio_warned = False  # v3-style dedup: warn once per failure episode
# v7.5 attribution state: cached results read by the HTTP handler, computed
# exclusively by the poll loop (same pattern as the payback/average gauges).
attrib_current = None  # dict describing the in-flight request, None when idle
attrib_recent = []     # labeled recent engine requests, newest first
# Audit log tail state: id -> slim entry (insertion-ordered, bounded), byte
# offset of the last read, trailing incomplete line kept between reads.
audit_buffer = {}
audit_offset = 0
audit_pending = b""
audit_warned = False
# n8n DB cache: locks + recent executions (parsed epochs), refreshed at most
# every ATTRIB_DB_REFRESH seconds.
n8n_cache = {"locks": [], "execs": [], "ts": 0.0}
n8n_warned = False

# maya server_state mapping (v6.1). Maya's live.state has three values
# (idle / reading / generating) plus a free-form live.phase while generating
# (e.g. "thinking", "tools") and a reload block while the context reloads;
# queued requests are signalled by live.queued > 0. Mapping onto the
# llamacpp-compatible enum, extended with maya-specific codes:
#   0 = idle, 1 = reading the prompt, 2 = writing,
#   3 = queued (waiting requests), 4 = thinking (generating, phase "thinking"),
#   5 = writing a tool call (generating, phase "tools"),
#   6 = reloading the context, -1 = unknown.
MAYA_STATES = {
    "idle": 0.0,
    "queued": 3.0,
    "reading": 1.0,
    "prefill": 1.0,
    "prompt_processing": 1.0,
    "decode": 2.0,
    "generating": 2.0,
    "writing": 2.0,
}
# maya live.phase (while generating) -> more precise code.
MAYA_PHASES = {
    "thinking": 4.0,
    "reasoning": 4.0,
    "tools": 5.0,
    "tool": 5.0,
}


def log(msg):
    print("%s %s" % (datetime.now().isoformat(timespec="seconds"), msg), flush=True)


if BACKEND_MODE not in ("auto", "llamacpp", "maya"):
    log("WARN: invalid BACKEND %r; falling back to auto" % BACKEND_MODE)
    BACKEND_MODE = "auto"


def fmt(v):
    return str(int(round(v)))


def fetch(url):
    with urllib.request.urlopen(url, timeout=HTTP_TIMEOUT) as r:
        return r.read().decode("utf-8", errors="replace")


def parse_counter(body, name):
    """Return the last occurrence of metric `name` from a Prometheus text body."""
    value = None
    for line in body.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if parts[0] == name:
            value = float(parts[1])
    if value is None:
        raise ValueError("metric %r not found in body" % name)
    return value


def parse_optional(body, name):
    """Like parse_counter but returns None instead of raising (v5)."""
    try:
        return parse_counter(body, name)
    except ValueError:
        return None


def detect_backend(body):
    """Auto-detect the backend from a metrics response body (v6).

    Returns "llamacpp" when the body is an OpenMetrics text exposing the
    llama.cpp counters, "maya" when it is a JSON engine-status object with
    engine/live/totals sections, or None when neither matches. The format
    is unambiguous: maya serves a JSON object, llama.cpp serves text lines
    with `llamacpp:` names.
    """
    stripped = body.lstrip()
    if stripped.startswith("{"):
        try:
            data = json.loads(body)
        except ValueError:
            return None
        if isinstance(data, dict) and "engine" in data and "totals" in data:
            return "maya"
        return None
    try:
        parse_counter(body, PROMPT_METRIC)
        return "llamacpp"
    except ValueError:
        return None


def maya_snapshot(body):
    """Extract a backend-agnostic snapshot from a maya JSON body (v6).

    Returns (raw_p, raw_d, raw_c, active, phase) where:
    - raw_p/raw_d/raw_c = cumulative prompt UNCACHED / output / reused
      (cached) token totals; raw_p = prompt_tokens − reused (v7.3:
      maya's totals.prompt_tokens is the TOTAL prompt read, reused
      included); maya resets them at engine restart, like llama.cpp
      (same delta/reset logic applies);
    - active = True when a request is in flight;
    - phase = maya's live.phase (or derived from state) or None.
    """
    data = json.loads(body)
    totals = data.get("totals") or {}
    live = data.get("live") or {}
    # v7.3 fix: maya's totals.prompt_tokens is the TOTAL prompt read
    # (reused included) — compute reused first, then the UNCACHED prompt,
    # so permanent_prompt no longer double-counts cached tokens.
    raw_c = float(totals.get("reused") or 0)
    raw_p = max(0.0, float(totals.get("prompt_tokens") or 0) - raw_c)
    raw_d = float(totals.get("output_tokens") or 0)
    st = live.get("state")
    active = bool(live.get("active") or live.get("queued") or
                 (st is not None and st != "idle"))
    phase = live.get("phase") or (st if st not in (None, "idle") else None)
    return raw_p, raw_d, raw_c, active, phase


def derive_server_state_maya(live_state, active, phase=None, queued=0,
                             reloading=False):
    """Map a maya live state onto the extended server_state enum (v6.1).

    0 = idle, 1 = reading the prompt, 2 = writing, 3 = queued, 4 = thinking,
    5 = writing a tool call, 6 = reloading the context,
    -1 = unknown (state not exposed / unreachable; last value kept).
    """
    if reloading:
        return 6.0
    if live_state is None:
        return -1.0 if not active else 1.0
    if live_state == "idle":
        # idle but requests waiting: queued wins over idle.
        return 3.0 if queued and queued > 0 else 0.0
    mapped = MAYA_STATES.get(str(live_state).lower())
    if mapped is None:
        return 1.0 if active else -1.0
    # While generating, the free-form phase refines the state (thinking,
    # tool call, ...); unknown phases stay at "writing".
    if mapped == 2.0 and phase:
        phase_code = MAYA_PHASES.get(str(phase).lower())
        if phase_code is not None:
            return phase_code
    return mapped


def derive_server_state(requests, d_prompt, d_decode, d_pred, prev_state):
    """Derive the server_state gauge from raw counters (v5).

    0 = idle (no request being processed), 1 = prompt processing, 2 =
    generating; a missing requests_processing gauge yields -1 (unknown).
    The deltas are measured between two consecutive polls on the raw
    llama.cpp counters (verified live on 2026-12-16):
    - prompt_tokens_total moves during prompt processing;
    - n_decode_total moves in real time during generation (~1 decode step
      per generated token);
    - tokens_predicted_total only jumps when the request completes, so it
      is used as a last-resort generation signal.
    Prompt tokens win over decode steps (prompt evaluation also calls
    llama_decode). While a request is in flight but nothing moved between
    two polls (short phase, queueing), the last active state is kept,
    defaulting to prompt processing.
    """
    if requests is None:
        return -1.0
    if requests <= 0:
        return 0.0
    if d_prompt > 0:
        return 1.0
    if d_decode > 0 or d_pred > 0:
        return 2.0
    if prev_state in (1.0, 2.0):
        return prev_state
    return 1.0


def prom_query(expr):
    """One-shot Prometheus instant query; returns the summed value or raises."""
    url = PROM_URL + "/api/v1/query?" + urllib.parse.urlencode({"query": expr})
    data = json.loads(fetch(url))
    if data.get("status") != "success":
        raise ValueError("prometheus status=%r" % data.get("status"))
    result = (data.get("data") or {}).get("result") or []
    if not result:
        raise ValueError("prometheus returned no series for %r" % expr)
    return sum(float(item["value"][1]) for item in result)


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


def prom_query_nearest(expr, when, max_back_s=43200, max_fwd_s=43200):
    """Prometheus value for `expr` at `when`, scrape-hole tolerant (v7.2).

    Fast path first, unchanged: the exact instant query (prom_query_at)
    answers immediately when a sample covers the requested instant. Only
    when it comes back empty (the instant falls inside a scrape hole, or
    the series is younger than the requested window) does a single
    query_range over [when - max_back_s, when + max_fwd_s] (step 300 s)
    hunt for the sample nearest to `when`; several series are summed per
    timestamp first, exactly like the instant queries sum them. An empty
    range still raises, like prom_query_at — no lying, the caller reports
    the gauge as unknown.
    Returns (value, t_actual, delta_s): t_actual is the timestamp the
    value really belongs to (== `when` on the fast path, the nearest
    sample's timestamp on fallback) and delta_s is |t_actual - when| (None
    on the fast path), so the caller divides by the real elapsed time and
    can report the fallback distance once per episode.
    """
    try:
        return prom_query_at(expr, when), when, None
    except Exception:
        # Empty or failed exact query: hunt for the nearest sample before
        # giving up — an unreachable Prometheus raises below as well.
        pass
    url = PROMETHEUS_URL + "/api/v1/query_range?" + urllib.parse.urlencode(
        {"query": expr, "start": str(int(when - max_back_s)),
         "end": str(int(when + max_fwd_s)), "step": "300"}
    )
    data = json.loads(fetch(url))
    if data.get("status") != "success":
        raise ValueError("prometheus status=%r" % data.get("status"))
    result = (data.get("data") or {}).get("result") or []
    # Sum all series per timestamp (usually one series), then keep the
    # timestamp nearest to `when`.
    by_ts = {}
    for item in result:
        for ts, val in item.get("values") or []:
            by_ts[ts] = by_ts.get(ts, 0.0) + float(val)
    if not by_ts:
        raise ValueError(
            "prometheus returned no series for %r within +/-%d s of t=%d"
            % (expr, max(max_back_s, max_fwd_s), int(when))
        )
    ts_used = min(by_ts, key=lambda ts: abs(ts - when))
    return by_ts[ts_used], float(ts_used), abs(float(ts_used) - when)


def load_state():
    global state, cached_seed_needed
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            loaded = json.load(f)
        for key in state:
            if key in loaded:
                state[key] = (
                    bool(loaded[key]) if key == "seeded" else float(loaded[key])
                )
        if "last_cached" not in loaded:
            # v1 state file: keep prompt/predicted untouched, seed cached later.
            cached_seed_needed = True
        return True
    except FileNotFoundError:
        return False
    except Exception as exc:
        log("WARN: could not load state (%r), starting fresh" % exc)
        return False


def save_state_locked():
    """Atomically persist state. Caller must hold LOCK."""
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, STATE_FILE)


def seed_from_prom(raw_prompt, raw_pred, raw_cached=None):
    """One-time seeding of permanent totals. Caller must hold LOCK."""
    seed_p = None
    seed_d = None
    seed_c = None
    try:
        seed_p = prom_query("sum(increase(%s[%s]))" % (PROMPT_METRIC, SEED_RANGE))
    except Exception as exc:
        log("seed: prometheus query failed for %s (%r), using raw value"
            % (PROMPT_METRIC, exc))
    try:
        seed_d = prom_query("sum(increase(%s[%s]))" % (PREDICTED_METRIC, SEED_RANGE))
    except Exception as exc:
        log("seed: prometheus query failed for %s (%r), using raw value"
            % (PREDICTED_METRIC, exc))
    if raw_cached is not None:
        try:
            seed_c = prom_query("sum(increase(%s[%s]))" % (CACHED_METRIC, SEED_RANGE))
        except Exception as exc:
            log("seed: prometheus query failed for %s (%r), using raw value"
                % (CACHED_METRIC, exc))
    perm_p = raw_prompt if seed_p is None else max(seed_p, raw_prompt)
    perm_d = raw_pred if seed_d is None else max(seed_d, raw_pred)
    perm_c = None
    if raw_cached is not None:
        perm_c = raw_cached if seed_c is None else max(seed_c, raw_cached)
    state.update({
        "seeded": True,
        "last_prompt": raw_prompt,
        "last_predicted": raw_pred,
        "permanent_prompt": perm_p,
        "permanent_predicted": perm_d,
    })
    if perm_c is not None:
        global cached_seed_needed
        state["last_cached"] = raw_cached
        state["permanent_cached"] = perm_c
        cached_seed_needed = False
    save_state_locked()
    if perm_c is None:
        log("SEEDED: raw prompt=%s predicted=%s | prometheus seed prompt=%s "
            "predicted=%s | permanent prompt=%s predicted=%s"
            % (fmt(raw_prompt), fmt(raw_pred),
               fmt(seed_p) if seed_p is not None else "n/a",
               fmt(seed_d) if seed_d is not None else "n/a",
               fmt(perm_p), fmt(perm_d)))
    else:
        log("SEEDED: raw prompt=%s predicted=%s cached=%s | prometheus seed "
            "prompt=%s predicted=%s cached=%s | permanent prompt=%s predicted=%s "
            "cached=%s"
            % (fmt(raw_prompt), fmt(raw_pred), fmt(raw_cached),
               fmt(seed_p) if seed_p is not None else "n/a",
               fmt(seed_d) if seed_d is not None else "n/a",
               fmt(seed_c) if seed_c is not None else "n/a",
               fmt(perm_p), fmt(perm_d), fmt(perm_c)))


def poll_source(url):
    """Poll one source URL and return (raw_p, raw_d, raw_c, backend, state, prev, maya_data) or None on failure.

    v7: each source is polled independently; the caller aggregates.
    v7.5: the 7th element is the parsed maya JSON body (None for llama.cpp
    sources) so caller attribution can reuse it without a second fetch.
    Returns a tuple ready for accumulation, or None if the poll failed.
    """
    global cached_missing_logged
    try:
        body = fetch(url)
    except Exception as exc:
        log("poll failed [%s]: %r (keeping totals)" % (url, exc))
        return None
    detected = detect_backend(body)
    if BACKEND_MODE == "auto":
        if detected is None:
            log("poll failed [%s]: unrecognised metrics body — keeping totals" % url)
            return None
        src_backend = detected
    else:
        src_backend = BACKEND_MODE
        if detected is not None and detected != src_backend:
            log("poll failed [%s]: BACKEND pinned to %r but body looks like %r" % (url, src_backend, detected))
            return None
    if src_backend == "maya":
        try:
            raw_p, raw_d, raw_c, active, phase = maya_snapshot(body)
            data = json.loads(body)
        except Exception as exc:
            log("poll failed [%s]: maya body parse (%r)" % (url, exc))
            return None
        live = data.get("live") or {}
        reload_block = data.get("reload") or {}
        src_state = derive_server_state_maya(
            live.get("state"), active, phase=phase,
            queued=int(live.get("queued") or 0),
            reloading=bool(reload_block) and
            str(reload_block.get("state") or "").lower() in ("waiting", "running"))
        # v7.5: the parsed body is returned too (7th element) so the poll
        # loop can run caller attribution on the `requests`/`live` arrays.
        return (raw_p, raw_d, raw_c, src_backend, src_state, None, data)
    else:
        try:
            raw_p = parse_counter(body, PROMPT_METRIC)
            raw_d = parse_counter(body, PREDICTED_METRIC)
        except Exception as exc:
            log("poll failed [%s]: %r" % (url, exc))
            return None
        raw_c = None
        try:
            raw_c = parse_counter(body, CACHED_METRIC)
            cached_missing_logged = False
        except ValueError:
            if not cached_missing_logged:
                log("WARN: %s not found in metrics body [%s]; cached totals "
                    "frozen until it reappears" % (CACHED_METRIC, url))
                cached_missing_logged = True
        raw_nd = parse_optional(body, N_DECODE_METRIC)
        # Per-source delta for state derivation.
        prev = prev_poll_by_url.get(url)
        d_prompt = 0.0
        d_decode = 0.0
        d_pred = 0.0
        if prev is not None:
            if raw_p >= prev[0]:
                d_prompt = raw_p - prev[0]
            if raw_nd is not None and raw_nd >= prev[2]:
                d_decode = raw_nd - prev[2]
        prev_d = prev[1] if prev is not None else raw_d
        if raw_d >= prev_d:
            d_pred = raw_d - prev_d
        src_state = derive_server_state(
            parse_optional(body, REQUESTS_PROCESSING_METRIC),
            d_prompt, d_decode, d_pred, server_state_by_url.get(url, -1.0),
        )
        new_prev = (raw_p, raw_d, raw_nd if raw_nd is not None else (prev[2] if prev else 0.0))
        return (raw_p, raw_d, raw_c, src_backend, src_state, new_prev, None)


def poll_once():
    """Poll all configured sources and accumulate the permanent totals (v7)."""
    global up, cached_seed_needed, cached_missing_logged, server_state, prev_poll
    global last_totals_log, backend, backends_count, backends_types
    global prev_poll_by_url, backend_by_url, server_state_by_url

    results = []
    for url in METRICS_URLS:
        r = poll_source(url)
        if r is not None:
            results.append((url, r))

    if not results:
        if up:
            log("poll failed: no source reachable (keeping totals)")
        up = 0
        return

    up = 1
    # Aggregate: sum raw counters across sources, most-active state wins.
    # Priority: generating/thinking/tool(5) > prompt(4) > queued/reload(3) > idle(2) > unknown(1).
    STATE_PRIORITY = {2.0: 5, 1.0: 4, 3.0: 3, 0.0: 2, -1.0: 1, 4.0: 5, 5.0: 5, 6.0: 3}
    total_raw_p = 0.0
    total_raw_d = 0.0
    total_raw_c = 0.0
    any_raw_c = False
    best_state = -1.0
    best_priority = -1
    detected_backends = set()

    for url, (raw_p, raw_d, raw_c, src_backend, src_state, new_prev,
               maya_data) in results:
        total_raw_p += raw_p
        total_raw_d += raw_d
        if raw_c is not None:
            total_raw_c += raw_c
            any_raw_c = True
        backend_by_url[url] = src_backend
        detected_backends.add(src_backend)
        server_state_by_url[url] = src_state
        if new_prev is not None:
            prev_poll_by_url[url] = new_prev
        prio = STATE_PRIORITY.get(src_state, 0)
        if prio > best_priority:
            best_priority = prio
            best_state = src_state

    # Clean up URLs no longer configured.
    for url in list(prev_poll_by_url):
        if url not in METRICS_URLS:
            del prev_poll_by_url[url]
            backend_by_url.pop(url, None)
            server_state_by_url.pop(url, None)

    server_state = best_state
    backend = sorted(detected_backends)[0] if len(detected_backends) == 1 else "mixed"
    backends_count = len(detected_backends)
    backends_types = ",".join(sorted(detected_backends))

    # v7.5: caller attribution. Runs in the poll loop (audit tail-read + n8n
    # DB query at most every 15 s); never raises, never touches LOCK for
    # longer than the final cached-result assignment.
    if ATTRIB_ENABLED:
        try:
            attribution_tick([t[6] for _, t in results])
        except Exception as exc:
            log("WARN: attribution tick failed: %r" % exc)

    if MULTI_SOURCE:
        log("sources: %d up, backends: %s, state: %s" % (len(results), backends_types, int(server_state)))

    with LOCK:
        if not state["seeded"]:
            seed_from_prom(total_raw_p, total_raw_d, total_raw_c if any_raw_c else None)
            return
        if total_raw_p >= state["last_prompt"]:
            dp = total_raw_p - state["last_prompt"]
        else:
            dp = total_raw_p
        if total_raw_d >= state["last_predicted"]:
            dd = total_raw_d - state["last_predicted"]
        else:
            dd = total_raw_d
        perm_p = state["permanent_prompt"] + dp
        perm_d = state["permanent_predicted"] + dd
        perm_p = max(perm_p, state["permanent_prompt"])
        perm_d = max(perm_d, state["permanent_predicted"])
        seed_c = None
        perm_c = state["permanent_cached"]
        raw_c = total_raw_c if any_raw_c else None
        if raw_c is not None:
            if cached_seed_needed:
                try:
                    seed_c = prom_query("sum(increase(%s[%s]))"
                                        % (CACHED_METRIC, SEED_RANGE))
                except Exception as exc:
                    log("seed: prometheus query failed for %s (%r), using raw "
                        "value" % (CACHED_METRIC, exc))
                    perm_c = raw_c if seed_c is None else max(seed_c, raw_c)
            else:
                if raw_c >= state["last_cached"]:
                    dc = raw_c - state["last_cached"]
                else:
                    dc = raw_c
                perm_c = state["permanent_cached"] + dc
                perm_c = max(perm_c, state["permanent_cached"])
        changed = (
            perm_p != state["permanent_prompt"]
            or perm_d != state["permanent_predicted"]
            or perm_c != state["permanent_cached"]
            or total_raw_p != state["last_prompt"]
            or total_raw_d != state["last_predicted"]
            or (raw_c is not None and raw_c != state["last_cached"])
        )
        if changed:
            restarted = (
                total_raw_p < state["last_prompt"]
                or total_raw_d < state["last_predicted"]
                or (raw_c is not None and raw_c < state["last_cached"])
            )
            state.update({
                "last_prompt": total_raw_p,
                "last_predicted": total_raw_d,
                "permanent_prompt": perm_p,
                "permanent_predicted": perm_d,
                "last_cached": raw_c if raw_c is not None
                              else state["last_cached"],
                "permanent_cached": perm_c,
            })
            if cached_seed_needed and raw_c is not None:
                cached_seed_needed = False
                log("SEEDED: raw cached=%s | prometheus seed cached=%s | "
                    "permanent cached=%s"
                    % (fmt(raw_c),
                       fmt(seed_c) if seed_c is not None else "n/a",
                       fmt(perm_c)))
            save_state_locked()
            now = time.time()
            if restarted or now - last_totals_log >= LOG_MIN_INTERVAL:
                last_totals_log = now
                suffix = " (backend counter restarted)" if restarted else ""
                log("totals updated%s: prompt=%s predicted=%s cached=%s"
                    % (suffix, fmt(perm_p), fmt(perm_d), fmt(perm_c)))


def poll_loop():
    while True:
        try:
            poll_once()
        except Exception as exc:
            # Never crash the loop on the unexpected.
            global up
            up = 0
            log("poll loop error (continuing): %r" % exc)
        time.sleep(POLL_INTERVAL)


def current_money_locked():
    """Equivalent API cost avoided in EUR right now (v4).

    Caller must hold LOCK. Same formula as the money metric in the handler.
    """
    pi = int(round(state["permanent_prompt"]))
    ci = int(round(state["permanent_cached"]))
    di = int(round(state["permanent_predicted"]))
    return (
        pi * PRICES_PROMPT_PER_MTOK
        + ci * PRICES_CACHED_PER_MTOK
        + di * PRICES_OUTPUT_PER_MTOK
    ) / 1000000.0


def compute_payback():
    """Refresh the GPU payback gauges (v4; v5.1 adds the 3-day gauge). Never raises.

    Each window (24h/3d/7d, PAYBACK_WINDOWS) is measured between now and
    the historical ai:money_saved_eur_total value looked up through
    prom_query_nearest (v7.2 hardening):
    rate = (own current money - money_saved at t_actual)
           / ((now - t_actual) / 86400)  [EUR/day over the REAL elapsed time]
    On the fast path t_actual is exactly the requested instant (now minus
    the nominal window), so a healthy window keeps its v4/v5.1 behaviour;
    when that instant falls inside a Prometheus scrape hole the nearest
    sample within +/-12 h is used instead, measuring the window that
    actually exists (a backward fallback measures longer, a forward one —
    a series younger than the window — shorter) instead of reporting -1.
    payback_days = GPU_COST_EUR / rate if rate > 0 else -1.
    Logging is per-window and per-episode (v7.2): one INFO line when a
    window enters fallback or recovers, one WARN when it has no data at
    all — a failing window can no longer silence the others.
    """
    global payback_24h, payback_3d, payback_7d
    now = time.time()
    with LOCK:
        own = current_money_locked()
    new_gauges = {}
    for label, seconds in PAYBACK_WINDOWS:
        try:
            v, t_used, delta_s = prom_query_nearest(
                MONEY_METRIC, now - seconds)
        except Exception as exc:
            # Total failure for THIS window only: even the nearest-sample
            # fallback found nothing (or Prometheus is unreachable).
            new_gauges[label] = -1.0
            if payback_status[label] != "failed":
                log("WARN: payback %s: aucune donnée Prometheus, même en "
                    "repli plus proche échantillon (%r); jauge à -1 jusqu'au "
                    "rétablissement" % (label, exc))
            payback_status[label] = "failed"
            continue
        elapsed_s = now - t_used
        if elapsed_s <= 0.0:
            # Defensive: never divide by a non-positive elapsed time.
            new_gauges[label] = -1.0
            if payback_status[label] != "failed":
                log("WARN: payback %s: échantillon dans le futur (t=%s > "
                    "now=%s); jauge à -1" % (label, int(t_used), int(now)))
            payback_status[label] = "failed"
            continue
        rate = (own - v) / (elapsed_s / 86400.0)
        new_gauges[label] = GPU_COST_EUR / rate if rate > 0 else -1.0
        status = "ok" if delta_s is None else "fallback"
        if status != payback_status[label]:
            if status == "fallback":
                log("payback %s: requête exacte vide, échantillon à %.0f min, "
                    "mesure sur %.1f h"
                    % (label, delta_s / 60.0, elapsed_s / 3600.0))
            else:
                log("payback %s: requête exacte rétablie, mesure nominale "
                    "sur %.0f h" % (label, seconds / 3600.0))
            payback_status[label] = status
    with LOCK:
        payback_24h = new_gauges["24h"]
        payback_3d = new_gauges["3d"]
        payback_7d = new_gauges["7d"]


def payback_loop():
    """Recompute the payback gauges at most every PAYBACK_REFRESH seconds."""
    while True:
        try:
            compute_payback()
        except Exception as exc:
            # compute_payback handles its own errors; belt and braces.
            log("payback loop error (continuing): %r" % exc)
        time.sleep(PAYBACK_REFRESH)


def compute_averages():
    """Refresh the 3-day average gauges (v5). Never raises.

    avg_tokens_3d = increase(all_tokens_permanent_total[AVG_WINDOW]) / N
    avg_money_3d  = increase(money_saved_eur_total[AVG_WINDOW]) / N
    where N is the window length in days (3 by default, from AVG_WINDOW).
    Both query the meter's OWN permanent counters in Prometheus, so the
    averages stay correct across backend restarts. During the first days
    after install (or after a Prometheus reset) the window is only partially
    filled and the averages under-report until enough history exists.
    A query error or empty result yields -1 for that gauge, warned once per
    failure episode (v3-style dedup).
    """
    global avg_tokens_3d, avg_money_3d, avg_warned
    global cache_ratio_24h, cache_ratio_warned
    m = re.fullmatch(r"(\d+(?:\.\d+)?)([dwm])", AVG_WINDOW)
    if m:
        days = float(m.group(1)) * {"d": 1.0, "w": 7.0, "m": 30.0}[m.group(2)]
    else:
        log("WARN: invalid AVG_WINDOW %r; falling back to 3d" % AVG_WINDOW)
        days = 3.0
    errors = []
    v_tokens = None
    v_money = None
    try:
        v_tokens = prom_query(
            "sum(increase(%s[%s]))" % (ALL_TOKENS_METRIC, AVG_WINDOW)
        ) / days
    except Exception as exc:
        errors.append("tokens: %r" % exc)
    try:
        v_money = prom_query(
            "sum(increase(%s[%s]))" % (MONEY_METRIC, AVG_WINDOW)
        ) / days
    except Exception as exc:
        errors.append("money: %r" % exc)
    if errors:
        if not avg_warned:
            log("WARN: 3d average query failed (%s); reporting %s=%s and/or "
                "%s=%s until it succeeds again"
                % ("; ".join(errors), AVG_TOKENS_3D_METRIC, "-1",
                   AVG_MONEY_3D_METRIC, "-1"))
        avg_warned = True
    elif avg_warned:
        log("averages: prometheus queries recovered")
        avg_warned = False
    avg_tokens_3d = v_tokens if v_tokens is not None else -1.0
    avg_money_3d = v_money if v_money is not None else -1.0
    # v7.4: 24 h sliding-window cache hit ratio. Ratio of the cached and
    # input token increases over the window; 0..1, -1 = unknown. No
    # input tokens in the window (input increase <= 0) is a legitimate
    # "nothing to measure" state, not an error: reported as -1 silently.
    try:
        inc_cached = prom_query(
            "sum(increase(%s[%s]))" % (PERM_CACHED_METRIC, CACHE_RATIO_WINDOW)
        )
        inc_input = prom_query(
            "sum(increase(%s[%s]))" % (INPUT_TOKENS_METRIC, CACHE_RATIO_WINDOW)
        )
        cache_ratio_24h = (
            inc_cached / inc_input if inc_input > 0 else -1.0
        )
        if cache_ratio_warned:
            log("cache ratio 24h: prometheus queries recovered")
            cache_ratio_warned = False
    except Exception as exc:
        if not cache_ratio_warned:
            log("WARN: 24h cache ratio query failed (%r); reporting "
                "%s=-1 until it succeeds again" % (exc, CACHE_HIT_RATIO_24H_METRIC))
        cache_ratio_warned = True
        cache_ratio_24h = -1.0


def average_loop():
    """Recompute the 3-day averages at most every AVG_REFRESH seconds (v5)."""
    while True:
        try:
            compute_averages()
        except Exception as exc:
            # compute_averages handles its own errors; belt and braces.
            log("average loop error (continuing): %r" % exc)
        time.sleep(AVG_REFRESH)


# ---------------------------------------------------------------------------
# v7.5: caller attribution (open-webui audit log + n8n SQLite DB, read-only).
# ---------------------------------------------------------------------------

def _prom_esc(v):
    """Escape a label value for the Prometheus text exposition format."""
    return (str(v).replace("\\", "\\\\").replace('"', '\\"')
            .replace("\n", "\\n"))


def _parse_db_ts(v):
    """Convert an n8n DB timestamp to epoch seconds (UTC); None if unparseable.

    Calibrated empirically on 2026-12-25 against real data: n8n stores naive
    UTC strings ("2026-12-25 14:19:25.699" == epoch 1798208365.699 as UTC,
    verified against the epoch-ms timestamps embedded in agent_execution
    timelines). Numbers are accepted as epoch seconds (or ms when > 1e11).
    """
    if v is None:
        return None
    if isinstance(v, (int, float)):
        ts = float(v)
        return ts / 1000.0 if ts > 1e11 else ts
    s = str(v).strip()
    if not s:
        return None
    try:
        return _parse_db_ts(float(s))
    except ValueError:
        pass
    try:
        # Handles ISO ("...T...Z", "+HH:MM" offsets) and the space-separated
        # n8n format; naive timestamps are interpreted as UTC (calibration).
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        pass
    return None


def _audit_add(entry):
    """Add one audit log entry to the bounded buffer (slim copy, dedup by id).

    Only chat/completions entries carrying a usage block are kept (each
    request produces two audit lines: one with usage and status None, one
    with status 200 and usage None — the usage line is the informative one).
    """
    if not isinstance(entry, dict):
        return
    if "chat/completions" not in (entry.get("request_uri") or ""):
        return
    usage = entry.get("usage")
    if not isinstance(usage, dict) or usage.get("output_tokens") is None:
        return
    eid = entry.get("id")
    if eid is None:
        # Defensive: no id, key on timestamp + tokens (dedup still works).
        eid = "anon:%s:%s" % (entry.get("timestamp"), usage.get("output_tokens"))
    if eid in audit_buffer:
        return  # duplicate line (already seen) — skip
    user = entry.get("user")
    audit_buffer[eid] = {
        "id": eid,
        "timestamp": entry.get("timestamp"),
        "user_agent": entry.get("user_agent"),
        "email": user.get("email") if isinstance(user, dict) else None,
        # v7.5.1: open-webui audit entries carry user.name (the account's
        # display name / pseudo); kept for the openwebui-ui detail.
        "name": user.get("name") if isinstance(user, dict) else None,
        "model_id": entry.get("model_id"),
        "input_tokens": usage.get("input_tokens"),
        "output_tokens": usage.get("output_tokens"),
    }
    while len(audit_buffer) > ATTRIB_BUFFER_MAX:
        audit_buffer.pop(next(iter(audit_buffer)))


def refresh_audit():
    """Tail-read the open-webui audit log; only new bytes are parsed (v7.5).

    The whole file is read once at startup (a few MB, kept as the last
    ATTRIB_BUFFER_MAX entries); afterwards only bytes appended since the
    last read are parsed. Rotation/truncation (file smaller than the stored
    offset) restarts the read from the beginning. A missing file degrades
    the attribution (WARN once, retried on every poll so a late mount is
    picked up).
    """
    global audit_offset, audit_pending, audit_warned
    try:
        size = os.path.getsize(ATTRIB_AUDIT_LOG_PATH)
    except OSError:
        if not audit_warned:
            log("WARN: attribution: audit log %s not accessible; open-webui "
                "caller matching degraded until it appears"
                % ATTRIB_AUDIT_LOG_PATH)
            audit_warned = True
        return
    if audit_warned:
        log("attribution: audit log %s accessible again" % ATTRIB_AUDIT_LOG_PATH)
        audit_warned = False
    if size < audit_offset:
        # Rotated or truncated: restart from the beginning.
        audit_offset = 0
        audit_pending = b""
    if size == audit_offset:
        return
    try:
        with open(ATTRIB_AUDIT_LOG_PATH, "rb") as f:
            f.seek(audit_offset)
            chunk = f.read()
            audit_offset = f.tell()
    except OSError as exc:
        log("WARN: attribution: audit log read error (%r)" % exc)
        return
    data = audit_pending + chunk
    lines = data.split(b"\n")
    audit_pending = lines.pop()  # keep the trailing incomplete line
    for raw in lines:
        if not raw.strip():
            continue
        try:
            _audit_add(json.loads(raw.decode("utf-8", errors="replace")))
        except ValueError:
            continue


def refresh_n8n():
    """Refresh the n8n DB cache (locks + recent executions) at most every
    ATTRIB_DB_REFRESH seconds (v7.5). Read-only SQLite (mode=ro); the DB is
    WAL-mode, so the containing directory must be mounted (not just the
    file). Query failures keep the previous cache and warn once per episode.
    """
    global n8n_warned
    now = time.time()
    if now - n8n_cache["ts"] < ATTRIB_DB_REFRESH:
        return
    n8n_cache["ts"] = now
    if not os.path.exists(ATTRIB_N8N_DB_PATH):
        if not n8n_warned:
            log("WARN: attribution: n8n DB %s not accessible; n8n job "
                "refinement degraded until it appears" % ATTRIB_N8N_DB_PATH)
            n8n_warned = True
        return
    try:
        con = sqlite3.connect(
            "file:%s?mode=ro" % urllib.parse.quote(ATTRIB_N8N_DB_PATH),
            uri=True, timeout=5)
        con.row_factory = sqlite3.Row
        locks = []
        try:
            for r in con.execute(
                    "SELECT agentId, observationScopeId, taskKind, holderId, "
                    "heldUntil, createdAt, updatedAt FROM "
                    "agents_observation_locks"):
                locks.append({
                    "agent_id": r["agentId"],
                    "scope": r["observationScopeId"],
                    "task_kind": r["taskKind"],
                    "holder": r["holderId"],
                    "start": _parse_db_ts(r["createdAt"]),
                    "end": _parse_db_ts(r["heldUntil"]),  # None = open-ended
                })
        except sqlite3.Error:
            pass  # table absent in this n8n version — ignore
        execs = []
        try:
            for r in con.execute(
                    "SELECT id, threadId, status, startedAt, stoppedAt, model "
                    "FROM agent_execution ORDER BY rowid DESC LIMIT 200"):
                execs.append({
                    "id": r["id"],
                    "thread_id": r["threadId"],
                    "status": r["status"],
                    "model": r["model"],
                    "start": _parse_db_ts(r["startedAt"]),
                    "end": _parse_db_ts(r["stoppedAt"]),  # None = running
                })
        except sqlite3.Error:
            pass
        con.close()
        n8n_cache["locks"] = locks
        n8n_cache["execs"] = execs
        if n8n_warned:
            log("attribution: n8n DB %s accessible again" % ATTRIB_N8N_DB_PATH)
            n8n_warned = False
    except Exception as exc:
        if not n8n_warned:
            log("WARN: attribution: n8n DB query failed (%r); keeping the "
                "previous cache" % exc)
            n8n_warned = True


def _n8n_refine(ts_start, ts_end, fallback_caller, fallback_detail):
    """Attribute a request window via the n8n DB cache; returns (caller, detail).

    1. agents_observation_locks overlapping [ts_start, ts_end] →
       n8n:memory:<taskKind> (reflector / observer), detail = agent + scope.
    2. Otherwise agent_execution overlapping the window (the most recently
       started one wins — builder executions can be hours long while waiting
       for a human, so this over-attributes in theory; it is the best signal
       the DB offers): workflow threads → n8n:workflow:<tg-id>, the builder
       thread → n8n:builder, anything else → n8n:agent.
    3. No match → the caller-provided fallback (n8n-api or inconnu).
    """
    now = time.time()
    for lock in n8n_cache["locks"]:
        start = lock["start"]
        if start is None:
            continue
        end = lock["end"] if lock["end"] is not None else now + 1e9
        if start - 5 <= ts_end and end >= ts_start:
            kind = (lock["task_kind"] or "job").lower()
            return ("n8n:memory:%s" % kind,
                    "agent=%s scope=%s" % (lock["agent_id"], lock["scope"]))
    best = None
    for ex in n8n_cache["execs"]:
        start = ex["start"]
        if start is None:
            continue
        end = ex["end"] if ex["end"] is not None else now
        if start - 5 <= ts_end and end >= ts_start:
            if best is None or start > best["start"]:
                best = ex
    if best is not None:
        tid = best["thread_id"] or ""
        model = (best["model"] or "").replace("openai/", "")
        if tid.startswith("workflow:"):
            caller = "n8n:workflow:%s" % tid.rsplit(":", 1)[-1]
        elif tid == ATTRIB_BUILDER_THREAD:
            caller = "n8n:builder"
        else:
            caller = "n8n:agent"
        return (caller, "thread=%s status=%s model=%s"
                % (tid[:8], best["status"], model))
    return fallback_caller, fallback_detail


def _detail_from_audit(entry):
    """Detail label of an audit-labeled caller; returns (caller-neutral) string.

    v7.5.1: for openwebui-ui callers, prefer the account's display name
    (pseudo, audit user.name) over the email. v7.5.2: the same rule applies
    to EVERY audit-labeled caller (opencode-cli, n8n-api, ...) — pseudo
    first, email fallback, empty string when the audit entry carries neither.
    """
    return entry.get("name") or entry.get("email") or ""


def _guess_current(now, prompt_in_flight, labeled):
    """v7.5.2: conversation-continuity guess for the in-flight request.

    `labeled` is the list of (timestamp, caller, detail, prompt_tokens,
    output_tokens) tuples of the audit entries already matched to a completed
    engine request this pass. Returns (caller, detail + " (supposé)") for the
    most recent candidate whose end timestamp is within GUESS_MAX_AGE_S of
    `now` and whose expected prompt (input + output tokens of the source
    entry) satisfies the conversation-continuity band around prompt_in_flight:
    expected - GUESS_MARGE_BASSE <= prompt_in_flight <=
    expected + GUESS_MARGE_HAUTE. None when no candidate qualifies.
    """
    best = None
    for ts, caller, detail, prompt_prec, output_prec in labeled:
        if ts is None or prompt_prec is None or output_prec is None:
            continue
        if now - ts > GUESS_MAX_AGE_S:
            continue
        expected = prompt_prec + output_prec
        if not (expected - GUESS_MARGE_BASSE <= prompt_in_flight
                <= expected + GUESS_MARGE_HAUTE):
            continue
        if best is None or ts > best[0]:
            best = (ts, caller, detail)
    if best is None:
        return None
    return best[1], "%s (supposé)" % best[2]


def attribute_requests(requests, live):
    """Label the recent engine requests and the in-flight one (v7.5).

    `requests` is the maya engine array (newest first — calibrated
    2026-12-25); `live` is the current engine state. Returns
    (recent_list, current_dict_or_None). Matching rule: an audit entry whose
    usage.output_tokens equals the engine output_tokens, whose timestamp
    falls in [time - 30, time + duration_s + 120] (the audit timestamp is
    the request END, calibrated 2026-12-25), preferring an exact
    input_tokens == prompt_tokens match and then the closest timestamp.
    Each audit entry is consumed at most once per pass.

    v7.5.2: the in-flight request (`current`) is attributed through the n8n
    DB first (unchanged priority); when that yields nothing, a
    conversation-continuity guess (_guess_current) may label it from the most
    recent already-labeled audit entry — caller of the source, detail
    suffixed with " (supposé)", and current["guess"] = True. `recent`
    (completed requests) keeps the audit certainty: never guessed.
    """
    index = {}
    for entry in audit_buffer.values():
        index.setdefault(entry["output_tokens"], []).append(entry)
    used = set()
    recent = []
    # v7.5.2: audit entries matched to a completed request this pass, as
    # continuity-guess candidates for the in-flight request:
    # (timestamp, caller, detail, input_tokens, output_tokens).
    labeled = []
    for req in requests[:ATTRIB_RECENT_N]:
        if not isinstance(req, dict):
            continue
        t = req.get("time")
        dur = req.get("duration_s") or 0.0
        out = req.get("output_tokens")
        prompt = req.get("prompt_tokens")
        expected_end = (t or 0.0) + dur
        caller, detail, model = "inconnu", "", ""
        best = None
        best_key = None
        if t is not None and out is not None:
            lo = t - ATTRIB_MATCH_BACK_S
            hi = expected_end + ATTRIB_MATCH_FWD_S
            for entry in index.get(out, []):
                if entry["id"] in used:
                    continue
                ts = entry["timestamp"]
                if ts is None or not (lo <= ts <= hi):
                    continue
                # Prefer an exact input-token match, then the timestamp
                # closest to the expected request end.
                exact_in = 0
                if prompt is not None and entry["input_tokens"] == prompt:
                    exact_in = 1
                key = (-exact_in, abs(ts - expected_end))
                if best_key is None or key < best_key:
                    best_key = key
                    best = entry
        if best is not None:
            used.add(best["id"])
            # v7.5.2: pseudo (user.name) preferred, email fallback — for
            # EVERY audit-labeled caller (generalizes the v7.5.1 rule that
            # was limited to openwebui-ui).
            detail = _detail_from_audit(best)
            model = best["model_id"] or ""
            ua = (best["user_agent"] or "").lower()
            if "opencode" in ua:
                caller = "opencode-cli"
            elif ua.startswith("mozilla"):
                caller = "openwebui-ui"
            else:
                # API UA (n8n and friends): refine through the n8n DB,
                # fall back to n8n-api with the audit user as detail.
                caller, detail = _n8n_refine(t, expected_end, "n8n-api", detail)
            # v7.5.2: keep this labeled entry as a continuity-guess
            # candidate for the in-flight request.
            labeled.append((best["timestamp"], caller, detail,
                            best["input_tokens"], best["output_tokens"]))
        elif t is not None:
            # No audit match at all: the n8n DB is the only signal left.
            caller, detail = _n8n_refine(t, expected_end, "inconnu", "")
        recent.append({
            "time_iso": (datetime.fromtimestamp(t, tz=timezone.utc)
                         .isoformat(timespec="seconds") if t is not None else None),
            "caller": caller,
            "detail": detail,
            "model": model,
            "output_tokens": out,
            "prompt_tokens": prompt,
            "duration_s": dur,
        })

    current = None
    if isinstance(live, dict):
        state = live.get("state")
        active = bool(live.get("active") or live.get("queued")
                      or (state is not None and state != "idle"))
        if active:
            # The in-flight request has no usage in the audit log yet (it is
            # written at completion), so first try the n8n DB (locks /
            # executions keep priority — v7.5), then the v7.5.2
            # conversation-continuity guess on the already-labeled audit
            # entries. Only the guess is flagged ("guess": true) and
            # suffixed (" (supposé)") — no new Prometheus label.
            now = time.time()
            elapsed = live.get("elapsed_s") or 0.0
            caller, detail = _n8n_refine(now - elapsed - 5, now + 5,
                                         "inconnu", "")
            guess = False
            if caller == "inconnu":
                prompt_flight = live.get("prompt_tokens")
                if prompt_flight is not None and labeled:
                    guessed = _guess_current(now, prompt_flight, labeled)
                    if guessed is not None:
                        caller, detail = guessed
                        guess = True
            current = {
                "state": state,
                "phase": live.get("phase"),
                "prompt_tokens": live.get("prompt_tokens"),
                "generated": live.get("generated"),
                "elapsed_s": elapsed,
                "caller": caller,
                "detail": detail,
                "model": "",
                "guess": guess,
            }
    return recent, current


def attribution_tick(maya_payloads):
    """One attribution pass, called from poll_once (v7.5). Never raises."""
    global attrib_recent, attrib_current
    refresh_audit()
    refresh_n8n()
    payload = None
    for data in maya_payloads:
        if isinstance(data, dict) and isinstance(data.get("requests"), list):
            payload = data
            break
    if payload is None:
        return  # no maya source with a requests array: keep the last cache
    recent, current = attribute_requests(payload.get("requests") or [],
                                         payload.get("live") or {})
    with LOCK:
        attrib_recent = recent
        attrib_current = current


def render_caller_metrics():
    """Render the v7.5 caller-attribution metrics block ("" when disabled).

    The contract series use the llamacpp: prefix (Grafana panels are built
    on them); the same series are also exposed with the neutral ai: prefix
    (the v6+ convention for meter-exposed metrics) as an alias.
    - caller_info{caller,detail,model} 1 — the in-flight request (series
      absent when idle);
    - caller_recent_info{caller,detail,model,index} 1 for the 10 most
      recent completed requests, index 0 = most recent (bounded cardinality).
    Existing metrics are never modified by this block.
    """
    if not ATTRIB_ENABLED:
        return ""
    with LOCK:
        current = attrib_current
        recent = list(attrib_recent)
    parts = []
    for prefix in ("llamacpp", "ai"):
        info = "%s:caller_info" % prefix
        recent_m = "%s:caller_recent_info" % prefix
        parts.append(
            "# HELP %s Attribution of the in-flight request (value 1 while a "
            "request is active; the series is absent when the engine is idle)\n"
            % info)
        parts.append("# TYPE %s gauge\n" % info)
        if current:
            parts.append(
                '%s{caller="%%s",detail="%%s",model="%%s"} 1\n'
                % info
                % (_prom_esc(current.get("caller")),
                   _prom_esc(current.get("detail")),
                   _prom_esc(current.get("model") or "")))
        parts.append(
            "# HELP %s Attribution of the recent completed requests (index "
            "0 = most recent, up to index 9; bounded cardinality)\n"
            % recent_m)
        parts.append("# TYPE %s gauge\n" % recent_m)
        for i, req in enumerate(recent[:10]):
            parts.append(
                '%s{caller="%%s",detail="%%s",model="%%s",index="%%d"} 1\n'
                % recent_m
                % (_prom_esc(req.get("caller")),
                   _prom_esc(req.get("detail")),
                   _prom_esc(req.get("model") or ""), i))
    return "".join(parts)


class MetricsHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        path = urllib.parse.urlparse(self.path).path
        if path == "/attribution":
            # v7.5: JSON caller attribution. Reads cached results only (the
            # poll loop computes them); never touches the audit log or the
            # n8n DB inline.
            with LOCK:
                payload = json.dumps({
                    "enabled": ATTRIB_ENABLED,
                    "current": attrib_current,
                    "recent": attrib_recent,
                }).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return
        if path not in ("/metrics", "/"):
            self.send_error(404)
            return
        with LOCK:
            p = state["permanent_prompt"]
            d = state["permanent_predicted"]
            c = state["permanent_cached"]
            u = up
            # Payback gauges (v4): cached values from payback_loop; reading
            # them here never touches the network, so a scrape can't hang.
            pb24 = payback_24h
            pb3 = payback_3d
            pb7 = payback_7d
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
            # Server state (v5) and cache hit ratio (v5): read-only derivations.
            st = server_state
            input_total = pi + ci
            cache_hit_ratio = ci / input_total if input_total > 0 else -1.0
            # 24 h sliding-window cache hit ratio (v7.4): cached value
            # from compute_averages(); reading it here never touches the
            # network.
            chr24 = cache_ratio_24h
            at3 = avg_tokens_3d
            am3 = avg_money_3d
            bk = backend
            bc = backends_count
            bt = backends_types
            detected_types = set(bt.split(",")) if bt else set()
        body = (
            "# HELP %s Cumulative prompt tokens since meter install "
            "(survives restarts)\n"
            "# TYPE %s counter\n"
            "%s %s\n"
            "# HELP %s Cumulative generated tokens since meter install "
            "(survives restarts)\n"
            "# TYPE %s counter\n"
            "%s %s\n"
            "# HELP %s Cumulative cached prompt tokens since meter install "
            "(survives restarts)\n"
            "# TYPE %s counter\n"
            "%s %s\n"
            "# HELP %s Equivalent API cost avoided in EUR "
            "(input+cached+output at configured tariffs per million tokens)\n"
            "# TYPE %s counter\n"
            "%s %r\n"
            "# HELP %s All permanent tokens (input + cached + output)\n"
            "# TYPE %s counter\n"
            "%s %s\n"
            "# HELP %s All permanent input tokens (uncached prompt + cached "
            "prompt)\n"
            "# TYPE %s counter\n"
            "%s %s\n"
            "# HELP %s All permanent output tokens (clearer alias of %s)\n"
            "# TYPE %s counter\n"
            "%s %s\n"
            "# HELP %s GPU payback time in days at the last 24 h average "
            "savings rate (-1 if unknown or non-positive)\n"
            "# TYPE %s gauge\n"
            "%s %r\n"
            "# HELP %s GPU payback time in days at the last 3-day average "
            "savings rate (-1 if unknown or non-positive)\n"
            "# TYPE %s gauge\n"
            "%s %r\n"
            "# HELP %s GPU payback time in days at the last 7-day average "
            "savings rate (-1 if unknown or non-positive)\n"
            "# TYPE %s gauge\n"
            "%s %r\n"
            "# HELP %s Live backend server state: 0 = idle, 1 = reading the "
            "prompt, 2 = writing, 3 = queued, 4 = thinking, 5 = writing a "
            "tool call (4-6 are maya; 1-2 cover llama.cpp prompt processing / "
            "generating), 6 = reloading the context (maya), -1 = unknown "
            "(last known value is kept while the backend is unreachable)\n"
            "# TYPE %s gauge\n"
            "%s %d\n"
            "# HELP %s Average permanent tokens per day over the last %s "
            "(all tokens: input + cached + output; -1 if unknown; under-reports "
            "until the window is fully filled)\n"
            "# TYPE %s gauge\n"
            "%s %r\n"
            "# HELP %s Average equivalent API cost avoided in EUR per day over "
            "the last %s (-1 if unknown; under-reports until the window is "
            "fully filled)\n"
            "# TYPE %s gauge\n"
            "%s %r\n"
            "# HELP %s Prompt cache hit ratio over the permanent totals: "
            "cached / (uncached + cached), 0..1 (-1 if no input tokens yet)\n"
            "# TYPE %s gauge\n"
            "%s %r\n"
            "# HELP %s Prompt cache hit ratio over the last %s (sliding "
            "window): increase(cached) / increase(input), 0..1 (-1 if no "
            "input tokens in the window or unknown)\n"
            "# TYPE %s gauge\n"
            "%s %r\n"
            "# HELP %s Active inference backend: 0 = unknown, 1 = llamacpp, "
            "2 = maya (auto-detected from the metrics response)\n"
            "# TYPE %s gauge\n"
            "%s %d\n"
            "# HELP %s Number of distinct backends currently monitored "
            "(multi-source mode; 1 for single-source)\n"
            "# TYPE %s gauge\n"
            "%s %d\n"
            "# HELP %s Backend type info metric: value is always 1, the "
            "type is in the label (one series per monitored backend type)\n"
            "# TYPE %s gauge\n"
            "%s{type=\"llamacpp\"} %d\n"
            "%s{type=\"maya\"} %d\n"
            "# HELP %s Meter version (info metric: value is always 1, the "
            "version is in the label)\n"
            "# TYPE %s gauge\n"
            "%s{version=\"%s\"} 1\n"
            "# HELP %s 1 if meter loop is healthy\n"
            "# TYPE %s gauge\n"
            "%s %d\n"
            % (PERM_PROMPT_METRIC, PERM_PROMPT_METRIC, PERM_PROMPT_METRIC, fmt(p),
               PERM_PREDICTED_METRIC, PERM_PREDICTED_METRIC,
               PERM_PREDICTED_METRIC, fmt(d),
               PERM_CACHED_METRIC, PERM_CACHED_METRIC, PERM_CACHED_METRIC, fmt(c),
               MONEY_METRIC, MONEY_METRIC, MONEY_METRIC, money_eur,
               ALL_TOKENS_METRIC, ALL_TOKENS_METRIC, ALL_TOKENS_METRIC, fmt(all_tokens),
               INPUT_TOKENS_METRIC, INPUT_TOKENS_METRIC, INPUT_TOKENS_METRIC, fmt(pi + ci),
               OUTPUT_TOKENS_METRIC, PERM_PREDICTED_METRIC, OUTPUT_TOKENS_METRIC,
               OUTPUT_TOKENS_METRIC, fmt(d),
               PAYBACK_24H_METRIC, PAYBACK_24H_METRIC, PAYBACK_24H_METRIC, pb24,
               PAYBACK_3D_METRIC, PAYBACK_3D_METRIC, PAYBACK_3D_METRIC, pb3,
               PAYBACK_7D_METRIC, PAYBACK_7D_METRIC, PAYBACK_7D_METRIC, pb7,
               SERVER_STATE_METRIC, SERVER_STATE_METRIC, SERVER_STATE_METRIC,
               int(st),
               AVG_TOKENS_3D_METRIC, AVG_WINDOW, AVG_TOKENS_3D_METRIC,
               AVG_TOKENS_3D_METRIC, at3,
               AVG_MONEY_3D_METRIC, AVG_WINDOW, AVG_MONEY_3D_METRIC,
               AVG_MONEY_3D_METRIC, am3,
               CACHE_HIT_RATIO_METRIC, CACHE_HIT_RATIO_METRIC,
               CACHE_HIT_RATIO_METRIC, cache_hit_ratio,
               CACHE_HIT_RATIO_24H_METRIC, CACHE_RATIO_WINDOW,
               CACHE_HIT_RATIO_24H_METRIC, CACHE_HIT_RATIO_24H_METRIC, chr24,
               BACKEND_METRIC, BACKEND_METRIC, BACKEND_METRIC,
               BACKEND_CODES.get(bk, 0),
               BACKENDS_COUNT_METRIC, BACKENDS_COUNT_METRIC, BACKENDS_COUNT_METRIC,
               bc,
               BACKENDS_TYPES_METRIC, BACKENDS_TYPES_METRIC,
               BACKENDS_TYPES_METRIC,
               1 if "llamacpp" in detected_types else 0,
               BACKENDS_TYPES_METRIC,
               1 if "maya" in detected_types else 0,
               VERSION_METRIC, VERSION_METRIC, VERSION_METRIC, VERSION,
               UP_METRIC, UP_METRIC, UP_METRIC, u)
        ).encode("utf-8")
        # v7.5: caller-attribution block appended after the existing metrics
        # (empty string when ATTRIB_ENABLED=false — v7.4 output unchanged).
        body += render_caller_metrics().encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):  # noqa: A002 - silence request logs
        pass


def handle_shutdown(signum, frame):
    with LOCK:
        try:
            save_state_locked()
            log("received SIGTERM/SIGINT, state flushed, exiting (perm prompt=%s "
                "predicted=%s cached=%s)"
                % (fmt(state["permanent_prompt"]),
                   fmt(state["permanent_predicted"]),
                   fmt(state["permanent_cached"])))
        except Exception as exc:
            log("shutdown flush failed: %r" % exc)
    sys.stdout.flush()
    os._exit(0)


def main():
    if not load_state():
        log("no state file found; will seed permanent totals on first "
            "successful poll")
    else:
        if state["seeded"]:
            if cached_seed_needed:
                log("state loaded: permanent prompt=%s predicted=%s "
                    "(cached bucket missing from state file; will seed on first "
                    "successful poll)"
                    % (fmt(state["permanent_prompt"]),
                       fmt(state["permanent_predicted"])))
            else:
                log("state loaded: permanent prompt=%s predicted=%s cached=%s"
                    % (fmt(state["permanent_prompt"]),
                       fmt(state["permanent_predicted"]),
                       fmt(state["permanent_cached"])))
        else:
            log("state file unreadable/incomplete; will reseed on first poll")

    # v7.5: warn once at startup about missing attribution sources (a late
    # mount is picked up later by refresh_audit()/refresh_n8n()).
    if ATTRIB_ENABLED:
        if not os.path.exists(ATTRIB_AUDIT_LOG_PATH):
            log("WARN: attribution: audit log %s not found at startup; "
                "open-webui caller matching degraded until it appears"
                % ATTRIB_AUDIT_LOG_PATH)
        if not os.path.exists(ATTRIB_N8N_DB_PATH):
            log("WARN: attribution: n8n DB %s not found at startup; n8n job "
                "refinement degraded until it appears" % ATTRIB_N8N_DB_PATH)
        log("attribution: enabled (audit=%s, n8n-db=%s, buffer<=%d, recent=%d)"
            % (ATTRIB_AUDIT_LOG_PATH, ATTRIB_N8N_DB_PATH, ATTRIB_BUFFER_MAX,
               ATTRIB_RECENT_N))

    signal.signal(signal.SIGTERM, handle_shutdown)
    signal.signal(signal.SIGINT, handle_shutdown)

    t = threading.Thread(target=poll_loop, name="poll-loop", daemon=True)
    t.start()
    tp = threading.Thread(target=payback_loop, name="payback-loop", daemon=True)
    tp.start()
    ta = threading.Thread(target=average_loop, name="average-loop", daemon=True)
    ta.start()

    httpd = ThreadingHTTPServer(("0.0.0.0", PORT), MetricsHandler)
    log("llama-tokmeter up: serving /metrics on 0.0.0.0:%d (poll interval %ss, "
        "backend %s) (prices EUR/Mtok: prompt=%g cached=%g output=%g; gpu "
        "cost=%g EUR, payback lookups via %s, refresh %gs)"
        % (PORT, POLL_INTERVAL, BACKEND_MODE, PRICES_PROMPT_PER_MTOK,
           PRICES_CACHED_PER_MTOK, PRICES_OUTPUT_PER_MTOK, GPU_COST_EUR,
           PROMETHEUS_URL, PAYBACK_REFRESH))
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
