#!/usr/bin/env python3
"""llama-tokmeter: permanent cumulative token counter for llama.cpp.

Polls the llama.cpp /metrics endpoint, accumulates counter deltas into a
persistent state file (so totals survive llama.cpp container restarts,
Prometheus retention purges and host reboots), and re-exposes the permanent
totals as Prometheus metrics on its own /metrics endpoint.

v4 (2026-12-15): adds derived input/output token aliases and two GPU payback
gauges (llamacpp:gpu_payback_days_24h / _7d) computed from historical
llamacpp:money_saved_eur_total values queried from Prometheus.

v5 (2026-12-16): adds the live llama.cpp server state gauge
(llamacpp:server_state: 0 idle, 1 prompt processing, 2 generating, -1
unknown), derived from llamacpp:requests_processing plus the per-poll
deltas of the prompt-token and n_decode counters (verified live: the
llama.cpp throughput gauges can stay at 0 for a whole request and
tokens_predicted_total only jumps when the request completes, while
n_decode_total moves in real time during generation), two
3-day average gauges (llamacpp:avg_tokens_per_day_3d and
llamacpp:avg_money_eur_per_day_3d, computed from Prometheus history of the
permanent counters), and a cache hit ratio gauge (llamacpp:cache_hit_ratio =
cached / (uncached + cached) over the permanent totals) so consumers such as
the Home Assistant llama_meter integration can display the cache hit rate
directly without doing the division themselves. The permanent cached token
total (llamacpp:prompt_tokens_cached_permanent_total) has been exposed since
meter v2 and is unchanged.

v5 also lowers the default poll interval from 30 s to 5 s (server_state and
the token deltas become much more responsive). Disk/log footprint stays
small: state.json is only rewritten when a permanent total actually changed
(existing behaviour), and the "totals updated" log line is throttled to at
most one line per LOG_MIN_INTERVAL seconds (60 s), except on a detected
llama.cpp counter restart which is logged immediately.

v5.1 (2026-12-17): adds a third GPU payback gauge,
llamacpp:gpu_payback_days_3d, computed like the 24 h / 7 d ones from the
Prometheus history of llamacpp:money_saved_eur_total over a 3-day window
(259200 s). The Home Assistant llama_meter integration exposes it as the
"Rentabilité GPU (3 j)" sensor (unavailable until this metric is reported).

Python 3 stdlib only.
"""

import json
import os
import re
import signal
import sys
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# v5 (2026-12-16): default lowered from 30 s to 5 s for a more responsive
# server_state gauge; state.json is still only written when a total changes.
POLL_INTERVAL = float(os.environ.get("POLL_INTERVAL", "5"))
LLAMA_METRICS_URL = os.environ.get(
    "LLAMA_METRICS_URL", "http://<LLAMACPP_IP>:8080/metrics"
)
PROM_URL = os.environ.get("PROM_URL", "http://<PROMETHEUS_IP>:9090")
STATE_DIR = os.environ.get("STATE_DIR", ".")
PORT = int(os.environ.get("PORT", "9101"))
STATE_FILE = os.path.join(STATE_DIR, "state.json")
HTTP_TIMEOUT = 10.0
SEED_RANGE = os.environ.get("SEED_RANGE", "120d")

PROMPT_METRIC = "llamacpp:prompt_tokens_total"
PREDICTED_METRIC = "llamacpp:tokens_predicted_total"
CACHED_METRIC = "llamacpp:prompt_tokens_cached_total"
PERM_PROMPT_METRIC = "llamacpp:prompt_tokens_permanent_total"
PERM_PREDICTED_METRIC = "llamacpp:tokens_predicted_permanent_total"
PERM_CACHED_METRIC = "llamacpp:prompt_tokens_cached_permanent_total"
MONEY_METRIC = "llamacpp:money_saved_eur_total"
ALL_TOKENS_METRIC = "llamacpp:all_tokens_permanent_total"
# Derived aliases and payback gauges added in meter v4 (2026-12-15).
INPUT_TOKENS_METRIC = "llamacpp:input_tokens_permanent_total"
OUTPUT_TOKENS_METRIC = "llamacpp:output_tokens_permanent_total"
PAYBACK_24H_METRIC = "llamacpp:gpu_payback_days_24h"
PAYBACK_3D_METRIC = "llamacpp:gpu_payback_days_3d"  # v5.1 (2026-12-17)
PAYBACK_7D_METRIC = "llamacpp:gpu_payback_days_7d"
# Live server state and 3-day averages / cache hit ratio added in meter v5
# (2026-12-16).
SERVER_STATE_METRIC = "llamacpp:server_state"
AVG_TOKENS_3D_METRIC = "llamacpp:avg_tokens_per_day_3d"
AVG_MONEY_3D_METRIC = "llamacpp:avg_money_eur_per_day_3d"
CACHE_HIT_RATIO_METRIC = "llamacpp:cache_hit_ratio"
# Raw llama.cpp gauges used to derive the server state (the requests gauge
# is required — without it the state is -1; the decode counter is optional).
REQUESTS_PROCESSING_METRIC = "llamacpp:requests_processing"
N_DECODE_METRIC = "llamacpp:n_decode_total"
AVG_WINDOW = os.environ.get("AVG_WINDOW", "3d")
AVG_REFRESH = 300.0  # recompute the 3-day averages at most every 5 min
# Minimum delay between two "totals updated" log lines (v5): with the 5 s
# poll, an active server would otherwise log a line every poll; a detected
# llama.cpp counter restart is always logged immediately.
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
PROMETHEUS_URL = os.environ.get("PROMETHEUS_URL", "http://<PROMETHEUS_IP>:9090")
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
# -1 = unknown (query failed/empty) or non-positive average savings rate.
payback_24h = -1.0
payback_3d = -1.0
payback_7d = -1.0
payback_warned = False  # v3-style dedup: warn once per failure episode
# Live server state (v5): 0 = idle, 1 = prompt processing, 2 = generating,
# -1 = unknown (llama.cpp unreachable or the gauge is missing).
# Updated by poll_once on every poll; the /metrics handler only reads it.
server_state = -1.0
# Raw (prompt, predicted, n_decode) counter values from the previous
# successful poll, used to compute the per-poll deltas that distinguish
# prompt processing from generation. None until the first successful poll.
prev_poll = None
# Timestamp of the last "totals updated" log line (v5 log throttling).
last_totals_log = 0.0
# 3-day averages (v5): cached values recomputed by average_loop; -1 =
# unknown (query failed). Like the payback gauges, the handler only reads
# them so a slow Prometheus can never stall a scrape.
avg_tokens_3d = -1.0
avg_money_3d = -1.0
avg_warned = False  # v3-style dedup: warn once per failure episode


def log(msg):
    print("%s %s" % (datetime.now().isoformat(timespec="seconds"), msg), flush=True)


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


def poll_once():
    global up, cached_seed_needed, cached_missing_logged, server_state, prev_poll
    global last_totals_log
    try:
        body = fetch(LLAMA_METRICS_URL)
        raw_p = parse_counter(body, PROMPT_METRIC)
        raw_d = parse_counter(body, PREDICTED_METRIC)
    except Exception as exc:
        if up:
            log("poll failed: %r (keeping totals)" % exc)
        up = 0
        return
    # Cached bucket is optional in the body: if llama.cpp ever stops exposing
    # it, freeze cached totals for this poll but keep prompt/predicted intact.
    raw_c = None
    try:
        raw_c = parse_counter(body, CACHED_METRIC)
        cached_missing_logged = False
    except ValueError:
        if not cached_missing_logged:
            log("WARN: %s not found in llama.cpp /metrics body; cached totals "
                "frozen until it reappears" % CACHED_METRIC)
            cached_missing_logged = True
    # Live server state (v5): requests_processing plus the per-poll deltas
    # of prompt_tokens_total and n_decode_total (and tokens_predicted_total
    # as a fallback). If the requests gauge is missing the state goes to -1
    # (unknown); when llama.cpp is unreachable the poll fails earlier and
    # the last known state is kept. The llama.cpp throughput gauges are NOT
    # used: verified live they can stay at 0 for an entire request.
    raw_nd = parse_optional(body, N_DECODE_METRIC)
    d_prompt = 0.0
    d_pred = 0.0
    d_decode = 0.0
    if prev_poll is not None:
        if raw_p >= prev_poll[0]:
            d_prompt = raw_p - prev_poll[0]
        if raw_d >= prev_poll[1]:
            d_pred = raw_d - prev_poll[1]
        if raw_nd is not None and raw_nd >= prev_poll[2]:
            d_decode = raw_nd - prev_poll[2]
    server_state = derive_server_state(
        parse_optional(body, REQUESTS_PROCESSING_METRIC),
        d_prompt, d_decode, d_pred, server_state,
    )
    prev_poll = (raw_p, raw_d, raw_nd if raw_nd is not None else
                 (prev_poll[2] if prev_poll else 0.0))
    up = 1
    with LOCK:
        if not state["seeded"]:
            seed_from_prom(raw_p, raw_d, raw_c)
            return
        # Delta per metric: normal increase, or the whole new (post-restart)
        # value if the raw counter went backwards (container restarted).
        if raw_p >= state["last_prompt"]:
            dp = raw_p - state["last_prompt"]
        else:
            dp = raw_p
        if raw_d >= state["last_predicted"]:
            dd = raw_d - state["last_predicted"]
        else:
            dd = raw_d
        perm_p = state["permanent_prompt"] + dp
        perm_d = state["permanent_predicted"] + dd
        # Totals never decrease.
        perm_p = max(perm_p, state["permanent_prompt"])
        perm_d = max(perm_d, state["permanent_predicted"])
        # Cached bucket: one-time migration seeding (old state files), else the
        # same delta/reset logic as the other two metrics.
        seed_c = None
        perm_c = state["permanent_cached"]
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
            or raw_p != state["last_prompt"]
            or raw_d != state["last_predicted"]
            or (raw_c is not None and raw_c != state["last_cached"])
        )
        if changed:
            restarted = (
                raw_p < state["last_prompt"]
                or raw_d < state["last_predicted"]
                or (raw_c is not None and raw_c < state["last_cached"])
            )
            state.update({
                "last_prompt": raw_p,
                "last_predicted": raw_d,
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
            # Log throttling (v5): at most one "totals updated" line per
            # LOG_MIN_INTERVAL seconds; restarts are always logged.
            now = time.time()
            if restarted or now - last_totals_log >= LOG_MIN_INTERVAL:
                last_totals_log = now
                suffix = " (llama.cpp counter restarted)" if restarted else ""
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
    averages stay correct across llama.cpp restarts. During the first days
    after install (or after a Prometheus reset) the window is only partially
    filled and the averages under-report until enough history exists.
    A query error or empty result yields -1 for that gauge, warned once per
    failure episode (v3-style dedup).
    """
    global avg_tokens_3d, avg_money_3d, avg_warned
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


def average_loop():
    """Recompute the 3-day averages at most every AVG_REFRESH seconds (v5)."""
    while True:
        try:
            compute_averages()
        except Exception as exc:
            # compute_averages handles its own errors; belt and braces.
            log("average loop error (continuing): %r" % exc)
        time.sleep(AVG_REFRESH)


class MetricsHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        path = urllib.parse.urlparse(self.path).path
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
            at3 = avg_tokens_3d
            am3 = avg_money_3d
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
            "# HELP %s Live llama.cpp server state: 0 = idle, 1 = prompt "
            "processing, 2 = generating, -1 = unknown (last known value is "
            "kept while llama.cpp is unreachable)\n"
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
            "# HELP llamacpp:tokmeter_up 1 if meter loop is healthy\n"
            "# TYPE llamacpp:tokmeter_up gauge\n"
            "llamacpp:tokmeter_up %d\n"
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
               u)
        ).encode("utf-8")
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

    signal.signal(signal.SIGTERM, handle_shutdown)
    signal.signal(signal.SIGINT, handle_shutdown)

    t = threading.Thread(target=poll_loop, name="poll-loop", daemon=True)
    t.start()
    tp = threading.Thread(target=payback_loop, name="payback-loop", daemon=True)
    tp.start()
    ta = threading.Thread(target=average_loop, name="average-loop", daemon=True)
    ta.start()

    httpd = ThreadingHTTPServer(("0.0.0.0", PORT), MetricsHandler)
    log("llama-tokmeter up: serving /metrics on 0.0.0.0:%d (poll interval %ss) "
        "(prices EUR/Mtok: prompt=%g cached=%g output=%g; gpu cost=%g EUR, "
        "payback lookups via %s, refresh %gs)"
        % (PORT, POLL_INTERVAL, PRICES_PROMPT_PER_MTOK, PRICES_CACHED_PER_MTOK,
           PRICES_OUTPUT_PER_MTOK, GPU_COST_EUR, PROMETHEUS_URL, PAYBACK_REFRESH))
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
