#!/usr/bin/env python3
"""llama-tokmeter: permanent cumulative token counter for llama.cpp.

Polls the llama.cpp /metrics endpoint, accumulates counter deltas into a
persistent state file (so totals survive llama.cpp container restarts,
Prometheus retention purges and host reboots), and re-exposes the permanent
totals as Prometheus metrics on its own /metrics endpoint.

v4 (2026-12-15): adds derived input/output token aliases and two GPU payback
gauges (llamacpp:gpu_payback_days_24h / _7d) computed from historical
llamacpp:money_saved_eur_total values queried from Prometheus.

Python 3 stdlib only.
"""

import json
import os
import signal
import sys
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

POLL_INTERVAL = float(os.environ.get("POLL_INTERVAL", "30"))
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
PAYBACK_7D_METRIC = "llamacpp:gpu_payback_days_7d"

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
payback_7d = -1.0
payback_warned = False  # v3-style dedup: warn once per failure episode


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
    global up, cached_seed_needed, cached_missing_logged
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
    """Refresh the GPU payback gauges (v4). Never raises.

    avg24 = (own current money - Prometheus money_saved_eur_total at
             now-86400s) / 1  (EUR/day over the last 24 h)
    avg7  = (own current money - Prometheus money_saved_eur_total at
             now-604800s) / 7  (EUR/day averaged over the last 7 days)
    payback_days = GPU_COST_EUR / avg if avg > 0 else -1.
    A query error or empty result yields -1 for that gauge and logs a warning
    (deduplicated v3-style: once per failure episode, plus on recovery).
    """
    global payback_24h, payback_7d, payback_warned
    now = time.time()
    with LOCK:
        own = current_money_locked()
    v24 = None
    v7 = None
    errors = []
    try:
        v24 = prom_query_at(MONEY_METRIC, now - 86400)
    except Exception as exc:
        errors.append("24h: %r" % exc)
    try:
        v7 = prom_query_at(MONEY_METRIC, now - 604800)
    except Exception as exc:
        errors.append("7d: %r" % exc)
    if errors:
        if not payback_warned:
            log("WARN: payback query failed (%s); reporting %s=%s and/or "
                "%s=%s until it succeeds again"
                % ("; ".join(errors), PAYBACK_24H_METRIC, "-1",
                   PAYBACK_7D_METRIC, "-1"))
        payback_warned = True
    elif payback_warned:
        log("payback: prometheus queries recovered")
        payback_warned = False
    avg24 = (own - v24) / 1.0 if v24 is not None else None
    avg7 = (own - v7) / 7.0 if v7 is not None else None
    p24 = GPU_COST_EUR / avg24 if avg24 is not None and avg24 > 0 else -1.0
    p7 = GPU_COST_EUR / avg7 if avg7 is not None and avg7 > 0 else -1.0
    with LOCK:
        payback_24h = p24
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
            "# HELP %s GPU payback time in days at the last 7-day average "
            "savings rate (-1 if unknown or non-positive)\n"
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
               PAYBACK_7D_METRIC, PAYBACK_7D_METRIC, PAYBACK_7D_METRIC, pb7,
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
