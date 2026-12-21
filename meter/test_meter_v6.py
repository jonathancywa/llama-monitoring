"""Offline test for meter v6/multi-backend and v7.3 payback logic (no network)."""
import importlib.util
import json
import os
import sys
import tempfile
import time
import urllib.parse

tmp = tempfile.mkdtemp()
os.environ["STATE_DIR"] = tmp
os.environ["PORT"] = "0"
MY_DIR = os.path.dirname(os.path.abspath(__file__))
METER = os.path.join(MY_DIR, "meter.py")
if not os.path.exists(METER):
    # historical absolute path (CI container home)
    METER = "/home/user/llama-monitoring/meter/meter.py"
spec = importlib.util.spec_from_file_location("meter", METER)
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

LLAMA_BODY = """# HELP llamacpp:prompt_tokens_total prompt tokens
llamacpp:prompt_tokens_total 1500
llamacpp:tokens_predicted_total 420
llamacpp:prompt_tokens_cached_total 90000
llamacpp:requests_processing 1
llamacpp:n_decode_total 420
"""

MAYA_BODY = json.dumps({
    "engine": {"model": "qwen4-35b-a3b", "engine_kind": "qwen4moe"},
    "live": {"state": "idle", "queued": 0, "active": 0, "phase": None},
    "totals": {"since": 1797624849.6, "requests": 7, "prompt_tokens": 3200,
               "reused": 120000, "output_tokens": 850, "prompt_ms": 0.0,
               "decode_ms": 0.0},
})
MAYA_BODY_ACTIVE = json.dumps({
    "engine": {"model": "qwen4-35b-a3b"},
    "live": {"state": "decode", "queued": 0, "active": 1, "phase": "decode"},
    "totals": {"requests": 8, "prompt_tokens": 3600, "reused": 120500,
               "output_tokens": 1400},
})

# 1. detection
assert m.detect_backend(LLAMA_BODY) == "llamacpp"
assert m.detect_backend(MAYA_BODY) == "maya"
assert m.detect_backend("garbage body") is None
assert m.detect_backend('{"foo": 1}') is None
print("1. detect_backend OK")

# 2. maya snapshot
# v7.3: totals.prompt_tokens is the TOTAL prompt read (reused included);
# raw_p = prompt_tokens - reused, floored at 0. This fixture has reused
# (120000) > prompt_tokens (3200), so uncached is clamped to 0.
p, d, c, active, phase = m.maya_snapshot(MAYA_BODY)
assert (p, d, c, active, phase) == (0.0, 850.0, 120000.0, False, None)
p2, d2, c2, active2, phase2 = m.maya_snapshot(MAYA_BODY_ACTIVE)
assert active2 is True and phase2 == "decode" and d2 == 1400.0
print("2. maya_snapshot OK")

# 3. maya state mapping (v6.1 extended enum)
assert m.derive_server_state_maya("idle", False) == 0.0
assert m.derive_server_state_maya("decode", True) == 2.0
assert m.derive_server_state_maya("queued", True) == 3.0
assert m.derive_server_state_maya("prefill", True) == 1.0
assert m.derive_server_state_maya(None, False) == -1.0
# v6.1: reading, phases while generating, queued-while-idle, reload
assert m.derive_server_state_maya("reading", True) == 1.0
assert m.derive_server_state_maya("generating", True, phase="thinking") == 4.0
assert m.derive_server_state_maya("generating", True, phase="tools") == 5.0
assert m.derive_server_state_maya("generating", True, phase="weird") == 2.0
assert m.derive_server_state_maya("generating", True) == 2.0
assert m.derive_server_state_maya("idle", False, queued=2) == 3.0
assert m.derive_server_state_maya("idle", False, queued=0) == 0.0
assert m.derive_server_state_maya("idle", False, reloading=True) == 6.0
assert m.derive_server_state_maya("reading", True, reloading=True) == 6.0
print("3. derive_server_state_maya OK")

# 4. pinned mode mismatch -> failure
m.BACKEND_MODE = "maya"
m.fetch = lambda url: LLAMA_BODY
m.up = 1
m.poll_once()
assert m.up == 0, "pinned maya must reject llama.cpp body"
m.fetch = lambda url: MAYA_BODY
m.poll_once()
assert m.up == 1 and m.backend == "maya"
print("4. pinned BACKEND OK")

# 5. auto mode switch llamacpp -> maya
m.BACKEND_MODE = "auto"
m.fetch = lambda url: LLAMA_BODY
m.poll_once()
assert m.up == 1 and m.backend == "llamacpp"
m.fetch = lambda url: MAYA_BODY
m.poll_once()
assert m.up == 1 and m.backend == "maya", "auto switch to maya failed"
print("5. auto-detection switch OK")

# 6. permanent totals accumulate across backends (seeded state)
# v7.3 fixture: maya prompt_tokens is the TOTAL prompt read (reused
# included), so the fixture uses prompt_tokens > reused and permanent
# prompt accumulates prompt_tokens - reused (uncached only).
m.state.update({"seeded": True, "last_prompt": 3200.0, "last_predicted": 850.0,
                "last_cached": 120000.0, "permanent_prompt": 3200.0,
                "permanent_predicted": 850.0, "permanent_cached": 120000.0})
MAYA_BODY2 = json.loads(MAYA_BODY)
MAYA_BODY2["totals"]["prompt_tokens"] = 122000   # total prompt read
MAYA_BODY2["totals"]["reused"] = 120300          # cached portion
MAYA_BODY2["totals"]["output_tokens"] = 950
MAYA_BODY2_STR = json.dumps(MAYA_BODY2)
m.fetch = lambda url: MAYA_BODY2_STR
m.poll_once()
# uncached delta = (122000-120300) - (3200-3200 clamped raw of MAYA_BODY)
# MAYA_BODY raw_p is clamped to 0 (reused > prompt_tokens in the fixture),
# so the delta is 1700 - 0 = 1700 added to the seeded 3200.
assert m.state["permanent_prompt"] == 4900.0, m.state["permanent_prompt"]
assert m.state["permanent_predicted"] == 950.0
assert m.state["permanent_cached"] == 120300.0
# engine restart (counters go backwards) -> whole value added, never below
MAYA_BODY3 = json.loads(MAYA_BODY2_STR)
MAYA_BODY3["totals"] = {"prompt_tokens": 10, "reused": 0, "output_tokens": 5}
MAYA_BODY3_STR = json.dumps(MAYA_BODY3)
m.fetch = lambda url: MAYA_BODY3_STR
m.poll_once()
assert m.state["permanent_prompt"] == 4910.0, m.state["permanent_prompt"]
assert m.state["permanent_predicted"] == 955.0
print("6. permanent totals + restart OK")

# 7. maya server_state via poll (extended states)
MAYA_GEN = json.loads(MAYA_BODY)
MAYA_GEN["live"] = {"state": "generating", "queued": 0, "active": 1,
                    "phase": "thinking"}
m.fetch = lambda url: json.dumps(MAYA_GEN)
m.poll_once()
assert m.server_state == 4.0, "thinking phase must map to 4"
MAYA_RELOAD = json.loads(MAYA_BODY)
MAYA_RELOAD["reload"] = {"state": "running", "to": 300000}
m.fetch = lambda url: json.dumps(MAYA_RELOAD)
m.poll_once()
assert m.server_state == 6.0, "reload must map to 6"
MAYA_IDLE = json.loads(MAYA_BODY)
MAYA_IDLE["live"]["queued"] = 1
m.fetch = lambda url: json.dumps(MAYA_IDLE)
m.poll_once()
assert m.server_state == 3.0, "queued while idle must map to 3"
print("7. maya server_state via poll OK")

# 8. unrecognised body in auto mode -> failure, totals kept
m.fetch = lambda url: "not a body"
m.up = 1
m.poll_once()
assert m.up == 0
print("8. unknown body OK")

# ---- v7.2: prom_query_nearest (scrape-hole fallback) + payback divisor ----

def _prom_vector(series):
    return json.dumps({"status": "success", "data": {
        "resultType": "vector", "result": series}})

def _prom_matrix(series):
    return json.dumps({"status": "success", "data": {
        "resultType": "matrix", "result": series}})

def fake_prom(instant=None, samples=None):
    """fetch() mock for prom_query_nearest: `instant` = (ts, value) served by
    the exact /api/v1/query (None = empty answer, i.e. the requested instant
    falls inside a hole); `samples` = [(ts, value), ...] served by
    /api/v1/query_range (the nearest-sample candidates)."""
    def _fetch(url):
        parsed = urllib.parse.urlparse(url)
        if parsed.path == "/api/v1/query":
            if instant is None:
                return json.dumps({"status": "success",
                                   "data": {"result": []}})
            ts, val = instant
            return _prom_vector([{"metric": {}, "value": [ts, repr(val)]}])
        if parsed.path == "/api/v1/query_range":
            return _prom_matrix([{"metric": {},
                                  "values": [[ts, repr(v)] for ts, v in
                                             (samples or [])]}])
        raise AssertionError("unexpected fetch url: %s" % url)
    return _fetch

# 9. fast path: a sample covers the requested instant -> unchanged behaviour
T0 = 1766000000.0
expr = m.MONEY_METRIC
m.fetch = fake_prom(instant=(T0, 6.5))
v, t, d = m.prom_query_nearest(expr, T0)
assert (v, t, d) == (6.5, T0, None), (v, t, d)
print("9. prom_query_nearest fast path OK")

# 10. hole at the requested instant -> nearest sample (forward then
# backward), and the young-series case (sample only AFTER the instant)
m.fetch = fake_prom(instant=None, samples=[(T0 - 3 * 3600, 6.3),
                                           (T0 + 2 * 3600, 6.9)])
v, t, d = m.prom_query_nearest(expr, T0)
assert (v, t, d) == (6.9, T0 + 2 * 3600, 2 * 3600.0), (v, t, d)
m.fetch = fake_prom(instant=None, samples=[(T0 - 3600, 6.0),
                                            (T0 + 5 * 3600, 7.0)])
v, t, d = m.prom_query_nearest(expr, T0)
assert (v, t, d) == (6.0, T0 - 3600, 3600.0), (v, t, d)
m.fetch = fake_prom(instant=None, samples=[(T0 + 10.5 * 3600, 0.6747)])
v, t, d = m.prom_query_nearest(expr, T0)
assert (v, t, d) == (0.6747, T0 + 10.5 * 3600, 10.5 * 3600.0), (v, t, d)
print("10. prom_query_nearest nearest-sample fallback OK")

# 11. nothing at all (hole wider than the tolerance) -> raises, no lying
m.fetch = fake_prom(instant=None, samples=[])
try:
    m.prom_query_nearest(expr, T0)
    raise AssertionError("empty instant + empty range must raise")
except ValueError:
    pass
print("11. prom_query_nearest hard failure OK")

# 12. compute_payback: dynamic divisor over the real elapsed time +
# per-window episodes (fallback INFO once, WARN once, recovery once)
LOGS = []
m.log = lambda msg: LOGS.append(msg)
m.state.update({"seeded": True, "permanent_prompt": 0.0,
                "permanent_cached": 0.0, "permanent_predicted": 0.0})
# all current money held in output tokens -> deterministic own value
m.state["permanent_predicted"] = 8.05e6 / m.PRICES_OUTPUT_PER_MTOK
with m.LOCK:
    own = m.current_money_locked()
assert 8.04 < own < 8.06, own

WINDOWS_SECS = (86400, 259200, 604800)

def fake_payback_prom(instant_hits=None, fallbacks=None):
    """fetch() mock for compute_payback, keyed by window length. instant_hits
    = {secs: value} exact answers; fallbacks = {secs: [(ts, value), ...]}
    nearest-sample candidates; windows absent from both answer empty."""
    instant_hits = instant_hits or {}
    fallbacks = fallbacks or {}

    def _window(when):
        n = time.time()
        for secs in WINDOWS_SECS:
            if abs((n - when) - secs) < 300:
                return secs
        return None

    def _fetch(url):
        parsed = urllib.parse.urlparse(url)
        q = urllib.parse.parse_qs(parsed.query)
        if parsed.path == "/api/v1/query":
            w = _window(float(q["time"][0]))
            if w in instant_hits:
                return _prom_vector([{"metric": {},
                                       "value": [q["time"][0],
                                                 repr(instant_hits[w])]}])
            return json.dumps({"status": "success",
                               "data": {"result": []}})
        if parsed.path == "/api/v1/query_range":
            w = _window(float(q["start"][0]) + 43200.0)  # default max_back_s
            return _prom_matrix([{"metric": {},
                                  "values": [[ts, repr(val)] for ts, val in
                                             fallbacks.get(w) or []]}])
        raise AssertionError("unexpected fetch url: %s" % url)
    return _fetch

N0 = time.time()
m.fetch = fake_payback_prom(
    instant_hits={259200: own - 1.83},              # 3d healthy: exact answer
    fallbacks={
        86400: [(N0 - 86400 + 7200, own - 1.4)],   # hole -> fwd sample @ -22 h
        604800: [(N0 - 604800 + 39600, 0.6747)],  # young series @ ~-6.54 d
    })
m.compute_payback()
# 24h: rate = 1.4 EUR / (79200/86400) days -> real divisor, not the nominal
# 24 h; expected payback = 600 * 79200 / (1.4 * 86400) ~= 392.9 days
exp24 = 600.0 * 79200.0 / (1.4 * 86400.0)
assert abs(m.payback_24h - exp24) < 1.0, (m.payback_24h, exp24)
# 3d: exact hit -> nominal behaviour unchanged (divisor 3 days)
assert abs(m.payback_3d - 600.0 / 0.61) < 1.0, m.payback_3d
# 7d: young series -> rate over the ~6.5 days that really exist
exp7 = 600.0 * 565200.0 / (86400.0 * (own - 0.6747))
assert abs(m.payback_7d - exp7) < 1.0, (m.payback_7d, exp7)
assert m.payback_status == {"24h": "fallback", "3d": "ok", "7d": "fallback"}, \
    m.payback_status
lines = [l for l in LOGS if "requête exacte vide" in l]
assert len(lines) == 2 and any("24h" in l for l in lines) \
    and any("7d" in l for l in lines), LOGS
assert not [l for l in LOGS if "aucune donnée" in l], LOGS
LOGS.clear()
# same situation again: episode already open -> strictly zero new lines
m.compute_payback()
assert not [l for l in LOGS if "requête exacte vide" in l], LOGS
assert m.payback_status["24h"] == "fallback", m.payback_status
# everything healed: one recovery line per previously ailing window
m.fetch = fake_payback_prom(instant_hits={86400: own - 1.3,
                                          259200: own - 1.83,
                                          604800: 0.6747})
m.compute_payback()
rec = [l for l in LOGS if "rétablie" in l]
assert len(rec) == 2 and any("24h" in l for l in rec) \
    and any("7d" in l for l in rec), LOGS
assert m.payback_status == {"24h": "ok", "3d": "ok", "7d": "ok"}
LOGS.clear()
# meltdown: 24h and 7d lose every sample (exact + fallback) -> one WARN
# each and -1 gauges, 3d keeps its healthy value
m.fetch = fake_payback_prom(instant_hits={259200: own - 1.83})
m.compute_payback()
warn = [l for l in LOGS if "aucune donnée" in l]
assert len(warn) == 2 and any("24h" in l for l in warn) \
    and any("7d" in l for l in warn), LOGS
assert m.payback_24h == -1.0 and m.payback_7d == -1.0
assert abs(m.payback_3d - 600.0 / 0.61) < 1.0, m.payback_3d
assert [m.payback_status[k] for k in ("24h", "3d", "7d")] == \
    ["failed", "ok", "failed"], m.payback_status
print("12. compute_payback dynamic divisor + per-window episodes OK")

# ---------------------------------------------------------------------------
# 13. v7.4: 24 h sliding-window cache hit ratio (compute_averages)
# ---------------------------------------------------------------------------
def fake_avg_prom(ratio_hits=None, fail=False):
    """Answer the compute_averages instant queries from a dict keyed by
    (metric, window). ratio_hits maps an expression fragment to a value."""
    def _fetch(url):
        if not url.startswith(m.PROM_URL):
            raise AssertionError("unexpected fetch url: %s" % url)
        if fail:
            raise OSError("prometheus down")
        q = dict(urllib.parse.parse_qsl(url.split("?", 1)[1]))
        expr = q["query"]  # prom_query urlencodes the expression as "query"
        if "[24h]" not in expr:
            # averages queries use AVG_WINDOW (3d) — answer generically so
            # they don't pollute this test's assertions.
            return _prom_result(1.0)
        if "cached" in expr:
            return _prom_result(ratio_hits["cached"])
        if "input" in expr:
            return _prom_result(ratio_hits["input"])
        raise AssertionError("unexpected expr: %s" % expr)
    return _fetch

# minimal instant-vector answer helper (only the [24h] queries are
# asserted on; the AVG_WINDOW averages queries get a generic answer)
def _prom_result(value):
    import json as _json
    return _json.dumps({"status": "success",
                        "data": {"resultType": "vector",
                                 "result": [{"metric": {},
                                             "value": [0, repr(value)]}]}})

m.fetch = fake_avg_prom(ratio_hits={"cached": 900000.0, "input": 1200000.0})
LOGS.clear()
m.compute_averages()
assert abs(m.cache_ratio_24h - 0.75) < 1e-9, m.cache_ratio_24h
assert m.cache_ratio_warned is False
# empty window (no input tokens in the last 24 h) -> -1 silently
m.fetch = fake_avg_prom(ratio_hits={"cached": 0.0, "input": 0.0})
m.compute_averages()
assert m.cache_ratio_24h == -1.0
assert m.cache_ratio_warned is False
assert not [l for l in LOGS if "cache ratio" in l], LOGS
# prometheus failure -> one WARN, gauge -1; dedup holds until recovery
m.fetch = fake_avg_prom(fail=True)
m.compute_averages()
assert m.cache_ratio_24h == -1.0 and m.cache_ratio_warned is True
assert len([l for l in LOGS if "24h cache ratio query failed" in l]) == 1, LOGS
LOGS.clear()
m.compute_averages()
assert len([l for l in LOGS if "24h cache ratio query failed" in l]) == 0, LOGS
# recovery -> one "recovered" line
good = fake_avg_prom(ratio_hits={"cached": 300.0, "input": 600.0})
m.fetch = good
m.compute_averages()
assert abs(m.cache_ratio_24h - 0.5) < 1e-9, m.cache_ratio_24h
assert m.cache_ratio_warned is False
assert any("recovered" in l for l in LOGS), LOGS
LOGS.clear()
print("13. compute_averages 24h cache hit ratio OK")

print("ALL TESTS PASSED")
