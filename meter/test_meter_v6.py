"""Offline test for meter v6 multi-backend logic (no network)."""
import importlib.util
import json
import os
import sys
import tempfile

tmp = tempfile.mkdtemp()
os.environ["STATE_DIR"] = tmp
os.environ["PORT"] = "0"
spec = importlib.util.spec_from_file_location(
    "meter", "/home/user/llama-monitoring/meter/meter.py")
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
p, d, c, active, phase = m.maya_snapshot(MAYA_BODY)
assert (p, d, c, active, phase) == (3200.0, 850.0, 120000.0, False, None)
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
m.state.update({"seeded": True, "last_prompt": 3200.0, "last_predicted": 850.0,
                "last_cached": 120000.0, "permanent_prompt": 3200.0,
                "permanent_predicted": 850.0, "permanent_cached": 120000.0})
MAYA_BODY2 = json.loads(MAYA_BODY)
MAYA_BODY2["totals"]["prompt_tokens"] = 3400
MAYA_BODY2["totals"]["reused"] = 120300
MAYA_BODY2["totals"]["output_tokens"] = 950
MAYA_BODY2_STR = json.dumps(MAYA_BODY2)
m.fetch = lambda url: MAYA_BODY2_STR
m.poll_once()
assert m.state["permanent_prompt"] == 3400.0
assert m.state["permanent_predicted"] == 950.0
assert m.state["permanent_cached"] == 120300.0
# engine restart (counters go backwards) -> whole value added, never below
MAYA_BODY3 = json.loads(MAYA_BODY2_STR)
MAYA_BODY3["totals"] = {"prompt_tokens": 10, "reused": 0, "output_tokens": 5}
MAYA_BODY3_STR = json.dumps(MAYA_BODY3)
m.fetch = lambda url: MAYA_BODY3_STR
m.poll_once()
assert m.state["permanent_prompt"] == 3410.0, m.state["permanent_prompt"]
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

print("ALL TESTS PASSED")
