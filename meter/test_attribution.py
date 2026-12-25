"""Hors-ligne tests for the v7.5/v7.5.2 caller attribution (stdlib only).

Exercises meter.attribute_requests / _guess_current / render_caller_metrics
with synthetic audit + engine data — no network, no files, no containers:

  a) valid continuity guess   (156251 + 1900 -> 158312 in flight, gap +161)
     -> current = opencode-cli + " (supposé)" suffix, guess=True; recent
     keeps the audit certainty (no suffix, no guess key);
  b) prompt in flight out of the continuity band (5000 vs ~158151 expected)
     -> inconnu, guess=False;
  c) n8n observation lock overlapping the in-flight window -> n8n caller
     keeps priority, no guess;
  d) source audit entry older than GUESS_MAX_AGE_S (15 min) -> no guess,
     but `recent` is still labeled normally;
  e) /attribution JSON shape: "guess" present and false when no guess;
     metrics carry the suffixed detail with NO new label;
  f) v7.5.2 pseudo generalization: user.name present -> detail = pseudo for
     opencode-cli (and the guess suffix applies on top);
  g) user.name empty -> email fallback for opencode-cli.

Run:  python3 test_attribution.py   (exit 0 = all scenarios pass)
"""

import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import meter  # noqa: E402  (module under test)

NOW = time.time()

# Real-world calibration case (2026-12-25): previous request prompt 156251 +
# output 1900 = 158151 expected; the in-flight request carried 158312 (gap
# +161) -> same conversation.
PREV_PROMPT = 156251
PREV_OUTPUT = 1900
IN_FLIGHT_PROMPT_OK = 158312
IN_FLIGHT_PROMPT_FAR = 5000

OPENCODE_UA = "opencode/latest/2026.1.1/cli"
MOZILLA_UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
EMAIL = "info.utile.r@gmail.com"


def audit_entry(eid, ts, ua, email=EMAIL, name="cywa",
                input_tokens=PREV_PROMPT, output_tokens=PREV_OUTPUT,
                model_id="qwen3-coder-30b"):
    """One slim audit_buffer entry (the shape _audit_add stores)."""
    return {
        "id": eid,
        "timestamp": ts,
        "user_agent": ua,
        "email": email,
        "name": name,
        "model_id": model_id,
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
    }


def engine_req(ts, dur, out, prompt):
    """One maya `requests` array entry (completed request)."""
    return {"time": ts, "duration_s": dur, "output_tokens": out,
            "prompt_tokens": prompt}


def live_in_flight(prompt_tokens, state="generating", elapsed=5.0):
    return {"state": state, "active": True, "phase": "tools",
            "prompt_tokens": prompt_tokens, "generated": 120,
            "elapsed_s": elapsed}


def setup(audit_entries, locks=None, execs=None):
    """Install synthetic state in the meter module globals."""
    meter.audit_buffer = {e["id"]: e for e in audit_entries}
    meter.n8n_cache = {"locks": locks or [], "execs": execs or [],
                       "ts": time.time()}


def check(label, cond):
    if not cond:
        raise AssertionError(label)
    print("  OK  %s" % label)


def case_a_valid_guess():
    print("a) valid continuity guess (156251+1900 -> 158312)")
    setup([audit_entry("e1", NOW - 60, OPENCODE_UA)])
    recent, current = meter.attribute_requests(
        [engine_req(NOW - 80, 20, PREV_OUTPUT, PREV_PROMPT)],
        live_in_flight(IN_FLIGHT_PROMPT_OK))
    check("recent labeled opencode-cli", recent[0]["caller"] == "opencode-cli")
    check("recent detail = pseudo (no suffix)", recent[0]["detail"] == "cywa")
    check("recent has no guess key", "guess" not in recent[0])
    check("current guessed opencode-cli", current["caller"] == "opencode-cli")
    check("current detail suffixed", current["detail"] == "cywa (supposé)")
    check("current guess=True", current["guess"] is True)
    check("current model stays empty (model_id not mixed)",
          current["model"] == "")
    # Metrics: suffixed detail, no new label.
    with meter.LOCK:
        meter.attrib_current = current
        meter.attrib_recent = recent
    body = meter.render_caller_metrics()
    check("metric carries suffixed detail",
          'detail="cywa (supposé)"' in body)
    check("no new metric label (caller/detail/model only)",
          'caller="opencode-cli",detail="cywa (supposé)",model=""' in body)
    check("recent metric has no suffix",
          'caller="opencode-cli",detail="cywa",model="qwen3-coder-30b",'
          'index="0"' in body)


def case_b_out_of_band():
    print("b) in-flight prompt out of the continuity band (5000)")
    setup([audit_entry("e1", NOW - 60, OPENCODE_UA)])
    recent, current = meter.attribute_requests(
        [engine_req(NOW - 80, 20, PREV_OUTPUT, PREV_PROMPT)],
        live_in_flight(IN_FLIGHT_PROMPT_FAR))
    check("current inconnu", current["caller"] == "inconnu")
    check("current guess=False", current["guess"] is False)
    check("recent still labeled", recent[0]["caller"] == "opencode-cli")


def case_c_n8n_priority():
    print("c) n8n lock present -> priority, no guess")
    locks = [{"agent_id": "agent-1", "scope": "scope-1",
              "task_kind": "reflect", "holder": "h1",
              "start": NOW - 10, "end": NOW + 300}]
    setup([audit_entry("e1", NOW - 60, OPENCODE_UA)], locks=locks)
    recent, current = meter.attribute_requests(
        [engine_req(NOW - 80, 20, PREV_OUTPUT, PREV_PROMPT)],
        live_in_flight(IN_FLIGHT_PROMPT_OK))
    check("current = n8n:memory:reflect", current["caller"] == "n8n:memory:reflect")
    check("current detail = agent/scope", current["detail"] ==
          "agent=agent-1 scope=scope-1")
    check("no guess", current["guess"] is False)
    check("no suffix on n8n detail", "(supposé)" not in current["detail"])


def case_d_too_old():
    print("d) source audit entry older than GUESS_MAX_AGE_S -> no guess")
    old_ts = NOW - (meter.GUESS_MAX_AGE_S + 100)  # > 15 min
    setup([audit_entry("e1", old_ts, OPENCODE_UA)])
    recent, current = meter.attribute_requests(
        [engine_req(old_ts - 20, 20, PREV_OUTPUT, PREV_PROMPT)],
        live_in_flight(IN_FLIGHT_PROMPT_OK))
    check("current inconnu (stale source)", current["caller"] == "inconnu")
    check("current guess=False", current["guess"] is False)
    check("recent still labeled (audit certainty)",
          recent[0]["caller"] == "opencode-cli")
    check("recent detail unsuffixed", recent[0]["detail"] == "cywa")


def case_e_json_shape():
    print("e) /attribution JSON shape: guess false when no guess")
    setup([])  # empty audit: nothing to label, nothing to guess
    recent, current = meter.attribute_requests(
        [], live_in_flight(IN_FLIGHT_PROMPT_OK))
    check("current present", current is not None)
    check("guess key present and false", current.get("guess") is False)
    check("caller inconnu", current["caller"] == "inconnu")
    # Idle: current is None (series absent) — unchanged v7.5 behaviour.
    _, current_idle = meter.attribute_requests([], {"state": "idle",
                                                    "active": False})
    check("idle -> current None", current_idle is None)
    # ATTRIB_ENABLED=false -> no attribution metrics at all.
    saved = meter.ATTRIB_ENABLED
    try:
        meter.ATTRIB_ENABLED = False
        check("ATTRIB_ENABLED=false -> empty metrics block",
              meter.render_caller_metrics() == "")
    finally:
        meter.ATTRIB_ENABLED = saved


def case_f_pseudo_generalized():
    print("f) pseudo (user.name) for opencode-cli + guess suffix on top")
    setup([audit_entry("e1", NOW - 60, OPENCODE_UA, name="cywa")])
    recent, current = meter.attribute_requests(
        [engine_req(NOW - 80, 20, PREV_OUTPUT, PREV_PROMPT)],
        live_in_flight(IN_FLIGHT_PROMPT_OK))
    check("recent detail = pseudo, not email",
          recent[0]["detail"] == "cywa" and EMAIL not in recent[0]["detail"])
    check("guessed detail = pseudo + suffix",
          current["detail"] == "cywa (supposé)")


def case_g_email_fallback():
    print("g) empty user.name -> email fallback (opencode-cli)")
    setup([audit_entry("e1", NOW - 60, OPENCODE_UA, name="")])
    recent, current = meter.attribute_requests(
        [engine_req(NOW - 80, 20, PREV_OUTPUT, PREV_PROMPT)],
        live_in_flight(IN_FLIGHT_PROMPT_OK))
    check("recent detail = email", recent[0]["detail"] == EMAIL)
    check("guessed detail = email + suffix",
          current["detail"] == "%s (supposé)" % EMAIL)
    check("caller still opencode-cli", current["caller"] == "opencode-cli")


def main():
    cases = [case_a_valid_guess, case_b_out_of_band, case_c_n8n_priority,
             case_d_too_old, case_e_json_shape, case_f_pseudo_generalized,
             case_g_email_fallback]
    for case in cases:
        case()
    print("all %d scenarios passed" % len(cases))


if __name__ == "__main__":
    main()