# run_model_wire_demo.py -- proof that model_call is wired into a live
# execution and replays deterministically. Coordinator up on :8100. No mocks.
#
# Flow: mint an execution -> run 2 LIVE model steps (auto-seq 0,1; different
#   nonces => real live calls) -> list captured -> REPLAY both -> prove the
#   nonces come back IDENTICAL from cache with model_called=False.
# The identical nonce on replay is the whole proof: same response, no model call.

import json
import urllib.request
import urllib.error
import uuid

BASE = "http://127.0.0.1:8100"


def _req(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return r.status, json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        raw = e.read().decode() or "null"
        try:
            return e.code, json.loads(raw)
        except Exception:
            return e.code, raw


def step(agent, i):
    return {
        "agent_id": agent,
        "do_url": "http://127.0.0.1:820%d/do" % i,
        "undo_url": "http://127.0.0.1:820%d/undo" % i,
    }


def main():
    # 0. Mint a real execution via the proven route path.
    rid = "mw-route-" + uuid.uuid4().hex[:8]
    s, r = _req("POST", "/routes",
                {"route_id": rid, "steps": [step("AgentA", 1)]})
    assert s == 200, "POST /routes -> %s: %s" % (s, r)
    s, ex = _req("POST", "/execute_route", {"route_id": rid})
    assert s == 200, "POST /execute_route -> %s: %s" % (s, ex)
    eid = ex["execution_id"]
    print("[0] minted execution %s" % eid)

    # 1. Two LIVE model steps -- auto-seq 0 and 1.
    s, m0 = _req("POST", "/model_step",
                 {"execution_id": eid, "prompt": "classify: fraud or ok"})
    assert s == 200, "model_step LIVE 0 -> %s: %s" % (s, m0)
    s, m1 = _req("POST", "/model_step",
                 {"execution_id": eid, "prompt": "summarize the decision"})
    assert s == 200, "model_step LIVE 1 -> %s: %s" % (s, m1)
    print("[1] LIVE  seq %s nonce %s (called=%s) | seq %s nonce %s (called=%s)"
          % (m0["seq"], m0["response"]["nonce"], m0["model_called"],
             m1["seq"], m1["response"]["nonce"], m1["model_called"]))
    assert m0["seq"] == 0 and m1["seq"] == 1, "auto-seq should be 0 then 1"
    assert m0["model_called"] and m1["model_called"], "LIVE must call the model"
    assert m0["response"]["nonce"] != m1["response"]["nonce"], \
        "two live calls should differ (random nonce)"

    # 2. List captured -> exactly the two we made.
    s, lst = _req("GET", "/model_step/%s" % eid)
    assert s == 200, "GET /model_step -> %s: %s" % (s, lst)
    captured = lst.get("captured", [])
    print("[2] captured count -> %d" % len(captured))
    assert len(captured) == 2, "expected 2 captured model calls"

    # 3. REPLAY both -- must reproduce the SAME nonce, WITHOUT calling model.
    s, r0 = _req("POST", "/model_step",
                 {"execution_id": eid, "prompt": "anything", "mode": "replay",
                  "seq": 0})
    assert s == 200, "REPLAY 0 -> %s: %s" % (s, r0)
    s, r1 = _req("POST", "/model_step",
                 {"execution_id": eid, "prompt": "anything", "mode": "replay",
                  "seq": 1})
    assert s == 200, "REPLAY 1 -> %s: %s" % (s, r1)
    print("[3] REPLAY seq 0 nonce %s (called=%s, cache=%s) | seq 1 nonce %s (called=%s, cache=%s)"
          % (r0["response"]["nonce"], r0["model_called"], r0["served_from_cache"],
             r1["response"]["nonce"], r1["model_called"], r1["served_from_cache"]))

    # 4. THE PROOF: replay reproduced the exact live nonce, no model call.
    assert r0["model_called"] is False and r1["model_called"] is False, \
        "REPLAY must NOT call the model"
    assert r0["served_from_cache"] and r1["served_from_cache"], \
        "REPLAY must serve from cache"
    assert r0["response"]["nonce"] == m0["response"]["nonce"], \
        "REPLAY seq 0 nonce must match the live capture"
    assert r1["response"]["nonce"] == m1["response"]["nonce"], \
        "REPLAY seq 1 nonce must match the live capture"

    print("\nPASS: model_call wired into a live execution; replay reproduced "
          "the exact captured responses with zero model calls.")


if __name__ == "__main__":
    main()