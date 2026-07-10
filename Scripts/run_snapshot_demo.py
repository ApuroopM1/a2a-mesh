# run_snapshot_demo.py -- end-to-end proof of the Snapshot Store.
# Coordinator up on :8100. No mocks needed.
#
# Flow: mint a real execution (register route + execute_route) -> capture a
#   SIGNED snapshot -> verify it passes -> reload the PERSISTED snapshot and
#   verify that too -> TAMPER one field and prove verification FAILS.
# The tamper-detection is the whole point: a signature that can't catch an
# edit isn't a signature.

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
    # 0. Mint a real execution via the (already-proven) route path.
    rid = "snap-route-" + uuid.uuid4().hex[:8]
    s, r = _req("POST", "/routes",
                {"route_id": rid,
                 "steps": [step("AgentA", 1), step("AgentB", 2)]})
    assert s == 200, "POST /routes -> %s: %s" % (s, r)
    s, ex = _req("POST", "/execute_route", {"route_id": rid})
    assert s == 200, "POST /execute_route -> %s: %s" % (s, ex)
    eid = ex["execution_id"]
    print("[0] minted execution %s" % eid)

    # 1. Capture a signed snapshot.
    s, snap = _req("POST", "/snapshots", {"execution_id": eid})
    assert s == 200, "POST /snapshots -> %s: %s" % (s, snap)
    assert snap.get("signature"), "no signature returned"
    print("[1] captured snapshot -> head_hash %s..., status '%s', sig %s..."
          % (snap["body"]["head_hash"][:12], snap["body"]["status"],
             snap["signature"][:16]))

    # 2. Verify the returned envelope -> valid.
    s, v = _req("POST", "/snapshots/verify", {"snapshot": snap})
    assert s == 200, "POST /snapshots/verify -> %s: %s" % (s, v)
    print("[2] verify captured  -> valid=%s (sig=%s, hash=%s)"
          % (v.get("valid"), v.get("signature_valid"),
             v.get("body_hash_matches")))
    assert v.get("valid") is True, "captured snapshot should verify"

    # 3. Reload the PERSISTED snapshot from the DB and verify that too.
    s, lst = _req("GET", "/snapshots/%s" % eid)
    assert s == 200, "GET /snapshots -> %s: %s" % (s, lst)
    stored = lst.get("snapshots", [])
    print("[3] persisted count  -> %d" % len(stored))
    assert len(stored) >= 1, "expected at least one persisted snapshot"
    persisted = stored[0]
    s, v = _req("POST", "/snapshots/verify", {"snapshot": persisted})
    assert s == 200, "verify persisted -> %s: %s" % (s, v)
    print("[4] verify persisted -> valid=%s" % v.get("valid"))
    assert v.get("valid") is True, "persisted snapshot should verify"

    # 4. TAMPER: edit one field of the persisted snapshot, re-verify -> FAILS.
    tampered = json.loads(json.dumps(persisted))  # deep copy
    original_status = tampered["body"]["status"]
    tampered["body"]["status"] = original_status + "_TAMPERED"
    s, v = _req("POST", "/snapshots/verify", {"snapshot": tampered})
    assert s == 200, "verify tampered -> %s: %s" % (s, v)
    print("[5] verify TAMPERED  -> valid=%s (sig=%s, hash=%s)  <-- must be False"
          % (v.get("valid"), v.get("signature_valid"),
             v.get("body_hash_matches")))
    assert v.get("valid") is False, "TAMPER NOT DETECTED -- signature is broken"
    assert v.get("signature_valid") is False, "signature should have failed"
    assert v.get("body_hash_matches") is False, "hash should have failed"

    print("\nPASS: snapshot signed, persisted, verified, and tamper DETECTED.")


if __name__ == "__main__":
    main()