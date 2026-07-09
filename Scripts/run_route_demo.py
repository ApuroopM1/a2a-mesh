# run_route_demo.py -- end-to-end proof of the Route Service.
# Coordinator must be up on :8100. No mocks needed: execute_route registers
# the plan by reference and never drives the agents.
#
# Flow: register v1 (2 steps) -> register v2 (3 steps, AgentA/B/C)
#   -> versions == [1,2] -> fetch v1 (distinct, 2 steps)
#   -> fetch latest (v2, AgentA/B/C) -> execute_route by route_id
#   -> prove the launched execution was built from stored route v2.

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


def agents_of(route):
    return [s.get("agent_id") for s in route.get("steps", [])]


def main():
    rid = "demo-route-" + uuid.uuid4().hex[:8]
    print("route_id = %s\n" % rid)

    # 1. Register v1 -- 2 steps.
    s, r = _req("POST", "/routes",
                {"route_id": rid,
                 "steps": [step("AgentA", 1), step("AgentB", 2)]})
    assert s == 200, "POST /routes v1 -> %s: %s" % (s, r)
    print("[1] register v1  -> version %s" % r.get("version"))

    # 2. Register v2 -- 3 steps (AgentA/B/C).
    s, r = _req("POST", "/routes",
                {"route_id": rid,
                 "steps": [step("AgentA", 1), step("AgentB", 2),
                           step("AgentC", 3)]})
    assert s == 200, "POST /routes v2 -> %s: %s" % (s, r)
    print("[2] register v2  -> version %s" % r.get("version"))

    # 3. Versions must be exactly [1, 2].
    s, vs = _req("GET", "/routes/%s/versions" % rid)
    assert s == 200, "GET versions -> %s: %s" % (s, vs)
    raw = vs.get("versions", [])
    nums = sorted(v if isinstance(v, int) else v.get("version") for v in raw)
    print("[3] versions     -> %s" % nums)
    assert nums == [1, 2], "expected [1, 2], got %s" % nums

    # 4. v1 still retrievable and distinct (2 steps, AgentA/B).
    s, v1 = _req("GET", "/routes/%s?version=1" % rid)
    assert s == 200, "GET v1 -> %s: %s" % (s, v1)
    print("[4] v1           -> version %s, agents %s"
          % (v1.get("version"), agents_of(v1)))
    assert v1.get("version") == 1, "expected v1"
    assert agents_of(v1) == ["AgentA", "AgentB"], \
        "v1 agents wrong: %s" % agents_of(v1)

    # 5. Latest resolves to v2 (3 steps, AgentA/B/C).
    s, latest = _req("GET", "/routes/%s" % rid)
    assert s == 200, "GET latest -> %s: %s" % (s, latest)
    print("[5] latest       -> version %s, agents %s"
          % (latest.get("version"), agents_of(latest)))
    assert latest.get("version") == 2, "latest should be v2"
    assert agents_of(latest) == ["AgentA", "AgentB", "AgentC"], \
        "v2 agents wrong: %s" % agents_of(latest)

    # 6. Launch an execution BY REFERENCE (no version -> latest).
    s, ex = _req("POST", "/execute_route", {"route_id": rid})
    assert s == 200, "POST /execute_route -> %s: %s" % (s, ex)
    print("[6] execute_route-> exec %s, route_version %s, steps %s"
          % (ex.get("execution_id"), ex.get("route_version"),
             ex.get("steps")))

    # 7. PROVENANCE: the execution was built from stored route v2.
    assert ex.get("route_id") == rid, \
        "exec route_id mismatch: %s" % ex.get("route_id")
    assert ex.get("route_version") == 2, \
        "exec should launch from v2, got %s" % ex.get("route_version")
    assert ex.get("steps") == 3, \
        "exec step count should be 3, got %s" % ex.get("steps")
    print("\nPROVENANCE OK: execution built by reference from %s v2 "
          "(AgentA/B/C, 3 steps)." % rid)

    # Soft diagnostic (never fails the run): does /api/audit expose the plan?
    eid = ex.get("execution_id")
    s, audit = _req("GET", "/api/audit/%s" % eid)
    print("\n[diag] GET /api/audit/%s -> %s" % (eid, s))
    if s == 200:
        blob = json.dumps(audit)
        hit = [a for a in ("AgentA", "AgentB", "AgentC") if a in blob]
        print("[diag] agent_ids visible in audit blob: %s" % (hit or "none"))

    print("\nPASS")


if __name__ == "__main__":
    main()
