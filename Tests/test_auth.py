# Tests/test_auth.py
# Phase 3 acceptance tests: API keys, roles and tenant isolation.
# Self-contained: the SDK talks to the real engine in-process, with an
# in-memory stand-in for Supabase. No server, no network.
#
#   py Tests/test_auth.py

import os
import sys
import threading
import time
import types

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "SDK"))

os.environ["A2A_UNDO_BACKOFF_S"] = "0"
os.environ["A2A_LEASE_STORE"] = "memory"
os.environ["A2A_RECOVER_ON_STARTUP"] = "0"
os.environ.pop("A2A_ALERT_WEBHOOK_URL", None)
os.environ.setdefault("SUPABASE_URL", "http://localhost")
os.environ.setdefault("SUPABASE_KEY", "test")

# ---- in-memory stand-in for Supabase
_ROWS: list[dict] = []
_LOCK = threading.Lock()


class _Query:
    def __init__(self):
        self._f, self._order, self._inserted, self._limit = {}, None, None, None
        self._in, self._range = None, None

    def select(self, *a, **k): return self
    def eq(self, k, v): self._f[k] = v; return self
    def order(self, k, desc=False): self._order = (k, desc); return self
    def limit(self, n): self._limit = n; return self
    def in_(self, k, vals): self._in = (k, set(vals)); return self
    def range(self, a, b): self._range = (a, b); return self

    def insert(self, row):
        with _LOCK:
            _ROWS.append(dict(row))
        self._inserted = dict(row)
        return self

    def __getattr__(self, name):
        return lambda *a, **k: self

    def execute(self):
        if self._inserted is not None:
            return types.SimpleNamespace(data=[self._inserted])
        with _LOCK:
            data = [r for r in _ROWS if all(r.get(k) == v for k, v in self._f.items())]
        if self._order:
            data = sorted(data, key=lambda r: r[self._order[0]], reverse=self._order[1])
        if self._in:
            data = [r for r in data if r.get(self._in[0]) in self._in[1]]
        if self._range:
            data = data[self._range[0]: self._range[1] + 1]
        if self._limit:
            data = data[: self._limit]
        return types.SimpleNamespace(data=data)


_fake = types.ModuleType("supabase")
_fake.create_client = lambda url, key: types.SimpleNamespace(table=lambda name: _Query())
_fake.Client = object
sys.modules["supabase"] = _fake

from fastapi.testclient import TestClient  # noqa: E402

import SRC.Application.execution_engine as eng  # noqa: E402
import SRC.Application.guardrail_service as g  # noqa: E402
import SRC.Application.lease_service as lease_service  # noqa: E402
from SRC.Application.execution_ledger import get_events  # noqa: E402

import SRC.Application.auth_service as auth  # noqa: E402
from a2a_mesh import Mesh, MeshError, step  # noqa: E402

client = TestClient(eng.app)
RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    RESULTS.append((name, bool(ok), detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {name}" + (f"   ({detail})" if detail and not ok else ""))



class _Resp:
    def __init__(self, body): self._b = body
    def raise_for_status(self): pass
    def json(self): return self._b


UNDONE: list[str] = []


def svc(url, json=None, headers=None):
    UNDONE.append((headers or {}).get("Idempotency-Key"))
    return _Resp({"state": {"ok": True}})


_ROWS.clear()
g.reset()
eng._http_post = svc
eng._lease_store = lease_service.MemoryLeaseStore()

KEYS = {
    "key-acme-admin": ("acme", "admin"),
    "key-acme-agent": ("acme", "agent"),
    "key-acme-view": ("acme", "viewer"),
    "key-acme-appr": ("acme", "approver"),
    "key-globex-admin": ("globex", "admin"),
    "key-globex-agent": ("globex", "agent"),
    "key-platform": ("*", "admin"),
}
auth.configure(True, KEYS)


def H(key):
    return {"Authorization": f"Bearer {key}"}


def P(path, key, body=None):
    return client.post(path, json=body or {}, headers=H(key))


def G(path, key):
    return client.get(path, headers=H(key))


@step(undo="http://svc/a/undo", cost=0)
def a(): return {}


@step(undo="http://svc/b/undo", cost=0)
def b(fail=False):
    if fail:
        raise RuntimeError("boom")


print("\nAUTH: keys and roles")
print("-" * 64)
check("no key: 401", client.get("/approvals").status_code == 401)
check("wrong key: 401", G("/approvals", "nope").status_code == 401)
check("X-API-Key header works too",
      client.get("/approvals", headers={"X-API-Key": "key-acme-view"}).status_code == 200)
check("health stays open without a key", client.get("/coordinator").status_code == 200)
check("the dashboard page loads without a key (its data does not)",
      client.get("/console").status_code == 200 and client.get("/api/dashboard").status_code == 401)
check("viewer cannot run a step (403)",
      P("/execute", "key-acme-view", {"workflow_id": "11111111-1111-1111-1111-111111111111"}).status_code == 403)
check("agent cannot publish a guardrail set (403)",
      P("/guardrails", "key-acme-agent", {"set_id": "acme_budget", "mode": "enforce",
                                         "guardrails": {"budget": {"max_cost": 100}}}).status_code == 403)
check("admin publishes policy and guardrail set",
      P("/policy", "key-acme-admin", {"policy_id": "acme_policy", "version": 1, "rules": []}).status_code == 200
      and P("/guardrails", "key-acme-admin", {"set_id": "acme_set", "mode": "enforce",
            "guardrails": {"approval": {"steps": ["send"]}}}).status_code == 200)
P("/policy", "key-globex-admin", {"policy_id": "globex_policy", "version": 1, "rules": []})

print("\nAUTH: tenant isolation")
print("-" * 64)
acme = Mesh(http=client, policy_id="acme_policy", api_key="key-acme-agent")
globex = Mesh(http=client, policy_id="globex_policy", api_key="key-globex-agent")
with acme.workflow("checkout") as wa:
    a()
try:
    with acme.workflow("checkout") as wa_fail:
        a(); b(fail=True)
except RuntimeError:
    pass
with globex.workflow("checkout") as wg:
    a()
A, A2, B = wa.execution_id, wa_fail.execution_id, wg.execution_id
check("runs work end to end with a key (complete and roll back)",
      wa.status == "completed" and wa_fail.status == "compensated" and wg.status == "completed")
check("a run is bound to its tenant",
      eng._tenant_of(A) == "acme" and eng._tenant_of(B) == "globex")
check("owner can read its run", G(f"/execution/{A}", "key-acme-view").status_code == 200)
check("another tenant gets 404 for it (status, timeline, run detail)",
      G(f"/execution/{A}", "key-globex-admin").status_code == 404
      and G(f"/api/timeline/{A}", "key-globex-admin").status_code == 404
      and G(f"/api/run/{A}", "key-globex-admin").status_code == 404)
check("another tenant cannot write into it (/event, /step, /undo, /resume_rollback)",
      P("/event", "key-globex-agent", {"execution_id": A, "workflow_id": wa.workflow_id,
                                       "event_type": "AgentFailed"}).status_code == 404
      and P("/step", "key-globex-agent", {"execution_id": A, "workflow_id": wa.workflow_id,
                                         "agent_id": "x", "policy_id": "globex_policy"}).status_code == 404
      and P(f"/undo/{A2}/a", "key-globex-agent").status_code == 404
      and P(f"/resume_rollback/{A2}", "key-globex-agent").status_code == 404)
da = G("/api/dashboard", "key-acme-view").json()
dg = G("/api/dashboard", "key-globex-admin").json()
dp = G("/api/dashboard", "key-platform").json()
ids = lambda d: {r["execution_id"] for r in d["runs"]}
check("dashboard: each tenant sees only its own runs",
      ids(da) == {A, A2} and ids(dg) == {B} and da["tenant"] == "acme")
check("dashboard: the platform key sees every tenant", {A, A2, B} <= ids(dp))
ex = G("/api/executions", "key-globex-admin").json()["executions"]
check("/api/executions is filtered too", {e["execution_id"] for e in ex} == {B})

print("\nAUTH: config ownership")
print("-" * 64)
r = P("/guardrails", "key-globex-admin", {"set_id": "acme_set", "version": 2, "mode": "enforce",
                                           "guardrails": {}})
check("another tenant cannot publish over a set id it does not own (409)", r.status_code == 409)
check("another tenant cannot read it (404)", G("/guardrails/acme_set", "key-globex-admin").status_code == 404)
with globex.workflow("checkout") as wx:
    pass
r = P("/step", "key-globex-agent", {"execution_id": wx.execution_id, "workflow_id": wx.workflow_id,
                                    "agent_id": "a", "policy_id": "acme_policy"})
check("another tenant cannot use its policy (404)", r.status_code == 404)
r = P("/step", "key-globex-agent", {"execution_id": wx.execution_id, "workflow_id": wx.workflow_id,
                                    "agent_id": "a", "policy_id": "globex_policy",
                                    "guardrail_set_id": "acme_set"})
check("...or its guardrail set (404)", r.status_code == 404)

print("\nAUTH: approvals")
print("-" * 64)
acme_g = Mesh(http=client, policy_id="acme_policy", guardrails="acme_set", api_key="key-acme-agent")
with acme_g.workflow("send") as ws:
    pass
eid = ws.execution_id
r = P("/step", "key-acme-agent", {"execution_id": eid, "workflow_id": ws.workflow_id,
                                  "agent_id": "send", "policy_id": "acme_policy",
                                  "guardrail_set_id": "acme_set", "cost": 0, "irreversible": True})
check("approval requested", r.status_code == 202)
check("other tenant does not see it in /approvals",
      G("/approvals", "key-globex-admin").json()["pending"] == []
      and len(G("/approvals", "key-acme-view").json()["pending"]) == 1)
check("other tenant cannot decide it (404)",
      P(f"/approvals/{eid}/send", "key-globex-admin", {"approve": True}).status_code == 404)
check("an agent key cannot approve (403)",
      P(f"/approvals/{eid}/send", "key-acme-agent", {"approve": True}).status_code == 403)
check("an approver key can",
      P(f"/approvals/{eid}/send", "key-acme-appr", {"approve": True, "by": "ops"}).status_code == 200)

print("\nAUTH: recovery and the SDK")
print("-" * 64)
# leave one stuck rollback in each tenant, then recover as acme
stuck = {}
for name, key in (("acme", "key-acme-agent"), ("globex", "key-globex-agent")):
    m = Mesh(http=client, policy_id=f"{name}_policy", api_key=key)
    wid = "22222222-2222-2222-2222-222222222222"
    eid_s = m.post("/execute", {"workflow_id": wid}).json()["execution_id"]
    m.post("/compensations", {"execution_id": eid_s, "workflow_id": wid,
                              "compensation_map": {"a": {"undo_url": "http://svc/a/undo"}}})
    for et in ("AgentStarted", "AgentCompleted"):
        m.post("/event", {"execution_id": eid_s, "workflow_id": wid, "event_type": et, "agent_id": "a"})
    # the run failed and its SDK died before rolling back: stuck mid-rollback
    m.post("/event", {"execution_id": eid_s, "workflow_id": wid, "event_type": "AgentFailed",
                      "agent_id": "z", "payload": {"sdk_driven": True}})
    stuck[name] = eid_s
out = P("/recover", "key-acme-admin").json()
rec = {x["execution_id"] for x in out["recovered"]}
check("a tenant admin's /recover finishes only its own runs",
      stuck["acme"] in rec and stuck["globex"] not in rec)
out = P("/recover", "key-platform").json()
check("the platform key's /recover finishes the rest",
      stuck["globex"] in {x["execution_id"] for x in out["recovered"]})
try:
    with Mesh(http=client, policy_id="acme_policy", api_key="bad").workflow("x"):
        pass
    err = None
except MeshError as e:
    err = str(e)
check("SDK with a bad key: a clear MeshError, not a crash", err is not None and "401" in err)

import hashlib, subprocess  # noqa: E402,E401
outp = subprocess.run([sys.executable, os.path.join(ROOT, "Scripts", "new_api_key.py"), "acme", "agent"],
                      capture_output=True, text=True).stdout
key = [ln.strip() for ln in outp.splitlines() if ln.strip().startswith("a2a_")][0]
check("Scripts/new_api_key.py prints a key whose hash it lists",
      hashlib.sha256(key.encode()).hexdigest() in outp)

auth.configure(False)
check("auth off again: no key needed", client.get("/approvals").status_code == 200)

passed = sum(1 for _, ok, _ in RESULTS if ok)
print("-" * 64)
print(f"RESULT: {passed}/{len(RESULTS)} passed")
sys.exit(0 if passed == len(RESULTS) else 1)