# Tests/test_dashboard.py
# Phase 3 acceptance tests for the rollback dashboard (/console, /api/dashboard,
# /api/run).
# Self-contained: the SDK talks to the real engine in-process, with an
# in-memory stand-in for Supabase. No server, no network.
#
#   py Tests/test_dashboard.py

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

from a2a_mesh import Mesh, StepBlocked, WorkflowHalted, step  # noqa: E402

client = TestClient(eng.app)
RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    RESULTS.append((name, bool(ok), detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {name}" + (f"   ({detail})" if detail and not ok else ""))



DOWN: set[str] = set()


class _Resp:
    def __init__(self, body): self._b = body
    def raise_for_status(self): pass
    def json(self): return self._b


def svc(url, json=None, headers=None):
    if url in DOWN:
        raise RuntimeError(f"{url} is down")
    return _Resp({"state": {"ok": True}})


_ROWS.clear()
g.reset()
eng._http_post = svc
eng._lease_store = lease_service.MemoryLeaseStore()
client.post("/policy", json={"policy_id": "allow_all", "version": 1, "rules": []})
client.post("/guardrails", json={"set_id": "dash", "mode": "enforce",
                                 "guardrails": {"budget": {"max_cost": 150},
                                                "approval": {"steps": ["send_email"]}}})
mesh = Mesh(http=client, policy_id="allow_all")
gmesh = Mesh(http=client, policy_id="allow_all", guardrails="dash", wait_for_approval_s=0.01, poll_s=0.01)


@step(undo="http://svc/a/undo", cost=0)
def a(): return {}


@step(undo="http://svc/b/undo", cost=100)
def b(): return {}


@step(undo="http://svc/c/undo", cost=0)
def c(fail=False):
    if fail:
        raise RuntimeError("boom")


@step(irreversible=True, cost=0, name="send_email")
def send_email(): return {}


# 2 completed, 1 compensated, 1 compensation_failed, 1 blocked (compensated),
# 1 awaiting approval
for _ in range(2):
    with mesh.workflow("dash") as wf_ok:
        a(); b(); c()
try:
    with mesh.workflow("dash") as wf_comp:
        a(); b(); c(fail=True)
except RuntimeError:
    pass
try:
    with gmesh.workflow("dash") as wf_block:
        b(); b()                       # 200 > 150: the second b is blocked
except StepBlocked:
    pass
DOWN.add("http://svc/b/undo")
try:
    with mesh.workflow("dash") as wf_cf:
        a(); b(); c(fail=True)
except RuntimeError:
    pass
# a run waiting on approval: drive /step directly so it stays pending
eid_wait = client.post("/execute", json={"workflow_id": "11111111-1111-1111-1111-111111111111"}).json()["execution_id"]
r = client.post("/step", json={"execution_id": eid_wait, "workflow_id": "11111111-1111-1111-1111-111111111111",
                               "agent_id": "send_email", "policy_id": "allow_all",
                               "guardrail_set_id": "dash", "cost": 0, "irreversible": True})

print("\nDASHBOARD: data")
print("-" * 64)
d = client.get("/api/dashboard").json()
cn = d["counts"]
check("counts by status are right",
      cn.get("completed") == 2 and cn.get("compensated") == 2 and cn.get("compensation_failed") == 1
      and cn.get("awaiting_approval") == 1, str(cn))
check("rollback success rate counts the failed rollback (2 of 3 = 66.7%)",
      d["rollback"]["success_rate"] == 66.7, str(d["rollback"]))
check("median rollback time is reported", d["rollback"]["median_seconds"] is not None)
att = d["attention"]
check("'needs attention' lists the failed rollback with the real error",
      len(att) == 1 and att[0]["execution_id"] == wf_cf.execution_id and "is down" in att[0]["reason"],
      str(att))
check("pending approvals are listed",
      len(d["approvals"]) == 1 and d["approvals"][0]["step"] == "send_email")
check("guardrail trips are listed with reason",
      any(t["guardrail"] == "G-02" and "budget" in (t["reason"] or "") for t in d["trips"])
      and any(t["guardrail"] == "G-04" for t in d["trips"]))
check("recent runs are listed newest first", d["runs"][0]["execution_id"] == eid_wait)
check("'needs attention' names the step: undo of 'b' failed",
      "undo of 'b' failed" in att[0]["reason"])

print("\nDASHBOARD: run detail and actions")
print("-" * 64)
rd = client.get(f"/api/run/{wf_cf.execution_id}").json()
check("run detail: status, undone and failed undos",
      rd["status"] == "compensation_failed" and rd["undone"] == ["a"] and rd["undo_failed"] == ["b"], str(rd))
check("run detail: readable lines (the undo error is shown)",
      any(e["event"] == "CompensationFailed" and "is down" in e["detail"] for e in rd["events"]))
rb = client.get(f"/api/run/{wf_block.execution_id}").json()
check("run detail: guardrail trip reason and guardrail set shown",
      any(e["event"] == "GuardrailTripped" and "G-02" in e["detail"] for e in rb["events"])
      and rb["guardrails"]["set_id"] == "dash")

DOWN.clear()
client.post(f"/resume_rollback/{wf_cf.execution_id}")      # the dashboard's Retry button
d2 = client.get("/api/dashboard").json()
check("Retry rollback (after the service is back) clears 'needs attention'",
      d2["attention"] == [] and d2["rollback"]["success_rate"] == 100.0)
client.post(f"/approvals/{eid_wait}/send_email", json={"approve": False, "by": "dashboard"})
d3 = client.get("/api/dashboard").json()
check("Deny from the dashboard: approval gone, run no longer waiting",
      d3["approvals"] == [] and d3["counts"].get("awaiting_approval") is None)
check("unknown run gives 404", client.get("/api/run/nope").status_code == 404)

print("\nDASHBOARD: page")
print("-" * 64)
page = client.get("/console")
html = page.text
check("/console serves the dashboard page",
      page.status_code == 200 and "Rollback Dashboard" in html and "/api/dashboard" in html)
check("the page escapes run data before showing it (no HTML injection)",
      "const esc=" in html and "${esc(" in html)

passed = sum(1 for _, ok, _ in RESULTS if ok)
print("-" * 64)
print(f"RESULT: {passed}/{len(RESULTS)} passed")
sys.exit(0 if passed == len(RESULTS) else 1)