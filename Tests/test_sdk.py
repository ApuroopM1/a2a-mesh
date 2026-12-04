# Tests/test_sdk.py
# Phase 2 acceptance tests for the Python SDK (SDK/a2a_mesh).
# Self-contained: the SDK talks to the real engine in-process, with an
# in-memory stand-in for Supabase. No server, no network.
#
#   py Tests/test_sdk.py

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

from a2a_mesh import (ApprovalPending, Mesh, StepBlocked, WorkflowHalted,  # noqa: E402
                      idempotency_key, report_cost, step)

client = TestClient(eng.app)
RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    RESULTS.append((name, bool(ok), detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {name}" + (f"   ({detail})" if detail and not ok else ""))


# ---- the outside world: one log shared by URL undos and Python undos
LOG: list[str] = []
DOWN: set[str] = set()


class _Resp:
    def __init__(self, body): self._b = body
    def raise_for_status(self): pass
    def json(self): return self._b


def fake_http(url, json=None, headers=None):
    if url in DOWN:
        raise RuntimeError(f"{url} down")
    LOG.append(url.split("/")[-2] + ":undo-url")
    return _Resp({"state": {"ok": True}})


def fresh():
    _ROWS.clear()
    g.reset()
    LOG.clear()
    DOWN.clear()
    eng._ALERTS.clear()
    eng._lease_store = lease_service.MemoryLeaseStore()
    eng._http_post = fake_http
    client.post("/policy", json={"policy_id": "allow_all", "version": 1, "rules": []})


def types_of(eid):
    return [e.event_type for e in get_events(eid)]


def mesh(**kw) -> Mesh:
    return Mesh(http=client, policy_id="allow_all", **kw)


class Boom(Exception):
    pass


# ---- steps used by the tests
@step(undo="http://svc/reserve/undo", cost=0)
def reserve(order):
    LOG.append("reserve:do")
    return {"order": order}


@step(undo=lambda result: LOG.append(f"charge:undo-local:{result['charge_id']}"), cost=100)
def charge(order):
    LOG.append("charge:do")
    return {"charge_id": f"ch_{order}"}


@step(undo="http://svc/ship/undo", cost=0)
def ship(order):
    LOG.append("ship:do")
    return "shipped"


@step(undo="http://svc/notify/undo", cost=0)
def notify_fails(order):
    LOG.append("notify:do")
    raise Boom("email provider timed out")


# ======================================================================
print("\nSDK: basics")
print("-" * 64)

fresh()
with mesh().workflow("checkout") as wf:
    reserve(1)
    charge(1)
    ship(1)
check("happy path: all steps run and the run completes",
      wf.status == "completed" and "WorkflowCompleted" in types_of(wf.execution_id)
      and LOG == ["reserve:do", "charge:do", "ship:do"])
check("GET /execution says completed", mesh().status(wf.execution_id)["status"] == "completed")

LOG.clear()
check("outside a workflow, a step is a plain function call",
      reserve(9) == {"order": 9} and LOG == ["reserve:do"])

try:
    @step()
    def no_undo():
        pass
    refused = False
except ValueError:
    refused = True
check("G-01 in the SDK: a step without undo (and not irreversible) is refused", refused)

keys = []


@step(undo="http://svc/k/undo", cost=0)
def keyed():
    keys.append(idempotency_key())


fresh()
with mesh().workflow("k") as wf:
    keyed()
check("idempotency_key() inside a step is stable and names the step",
      keys == [f"{wf.execution_id}:keyed:do"])

# ======================================================================
print("\nSDK: rollback on failure")
print("-" * 64)

fresh()
raised = None
try:
    with mesh().workflow("checkout") as wf:
        reserve(2)
        charge(2)
        ship(2)
        notify_fails(2)
except Boom as e:
    raised = e
undos = [x for x in LOG if "undo" in x]
check("the original exception reaches your code", isinstance(raised, Boom))
check("completed steps are undone in exact reverse order (URL and Python mixed)",
      undos == ["ship:undo-url", "charge:undo-local:ch_2", "reserve:undo-url"], str(undos))
check("the Python undo got the step's return value", "charge:undo-local:ch_2" in LOG)
check("the failed step itself is not undone (it never completed)", "notify:undo-url" not in LOG)
t = types_of(wf.execution_id)
check("ledger: AgentFailed, then 3 CompensationFired, then WorkflowCompensated",
      t.count("CompensationFired") == 3 and t[-1] == "WorkflowCompensated" and "AgentFailed" in t)
check("wf.rollback reports what was undone",
      wf.status == "compensated" and wf.rollback["undone"] == ["ship", "charge", "reserve"])
check("no operator alert on a clean rollback", eng._ALERTS == [])

fresh()


@step(undo=lambda r: (_ for _ in ()).throw(RuntimeError("refund API 500")), cost=0)
def bad_undo_step():
    return {}


try:
    with mesh().workflow("x") as wf:
        reserve(3)
        bad_undo_step()
        notify_fails(3)
except Boom:
    pass
check("a Python undo that fails ends compensation_failed, with an alert",
      wf.status == "compensation_failed" and len(eng._ALERTS) == 1
      and "reserve:undo-url" in LOG)

# ======================================================================
print("\nSDK: guardrails")
print("-" * 64)

fresh()
client.post("/guardrails", json={"set_id": "budget", "mode": "enforce",
                                 "guardrails": {"budget": {"max_cost": 150}}})
try:
    with mesh(guardrails="budget").workflow("checkout") as wf:
        reserve(4)
        charge(4)          # 100
        charge(5)          # 200 > 150: blocked before it runs
    blocked = None
except StepBlocked as e:
    blocked = e
check("G-02: a step over budget raises StepBlocked and does not run",
      blocked is not None and LOG.count("charge:do") == 1)
check("...and the steps before it are rolled back",
      [x for x in LOG if "undo" in x] == ["charge:undo-local:ch_4", "reserve:undo-url"]
      and wf.status == "compensated")

fresh()
client.post("/guardrails", json={"set_id": "br", "mode": "enforce",
                                 "guardrails": {"blast_radius": {"max_customers": 1}}})


@step(undo=lambda r: LOG.append("touch:undo-local"), cost=0)
def touch_customer(cid):
    LOG.append(f"touch:{cid}")


touch_a = step(undo=lambda r: LOG.append("a:undo-local"), cost=0, customers=["c1"],
               name="touch_a")(lambda: LOG.append("a:do"))
touch_b = step(undo=lambda r: LOG.append("b:undo-local"), cost=0, customers=["c2"],
               name="touch_b")(lambda: LOG.append("b:do"))
try:
    with mesh(guardrails="br").workflow("x") as wf:
        reserve(6)
        touch_a()
        touch_b()          # second customer: G-03 halts the run
    halted = None
except WorkflowHalted as e:
    halted = e
check("G-03: a halt raises WorkflowHalted and the step does not run",
      halted is not None and "b:do" not in LOG)
check("...the SDK rolls back in exact reverse order (Python undo kept in order)",
      [x for x in LOG if "undo" in x] == ["a:undo-local", "reserve:undo-url"])
check("...no false alert (the coordinator left the rollback to the SDK)",
      eng._ALERTS == [] and types_of(wf.execution_id)[-1] == "WorkflowCompensated")

fresh()
client.post("/guardrails", json={"set_id": "b2", "mode": "enforce",
                                 "guardrails": {"budget": {"max_cost": 500}}})


@step(undo=lambda r: LOG.append("llm:undo-local"), cost=50)
def call_llm():
    LOG.append("llm:do")
    report_cost(900)       # the real bill was far over the estimate


try:
    with mesh(guardrails="b2").workflow("x") as wf:
        reserve(7)
        call_llm()
        ship(7)
    halted = None
except WorkflowHalted as e:
    halted = e
check("report_cost(): a real cost over budget halts the run after the step",
      halted is not None and "ship:do" not in LOG)
check("...and that step is undone too, then the earlier ones",
      [x for x in LOG if "undo" in x] == ["llm:undo-local", "reserve:undo-url"]
      and wf.status == "compensated" and eng._ALERTS == [])

# ======================================================================
print("\nSDK: approvals (G-04)")
print("-" * 64)

client.post("/guardrails", json={"set_id": "appr", "mode": "enforce",
                                 "guardrails": {"approval": {"steps": ["send_email"]}}})


@step(irreversible=True, cost=0, name="send_email")
def send_email():
    LOG.append("email:do")


def decide_later(approve: bool):
    def run():
        for _ in range(200):
            time.sleep(0.01)
            pend = client.get("/approvals").json()["pending"]
            if pend:
                p = pend[0]
                client.post(f"/approvals/{p['execution_id']}/{p['step']}",
                            json={"approve": approve, "by": "ops"})
                return
    th = threading.Thread(target=run)
    th.start()
    return th


fresh()
client.post("/guardrails", json={"set_id": "appr", "mode": "enforce",
                                 "guardrails": {"approval": {"steps": ["send_email"]}}})
th = decide_later(True)
with mesh(guardrails="appr", wait_for_approval_s=5, poll_s=0.02).workflow("x") as wf:
    reserve(8)
    send_email()
th.join()
check("approved: the SDK waits, then the step runs and the run completes",
      "email:do" in LOG and wf.status == "completed")

fresh()
client.post("/guardrails", json={"set_id": "appr", "mode": "enforce",
                                 "guardrails": {"approval": {"steps": ["send_email"]}}})
th = decide_later(False)
try:
    with mesh(guardrails="appr", wait_for_approval_s=5, poll_s=0.02).workflow("x") as wf:
        reserve(9)
        charge(9)
        send_email()
    denied = None
except WorkflowHalted as e:
    denied = e
th.join()
check("denied: WorkflowHalted, the email never runs",
      denied is not None and "email:do" not in LOG)
check("...the SDK rolls back in exact reverse order and the run ends compensated",
      [x for x in LOG if "undo" in x] == ["charge:undo-local:ch_9", "reserve:undo-url"]
      and types_of(wf.execution_id)[-1] == "WorkflowCompensated")
check("...no false alert on a denial", eng._ALERTS == [])

fresh()
client.post("/guardrails", json={"set_id": "appr", "mode": "enforce",
                                 "guardrails": {"approval": {"steps": ["send_email"]}}})
try:
    with mesh(guardrails="appr", wait_for_approval_s=0.05, poll_s=0.01).workflow("x") as wf:
        reserve(10)
        send_email()
    timed_out = None
except ApprovalPending as e:
    timed_out = e
check("no decision in time: ApprovalPending and the run is rolled back",
      timed_out is not None and "reserve:undo-url" in LOG and wf.status == "compensated")
check("...and the stale approval is cleared (no one can approve a dead run)",
      client.get("/approvals").json()["pending"] == [])

# ======================================================================
print("\nSDK: crash safety")
print("-" * 64)


class Crash(BaseException):
    pass


fresh()
m = mesh()
real_post = m._post
calls = {"undo": 0}


def dying_post(path, json=None):
    if path.startswith("/undo/"):
        calls["undo"] += 1
        if calls["undo"] == 2:
            raise Crash()          # the SDK process dies mid-rollback
    return real_post(path, json)


m._post = dying_post
try:
    with m.workflow("x") as wf:
        reserve(11)
        ship(11)
        notify_fails(11)
except Crash:
    pass
eid = wf.execution_id
check("the SDK died after undoing 'ship' but before 'reserve'",
      "ship:undo-url" in LOG and "reserve:undo-url" not in LOG)
g.reset()
eng._lease_store = lease_service.MemoryLeaseStore()
out = eng.recover_all()
check("POST /recover finishes the rollback (URL undos are durable)",
      "reserve:undo-url" in LOG and types_of(eid)[-1] == "WorkflowCompensated"
      and any(r["execution_id"] == eid for r in out["recovered"]))

fresh()
m = mesh()
real_post = m._post
calls = {"undo": 0}
m._post = dying_post
try:
    with m.workflow("x") as wf:
        charge(12)
        ship(12)
        notify_fails(12)
except Crash:
    pass
eid = wf.execution_id
g.reset()
eng._lease_store = lease_service.MemoryLeaseStore()
eng.recover_all()
check("a Python undo cannot be recovered without the SDK: honest compensation_failed + alert",
      types_of(eid)[-1] == "WorkflowCompensationFailed" and len(eng._ALERTS) == 1
      and eng._ALERTS[0]["failed_agents"] == ["charge"])

# ======================================================================
passed = sum(1 for _, ok, _ in RESULTS if ok)
print("-" * 64)
print(f"RESULT: {passed}/{len(RESULTS)} passed")
sys.exit(0 if passed == len(RESULTS) else 1)