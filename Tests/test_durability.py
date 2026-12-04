# Tests/test_durability.py
# Phase 1 acceptance tests: the durable core.
# Self-contained: no server, no Supabase, no network.
#
#   py Tests/test_durability.py
#
# Covers:
#   1. Undo retries with backoff, and an honest failure state (the bug fix)
#   2. Idempotency keys and the write-ahead CompensationIntent
#   3. Recovery of rollbacks a crash left half done
#   4. Leases (one worker per run)
#   5. Guardrail counters and approvals survive a restart
#   6. 50 crashes mid-rollback: 0 stuck, 0 double undos

import os
import random
import sys
import types

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

# settings for tests: no sleeping between retries, leases in memory, no startup recovery
os.environ["A2A_UNDO_BACKOFF_S"] = "0"
os.environ["A2A_UNDO_RETRIES"] = "3"
os.environ["A2A_LEASE_STORE"] = "memory"
os.environ["A2A_RECOVER_ON_STARTUP"] = "0"
os.environ.pop("A2A_ALERT_WEBHOOK_URL", None)
os.environ.setdefault("SUPABASE_URL", "http://localhost")
os.environ.setdefault("SUPABASE_KEY", "test")

# ---- in-memory stand-in for Supabase (must be set before importing the engine)
_ROWS: list[dict] = []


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
    def insert(self, row): _ROWS.append(dict(row)); self._inserted = dict(row); return self

    def __getattr__(self, name):          # any other chained call
        return lambda *a, **k: self

    def execute(self):
        if self._inserted is not None:
            return types.SimpleNamespace(data=[self._inserted])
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

from fastapi import HTTPException  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

import SRC.Application.execution_engine as eng  # noqa: E402
import SRC.Application.guardrail_service as g  # noqa: E402
import SRC.Application.lease_service as lease_service  # noqa: E402
from SRC.Application.execution_ledger import append_event, create_execution, get_events  # noqa: E402

client = TestClient(eng.app)
RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    RESULTS.append((name, bool(ok), detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {name}" + (f"   ({detail})" if detail and not ok else ""))


# ---- a fake downstream service with idempotency, standing in for billing etc.
class Crash(BaseException):
    """Simulates the coordinator process dying. BaseException, so the
    engine's retry loop (which catches Exception) cannot swallow it."""


class FakeService:
    def __init__(self):
        self.applied: dict[str, int] = {}   # idempotency key -> times the effect was applied
        self.calls: list[tuple[str, str]] = []
        self.down: set[str] = set()         # urls that fail
        self.fail_times: dict[str, int] = {}
        self.crash_plan = None              # (call_number, "before"|"after")

    def post(self, url, json=None, headers=None):
        key = (headers or {}).get("Idempotency-Key")
        self.calls.append((url, key))
        n = len(self.calls)
        if self.crash_plan and n == self.crash_plan[0] and self.crash_plan[1] == "before":
            raise Crash()
        if url in self.down:
            raise RuntimeError(f"{url} unavailable")
        if self.fail_times.get(url, 0) > 0:
            self.fail_times[url] -= 1
            raise RuntimeError(f"{url} transient error")
        # the idempotent part: a key seen before is acknowledged, not re-applied
        self.applied[key] = self.applied.get(key, 0) + (0 if key in self.applied else 1)
        if self.crash_plan and n == self.crash_plan[0] and self.crash_plan[1] == "after":
            raise Crash()                    # the call landed, then we died
        return _Resp({"action": f"undone {url}", "state": {"ok": True}})


class _Resp:
    def __init__(self, body): self._b = body
    def raise_for_status(self): pass
    def json(self): return self._b


def fresh():
    _ROWS.clear()
    g.reset()
    eng._ALERTS.clear()
    eng._lease_store = lease_service.MemoryLeaseStore()
    svc = FakeService()
    eng._http_post = svc.post
    return svc


def failed_run(agents=("reserve", "charge", "ship"), wf="checkout"):
    """An execution where every agent completed and then something failed."""
    eid = create_execution(wf)
    eng.register_compensations(eid, wf, {a: {"undo_url": f"http://svc/{a}/undo",
                                              "undo_action": f"undo_{a}"} for a in agents})
    for a in agents:
        append_event(execution_id=eid, workflow_id=wf, event_type="AgentStarted", agent_id=a)
        append_event(execution_id=eid, workflow_id=wf, event_type="AgentCompleted", agent_id=a)
    append_event(execution_id=eid, workflow_id=wf, event_type="AgentFailed", agent_id="notify")
    return eid


def types_of(eid):
    return [e.event_type for e in get_events(eid)]


def restart():
    """Simulate a coordinator restart: memory is gone, the ledger stays."""
    g.reset()
    eng._lease_store = lease_service.MemoryLeaseStore()


# ======================================================================
print("\n1. RETRIES AND HONEST FAILURE (the bug fix)")
print("-" * 64)

svc = fresh()
eid = failed_run()
svc.down.add("http://svc/charge/undo")
r = eng.compensate(eid)
t = types_of(eid)
check("undo that keeps failing is NOT reported as compensated",
      r["status"] == "compensation_failed" and "WorkflowCompensated" not in t)
check("WorkflowCompensationFailed and CompensationFailed are in the ledger",
      "WorkflowCompensationFailed" in t and "CompensationFailed" in t)
check("the failing undo was tried 3 times",
      sum(1 for u, _ in svc.calls if u == "http://svc/charge/undo") == 3)
check("the other undos still ran (ship and reserve)",
      {f["agent"] for f in r["compensations_fired"]} == {"ship", "reserve"})
check("an operator alert was raised",
      len(eng._ALERTS) == 1 and eng._ALERTS[0]["failed_agents"] == ["charge"])
check("GET /alerts shows it", client.get("/alerts").json()["alerts"][0]["execution_id"] == eid)
check("GET /execution says compensation_failed",
      client.get(f"/execution/{eid}").json()["status"] == "compensation_failed")

svc.down.clear()
calls_before = len(svc.calls)
r2 = eng.resume_rollback(eid)
check("after billing is back, resume_rollback finishes the job",
      r2["status"] == "compensated" and r2["compensated_now"] == ["charge"])
check("only the failed undo was re-sent (no repeat of ship/reserve)",
      [u for u, _ in svc.calls[calls_before:]] == ["http://svc/charge/undo"])
check("GET /execution now says compensated",
      client.get(f"/execution/{eid}").json()["status"] == "compensated")

svc = fresh()
eid = failed_run()
svc.fail_times["http://svc/charge/undo"] = 2
r = eng.compensate(eid)
charge = [f for f in r["compensations_fired"] if f["agent"] == "charge"][0]
check("a transient failure is retried and succeeds",
      r["status"] == "compensated" and charge["attempts"] == 3)
r3 = eng.compensate(eid)
check("compensating an already compensated run does nothing",
      r3["count"] == 0 and types_of(eid).count("WorkflowCompensated") == 1)

# ======================================================================
print("\n2. IDEMPOTENCY KEYS AND WRITE-AHEAD INTENT")
print("-" * 64)

svc = fresh()
eid = failed_run()
svc.fail_times["http://svc/ship/undo"] = 1
eng.compensate(eid)
ship_keys = {k for u, k in svc.calls if u == "http://svc/ship/undo"}
check("every undo call carries an Idempotency-Key", all(k for _, k in svc.calls))
check("retries reuse the same key", ship_keys == {f"{eid}:ship:undo"})
ev = get_events(eid)
order = [(e.event_type, e.agent_id) for e in ev
         if e.event_type in ("CompensationIntent", "CompensationFired")]
check("CompensationIntent is written before each CompensationFired",
      order == [("CompensationIntent", "ship"), ("CompensationFired", "ship"),
                ("CompensationIntent", "charge"), ("CompensationFired", "charge"),
                ("CompensationIntent", "reserve"), ("CompensationFired", "reserve")])

# the middleware for real services
from fastapi import FastAPI  # noqa: E402
from SRC.Application.idempotency import install_idempotency  # noqa: E402
svc_app = FastAPI()
store = install_idempotency(svc_app)
effects = {"refunds": 0}


@svc_app.post("/billing/undo")
def _undo_billing():
    effects["refunds"] += 1
    return {"action": "refund", "refunds": effects["refunds"]}


sc = TestClient(svc_app)
a = sc.post("/billing/undo", headers={"Idempotency-Key": "k1"}).json()
b = sc.post("/billing/undo", headers={"Idempotency-Key": "k1"})
c = sc.post("/billing/undo", headers={"Idempotency-Key": "k2"}).json()
check("middleware: same key twice applies the refund once",
      effects["refunds"] == 2 and b.json() == a and b.headers.get("Idempotent-Replay") == "true")
check("middleware: a new key is a new action", c["refunds"] == 2)

# ======================================================================
print("\n3. LEASES (one worker per run)")
print("-" * 64)

svc = fresh()
eid = failed_run()
eng._lease_store.acquire(eid, "other-worker", ttl_s=60)
try:
    eng.compensate(eid)
    blocked = False
except HTTPException as ex:
    blocked = ex.status_code == 409
check("a second worker cannot drive a run someone else holds",
      blocked and "CompensationIntent" not in types_of(eid))
resp = client.post(f"/resume_rollback/{eid}")
check("the API answers 409 too", resp.status_code == 409)

st = lease_service.MemoryLeaseStore()
st.acquire("x", "dead-worker", ttl_s=10, now=0)
check("an expired lease can be taken over (crashed worker never blocks forever)",
      not st.acquire("x", "w2", ttl_s=10, now=5) and st.acquire("x", "w2", ttl_s=10, now=11))

eng._lease_store.release(eid, "other-worker")
r = eng.resume_rollback(eid)
check("re-entrant lease: resume_rollback runs undos while holding it",
      r["status"] == "compensated" and eng._lease_store.holder(eid) is None)

# ======================================================================
print("\n4. GUARDRAIL STATE SURVIVES A RESTART")
print("-" * 64)


def allow_all():
    client.post("/policy", json={"policy_id": "allow_all", "version": 1, "rules": []})


svc = fresh()
allow_all()
client.post("/guardrails", json={"set_id": "dur", "mode": "enforce",
                                 "guardrails": {"budget": {"max_cost": 5000}}})
eid = create_execution("wf")
eng.register_compensations(eid, "wf", {"s1": {"undo_url": "http://svc/s1/undo"},
                                       "s2": {"undo_url": "http://svc/s2/undo"}})
r = client.post("/step", json={"execution_id": eid, "workflow_id": "wf", "agent_id": "s1", "policy_id": "allow_all",
                               "guardrail_set_id": "dur", "cost": 3000})
client.post("/event", json={"execution_id": eid, "workflow_id": "wf",
                            "event_type": "AgentCompleted", "agent_id": "s1"})
restart()
check("memory is empty after the restart", g.get_run(eid) is None and g._SETS == {})
r = client.post("/step", json={"execution_id": eid, "workflow_id": "wf", "agent_id": "s2", "policy_id": "allow_all",
                               "guardrail_set_id": "dur", "cost": 2500})
check("G-02 still blocks at 5,500 after restart (cost rebuilt from the ledger)",
      r.status_code == 403 and r.json()["guardrail"] == "G-02")
check("the rebuilt run has cost 3,000 and s1 completed",
      g.get_run(eid).cost == 3000 and g.get_run(eid).completed == ["s1"])

svc = fresh()
allow_all()
client.post("/guardrails", json={"set_id": "appr", "mode": "enforce",
                                 "guardrails": {"approval": {"steps": ["send_email"]}}})
eid = create_execution("wf")
r = client.post("/step", json={"execution_id": eid, "workflow_id": "wf", "agent_id": "send_email", "policy_id": "allow_all",
                               "guardrail_set_id": "appr", "cost": 0, "irreversible": True})
check("approval requested before the restart", r.status_code == 202)
restart()
out = eng.recover_all()
pend = client.get("/approvals").json()["pending"]
check("after restart, recovery rebuilds the run and the approval is still pending",
      eid in out["guardrail_runs_rebuilt"] and any(p["execution_id"] == eid for p in pend))
check("GET /execution says awaiting_approval",
      client.get(f"/execution/{eid}").json()["status"] == "awaiting_approval")
r = client.post(f"/approvals/{eid}/send_email", json={"approve": True, "by": "ops"})
check("approving after the restart starts the step", r.status_code == 200 and r.json()["status"] == "approved")

# guardrail halt whose undo fails -> retryable via resume_rollback
svc = fresh()
allow_all()
client.post("/guardrails", json={"set_id": "br", "mode": "enforce",
                                 "guardrails": {"blast_radius": {"max_customers": 1}}})
eid = create_execution("wf")
eng.register_compensations(eid, "wf", {"s1": {"undo_url": "http://svc/s1/undo"},
                                       "s2": {"undo_url": "http://svc/s2/undo"}})
client.post("/step", json={"execution_id": eid, "workflow_id": "wf", "agent_id": "s1", "policy_id": "allow_all",
                           "guardrail_set_id": "br", "cost": 0, "customers": ["c1"]})
client.post("/event", json={"execution_id": eid, "workflow_id": "wf",
                            "event_type": "AgentCompleted", "agent_id": "s1"})
svc.down.add("http://svc/s1/undo")
r = client.post("/step", json={"execution_id": eid, "workflow_id": "wf", "agent_id": "s2", "policy_id": "allow_all",
                               "guardrail_set_id": "br", "cost": 0, "customers": ["c2"]})
check("a guardrail halt with a failing undo reports compensation_failed",
      r.status_code == 409 and r.json()["rollback"]["status"] == "compensation_failed")
svc.down.clear()
check("a halted run can now be finished with resume_rollback",
      eng.resume_rollback(eid)["status"] == "compensated")

# ======================================================================
print("\n5. CRASH TEST: kill the coordinator 50 times mid-rollback")
print("-" * 64)

svc = fresh()
rng = random.Random(7)
AGENTS = ("reserve", "charge", "ship", "invoice")
eids, crashed, duplicates_sent = [], 0, 0
for i in range(50):
    eid = failed_run(AGENTS, wf="chaos")
    eids.append(eid)
    # die on a random undo call, either before it reaches the service or
    # after the service applied it but before we recorded it
    svc.crash_plan = (len(svc.calls) + rng.randint(1, len(AGENTS)), rng.choice(["before", "after"]))
    try:
        eng.compensate(eid)
    except Crash:
        crashed += 1
    svc.crash_plan = None
    restart()          # memory lost; ledger and downstream services keep their state

# a fresh coordinator comes up and recovers everything
eng.WORKER_ID = "fresh-worker"
out = eng.recover_all()
stuck = [e for e in eids if "WorkflowCompensated" not in types_of(e)]
over = {k: n for k, n in svc.applied.items() if n != 1}
missing = [(e, a) for e in eids for a in AGENTS if f"{e}:{a}:undo" not in svc.applied]
keys_sent = [k for _, k in svc.calls]
duplicates_sent = len(keys_sent) - len(set(keys_sent))
print(f"     crashes: {crashed}, recovered: {len(out['recovered'])}, "
      f"repeat calls after crashes (safe, same key): {duplicates_sent}")
check("all 50 runs crashed mid-rollback", crashed == 50)
check("0 runs stuck after recovery", stuck == [] and len(out["recovered"]) == 50, f"stuck={len(stuck)}")
expected_keys = {f"{e}:{a}:undo" for e in eids for a in AGENTS}
check("0 double undos (one stable key per undo, each applied once)",
      over == {} and set(svc.applied) == expected_keys, f"over={over}")
check("0 missed undos (every completed step was undone)", missing == [], f"missing={len(missing)}")
check("each run is closed exactly once",
      all(types_of(e).count("WorkflowCompensated") == 1 for e in eids))
check("a second recovery pass finds nothing to do",
      eng.recover_all()["recovered"] == [])

# ======================================================================
passed = sum(1 for _, ok, _ in RESULTS if ok)
print("-" * 64)
print(f"RESULT: {passed}/{len(RESULTS)} passed")
sys.exit(0 if passed == len(RESULTS) else 1)