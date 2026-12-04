# Tests/test_guardrails.py
# Acceptance tests for workflow guardrails G-01 to G-07 (Guardrails spec tab).
# Self-contained: no server, no Supabase, no network.
#
#   py Tests/test_guardrails.py
#
# Part A tests the guardrail logic directly.
# Part B drives the real engine endpoints (/step, /event, /approvals) with an
# in-memory stand-in for Supabase, so the full flow incl. rollback is checked.

import os
import sys
import types

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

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

    def __getattr__(self, name):          # any other chained call (range, neq, ...)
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
os.environ.setdefault("SUPABASE_URL", "http://localhost")
os.environ.setdefault("SUPABASE_KEY", "test")

import SRC.Application.guardrail_service as g  # noqa: E402

RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    RESULTS.append((name, bool(ok), detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {name}" + (f"   ({detail})" if detail and not ok else ""))


def gset(**guardrails_kwargs) -> g.GuardrailSet:
    mode = guardrails_kwargs.pop("mode", g.Mode.enforce)
    fail_mode = guardrails_kwargs.pop("fail_mode", g.FailMode.closed)
    gs = g.GuardrailSet(set_id=f"set{len(g._SETS) + 1}", version=1, mode=mode,
                        fail_mode=fail_mode, guardrails=g.Guardrails(**guardrails_kwargs))
    return g.publish_set(gs)


def new_run(gs: g.GuardrailSet, eid: str, now: float = 0.0) -> g.RunState:
    return g.attach(eid, gs.set_id, now=now)


def run_step(run, gs, spec, now=0.0, actual=None):
    """start + complete a step that passed."""
    g.start_step(run, spec, now=now)
    return g.complete_step(run, gs, spec.step, actual_cost=actual, now=now)


# ======================================================================
print("\nPART A: guardrail logic (acceptance table)")
print("-" * 64)
g.reset()

# G-01 at registration
gs = gset()
trips = g.check_registration(gs, [g.StepSpec(step="reserve", has_undo=True),
                                  g.StepSpec(step="charge", has_undo=False)])
check("G-01 registration: step without undo is refused",
      len(trips) == 1 and trips[0].guardrail == "G-01")
trips = g.check_registration(gs, [g.StepSpec(step="email", has_undo=False, irreversible=True)])
check("G-01 registration: irreversible step with no approval gate is refused", len(trips) == 1)
gs_appr = gset(approval=g.ApprovalCfg(steps=["email"]))
trips = g.check_registration(gs_appr, [g.StepSpec(step="email", has_undo=False, irreversible=True)])
check("G-01 registration: irreversible step behind an approval gate is accepted", trips == [])

# G-01 before a step
run = new_run(gs, "e-g01")
v = g.evaluate_step(run, gs, g.StepSpec(step="charge", has_undo=False))
check("G-01 pre-step: step without undo is blocked", v.outcome == "block")

# G-02 budget, projected (block)
gs = gset(budget=g.BudgetCfg(max_cost=5000))
run = new_run(gs, "e-g02")
run_step(run, gs, g.StepSpec(step="s1", cost=3000))
v = g.evaluate_step(run, gs, g.StepSpec(step="s2", cost=2500))
check("G-02 budget: step 2 blocked at 5,500 against 5,000",
      v.outcome == "block" and v.primary.actual == 5500 and run.completed == ["s1"])

# G-02 budget, mid-run (halt)
run = new_run(gs, "e-g02-mid")
run_step(run, gs, g.StepSpec(step="s1", cost=3000))
v_pre = g.evaluate_step(run, gs, g.StepSpec(step="s2", cost=1000))
v_post = run_step(run, gs, g.StepSpec(step="s2", cost=1000), actual=6000)
check("G-02 mid-run: actual cost 6,000 halts the run",
      v_pre.outcome == "pass" and v_post.outcome == "halt" and v_post.primary.guardrail == "G-02")

# G-03 blast radius
gs = gset(blast_radius=g.BlastCfg(max_customers=1))
run = new_run(gs, "e-g03")
run_step(run, gs, g.StepSpec(step="s1", customers=["c1"]))
v = g.evaluate_step(run, gs, g.StepSpec(step="s2", customers=["c2"]))
check("G-03 blast radius: second customer halts the run",
      v.outcome == "halt" and v.primary.guardrail == "G-03")

# G-04 approval: approve, deny, timeout
gs = gset(approval=g.ApprovalCfg(steps=["send_email"], timeout_minutes=30))
email = g.StepSpec(step="send_email", has_undo=False, irreversible=True)
run = new_run(gs, "e-g04a")
v = g.evaluate_step(run, gs, email)
g.request_approval(run, gs, email, "needs approval", now=0)
outcome, _ = g.decide(run, "send_email", approve=True, now=60)
v2 = g.evaluate_step(run, gs, email, now=61)
check("G-04 approve: step pauses, then runs after approval",
      v.outcome == "pause" and outcome == "approved" and v2.outcome == "pass")
run = new_run(gs, "e-g04d")
g.request_approval(run, gs, email, "needs approval", now=0)
outcome, _ = g.decide(run, "send_email", approve=False, now=60)
check("G-04 deny: decision is denied", outcome == "denied")
run = new_run(gs, "e-g04t")
g.request_approval(run, gs, email, "needs approval", now=0)
outcome, _ = g.decide(run, "send_email", approve=True, now=31 * 60)
check("G-04 timeout: approval after 30 minutes counts as expired", outcome == "expired")
gs_cost = gset(approval=g.ApprovalCfg(min_cost=1000))
run = new_run(gs_cost, "e-g04c")
v = g.evaluate_step(run, gs_cost, g.StepSpec(step="wire", cost=2500))
check("G-04 cost threshold: step at or above min_cost pauses", v.outcome == "pause")

# G-05 step order
gs = gset(step_order=g.StepOrderCfg(rules=[g.OrderRule(step="charge", requires=["reserve"])]))
run = new_run(gs, "e-g05")
v1 = g.evaluate_step(run, gs, g.StepSpec(step="charge", cost=10))
run_step(run, gs, g.StepSpec(step="reserve"))
v2 = g.evaluate_step(run, gs, g.StepSpec(step="charge", cost=10))
check("G-05 step order: charge blocked before reserve, allowed after",
      v1.outcome == "block" and v2.outcome == "pass")

# G-06 runaway loop
gs = gset(runaway=g.RunawayCfg(max_repeats_per_step=3, max_steps=20))
run = new_run(gs, "e-g06")
for _ in range(3):
    run_step(run, gs, g.StepSpec(step="retry_call"))
v = g.evaluate_step(run, gs, g.StepSpec(step="retry_call"))
check("G-06 runaway: 4th repeat of a step halts the run",
      v.outcome == "halt" and v.primary.guardrail == "G-06")

# G-07 time budget
gs = gset(time_budget=g.TimeCfg(max_seconds=600))
run = new_run(gs, "e-g07", now=0)
v1 = g.evaluate_step(run, gs, g.StepSpec(step="s1"), now=599)
v2 = g.evaluate_step(run, gs, g.StepSpec(step="s1"), now=601)
check("G-07 time budget: run past 600 seconds halts",
      v1.outcome == "pass" and v2.outcome == "halt")

# Shadow mode
gs = gset(budget=g.BudgetCfg(max_cost=100), mode=g.Mode.shadow)
run = new_run(gs, "e-shadow")
v = g.evaluate_step(run, gs, g.StepSpec(step="s1", cost=500))
check("Shadow mode: trip recorded as warning, step still allowed",
      v.outcome == "pass" and v.warnings and v.warnings[0].guardrail == "G-02")

# Fail-closed and fail-open
gs = gset(budget=g.BudgetCfg(max_cost=100))
run = new_run(gs, "e-fc")
v = g.evaluate_step(run, gs, g.StepSpec(step="s1", cost=None))
check("Fail-closed: step with no declared cost is blocked", v.outcome == "block")
gs = gset(budget=g.BudgetCfg(max_cost=100), fail_mode=g.FailMode.open)
run = new_run(gs, "e-fo")
v = g.evaluate_step(run, gs, g.StepSpec(step="s1", cost=None))
check("Fail-open: unevaluable budget is skipped with a warning",
      v.outcome == "pass" and len(v.warnings) == 1)

# Versioning
try:
    g.publish_set(g.GuardrailSet(set_id="set1", version=1))
    check("Versioning: duplicate version refused", False, "no error raised")
except Exception:
    check("Versioning: duplicate version refused", True)

# Shadow-eval
g.reset()
loose = gset()
run = new_run(loose, "hist-1")
run_step(run, loose, g.StepSpec(step="s1", cost=3000))
run_step(run, loose, g.StepSpec(step="s2", cost=3000))
run = new_run(loose, "hist-2")
run_step(run, loose, g.StepSpec(step="s1", cost=100))
proposed = g.GuardrailSet(set_id="strict", version=1,
                          guardrails=g.Guardrails(budget=g.BudgetCfg(max_cost=5000)))
r = g.shadow_eval(proposed)
check("Shadow-eval: proposed budget would have stopped 1 of 2 past runs",
      r["runs_evaluated"] == 2 and r["runs_affected"] == 1 and r["by_guardrail"] == {"G-02": 1})


# ======================================================================
print("\nPART B: end to end through the engine (/step, /event, /approvals)")
print("-" * 64)
g.reset()
from fastapi.testclient import TestClient  # noqa: E402
try:
    import SRC.Application.execution_engine as engine  # noqa: E402
except Exception as exc:  # report clearly instead of a long traceback
    print(f"  FAIL  could not import execution_engine: {type(exc).__name__}: {exc}")
    sys.exit(1)

client = TestClient(engine.app)

client.post("/policy", json={"policy_id": "allow_all", "version": 1, "rules": []})
resp = client.post("/guardrails", json={
    "set_id": "checkout_guardrails", "version": 1, "mode": "enforce",
    "guardrails": {
        "budget": {"max_cost": 5000},
        "blast_radius": {"max_customers": 1},
        "approval": {"steps": ["send_email"], "approvers": ["ops-oncall"], "timeout_minutes": 30},
        "step_order": {"rules": [{"step": "charge", "requires": ["reserve"]}]},
    }})
check("Publish guardrail set via POST /guardrails", resp.status_code == 200, resp.text)


def new_execution() -> tuple[str, str]:
    wf = client.post("/workflow", json={"name": "order_checkout"}).json()
    ex = client.post("/execute", json={"workflow_id": wf["workflow_id"]}).json()
    eid, wid = ex["execution_id"], ex["workflow_id"]
    client.post("/compensations", json={"execution_id": eid, "workflow_id": wid,
                                        "compensation_map": {"reserve": "releaseInventory",
                                                             "charge": "refundCard"}})
    return eid, wid


def step(eid, wid, agent, **kw):
    body = {"execution_id": eid, "workflow_id": wid, "agent_id": agent,
            "policy_id": "allow_all", "guardrail_set_id": "checkout_guardrails",
            "customers": ["c1"]}
    body.update(kw)
    return client.post("/step", json=body)


def complete(eid, wid, agent, actual_cost=None):
    payload = {} if actual_cost is None else {"actual_cost": actual_cost}
    return client.post("/event", json={"execution_id": eid, "workflow_id": wid,
                                       "event_type": "AgentCompleted", "agent_id": agent,
                                       "payload": payload})


def timeline(eid):
    return [e["event"] + (f":{e['agent']}" if e["agent"] else "")
            for e in client.get(f"/timeline/{eid}").json()["timeline"]]


# Run 1: order rule, then approval denied -> rollback
eid, wid = new_execution()
r = step(eid, wid, "charge", cost=3000)
check("E2E G-05: charge before reserve returns 403 blocked",
      r.status_code == 403 and r.json()["guardrail"] == "G-05", r.text)
check("E2E: /step on a normal step returns 200", step(eid, wid, "reserve", cost=0).status_code == 200)
complete(eid, wid, "reserve")
check("E2E: charge after reserve returns 200", step(eid, wid, "charge", cost=3000).status_code == 200)
complete(eid, wid, "charge", actual_cost=3000)
r = step(eid, wid, "send_email", irreversible=True, cost=0)
check("E2E G-04: irreversible email returns 202 awaiting approval",
      r.status_code == 202 and r.json()["status"] == "awaiting_approval", r.text)
pending = client.get("/approvals").json()["pending"]
check("E2E: GET /approvals lists the pending step",
      any(p["execution_id"] == eid and p["step"] == "send_email" for p in pending))
r = client.post(f"/approvals/{eid}/send_email", json={"approve": False, "by": "ops-oncall"})
tl = timeline(eid)
fired = [x for x in tl if x.startswith("CompensationFired")]
check("E2E deny: run halts and rolls back charge, then reserve",
      r.json()["status"] == "rolled_back" and "WorkflowHalted:send_email" in tl
      and fired == ["CompensationFired:charge", "CompensationFired:reserve"], str(tl))
status = client.get(f"/execution/{eid}").json()["status"]
check("E2E deny: execution ends compensated", status == "compensated", status)

# Run 2: actual cost breaks the budget mid-run -> halt + rollback
eid, wid = new_execution()
step(eid, wid, "reserve", cost=0)
complete(eid, wid, "reserve")
step(eid, wid, "charge", cost=1000)
r = complete(eid, wid, "charge", actual_cost=6000).json()
tl = timeline(eid)
check("E2E G-02 mid-run: actual cost 6,000 halts and rolls back",
      "guardrail_halt" in r and r["guardrail_halt"]["guardrail"] == "G-02"
      and "WorkflowCompensated" in tl, str(tl))
r = step(eid, wid, "send_email", irreversible=True, cost=0)
check("E2E: halted run refuses further steps", r.status_code == 403, r.text)

# Run 3: blast radius pre-step -> halt + rollback
eid, wid = new_execution()
step(eid, wid, "reserve", cost=0, customers=["c1"])
complete(eid, wid, "reserve")
r = step(eid, wid, "charge", cost=100, customers=["c2"])
check("E2E G-03: second customer returns 409 halted with rollback",
      r.status_code == 409 and r.json()["guardrail"] == "G-03"
      and r.json()["rollback"]["status"] == "compensated", r.text)

# Run 4: approval granted -> step starts
eid, wid = new_execution()
step(eid, wid, "reserve", cost=0)
complete(eid, wid, "reserve")
step(eid, wid, "charge", cost=100)
complete(eid, wid, "charge")
step(eid, wid, "send_email", irreversible=True, cost=0)
r = client.post(f"/approvals/{eid}/send_email", json={"approve": True, "by": "ops-oncall"})
tl = timeline(eid)
check("E2E approve: email starts after approval",
      r.status_code == 200 and tl[-1] == "AgentStarted:send_email", str(tl))
counters = client.get(f"/guardrails/runs/{eid}").json()
check("E2E: GET /guardrails/runs shows live counters",
      counters["cost"] == 100 and counters["customers"] == ["c1"], str(counters))

# Backward compatibility: steps without guardrails behave as before
eid, wid = new_execution()
r = client.post("/step", json={"execution_id": eid, "workflow_id": wid,
                               "agent_id": "reserve", "policy_id": "allow_all"})
check("Backward compatible: /step without guardrail_set_id still works", r.status_code == 200)

# G-01 at registration through the API
r = client.post("/guardrails/checkout_guardrails/check-registration",
                json={"steps": [{"step": "reserve"}, {"step": "charge", "has_undo": False}]})
check("E2E G-01: registration check refuses a step without undo",
      r.json()["ok"] is False and r.json()["trips"][0]["guardrail"] == "G-01", r.text)

# ======================================================================
passed = sum(1 for _, ok, _ in RESULTS if ok)
print("-" * 64)
print(f"\n  {passed}/{len(RESULTS)} guardrail tests passed\n")
sys.exit(0 if passed == len(RESULTS) else 1)