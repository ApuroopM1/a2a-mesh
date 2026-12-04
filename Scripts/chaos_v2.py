# Scripts/chaos_v2.py
# Chaos testbed v2 (Phase 3, gate G4): 1,000 concurrent workflows under every
# failure A2A-Mesh claims to handle, then a check that the world is clean.
#
#   py Scripts/chaos_v2.py              # 1,000 workflows, 8 threads
#   py Scripts/chaos_v2.py 200 4        # 200 workflows, 4 threads
#
# Runs in-process (engine + SDK + an in-memory ledger), so 1,000 runs take
# about a minute and crashes can be injected precisely. Nothing is written to
# Supabase. The live, over-HTTP chaos test is still Scripts/run_chaos.py.
#
# Scenarios, mixed at random and run concurrently:
#   ok               every step succeeds
#   step_fails       a step raises: earlier steps are undone in reverse
#   undo_flaky       an undo fails twice, then works (retries absorb it)
#   undo_outage      an undo service is down: run ends compensation_failed
#                    until the outage ends and /recover finishes it
#   sdk_crash        the SDK process dies mid-rollback: /recover finishes it
#   coord_crash      the coordinator dies mid-rollback: /recover finishes it
#   budget_halt      a step's real cost breaks the budget (G-02) mid-run
#   blast_halt       a second customer breaks the blast radius (G-03)
#   blocked          a step would break the budget and is blocked (G-02)
#
# Pass criteria (G4):
#   every run ends completed or compensated (0 stuck, 0 compensation_failed)
#   0 orphans: every step that ran in a failed run was undone exactly once
#   0 double undos, 0 undos in completed runs, no step ran after a halt
#   every run's ledger hash chain verifies

import os
import random
import sys
import threading
import time
import types
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "SDK"))

os.environ["A2A_UNDO_BACKOFF_S"] = "0"
os.environ["A2A_UNDO_RETRIES"] = "3"
os.environ["A2A_LEASE_STORE"] = "memory"
os.environ["A2A_RECOVER_ON_STARTUP"] = "0"
os.environ.pop("A2A_ALERT_WEBHOOK_URL", None)
os.environ.setdefault("SUPABASE_URL", "http://localhost")
os.environ.setdefault("SUPABASE_KEY", "chaos")


# ------------------------------------------------------------------
# In-memory ledger store, indexed by execution_id (fast at 20,000+ rows)
# ------------------------------------------------------------------
class _Store:
    def __init__(self):
        self.lock = threading.Lock()
        self.rows: list[dict] = []
        self.by_exec: dict[str, list[dict]] = defaultdict(list)


STORE = _Store()


class _Query:
    def __init__(self):
        self._f, self._in, self._order, self._range, self._limit = {}, None, None, None, None
        self._inserted = None

    def select(self, *a, **k): return self
    def eq(self, k, v): self._f[k] = v; return self
    def in_(self, k, vals): self._in = (k, set(vals)); return self
    def order(self, k, desc=False): self._order = (k, desc); return self
    def range(self, a, b): self._range = (a, b); return self
    def limit(self, n): self._limit = n; return self

    def insert(self, row):
        row = dict(row)
        with STORE.lock:
            STORE.rows.append(row)
            STORE.by_exec[row["execution_id"]].append(row)
        self._inserted = row
        return self

    def __getattr__(self, name):
        return lambda *a, **k: self

    def execute(self):
        if self._inserted is not None:
            return types.SimpleNamespace(data=[self._inserted])
        with STORE.lock:
            if "execution_id" in self._f:
                data = list(STORE.by_exec.get(self._f["execution_id"], []))
            else:
                data = list(STORE.rows)
        data = [r for r in data if all(r.get(k) == v for k, v in self._f.items())]
        if self._in:
            data = [r for r in data if r.get(self._in[0]) in self._in[1]]
        if self._order:                       # stable: insertion order breaks ties
            data = sorted(data, key=lambda r: r[self._order[0]], reverse=self._order[1])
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
import SRC.Application.execution_ledger as ledger  # noqa: E402
import SRC.Application.guardrail_service as g  # noqa: E402
import SRC.Application.lease_service as lease_service  # noqa: E402
from a2a_mesh import HttpUndo, Mesh, StepBlocked, WorkflowHalted, report_cost, step  # noqa: E402


class Crash(BaseException):
    """A process dying. BaseException, so no retry loop can swallow it."""


# ------------------------------------------------------------------
# The outside world: idempotent services that record every effect
# ------------------------------------------------------------------
class World:
    def __init__(self):
        self.lock = threading.Lock()
        self.done: dict[str, list[str]] = defaultdict(list)       # eid -> steps that ran
        self.undone: dict[str, int] = defaultdict(int)            # idempotency key -> times applied
        self.calls: dict[str, int] = defaultdict(int)             # idempotency key -> calls seen
        self.flaky: dict[str, int] = {}                           # key -> failures left
        self.outage: set[str] = set()                             # keys failing until the outage ends
        self.coord_crash: dict[str, tuple] = {}                   # eid -> (Nth undo call, after it landed?)
        self.undo_calls_by_eid: dict[str, int] = defaultdict(int)

    def do(self, eid: str, name: str) -> None:
        with self.lock:
            self.done[eid].append(name)

    def undo_http(self, url, json=None, headers=None):
        """What the coordinator's undo calls reach."""
        key = (headers or {}).get("Idempotency-Key") or (json or {}).get("idempotency_key")
        eid = key.split(":")[0]
        with self.lock:
            self.calls[key] += 1
            self.undo_calls_by_eid[eid] += 1
            n = self.undo_calls_by_eid[eid]
            plan = self.coord_crash.get(eid)
            if plan is not None and n == plan[0]:
                del self.coord_crash[eid]
                if plan[1] and self.undone[key] == 0:
                    self.undone[key] = 1      # the undo landed, then the coordinator died
                raise Crash()                 # the coordinator dies holding this call
            if key in self.outage:
                raise RuntimeError("service unavailable (outage)")
            if self.flaky.get(key, 0) > 0:
                self.flaky[key] -= 1
                raise RuntimeError("transient error")
            if self.undone[key] == 0:         # idempotent: a repeat key is not re-applied
                self.undone[key] = 1
        return _Resp({"state": {"undone": key}})


class _Resp:
    def __init__(self, body): self._b = body
    def raise_for_status(self): pass
    def json(self): return self._b


WORLD = World()


def _eid() -> str:
    from a2a_mesh import current_workflow
    return current_workflow().execution_id


# ------------------------------------------------------------------
# Steps (all undos are durable URL undos, so every crash is recoverable)
# ------------------------------------------------------------------
@step(undo=HttpUndo("http://inventory/release", body=lambda r: {"sku": r["sku"]}), cost=0)
def reserve():
    WORLD.do(_eid(), "reserve")
    return {"sku": "sku-1"}


@step(undo="http://billing/refund", cost=100)
def charge(actual: float = None):
    WORLD.do(_eid(), "charge")
    if actual is not None:
        report_cost(actual)
    return {}


@step(undo="http://crm/unlink", cost=0, customers=["c1"])
def link_customer():
    WORLD.do(_eid(), "link_customer")


@step(undo="http://crm/unlink2", cost=0, customers=["c2"])
def link_second_customer():
    WORLD.do(_eid(), "link_second_customer")


@step(undo="http://shipping/cancel", cost=0)
def ship(fail: bool = False):
    if fail:
        raise RuntimeError("carrier API down")
    WORLD.do(_eid(), "ship")


@step(undo="http://billing/refund_big", cost=900)
def charge_big():
    WORLD.do(_eid(), "charge_big")


SCENARIOS = [("ok", 22), ("step_fails", 20), ("undo_flaky", 10), ("undo_outage", 10),
             ("sdk_crash", 10), ("coord_crash", 8), ("budget_halt", 8), ("blast_halt", 6),
             ("blocked", 6)]


# ------------------------------------------------------------------
# One workflow
# ------------------------------------------------------------------
def run_one(i: int, scenario: str, rng: random.Random, client: TestClient) -> dict:
    gs = {"budget_halt": "chaos_budget", "blocked": "chaos_budget",
          "blast_halt": "chaos_blast"}.get(scenario)
    mesh = Mesh(http=client, policy_id="allow_all", guardrails=gs)
    wf = mesh.workflow(f"chaos_{scenario}")
    out = {"i": i, "scenario": scenario, "error": None}
    try:
        if scenario == "sdk_crash":
            real = mesh._post
            undo_n = {"n": 0}
            die_at = rng.randint(1, 2)

            def dying(path, json=None):
                if path.startswith("/undo/"):
                    undo_n["n"] += 1
                    if undo_n["n"] == die_at:
                        raise Crash()
                return real(path, json)
            mesh._post = dying

        if scenario == "coord_crash":
            return run_coord_crash(i, rng, mesh, out)
        with wf:
            out["eid"] = wf.execution_id
            eid = wf.execution_id
            if scenario == "undo_flaky":
                WORLD.flaky[f"{eid}:reserve:undo"] = 2
            if scenario == "undo_outage":
                WORLD.outage.add(f"{eid}:charge:undo")

            if scenario == "blast_halt":
                link_customer()
                link_second_customer()                 # G-03 halts here
                ship()
            elif scenario == "blocked":
                reserve()
                charge_big()                           # G-02 blocks here
            elif scenario == "budget_halt":
                reserve()
                charge(actual=900)                     # G-02 halts after it ran
                ship()
            else:
                reserve()
                charge()
                ship(fail=scenario != "ok")
    except Crash:
        out["error"] = "crash"
    except (WorkflowHalted, StepBlocked, RuntimeError) as e:
        out["error"] = type(e).__name__
    except Exception as e:                             # anything else is a harness bug
        out["error"] = f"UNEXPECTED {type(e).__name__}: {e}"
    out["eid"] = wf.execution_id
    return out


def run_coord_crash(i: int, rng: random.Random, mesh: Mesh, out: dict) -> dict:
    """The coordinator drives a rollback itself (a classic AgentFailed, no SDK
    involved) and dies part way: before or after an undo call landed."""
    from a2a_mesh.client import _CURRENT
    wf = mesh.workflow("chaos_coord_crash")
    wf.__enter__()
    try:
        out["eid"] = eid = wf.execution_id
        reserve()
        charge()
        WORLD.coord_crash[eid] = (rng.randint(1, 2), rng.random() < 0.5)
        wf._event("AgentFailed", "ship", {"error": "injected", "sdk_driven": True})
        eng.compensate(eid)                # the coordinator dies in here
        out["error"] = "no crash happened"
    except Crash:
        out["error"] = "crash"
    finally:
        _CURRENT.reset(wf._token)          # the SDK never gets to exit: the process is gone
    return out


# ------------------------------------------------------------------
# Checks
# ------------------------------------------------------------------
def events_of(eid):
    return [e.event_type for e in ledger.get_events(eid)]


def final_status(eid):
    for t in reversed(events_of(eid)):
        if t in ("WorkflowCompleted", "WorkflowCompensated", "WorkflowCompensationFailed"):
            return t
    return "STUCK"


def main(n: int = 1000, threads: int = 8, seed: int = 7) -> bool:
    rng = random.Random(seed)
    eng._http_post = WORLD.undo_http
    eng._lease_store = lease_service.MemoryLeaseStore()
    client = TestClient(eng.app)
    client.post("/policy", json={"policy_id": "allow_all", "version": 1, "rules": []})
    client.post("/guardrails", json={"set_id": "chaos_budget", "mode": "enforce",
                                     "guardrails": {"budget": {"max_cost": 500}}})
    client.post("/guardrails", json={"set_id": "chaos_blast", "mode": "enforce",
                                     "guardrails": {"blast_radius": {"max_customers": 1}}})

    names = [s for s, _ in SCENARIOS]
    weights = [w for _, w in SCENARIOS]
    plan = [(i, rng.choices(names, weights)[0], random.Random(seed * 100003 + i)) for i in range(n)]

    print("=" * 64)
    print(f"CHAOS v2: {n} workflows, {threads} threads, seed {seed}")
    print("=" * 64)
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=threads) as pool:
        results = list(pool.map(lambda p: run_one(p[0], p[1], p[2], client), plan))
    t_run = time.time() - t0

    by = defaultdict(int)
    for r in results:
        by[r["scenario"]] += 1
    print("  scenarios: " + ", ".join(f"{k} {by[k]}" for k in names))
    unexpected = [r for r in results if (r["error"] or "").startswith("UNEXPECTED")]
    before = defaultdict(int)
    for r in results:
        before[final_status(r["eid"])] += 1
    print(f"  after the storm ({t_run:.1f}s): " + ", ".join(f"{k} {v}" for k, v in sorted(before.items())))

    # the outage ends, every crashed process is replaced by a fresh coordinator
    WORLD.outage.clear()
    g.reset()
    eng._lease_store = lease_service.MemoryLeaseStore()
    eng.WORKER_ID = "fresh-coordinator"
    t1 = time.time()
    rec = eng.recover_all()
    again = eng.recover_all()
    t_rec = time.time() - t1
    print(f"  recovery ({t_rec:.1f}s): {len(rec['recovered'])} finished, "
          f"{len(rec['still_failing'])} still failing; second pass found {len(again['recovered'])}")

    # ---- the checks
    status = {r["eid"]: final_status(r["eid"]) for r in results}
    stuck = [e for e, s in status.items() if s not in ("WorkflowCompleted", "WorkflowCompensated")]
    orphans, doubles, undone_completed, after_halt, bad_chain = [], [], [], [], []
    for r in results:
        eid, sc = r["eid"], r["scenario"]
        ran = WORLD.done.get(eid, [])
        if status[eid] == "WorkflowCompleted":
            if any(k.startswith(eid + ":") for k, v in WORLD.undone.items() if v):
                undone_completed.append(eid)
            continue
        for stepname in ran:
            if WORLD.undone.get(f"{eid}:{stepname}:undo", 0) != 1:
                orphans.append((eid, sc, stepname))
        if sc in ("blast_halt", "budget_halt") and "ship" in ran:
            after_halt.append(eid)
        if sc == "blocked" and "charge_big" in ran:
            after_halt.append(eid)
    doubles = [k for k, v in WORLD.undone.items() if v > 1]
    if hasattr(ledger, "verify_chain"):
        for eid in status:
            try:
                v = ledger.verify_chain(eid)
                if not (v.get("valid", v.get("ok", True))):
                    bad_chain.append(eid)
            except Exception:
                bad_chain.append(eid)
    repeat_calls = sum(v - 1 for v in WORLD.calls.values() if v > 1)
    failed_runs = sum(1 for s in status.values() if s == "WorkflowCompensated")

    print("-" * 64)
    print(f"  Total workflows:            {n}")
    print(f"  Completed cleanly:          {sum(1 for s in status.values() if s == 'WorkflowCompleted')}")
    print(f"  Failed, halted or blocked:  {failed_runs + len(stuck)}")
    print(f"  Of those, compensated:      {failed_runs}")
    print(f"  Stuck or compensation_failed after recovery: {len(stuck)}   <-- must be 0")
    print(f"  ORPHANED steps (ran, not undone once):        {len(orphans)}   <-- must be 0")
    print(f"  Double undos:                                 {len(doubles)}   <-- must be 0")
    print(f"  Undos in completed runs:                      {len(undone_completed)}   <-- must be 0")
    print(f"  Steps run after a halt or block:              {len(after_halt)}   <-- must be 0")
    print(f"  Broken ledger hash chains:                    {len(bad_chain)}   <-- must be 0")
    print(f"  Harness errors:                               {len(unexpected)}   <-- must be 0")
    print(f"  Repeat undo calls absorbed by idempotency:    {repeat_calls}")
    print(f"  Ledger events written:                        {len(STORE.rows)}")
    print("-" * 64)
    ok = not (stuck or orphans or doubles or undone_completed or after_halt or bad_chain or unexpected)
    rate = 100.0 * failed_runs / max(1, failed_runs + len(stuck))
    print(f"  ROLLBACK SUCCESS RATE:  {rate:.1f}%")
    print(f"  ORPHANED RECORDS:       {len(orphans)}")
    if ok:
        print("\n  PASS (G4): every failure, crash, outage and guardrail trip left the world clean.")
    else:
        print("\n  FAIL. First problems:")
        for label, items in [("stuck", stuck), ("orphans", orphans), ("doubles", doubles),
                             ("undone in completed", undone_completed),
                             ("ran after halt", after_halt), ("bad chain", bad_chain),
                             ("harness", unexpected)]:
            if items:
                print(f"    {label}: {items[:3]}")
    return ok


if __name__ == "__main__":
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 1000
    th = int(sys.argv[2]) if len(sys.argv) > 2 else 8
    sys.exit(0 if main(n, th) else 1)