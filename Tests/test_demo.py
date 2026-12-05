# Tests/test_demo.py
# Acceptance tests for the public live demo (/demo, /demo/runs).
# Self-contained: the SDK talks to the real engine in-process, with an
# in-memory stand-in for Supabase. No server, no network.
#
#   py Tests/test_demo.py

import os
import sys
import threading
import time
import types

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "SDK"))

os.environ["A2A_UNDO_BACKOFF_S"] = "0"
os.environ["A2A_DEMO_STEP_PAUSE_S"] = "0"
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
import SRC.Application.demo_service as demo  # noqa: E402

client = TestClient(eng.app)
RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    RESULTS.append((name, bool(ok), detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {name}" + (f"   ({detail})" if detail and not ok else ""))



import time  # noqa: E402

_ROWS.clear()
g.reset()
eng._lease_store = lease_service.MemoryLeaseStore()
auth.configure(True, {"key-pilot": ("pilot", "admin")})     # auth ON, like the cloud
demo.make_http = lambda: TestClient(eng.app)                # the demo calls the engine in-process
demo.RUNS_PER_VISITOR = 50


def run(scenario, decide=None):
    r = client.post("/demo/runs", json={"scenario": scenario})
    assert r.status_code == 200, r.text
    rid = r.json()["run_id"]
    for _ in range(300):
        d = client.get(f"/demo/runs/{rid}").json()
        if d["status"] == "awaiting_approval" and decide is not None:
            client.post(f"/demo/runs/{rid}/decision", json={"approve": decide})
            decide = None
        if d["status"] in ("completed", "rolled_back", "error", "failed", "compensation_failed"):
            return d
        time.sleep(0.05)
    return d


states = lambda d: [s["state"] for s in d["steps"]]
left = lambda d: {k: v for k, v in d["world"].items() if v}

print("\nDEMO: page and access")
print("-" * 64)
page = client.get("/demo")
check("/demo serves the landing page without an API key (auth is on)",
      page.status_code == 200 and "Break an agent workflow" in page.text and "Employee onboarding" in page.text)
check("the demo API is open too", client.post("/demo/runs", json={"scenario": "nope"}).status_code == 422)
check("the rest of the engine still needs a key", client.get("/approvals").status_code == 401)
check("the internal demo key never appears in the page", "a2a_demo_" not in page.text)

print("\nDEMO: scenarios")
print("-" * 64)
d = run("trip")
check("Book a trip: all four steps done, world has the booking",
      d["status"] == "completed" and states(d) == ["done"] * 4 and len(left(d)) == 4, str(d["status"]))
d = run("declined")
check("Card declined: hotel and flight undone, nothing left in the world",
      d["status"] == "rolled_back" and states(d) == ["undone", "undone", "failed", "pending"]
      and left(d) == {})
d = run("budget")
check("Over budget: payment blocked before it ran (G-02), the rest undone",
      d["status"] == "rolled_back" and states(d)[2] == "blocked" and left(d) == {}
      and any("G-02" in l["text"] for l in d["ledger"]))
d = run("crash")
check("Crash during the undo: recovery finishes it, nothing left behind",
      d["status"] == "rolled_back" and states(d)[:2] == ["undone", "undone"] and left(d) == {}
      and any("Recovery read the ledger" in n["text"] for n in d["notes"]))
d = run("approval", True)
check("Needs a human OK, allowed: the email is sent and the run completes",
      d["status"] == "completed" and states(d)[3] == "done" and "emails" in left(d))
d = run("approval", False)
check("Needs a human OK, refused: email never sent, everything else undone",
      d["status"] == "rolled_back" and states(d) == ["undone", "undone", "undone", "refused"]
      and left(d) == {})
check("the ledger lines carry hash fragments", all(l["hash"] for l in d["ledger"]))

print("\nDEMO: employee onboarding (no money: snapshot restore and an on-commit email)")
print("-" * 64)
d = run("onboard")
check("Onboard Priya: all four steps done, roster updated, welcome email sent last",
      d["status"] == "completed" and states(d) == ["done"] * 4
      and d["world"]["roster"] == ["Platform team: 8 members, incl. Priya"]
      and d["world"]["emails"] == ["Welcome email to Priya"]
      and [l["text"] for l in d["ledger"]][-2] == "send_welcome finished")
d = run("slack_down")
check("Slack invite fails: roster restored from its snapshot, HR record deleted",
      d["status"] == "rolled_back" and d["world"]["roster"] == ["Platform team: 7 members"]
      and d["world"]["hr"] == [] and states(d)[:3] == ["undone", "undone", "failed"])
check("...and the welcome email was never sent",
      d["world"]["emails"] == [] and states(d)[3] == "not_sent"
      and any("restored the earlier value" in l["text"] for l in d["ledger"]))

print("\nDEMO: isolation and limits")
print("-" * 64)
eid = d["execution_id"]
check("demo runs belong to the 'demo' tenant", eng._tenant_of(eid) == "demo")
check("another tenant cannot see a demo run",
      client.get(f"/execution/{eid}", headers={"Authorization": "Bearer key-pilot"}).status_code == 404
      and all(r["execution_id"] != eid for r in
              client.get("/api/dashboard", headers={"Authorization": "Bearer key-pilot"}).json()["runs"]))
demo.RUNS_PER_VISITOR = 0
r = client.post("/demo/runs", json={"scenario": "trip"})
check("rate limit: a visitor over the limit gets a plain 429 message",
      r.status_code == 429 and "10 minutes" in r.json()["detail"])
demo.RUNS_PER_VISITOR = 50
check("an expired or unknown run gives a clear 404",
      client.get("/demo/runs/nope").status_code == 404
      and "Start a new one" in client.get("/demo/runs/nope").json()["detail"])

auth.configure(False)
passed = sum(1 for _, ok, _ in RESULTS if ok)
print("-" * 64)
print(f"RESULT: {passed}/{len(RESULTS)} passed")
sys.exit(0 if passed == len(RESULTS) else 1)