# Tests/test_strategies.py
# Rollback for any agent workflow: snapshot / version restore, on-commit
# steps (emails, messages), and guardrails G-08 to G-11.
# Self-contained: the SDK talks to the real engine in-process, with an
# in-memory stand-in for Supabase. No server, no network.
#
#   py Tests/test_strategies.py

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

from a2a_mesh import (Mesh, StepBlocked, WorkflowHalted, report_meter, step)  # noqa: E402
from a2a_mesh.strategies import snapshot, version  # noqa: E402

client = TestClient(eng.app)
RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    RESULTS.append((name, bool(ok), detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {name}" + (f"   ({detail})" if detail and not ok else ""))



import threading  # noqa: E402,F811
import time  # noqa: E402

# ---- a pretend CRM / HR system / document store / mail service
CRM = {}
DOCS = {}
SENT = []
POSTED = []          # what the coordinator sent to undo URLs


class _Resp:
    def __init__(self, body): self._b = body
    def raise_for_status(self): pass
    def json(self): return self._b


def coordinator_http(url, json=None, headers=None):
    POSTED.append({"url": url, "json": json})
    if url == "http://crm/restore":                      # a durable restore endpoint
        st = (json or {}).get("state") or {}
        CRM[st["id"]] = st["stage"]
    return _Resp({"state": {"ok": True}})


def fresh():
    _ROWS.clear(); g.reset(); eng._ALERTS.clear()
    eng._lease_store = lease_service.MemoryLeaseStore()
    eng._http_post = coordinator_http
    CRM.clear(); CRM.update({"deal-7": "Negotiation", "deal-8": "Proposal"})
    DOCS.clear(); DOCS.update({"handbook": {"rev": 3, "text": "v3 text"}})
    SENT.clear(); POSTED.clear()
    client.post("/policy", json={"policy_id": "allow_all", "version": 1, "rules": []})


def types_of(eid):
    return [e.event_type for e in get_events(eid)]


def mesh(**kw):
    return Mesh(http=client, policy_id="allow_all", **kw)


class Boom(Exception):
    pass


@step(undo=snapshot(read=lambda deal: {"id": deal, "stage": CRM[deal]},
                    restore=lambda s: CRM.__setitem__(s["id"], s["stage"])), cost=0)
def move_deal(deal, stage):
    CRM[deal] = stage


@step(undo=snapshot(read=lambda deal: {"id": deal, "stage": CRM[deal]},
                    restore_url="http://crm/restore"), cost=0)
def move_deal_durable(deal, stage):
    CRM[deal] = stage


@step(undo=version(read_version=lambda doc: {"doc": doc, **DOCS[doc]},
                   restore_version=lambda v: DOCS.__setitem__(v["doc"], {"rev": v["rev"], "text": v["text"]})),
      cost=0)
def rewrite_doc(doc, text):
    DOCS[doc] = {"rev": DOCS[doc]["rev"] + 1, "text": text}


@step(on_commit=True, name="send_email")
def send_email(to, subject):
    SENT.append((to, subject))


@step(on_commit=True, name="post_slack")
def post_slack(msg, fail=False):
    if fail:
        raise RuntimeError("Slack is down")
    SENT.append(("#general", msg))


@step(undo="http://svc/x/undo", cost=0)
def fails():
    raise Boom("downstream failed")


ORDER = []


@step(undo="http://svc/y/undo", cost=0)
def plain_step():
    ORDER.append("plain")


# ======================================================================
print("\nSNAPSHOT AND VERSION RESTORE")
print("-" * 64)
fresh()
try:
    with mesh().workflow("crm") as wf:
        move_deal("deal-7", "Closed Won")
        move_deal("deal-8", "Closed Lost")
        mid = dict(CRM)
        fails()
except Boom:
    pass
check("updates happened during the run", mid == {"deal-7": "Closed Won", "deal-8": "Closed Lost"})
check("on failure, both records are restored to their earlier values",
      CRM == {"deal-7": "Negotiation", "deal-8": "Proposal"} and wf.status == "compensated")
snaps = [e.payload.get("snapshot") for e in get_events(wf.execution_id) if e.event_type == "AgentCompleted"]
check("the saved 'before' state is written to the ledger (audit trail)",
      {"id": "deal-7", "stage": "Negotiation"} in snaps)

fresh()
try:
    with mesh().workflow("docs") as wf:
        rewrite_doc("handbook", "agent's rewrite")
        fails()
except Boom:
    pass
check("version restore: the document is back to rev 3 and its old text",
      DOCS["handbook"] == {"rev": 3, "text": "v3 text"})

fresh()
calls = []


@step(undo=snapshot(read=lambda: (_ for _ in ()).throw(RuntimeError("cannot read CRM")),
                    restore=lambda s: None), cost=0)
def unsafe_update():
    calls.append("ran")


try:
    with mesh().workflow("crm") as wf:
        move_deal("deal-7", "Closed Won")
        unsafe_update()
except RuntimeError:
    pass
check("if the 'before' state cannot be read, the step does not run and the run rolls back",
      calls == [] and CRM["deal-7"] == "Negotiation" and wf.status == "compensated")

# durable restore: the SDK dies before undoing; recovery restores via the URL
fresh()
m = mesh()
real = m._post


class Crash(BaseException):
    pass


def dying(path, json=None):
    if path.startswith("/undo/"):
        raise Crash()
    return real(path, json)


m._post = dying
try:
    with m.workflow("crm") as wf:
        move_deal_durable("deal-7", "Closed Won")
        fails()
except Crash:
    pass
check("durable snapshot: the SDK crashed before restoring", CRM["deal-7"] == "Closed Won")
g.reset(); eng._lease_store = lease_service.MemoryLeaseStore()
eng.recover_all()
check("recovery restores the record through restore_url, from the state in the ledger",
      CRM["deal-7"] == "Negotiation" and types_of(wf.execution_id)[-1] == "WorkflowCompensated"
      and any(p["url"] == "http://crm/restore" for p in POSTED))

# ======================================================================
print("\nON-COMMIT STEPS (emails, messages)")
print("-" * 64)
fresh()
with mesh().workflow("notify") as wf:
    send_email("priya@example.com", "Welcome")
    sent_mid = list(SENT)
    plain_step()
check("an on-commit step is held while the run is in progress", sent_mid == [])
check("...and sent once every other step succeeded",
      SENT == [("priya@example.com", "Welcome")] and wf.status == "completed")

fresh()
try:
    with mesh().workflow("notify") as wf:
        plain_step()
        send_email("priya@example.com", "Welcome")
        fails()
except Boom:
    pass
check("a failed run never sends it", SENT == [] and wf.status == "compensated")
check("...and nothing pretends to undo an email that was never sent",
      not any(e.event_type == "CompensationFired" and e.agent_id == "send_email"
              for e in get_events(wf.execution_id)))

fresh()
try:
    with mesh().workflow("notify") as wf:
        move_deal("deal-7", "Closed Won")
        send_email("priya@example.com", "Deal won")
        post_slack("Deal won!", fail=True)
    err = None
except RuntimeError as e:
    err = e
ev = get_events(wf.execution_id)
check("if an on-commit step fails, the run is rolled back and the error reaches you",
      err is not None and CRM["deal-7"] == "Negotiation" and wf.status == "compensated")
check("...an email already sent is recorded honestly as 'cannot be taken back'",
      SENT == [("priya@example.com", "Deal won")]
      and any(e.event_type == "CompensationFired" and e.agent_id == "send_email"
              and "cannot be taken back" in (e.payload or {}).get("note", "") for e in ev))
check("on_commit needs no undo (G-01 accepts it); outside a workflow it just runs",
      send_email("x@example.com", "hi") is None and SENT[-1] == ("x@example.com", "hi"))

# ======================================================================
print("\nGUARDRAILS G-08 TO G-11")
print("-" * 64)


def gset(set_id, **rails):
    client.post("/guardrails", json={"set_id": set_id, "mode": "enforce", "guardrails": rails})


@step(undo="http://svc/llm/undo", cost=0, meters={"llm_tokens": 3000})
def draft_with_llm(real=None):
    if real:
        report_meter("llm_tokens", real)


fresh()
gset("tokens", meters={"limits": {"llm_tokens": 5000}})
try:
    with mesh(guardrails="tokens").workflow("ai") as wf:
        draft_with_llm()
        draft_with_llm()               # 6,000 estimated > 5,000: blocked before it runs
    blocked = None
except StepBlocked as e:
    blocked = e
check("G-08: a step whose token estimate breaks the budget is blocked before it runs",
      blocked is not None and blocked.response.get("guardrail") == "G-08")

fresh()
gset("tokens2", meters={"limits": {"llm_tokens": 5000}})
try:
    with mesh(guardrails="tokens2").workflow("ai") as wf:
        draft_with_llm(real=7200)      # estimated 3,000 but really used 7,200
        plain_step()
    halted = None
except WorkflowHalted as e:
    halted = e
check("G-08: real usage (report_meter) over budget halts the run and rolls it back",
      halted is not None and "llm_tokens" in str(halted) and wf.status == "compensated")


@step(undo="http://svc/jira/undo", cost=0, touches=["jira"])
def open_ticket(): pass


@step(undo="http://svc/pay/undo", cost=0, touches=["payroll"])
def change_payroll(): pass


fresh()
gset("scope", allowed_systems={"systems": ["jira", "slack"]})
try:
    with mesh(guardrails="scope").workflow("it") as wf:
        open_ticket()
        change_payroll()
    blocked = None
except StepBlocked as e:
    blocked = e
check("G-09: a step touching a system outside the allowed list is blocked",
      blocked is not None and blocked.response.get("guardrail") == "G-09" and "payroll" in str(blocked))

now = time.gmtime()
fresh()
gset("closed", time_window={"days": [(now.tm_wday + 1) % 7], "start_hour": 0, "end_hour": 24})
try:
    with mesh(guardrails="closed").workflow("it") as wf:
        open_ticket()
    blocked = None
except StepBlocked as e:
    blocked = e
check("G-10: outside the allowed days or hours, the step is blocked",
      blocked is not None and blocked.response.get("guardrail") == "G-10")
fresh()
gset("open", time_window={"days": [0, 1, 2, 3, 4, 5, 6], "start_hour": 0, "end_hour": 24})
with mesh(guardrails="open").workflow("it") as wf:
    open_ticket()
check("G-10: inside the window, it runs", wf.status == "completed")


@step(undo="http://svc/hr/undo", cost=0, data=["pii"])
def export_employee_data(): pass


fresh()
gset("pii", sensitive_data={"tags": ["pii"]})


def approve_soon():
    for _ in range(200):
        time.sleep(0.01)
        p = client.get("/approvals").json()["pending"]
        if p:
            client.post(f"/approvals/{p[0]['execution_id']}/{p[0]['step']}", json={"approve": True, "by": "dpo"})
            return


th = threading.Thread(target=approve_soon); th.start()
with mesh(guardrails="pii", wait_for_approval_s=5, poll_s=0.02).workflow("hr") as wf:
    export_employee_data()
th.join()
ev = get_events(wf.execution_id)
check("G-11: a step tagged 'pii' waits for a human OK, then runs once approved",
      wf.status == "completed" and any(e.event_type == "ApprovalRequested" for e in ev)
      and any(e.event_type == "GuardrailTripped" and (e.payload or {}).get("guardrail") == "G-11" for e in ev))

# token usage survives a restart
fresh()
gset("tokens3", meters={"limits": {"llm_tokens": 5000}})
eid = client.post("/execute", json={"workflow_id": "33333333-3333-3333-3333-333333333333"}).json()["execution_id"]
W = "33333333-3333-3333-3333-333333333333"
client.post("/compensations", json={"execution_id": eid, "workflow_id": W,
                                    "compensation_map": {"a": {"undo_url": "http://svc/a"}, "b": {"undo_url": "http://svc/b"}}})
client.post("/step", json={"execution_id": eid, "workflow_id": W, "agent_id": "a", "policy_id": "allow_all",
                           "guardrail_set_id": "tokens3", "cost": 0, "meters": {"llm_tokens": 1000}})
client.post("/event", json={"execution_id": eid, "workflow_id": W, "event_type": "AgentCompleted", "agent_id": "a",
                            "payload": {"actual_meters": {"llm_tokens": 4500}}})
g.reset()
r = client.post("/step", json={"execution_id": eid, "workflow_id": W, "agent_id": "b", "policy_id": "allow_all",
                               "guardrail_set_id": "tokens3", "cost": 0, "meters": {"llm_tokens": 1000}})
check("G-08: token usage is rebuilt from the ledger after a restart (4,500 + 1,000 > 5,000 blocked)",
      r.status_code == 403 and r.json()["guardrail"] == "G-08")

passed = sum(1 for _, ok, _ in RESULTS if ok)
print("-" * 64)
print(f"RESULT: {passed}/{len(RESULTS)} passed")
sys.exit(0 if passed == len(RESULTS) else 1)