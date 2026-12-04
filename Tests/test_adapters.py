# Tests/test_adapters.py
# Phase 2 acceptance tests: HTTP / Stripe / SQL adapters, the LangGraph
# integration, and the quickstart.
# Self-contained: the SDK talks to the real engine in-process, with an
# in-memory stand-in for Supabase. No server, no network.
#
#   py Tests/test_adapters.py
#
# The LangGraph tests run only if langgraph is installed (py -m pip install langgraph).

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

import httpx  # noqa: E402
import sqlite3  # noqa: E402

from a2a_mesh import HttpUndo, Mesh, StepBlocked, WorkflowHalted, report_cost, step  # noqa: E402
from a2a_mesh.adapters import http_step, sql_undo, stripe_refund  # noqa: E402

client = TestClient(eng.app)
RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    RESULTS.append((name, bool(ok), detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {name}" + (f"   ({detail})" if detail and not ok else ""))



# ---- what the coordinator sends to undo URLs
SENT: list[dict] = []
DOWN: set[str] = set()


class _Resp:
    def __init__(self, body): self._b = body
    def raise_for_status(self): pass
    def json(self): return self._b


def coordinator_http(url, json=None, headers=None):
    if url in DOWN:
        raise RuntimeError(f"{url} down")
    SENT.append({"url": url, "json": json, "key": (headers or {}).get("Idempotency-Key")})
    return _Resp({"state": {"ok": True}})


def fresh():
    _ROWS.clear()
    g.reset()
    SENT.clear()
    DOWN.clear()
    eng._ALERTS.clear()
    eng._lease_store = lease_service.MemoryLeaseStore()
    eng._http_post = coordinator_http
    client.post("/policy", json={"policy_id": "allow_all", "version": 1, "rules": []})


def types_of(eid):
    return [e.event_type for e in get_events(eid)]


def mesh(**kw) -> Mesh:
    return Mesh(http=client, policy_id="allow_all", **kw)


class Boom(Exception):
    pass


@step(undo="http://svc/fail/undo", cost=0)
def fail_step():
    raise Boom("downstream failed")


# ======================================================================
print("\nADAPTER: generic HTTP")
print("-" * 64)

DO_CALLS: list[dict] = []


def hotel_api(request: httpx.Request) -> httpx.Response:
    import json as _j
    DO_CALLS.append({"url": str(request.url), "key": request.headers.get("Idempotency-Key"),
                     "body": _j.loads(request.content or b"{}")})
    return httpx.Response(200, json={"id": "bk_77", "status": "booked"})


hotel_http = httpx.Client(transport=httpx.MockTransport(hotel_api))
book_hotel = http_step("book_hotel", "https://hotels.test/book",
                       undo_url="https://hotels.test/cancel",
                       undo_body=lambda r: {"booking_id": r["id"]}, cost=0, client=hotel_http)

fresh()
try:
    with mesh().workflow("trip") as wf:
        res = book_hotel({"city": "Goa"})
        fail_step()
except Boom:
    pass
check("http_step calls the service and returns its JSON",
      res == {"id": "bk_77", "status": "booked"} and DO_CALLS[-1]["body"] == {"city": "Goa"})
check("the do-call carries an Idempotency-Key",
      DO_CALLS[-1]["key"] == f"{wf.execution_id}:book_hotel:do")
undo_calls = [c for c in SENT if c["url"] == "https://hotels.test/cancel"]
check("on rollback the coordinator calls the undo URL with details from the result",
      len(undo_calls) == 1 and undo_calls[0]["json"]["booking_id"] == "bk_77"
      and undo_calls[0]["key"] == f"{wf.execution_id}:book_hotel:undo")
check("the run ends compensated", wf.status == "compensated")

# durable: the SDK dies before rolling back; /recover still sends the details
fresh()
m = mesh()
real_post = m._post


class Crash(BaseException):
    pass


def dies_on_undo(path, json=None):
    if path.startswith("/undo/"):
        raise Crash()
    return real_post(path, json)


m._post = dies_on_undo
try:
    with m.workflow("trip") as wf:
        book_hotel({"city": "Goa"})
        fail_step()
except Crash:
    pass
check("SDK died before any undo ran", not [c for c in SENT if "cancel" in c["url"]])
g.reset()
eng._lease_store = lease_service.MemoryLeaseStore()
eng.recover_all()
undo_calls = [c for c in SENT if c["url"] == "https://hotels.test/cancel"]
check("HttpUndo is durable: /recover cancels booking bk_77 from the ledger",
      len(undo_calls) == 1 and undo_calls[0]["json"]["booking_id"] == "bk_77"
      and types_of(wf.execution_id)[-1] == "WorkflowCompensated")

# ======================================================================
print("\nADAPTER: Stripe refund")
print("-" * 64)

STRIPE: list[dict] = []
STRIPE_FAIL = {"on": False}


def stripe_api(request: httpx.Request) -> httpx.Response:
    from urllib.parse import parse_qs
    form = {k: v[0] for k, v in parse_qs(request.content.decode()).items()}
    STRIPE.append({"path": request.url.path, "form": form,
                   "auth": request.headers.get("Authorization"),
                   "key": request.headers.get("Idempotency-Key")})
    if STRIPE_FAIL["on"]:
        return httpx.Response(402, json={"error": {"message": "charge already refunded"}})
    return httpx.Response(200, json={"id": "re_1", "status": "succeeded"})


stripe_http = httpx.Client(transport=httpx.MockTransport(stripe_api))


@step(undo=stripe_refund("sk_test_123", amount_field="amount", client=stripe_http), cost=0)
def charge_card(order):
    return {"id": "pi_abc", "amount": 4900}


fresh()
try:
    with mesh().workflow("checkout") as wf:
        charge_card(1)
        fail_step()
except Boom:
    pass
s = STRIPE[-1]
check("stripe_refund posts /v1/refunds for the PaymentIntent",
      s["path"] == "/v1/refunds" and s["form"]["payment_intent"] == "pi_abc"
      and s["form"]["amount"] == "4900")
check("...authenticated, with Stripe's Idempotency-Key set to the undo key",
      s["auth"] == "Bearer sk_test_123" and s["key"] == f"{wf.execution_id}:charge_card:undo")
check("...and the run ends compensated", wf.status == "compensated")


@step(undo=stripe_refund("sk_test_123", client=stripe_http), cost=0)
def charge_legacy(order):
    return {"id": "ch_old"}


fresh()
STRIPE_FAIL["on"] = True
try:
    with mesh().workflow("checkout") as wf:
        charge_legacy(1)
        fail_step()
except Boom:
    pass
STRIPE_FAIL["on"] = False
check("a charge id (ch_) is refunded by charge", STRIPE[-1]["form"].get("charge") == "ch_old")
check("a refused refund ends compensation_failed, and the alert shows Stripe's real error",
      wf.status == "compensation_failed" and "Stripe refund failed (402)"
      in (eng._ALERTS[-1]["errors"]["charge_legacy"] or ""))

# ======================================================================
print("\nADAPTER: SQL (any DB-API connection; SQLite here, Postgres the same)")
print("-" * 64)

db = sqlite3.connect(":memory:", check_same_thread=False)
db.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, item TEXT)")
db.commit()


@step(undo=sql_undo(db, "DELETE FROM orders WHERE id = ?", lambda r: (r["order_id"],)), cost=0)
def create_order(item):
    cur = db.execute("INSERT INTO orders (item) VALUES (?)", (item,))
    db.commit()
    return {"order_id": cur.lastrowid}


fresh()
try:
    with mesh().workflow("orders") as wf:
        create_order("laptop")
        create_order("mouse")
        n_before = db.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
        fail_step()
except Boom:
    pass
n_after = db.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
check("sql_undo deletes the rows the steps inserted", n_before == 2 and n_after == 0)
check("running the same undo again is harmless",
      sql_undo(db, "DELETE FROM orders WHERE id = ?", lambda r: (r["order_id"],))(
          {"order_id": 1}) == {"rows": 0})

# ======================================================================
print("\nINTEGRATION: LangGraph")
print("-" * 64)

try:
    from typing import TypedDict
    from langgraph.graph import END, START, StateGraph
    HAVE_LG = True
except ImportError:
    HAVE_LG = False
    print("  (skipped: langgraph is not installed)")

if HAVE_LG:
    from a2a_mesh.langgraph import mesh_node, run_graph

    LOG: list[str] = []

    class State(TypedDict, total=False):
        order: int
        reservation: str
        payment: str
        fail: bool
        bill: float

    @mesh_node(undo=lambda r: LOG.append(f"undo:reserve:{r['reservation']}"), cost=0)
    def reserve(state: State):
        LOG.append("reserve")
        return {"reservation": f"r{state['order']}"}

    @mesh_node(undo=lambda r: LOG.append(f"undo:pay:{r['payment']}"), cost=100)
    def pay(state: State):
        LOG.append("pay")
        if state.get("bill"):
            report_cost(state["bill"])
        return {"payment": f"p{state['order']}"}

    @mesh_node(undo="http://svc/ship/undo", cost=0)
    def ship(state: State):
        LOG.append("ship")
        if state.get("fail"):
            raise Boom("carrier API down")
        return {}

    def build():
        gb = StateGraph(State)
        gb.add_node("reserve", reserve)
        gb.add_node("pay", pay)
        gb.add_node("ship", ship)
        gb.add_edge(START, "reserve")
        gb.add_edge("reserve", "pay")
        gb.add_edge("pay", "ship")
        gb.add_edge("ship", END)
        return gb.compile()

    graph = build()

    fresh()
    out, wf = run_graph(mesh(), "checkout", graph, {"order": 1})
    check("a graph runs as one workflow and completes",
          wf.status == "completed" and out["payment"] == "p1"
          and LOG == ["reserve", "pay", "ship"])
    ev = types_of(wf.execution_id)
    check("each node passed /step (policy and guardrails) before it ran",
          ev.count("PolicyChecked") == 3 and ev.count("AgentCompleted") == 3)

    fresh()
    LOG.clear()
    try:
        run_graph(mesh(), "checkout", graph, {"order": 2, "fail": True})
        err = None
    except Boom as e:
        err = e
    wf = err.__a2a_workflow__ if err else None
    check("a failing node: your error comes through", err is not None)
    check("...the finished nodes are undone in reverse order",
          [x for x in LOG if x.startswith("undo")] == ["undo:pay:p2", "undo:reserve:r2"]
          and wf.status == "compensated")

    fresh()
    LOG.clear()
    client.post("/guardrails", json={"set_id": "lg_budget", "mode": "enforce",
                                     "guardrails": {"budget": {"max_cost": 500}}})
    try:
        run_graph(mesh(guardrails="lg_budget"), "checkout", graph, {"order": 3, "bill": 900})
        err = None
    except WorkflowHalted as e:
        err = e
    check("guardrails work in a graph: report_cost(900) over a 500 budget halts it",
          err is not None and "ship" not in LOG
          and [x for x in LOG if x.startswith("undo")] == ["undo:pay:p3", "undo:reserve:r3"])

    LOG.clear()
    check("outside run_graph, nodes are plain functions",
          reserve({"order": 9}) == {"reservation": "r9"} and LOG == ["reserve"])

# ======================================================================
print("\nQUICKSTART")
print("-" * 64)

fresh()
sys.path.insert(0, os.path.join(ROOT, "Examples"))
import quickstart  # noqa: E402
qs = quickstart.main(mesh())
check("Examples/quickstart.py: A completed, B compensated, C blocked and compensated",
      qs == {"A": "completed", "B": "compensated", "C": "compensated"})
check("the pretend world is clean after the rollbacks (only run A remains)",
      quickstart.WORLD == {"seats": ["A-12A"], "rooms": ["A-204"], "payments": ["A-$300"]})

# ======================================================================
passed = sum(1 for _, ok, _ in RESULTS if ok)
print("-" * 64)
print(f"RESULT: {passed}/{len(RESULTS)} passed")
sys.exit(0 if passed == len(RESULTS) else 1)