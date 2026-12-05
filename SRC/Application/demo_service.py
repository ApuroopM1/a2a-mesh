# SRC/Application/demo_service.py
# A2A-Mesh: the public live demo (served at /demo).
#
# A visitor picks a scenario; a real workflow runs through the real SDK, the
# real coordinator and the real ledger, inside its own "demo" tenant, and the
# page shows every step and every undo as it happens.
#
# The "outside world" (seats, rooms, payments) is a small in-memory world per
# run. Its undo endpoints are demo:// URLs that the coordinator calls like any
# other undo service (durable, idempotent), so recovery works on them too.
#
# Safety for a public page:
#   - no API key needed by visitors; runs use an internal key (tenant "demo")
#     that is created at start-up and never leaves the server
#   - rate limits per visitor and overall, a cap on runs at once
#   - runs and their worlds are forgotten after 30 minutes

import os
import secrets
import threading
import time
import uuid
from collections import defaultdict, deque
from typing import Any, Callable, Optional

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel

import SRC.Application.auth_service as auth_service
from SRC.Application.execution_ledger import get_events

router = APIRouter()

DEMO_TENANT = "demo"
_INTERNAL_KEY = "a2a_demo_" + secrets.token_urlsafe(24)
STEP_PAUSE_S = float(os.getenv("A2A_DEMO_STEP_PAUSE_S", "0.7"))     # so people can watch
RUNS_PER_VISITOR = int(os.getenv("A2A_DEMO_RUNS_PER_VISITOR", "12"))  # per 10 minutes
RUNS_TOTAL = int(os.getenv("A2A_DEMO_RUNS_TOTAL", "150"))            # per 10 minutes
MAX_ACTIVE = int(os.getenv("A2A_DEMO_MAX_ACTIVE", "10"))
WINDOW_S = 600
KEEP_S = 1800

SCENARIOS = {
    # trip booking
    "trip": "Book a trip",
    "declined": "Card gets declined",
    "budget": "Goes over budget",
    "approval": "Needs a human OK",
    "crash": "Crash during the undo",
    # employee onboarding (no money involved)
    "onboard": "Onboard Priya",
    "slack_down": "Slack invite fails",
}
TRIP_STEPS = [("book_flight", "Book flight"), ("book_hotel", "Book hotel"),
              ("charge_card", "Charge card"), ("send_confirmation", "Send confirmation")]
ONBOARD_STEPS = [("create_hr_record", "Create HR record"), ("update_roster", "Update team roster"),
                 ("add_to_slack", "Add to Slack"), ("send_welcome", "Welcome email")]
STEPS = TRIP_STEPS                       # kept for older callers
ONBOARD = ("onboard", "slack_down")


def _steps_for(scenario: str):
    return ONBOARD_STEPS if scenario in ONBOARD else TRIP_STEPS


# ------------------------------------------------------------------
# The pretend world, one per run
# ------------------------------------------------------------------
class _World:
    def __init__(self):
        self.lock = threading.Lock()
        self.items: dict[str, dict[str, list[str]]] = {}      # run -> resource -> items
        self.applied: set[str] = set()                        # idempotency keys already applied

    def new(self, run_id: str, onboarding: bool = False) -> None:
        with self.lock:
            if onboarding:
                self.items[run_id] = {"hr": [], "roster": ["Platform team: 7 members"],
                                      "slack": [], "emails": []}
            else:
                self.items[run_id] = {"seats": [], "rooms": [], "payments": [], "emails": []}

    def set(self, run_id: str, resource: str, items: list) -> None:
        with self.lock:
            self.items.setdefault(run_id, {})[resource] = list(items)

    def add(self, run_id: str, resource: str, item: str) -> None:
        with self.lock:
            self.items.setdefault(run_id, {}).setdefault(resource, []).append(item)

    def undo(self, run_id: str, resource: str, item: str, key: str) -> bool:
        with self.lock:
            if key in self.applied:
                return False                                   # a repeat: already undone
            self.applied.add(key)
            lst = self.items.get(run_id, {}).get(resource, [])
            if item in lst:
                lst.remove(item)
            return True

    def view(self, run_id: str) -> dict[str, list[str]]:
        with self.lock:
            return {k: list(v) for k, v in self.items.get(run_id, {}).items()}

    def drop(self, run_id: str) -> None:
        with self.lock:
            self.items.pop(run_id, None)


WORLD = _World()


class _Resp:
    def __init__(self, body: dict, status: int = 200):
        self._b, self.status_code = body, status

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise RuntimeError(f"demo service returned {self.status_code}")

    def json(self) -> dict:
        return self._b


def undo_call(url: str, json: Optional[dict] = None, headers: Optional[dict] = None) -> _Resp:
    """The coordinator's undo calls to demo://<resource> land here."""
    body = json or {}
    resource = url.split("://", 1)[1].strip("/")
    key = (headers or {}).get("Idempotency-Key") or body.get("idempotency_key") or ""
    if resource == "roster":                       # a snapshot restore: put the old list back
        st = body.get("state") or {}
        WORLD.set(st.get("run", ""), "roster", st.get("roster", []))
        return _Resp({"action": "roster restored", "state": {"restored": st.get("roster")}})
    applied = WORLD.undo(body.get("run", ""), resource, body.get("item", ""), key)
    return _Resp({"action": f"released {body.get('item')}", "state": {"applied": applied}})


# ------------------------------------------------------------------
# Runs
# ------------------------------------------------------------------
class _Crash(BaseException):
    """The SDK process dying mid-rollback (BaseException: nothing catches it)."""


RUNS: dict[str, dict[str, Any]] = {}
_RUNS_LOCK = threading.Lock()
_HITS: dict[str, deque] = defaultdict(deque)
_ALL_HITS: deque = deque()
_setup_done = {"ok": False}

# How the demo reaches the coordinator. On a server: itself over localhost.
# Tests replace this with a function returning an in-process client.
def _default_http():
    import httpx
    base = os.getenv("A2A_SELF_URL") or f"http://127.0.0.1:{os.getenv('PORT', '8100')}"
    return httpx.Client(base_url=base, timeout=30)


make_http: Callable[[], Any] = _default_http


def _sdk_path() -> None:
    """The container does not pip-install the SDK; use the copy in the repo."""
    import sys
    root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    sdk = os.path.join(root, "SDK")
    if os.path.isdir(sdk) and sdk not in sys.path:
        sys.path.insert(0, sdk)


def _mesh(guardrails: Optional[str] = None):
    _sdk_path()
    from a2a_mesh import Mesh                    # the real SDK
    return Mesh(http=make_http(), policy_id="demo_allow", guardrails=guardrails,
                api_key=_INTERNAL_KEY, wait_for_approval_s=120, poll_s=0.5)


def _ensure_setup() -> None:
    auth_service.add_key_hash(auth_service.hash_key(_INTERNAL_KEY), DEMO_TENANT, "admin",
                              "internal-demo")
    if _setup_done["ok"]:
        return
    m = _mesh()
    m.post("/policy", {"policy_id": "demo_allow", "version": 1, "rules": []})
    m.post("/guardrails", {"set_id": "demo_budget", "mode": "enforce",
                           "guardrails": {"budget": {"max_cost": 500}}})
    m.post("/guardrails", {"set_id": "demo_approval", "mode": "enforce",
                           "guardrails": {"approval": {"steps": ["send_confirmation"],
                                                       "timeout_minutes": 2}}})
    _setup_done["ok"] = True


def _steps(run_id: str):
    """The four steps of the demo trip, bound to this run's world."""
    _sdk_path()
    from a2a_mesh import HttpUndo, step

    def pause():
        if STEP_PAUSE_S > 0:
            time.sleep(STEP_PAUSE_S)

    @step(undo=HttpUndo("demo://seats", body=lambda r: {"run": run_id, "item": r["seat"]}),
          cost=120, name="book_flight")
    def book_flight():
        pause()
        seat = "Seat 14C, BLR to GOI"
        WORLD.add(run_id, "seats", seat)
        return {"seat": seat}

    @step(undo=HttpUndo("demo://rooms", body=lambda r: {"run": run_id, "item": r["room"]}),
          cost=180, name="book_hotel")
    def book_hotel():
        pause()
        room = "Room 204, 2 nights"
        WORLD.add(run_id, "rooms", room)
        return {"room": room}

    @step(undo=HttpUndo("demo://payments", body=lambda r: {"run": run_id, "item": r["payment"]}),
          cost=300, name="charge_card")
    def charge_card(decline: bool = False):
        pause()
        if decline:
            raise RuntimeError("Card declined by the bank")
        payment = "Rs 24,600 charged"
        WORLD.add(run_id, "payments", payment)
        return {"payment": payment}

    @step(irreversible=True, cost=0, name="send_confirmation")
    def send_confirmation():
        pause()
        WORLD.add(run_id, "emails", "Confirmation email sent")
        return {}

    return book_flight, book_hotel, charge_card, send_confirmation


def _onboarding_steps(run_id: str):
    """Four onboarding steps: a create, a snapshot-restored update, a step that
    may fail, and an email that only goes out if everything succeeded."""
    from a2a_mesh import HttpUndo, step
    from a2a_mesh.strategies import snapshot

    def pause():
        if STEP_PAUSE_S > 0:
            time.sleep(STEP_PAUSE_S)

    @step(undo=HttpUndo("demo://hr", body=lambda r: {"run": run_id, "item": r["record"]}),
          cost=0, name="create_hr_record", touches=["hr"])
    def create_hr_record():
        pause()
        rec = "Employee record: Priya Sharma"
        WORLD.add(run_id, "hr", rec)
        return {"record": rec}

    @step(undo=snapshot(read=lambda: {"run": run_id, "roster": WORLD.view(run_id).get("roster", [])},
                        restore_url="demo://roster"),
          cost=0, name="update_roster", touches=["hr"])
    def update_roster():
        pause()
        WORLD.set(run_id, "roster", ["Platform team: 8 members, incl. Priya"])

    @step(undo=HttpUndo("demo://slack", body=lambda r: {"run": run_id, "item": r["member"]}),
          cost=0, name="add_to_slack", touches=["slack"])
    def add_to_slack(fail: bool = False):
        pause()
        if fail:
            raise RuntimeError("Slack returned 503: service unavailable")
        member = "#platform: Priya added"
        WORLD.add(run_id, "slack", member)
        return {"member": member}

    @step(on_commit=True, name="send_welcome", touches=["email"])
    def send_welcome():
        pause()
        WORLD.add(run_id, "emails", "Welcome email to Priya")

    return create_hr_record, update_roster, add_to_slack, send_welcome


def _note(run: dict, text: str) -> None:
    run["notes"].append({"at": time.time(), "text": text})


def _execute(run_id: str) -> None:
    run = RUNS[run_id]
    sc = run["scenario"]
    try:
        _ensure_setup()
        gs = {"budget": "demo_budget", "approval": "demo_approval"}.get(sc)
        mesh = _mesh(gs)
        book_flight, book_hotel, charge_card, send_confirmation = _steps(run_id)

        if sc == "crash":
            real_post = mesh._post
            n = {"undo": 0}

            def dying(path, json=None):
                if path.startswith("/undo/"):
                    n["undo"] += 1
                    if n["undo"] == 2:
                        raise _Crash()
                return real_post(path, json)
            mesh._post = dying

        if sc in ONBOARD:
            create_hr_record, update_roster, add_to_slack, send_welcome = _onboarding_steps(run_id)
            wf = mesh.workflow("demo_onboarding")
            try:
                with wf:
                    run["execution_id"] = wf.execution_id
                    create_hr_record()
                    update_roster()
                    send_welcome()             # queued: goes out only if all else succeeds
                    add_to_slack(fail=sc == "slack_down")
                run["status"] = "completed"
                _note(run, "Every step finished, then the welcome email went out.")
            except Exception as e:
                run["status"] = "rolled_back" if wf.status == "compensated" else (wf.status or "failed")
                _note(run, f"{e}.")
                if wf.status == "compensated":
                    _note(run, "The roster was put back to 7 members from its snapshot, and the "
                               "HR record was deleted. The welcome email was never sent.")
            return

        wf = mesh.workflow("demo_trip")
        try:
            with wf:
                run["execution_id"] = wf.execution_id
                book_flight()
                book_hotel()
                charge_card(decline=sc in ("declined", "crash"))
                send_confirmation()
            run["status"] = "completed"
            _note(run, "Every step finished. Nothing to undo.")
        except _Crash:
            run["status"] = "crashed"
            _note(run, "The process driving the undo crashed part way. "
                       "The hotel was released, the flight was not.")
            time.sleep(2.5)
            _note(run, "A fresh coordinator starts and runs recovery.")
            mesh2 = _mesh()
            mesh2.post("/recover")
            final = mesh2.status(run["execution_id"]).get("status")
            if final == "compensated":
                run["status"] = "rolled_back"
                _note(run, "Recovery read the ledger and released the flight. Nothing left behind.")
            else:
                run["status"] = final or "error"
                _note(run, f"Recovery ran, and the run is now '{final}'.")
        except Exception as e:
            kind = type(e).__name__
            run["status"] = "rolled_back" if wf.status == "compensated" else (wf.status or "failed")
            if kind == "StepBlocked":
                _note(run, "The guardrail stopped the payment before it ran: "
                           "the trip would cost 600 against a budget of 500.")
            elif kind == "WorkflowHalted":
                _note(run, "The approver said no, so nothing goes ahead.")
            elif kind == "ApprovalPending":
                _note(run, "Nobody decided in time, so nothing goes ahead.")
            else:
                _note(run, f"{e}.")
            if wf.status == "compensated":
                _note(run, "Everything that had finished was undone, newest first.")
    except Exception as e:                        # the demo itself broke: say so plainly
        run["status"] = "error"
        _note(run, f"The demo could not run: {type(e).__name__}: {str(e)[:200]}")
    finally:
        run["finished_at"] = time.time()


def _visitor(request: Request) -> str:
    fwd = request.headers.get("x-forwarded-for", "")
    return (fwd.split(",")[0].strip() if fwd else (request.client.host if request.client else "?"))


def _cleanup(now: float) -> None:
    with _RUNS_LOCK:
        for rid in [r for r, v in RUNS.items() if now - v["started_at"] > KEEP_S]:
            RUNS.pop(rid, None)
            WORLD.drop(rid)


def _rate_limit(visitor: str, now: float) -> None:
    for q in (_HITS[visitor], _ALL_HITS):
        while q and now - q[0] > WINDOW_S:
            q.popleft()
    if len(_HITS[visitor]) >= RUNS_PER_VISITOR:
        raise HTTPException(429, "You have run the demo a lot in the last 10 minutes. "
                                 "Try again in a few minutes.")
    if len(_ALL_HITS) >= RUNS_TOTAL:
        raise HTTPException(429, "The demo is busy right now. Try again in a few minutes.")
    active = sum(1 for r in RUNS.values() if "finished_at" not in r)
    if active >= MAX_ACTIVE:
        raise HTTPException(429, "Several demos are running right now. Try again in a moment.")
    _HITS[visitor].append(now)
    _ALL_HITS.append(now)


# ------------------------------------------------------------------
# What the page polls: steps, world, ledger lines, notes
# ------------------------------------------------------------------
_STEP_STATE = {
    "AgentStarted": "running", "AgentCompleted": "done", "AgentFailed": "failed",
    "CompensationIntent": "undoing", "CompensationFired": "undone",
    "CompensationFailed": "undo_failed", "ApprovalRequested": "waiting",
}


def _line(e) -> Optional[str]:
    pl = e.payload or {}
    a = e.agent_id
    t = e.event_type
    if t == "WorkflowStarted":
        return "run started"
    if t == "AgentStarted" and pl.get("on_commit"):
        return f"{a} checked, held until everything else succeeds"
    if t == "AgentStarted":
        return f"{a} started"
    if t == "AgentCompleted":
        return f"{a} finished"
    if t == "AgentFailed":
        return f"{a} failed: {pl.get('error', '')}"[:120]
    if t == "GuardrailTripped":
        return f"{pl.get('guardrail')} {pl.get('name')}: {pl.get('reason')}"
    if t == "ApprovalRequested":
        return f"{a} is waiting for a human OK"
    if t == "ApprovalDecided":
        return f"{a} {pl.get('decision')} by {pl.get('by')}"
    if t == "WorkflowHalted":
        return f"run halted ({pl.get('guardrail')})"
    if t == "CompensationIntent":
        return f"undo {a}: about to call"
    if t == "CompensationFired":
        if pl.get("mode") == "on_commit":
            return f"{a}: already sent, cannot be taken back"
        return f"undo {a}: restored the earlier value" if "restor" in str(pl.get("undo_action", "")) \
            else f"undo {a}: done"
    if t == "CompensationFailed":
        return f"undo {a}: failed, will retry"
    if t == "WorkflowCompensated":
        return "run rolled back, world is clean"
    if t == "WorkflowCompleted":
        return "run completed"
    return None


def _view(run_id: str) -> dict:
    run = RUNS.get(run_id)
    if not run:
        raise HTTPException(404, "This demo run has expired. Start a new one.")
    step_list = _steps_for(run["scenario"])
    steps = {name: "pending" for name, _ in step_list}
    lines = []
    eid = run.get("execution_id")
    awaiting = False
    if eid:
        for i, e in enumerate(get_events(eid)):
            a, t = e.agent_id, e.event_type
            if a in steps and t in _STEP_STATE:
                steps[a] = _STEP_STATE[t]
                if t == "AgentStarted" and (e.payload or {}).get("on_commit") and steps[a] == "running":
                    steps[a] = "queued"
                if t == "CompensationFired" and (e.payload or {}).get("mode") == "on_commit":
                    steps[a] = "sent_kept"
            if t == "GuardrailTripped" and a in steps and (e.payload or {}).get("action") == "block":
                steps[a] = "blocked"
            if t == "ApprovalDecided" and a in steps:
                steps[a] = "running" if (e.payload or {}).get("decision") == "approved" else "refused"
            line = _line(e)
            if line:
                lines.append({"n": i + 1, "text": line, "kind": t,
                              "hash": (getattr(e, "content_hash", None) or "")[:10]})
        awaiting = any(s == "waiting" for s in steps.values())
    status = run["status"]
    if status == "running" and awaiting:
        status = "awaiting_approval"
    if status in ("rolled_back", "failed", "error"):
        steps = {k: ("not_sent" if v == "queued" else v) for k, v in steps.items()}
    return {"run_id": run_id, "scenario": run["scenario"], "status": status,
            "execution_id": eid, "steps": [{"name": n, "label": l, "state": steps[n]}
                                           for n, l in step_list],
            "world": WORLD.view(run_id), "ledger": lines, "notes": run["notes"]}


# ------------------------------------------------------------------
# Endpoints (open: no API key)
# ------------------------------------------------------------------
class StartIn(BaseModel):
    scenario: str


class DecideIn(BaseModel):
    approve: bool


@router.post("/demo/runs")
def start_run(body: StartIn, request: Request):
    if body.scenario not in SCENARIOS:
        raise HTTPException(422, f"Unknown scenario. Pick one of: {', '.join(SCENARIOS)}")
    now = time.time()
    _cleanup(now)
    _rate_limit(_visitor(request), now)
    run_id = uuid.uuid4().hex[:12]
    WORLD.new(run_id, onboarding=body.scenario in ONBOARD)
    with _RUNS_LOCK:
        RUNS[run_id] = {"scenario": body.scenario, "status": "running", "notes": [],
                        "started_at": now, "execution_id": None}
    threading.Thread(target=_execute, args=(run_id,), daemon=True).start()
    return {"run_id": run_id}


@router.get("/demo/runs/{run_id}")
def get_run(run_id: str):
    return _view(run_id)


@router.post("/demo/runs/{run_id}/decision")
def decide(run_id: str, body: DecideIn):
    run = RUNS.get(run_id)
    if not run or not run.get("execution_id"):
        raise HTTPException(404, "This demo run has expired. Start a new one.")
    r = _mesh().post(f"/approvals/{run['execution_id']}/send_confirmation",
                     {"approve": body.approve, "by": "demo visitor"})
    if r.status_code >= 400:
        raise HTTPException(409, "There is no approval waiting on this run.")
    return {"ok": True}