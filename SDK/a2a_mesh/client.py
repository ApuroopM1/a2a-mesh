# SDK/a2a_mesh/client.py
# The A2A-Mesh SDK: Mesh (connection), Workflow (one run), @step (one step).

import contextvars
import functools
import time
from typing import Any, Callable, Optional, Union

import httpx

_CURRENT: contextvars.ContextVar[Optional["Workflow"]] = contextvars.ContextVar(
    "a2a_mesh_workflow", default=None)


# ------------------------------------------------------------------
# Errors
# ------------------------------------------------------------------
class MeshError(Exception):
    """Base error. .response holds the coordinator's answer when there is one."""

    def __init__(self, message: str, response: Optional[dict] = None):
        super().__init__(message)
        self.response = response or {}


class StepBlocked(MeshError):
    """Policy or a guardrail refused the step. It did not run."""


class WorkflowHalted(MeshError):
    """A guardrail halted the run (or an approval was denied or expired).
    Completed steps have been rolled back."""


class ApprovalPending(MeshError):
    """The step needed a human approval (G-04) and nobody decided within
    Mesh.wait_for_approval_s. The run is rolled back."""


# ------------------------------------------------------------------
# Connection
# ------------------------------------------------------------------
class Mesh:
    """A connection to an A2A-Mesh coordinator.

    base_url             coordinator, e.g. http://127.0.0.1:8100
    policy_id            policy every step is checked against
    guardrails           guardrail set id (optional)
    wait_for_approval_s  how long a step waits for a human approval (default 15 min).
                         If nobody decides in time, the run is rolled back.
    http                 an httpx.Client to use (tests pass a TestClient)
    """

    def __init__(self, base_url: str = "http://127.0.0.1:8100", policy_id: str = "allow_all",
                 guardrails: Optional[str] = None, wait_for_approval_s: float = 900,
                 poll_s: float = 2.0, timeout_s: float = 10.0,
                 http: Optional[httpx.Client] = None):
        self.policy_id = policy_id
        self.guardrails = guardrails
        self.wait_for_approval_s = wait_for_approval_s
        self.poll_s = poll_s
        self.http = http or httpx.Client(base_url=base_url.rstrip("/"), timeout=timeout_s)

    def _post(self, path: str, json: Optional[dict] = None) -> httpx.Response:
        return self.http.post(path, json=json or {})

    def _get(self, path: str) -> httpx.Response:
        return self.http.get(path)

    def workflow(self, workflow_id: str) -> "Workflow":
        return Workflow(self, workflow_id)

    def status(self, execution_id: str) -> dict:
        return self._get(f"/execution/{execution_id}").json()


# ------------------------------------------------------------------
# One run of a workflow
# ------------------------------------------------------------------
class Workflow:
    """Use as a context manager. On a normal exit the run is completed.
    On any exception the completed steps are rolled back in reverse order,
    then the exception is re-raised."""

    def __init__(self, mesh: Mesh, workflow_id: str):
        self.mesh = mesh
        self.workflow_id = workflow_id
        self.execution_id: Optional[str] = None
        self.completed: list[tuple[str, Any, Any]] = []   # (name, undo, result)
        self.current_step: Optional[str] = None
        self.rollback: Optional[dict] = None
        self.status: str = "new"
        self._actual_cost: Optional[float] = None
        self._token = None

    # ---- lifecycle ----
    def __enter__(self) -> "Workflow":
        r = self.mesh._post("/execute", {"workflow_id": self.workflow_id})
        r.raise_for_status()
        self.execution_id = r.json()["execution_id"]
        self.status = "running"
        self._token = _CURRENT.set(self)
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        _CURRENT.reset(self._token)
        if exc_type is None:
            self._event("WorkflowCompleted")
            self.status = "completed"
            return False
        self._fail_and_roll_back(str(exc))
        if isinstance(exc, MeshError):
            exc.response.setdefault("rollback", self.rollback)
        return False                           # re-raise the original error

    # ---- helpers ----
    def _event(self, event_type: str, agent: Optional[str] = None,
               payload: Optional[dict] = None) -> dict:
        r = self.mesh._post("/event", {"execution_id": self.execution_id,
                                       "workflow_id": self.workflow_id,
                                       "event_type": event_type, "agent_id": agent,
                                       "payload": payload or {}})
        r.raise_for_status()
        return r.json()

    def idempotency_key(self, step_name: Optional[str] = None) -> str:
        """Stable key for a step's 'do' call: pass it to the service you call,
        so a retry after a crash is applied only once."""
        return f"{self.execution_id}:{step_name or self.current_step}:do"

    def _register(self, name: str, undo: Any) -> None:
        if undo is None:
            return
        entry = ({"undo_url": undo, "undo_action": f"undo_{name}"} if isinstance(undo, str)
                 else {"mode": "local", "undo_action": getattr(undo, "__name__", f"undo_{name}")})
        r = self.mesh._post("/compensations", {"execution_id": self.execution_id,
                                               "workflow_id": self.workflow_id,
                                               "compensation_map": {name: entry}})
        r.raise_for_status()

    # ---- running one step ----
    def run_step(self, name: str, fn: Callable, args: tuple, kwargs: dict, *,
                 undo: Any, cost: Optional[float], records: int,
                 customers: Optional[list], touches: Optional[list], irreversible: bool) -> Any:
        if self.status != "running":
            raise MeshError(f"workflow is {self.status}; cannot run '{name}'")
        self._register(name, undo)
        body = {"execution_id": self.execution_id, "workflow_id": self.workflow_id,
                "agent_id": name, "policy_id": self.mesh.policy_id,
                "guardrail_set_id": self.mesh.guardrails, "cost": cost,
                "records": records, "customers": customers or [], "touches": touches or [],
                "irreversible": irreversible, "sdk_driven": True}
        r = self.mesh._post("/step", body)
        data = r.json() if r.content else {}
        if r.status_code == 202:
            self._wait_for_approval(name, data)
        elif r.status_code == 409:
            self.status = "halted"
            raise WorkflowHalted(f"'{name}' halted the run: {data.get('reason')}", data)
        elif r.status_code == 403 or (r.status_code == 200 and data.get("allowed") is False):
            raise StepBlocked(f"'{name}' blocked: {data.get('reason')}", data)
        elif r.status_code >= 400:
            raise MeshError(f"/step failed ({r.status_code}): {data}", data)

        self.current_step = name
        self._actual_cost = None
        result = fn(*args, **kwargs)           # an exception here fails the run
        payload = {"sdk_driven": True}
        if self._actual_cost is not None:
            payload["actual_cost"] = self._actual_cost
        done = self._event("AgentCompleted", name, payload)
        self.completed.append((name, undo, result))
        self.current_step = None
        if "guardrail_halt" in done:           # actual cost broke G-02 / G-03
            self.status = "halted"
            raise WorkflowHalted(f"'{name}' halted the run after it ran: "
                                 f"{done['guardrail_halt']['reason']}", done)
        return result

    def _wait_for_approval(self, name: str, data: dict) -> None:
        deadline = time.time() + self.mesh.wait_for_approval_s
        while time.time() < deadline:
            time.sleep(self.mesh.poll_s)
            ev = self.mesh._get(f"/api/timeline/{self.execution_id}").json().get("events", [])
            decided = [e for e in ev if e["event"] == "ApprovalDecided" and e["agent"] == name]
            if not decided:
                continue
            if any(e["event"] == "AgentStarted" and e["agent"] == name for e in ev):
                return                         # approved: the coordinator started it
            self.status = "halted"             # __exit__ runs the rollback
            raise WorkflowHalted(f"approval for '{name}' was denied or expired", data)
        raise ApprovalPending(f"no approval decision for '{name}' within "
                              f"{self.mesh.wait_for_approval_s}s", data)

    # ---- rollback ----
    def _fail_and_roll_back(self, reason: str) -> None:
        if self.status == "running":
            self._event("AgentFailed", self.current_step,
                        {"error": reason[:500], "sdk_driven": True})
        fired, failed = [], []
        for name, undo, result in reversed(self.completed):
            if undo is None:
                continue
            if isinstance(undo, str):
                r = self.mesh._post(f"/undo/{self.execution_id}/{name}", {"phase": "run"}).json()
                (fired if r.get("ok") else failed).append(name)
            else:
                ok = self._run_local_undo(name, undo, result)
                (fired if ok else failed).append(name)
        close = self.mesh._post(f"/resume_rollback/{self.execution_id}").json()
        self.status = close.get("status") or ("compensated" if not failed else "compensation_failed")
        self.rollback = {"undone": fired, "failed": failed, "status": self.status}

    def _run_local_undo(self, name: str, undo: Callable, result: Any) -> bool:
        self.mesh._post(f"/undo/{self.execution_id}/{name}", {"phase": "intent"})
        try:
            out = undo(result)
            self.mesh._post(f"/undo/{self.execution_id}/{name}",
                            {"phase": "done", "ok": True,
                             "result": out if isinstance(out, dict) else None})
            return True
        except Exception as e:
            self.mesh._post(f"/undo/{self.execution_id}/{name}",
                            {"phase": "done", "ok": False, "error": str(e)[:500]})
            return False


# ------------------------------------------------------------------
# The decorator
# ------------------------------------------------------------------
UndoT = Union[str, Callable[[Any], Any], None]


def step(undo: UndoT = None, *, name: Optional[str] = None, cost: Optional[float] = None,
         records: int = 0, customers: Optional[list] = None, touches: Optional[list] = None,
         irreversible: bool = False):
    """Mark a function as a workflow step.

    undo          URL or Python function (gets the step's return value) or None
    cost          estimated cost, checked against the budget guardrail (G-02)
    records       records this step changes (G-03)
    customers     customer ids it touches (G-03)
    touches       systems it touches (G-03)
    irreversible  cannot be undone: needs an approval gate (G-01 / G-04)

    Outside a workflow, the function just runs normally."""
    if undo is None and not irreversible:
        raise ValueError("a step needs undo=..., or irreversible=True (G-01: no undo, no run)")

    def wrap(fn: Callable) -> Callable:
        step_name = name or fn.__name__

        @functools.wraps(fn)
        def inner(*args, **kwargs):
            wf = _CURRENT.get()
            if wf is None:
                return fn(*args, **kwargs)
            return wf.run_step(step_name, fn, args, kwargs, undo=undo, cost=cost,
                               records=records, customers=customers, touches=touches,
                               irreversible=irreversible)
        inner.a2a_step = {"name": step_name, "undo": undo, "irreversible": irreversible}
        return inner
    return wrap


# ------------------------------------------------------------------
# Helpers usable inside a step
# ------------------------------------------------------------------
def current_workflow() -> Optional[Workflow]:
    return _CURRENT.get()


def report_cost(amount: float) -> None:
    """Report the step's real cost (checked mid-run against G-02)."""
    wf = _CURRENT.get()
    if wf is not None:
        wf._actual_cost = float(amount)


def idempotency_key() -> Optional[str]:
    """Key for the current step's 'do' call (see Workflow.idempotency_key)."""
    wf = _CURRENT.get()
    return wf.idempotency_key() if wf else None