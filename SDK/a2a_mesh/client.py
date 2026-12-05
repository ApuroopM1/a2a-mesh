# SDK/a2a_mesh/client.py
# The A2A-Mesh SDK: Mesh (connection), Workflow (one run), @step (one step).

import contextvars
import functools
import inspect
import json
import os
import time
import uuid
from typing import Any, Callable, Optional, Union

import httpx

_CURRENT: contextvars.ContextVar[Optional["Workflow"]] = contextvars.ContextVar(
    "a2a_mesh_workflow", default=None)
_UNDO_KEY: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar(
    "a2a_mesh_undo_key", default=None)


class HttpUndo:
    """An undo the coordinator calls over HTTP (durable: survives an SDK crash).

    url   the undo endpoint
    body  what the undo needs: a dict, or a function of the step's result,
          e.g. lambda r: {"charge_id": r["id"]}. Stored in the ledger after
          the step succeeds, and sent with an Idempotency-Key."""

    def __init__(self, url: str, body: Union[dict, Callable[[Any], dict], None] = None):
        self.url, self.body = url, body

    def body_for(self, result: Any) -> Optional[dict]:
        if self.body is None:
            return None
        return self.body(result) if callable(self.body) else dict(self.body)


class Snapshot:
    """Undo by putting back what was there before the step ran.

    read     function called with the step's own arguments, BEFORE the step
             runs; returns the current state (JSON-friendly: a value, a dict)
    restore  Python function that puts that state back (runs in your process)
    restore_url  or: a URL the coordinator POSTs {"state": ...} to (durable:
                 survives a crash of your process)

    The saved state is also written to the ledger, so you can see exactly what
    was restored. Use a2a_mesh.strategies.snapshot(...) to build one."""

    def __init__(self, read: Callable[..., Any], restore: Optional[Callable[[Any], Any]] = None,
                 restore_url: Optional[str] = None):
        if (restore is None) == (restore_url is None):
            raise ValueError("snapshot needs exactly one of restore= or restore_url=")
        self.read, self.restore, self.restore_url = read, restore, restore_url


class _OnCommit:
    """Marker: an on-commit step has nothing to undo until it runs."""


ON_COMMIT = _OnCommit()


def _is_remote(undo: Any) -> bool:
    return isinstance(undo, (str, HttpUndo, _OnCommit))


def _jsonable(value: Any, limit: int = 8000) -> Any:
    try:
        text = json.dumps(value, default=str)
    except Exception:
        return {"note": "snapshot not JSON-serialisable; kept in memory only"}
    return value if len(text) <= limit else {"note": f"snapshot of {len(text)} bytes not stored"}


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
    api_key              API key when the coordinator has auth on
                         (default: the A2A_API_KEY environment variable)
    """

    def __init__(self, base_url: str = "http://127.0.0.1:8100", policy_id: str = "allow_all",
                 guardrails: Optional[str] = None, wait_for_approval_s: float = 900,
                 poll_s: float = 2.0, timeout_s: float = 10.0,
                 http: Optional[httpx.Client] = None, api_key: Optional[str] = None):
        key = api_key if api_key is not None else os.getenv("A2A_API_KEY")
        self._headers = {"Authorization": f"Bearer {key}"} if key else {}
        self.policy_id = policy_id
        self.guardrails = guardrails
        self.wait_for_approval_s = wait_for_approval_s
        self.poll_s = poll_s
        self.http = http or httpx.Client(base_url=base_url.rstrip("/"), timeout=timeout_s)

    def _post(self, path: str, json: Optional[dict] = None) -> httpx.Response:
        r = self.http.post(path, json=json or {}, headers=self._headers)
        self._check_auth(r)
        return r

    def _get(self, path: str) -> httpx.Response:
        r = self.http.get(path, headers=self._headers)
        self._check_auth(r)
        return r

    def post(self, path: str, json: Optional[dict] = None) -> httpx.Response:
        """Call any coordinator endpoint (with your API key), e.g.
        mesh.post("/guardrails", {...}) to publish a guardrail set."""
        return self._post(path, json)

    def get(self, path: str) -> httpx.Response:
        return self._get(path)

    @staticmethod
    def _check_auth(r: httpx.Response) -> None:
        if r.status_code not in (401, 403):
            return
        try:
            detail = r.json().get("detail")
        except Exception:
            detail = None
        # a 403 from a guardrail block is normal; only auth refusals stop here
        if r.status_code == 401 or (isinstance(detail, str) and detail.startswith("role '")):
            raise MeshError(f"A2A-Mesh refused the request ({r.status_code}): {detail}. "
                            "Set api_key=... or the A2A_API_KEY environment variable.")

    def workflow(self, workflow_id: str) -> "Workflow":
        return Workflow(self, workflow_id)

    def status(self, execution_id: str) -> dict:
        return self._get(f"/execution/{execution_id}").json()


# ------------------------------------------------------------------
# Workflow ids: the ledger stores them as UUIDs
# ------------------------------------------------------------------
_NS = uuid.uuid5(uuid.NAMESPACE_URL, "a2a-mesh/workflow")


def workflow_uuid(name_or_id: str) -> str:
    """A UUID stays as it is. A readable name ("checkout") becomes a stable
    UUID: the same name always gives the same id, so runs group together."""
    try:
        return str(uuid.UUID(str(name_or_id)))
    except ValueError:
        return str(uuid.uuid5(_NS, str(name_or_id)))


# ------------------------------------------------------------------
# One run of a workflow
# ------------------------------------------------------------------
class Workflow:
    """Use as a context manager. On a normal exit the run is completed.
    On any exception the completed steps are rolled back in reverse order,
    then the exception is re-raised."""

    def __init__(self, mesh: Mesh, workflow_id: str):
        self.mesh = mesh
        self.name = workflow_id
        self.workflow_id = workflow_uuid(workflow_id)
        self.execution_id: Optional[str] = None
        self.completed: list[tuple[str, Any, Any]] = []   # (name, undo, result)
        self.current_step: Optional[str] = None
        self.rollback: Optional[dict] = None
        self.status: str = "new"
        self._actual_cost: Optional[float] = None
        self._actual_meters: dict[str, float] = {}
        self._deferred: list[tuple] = []        # on-commit steps waiting for success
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
            try:
                self._commit()
            except BaseException as e:
                if isinstance(e, Exception):
                    if self.status == "running" or self.status == "halted":
                        self._fail_and_roll_back(str(e))
                    if isinstance(e, MeshError):
                        e.response.setdefault("rollback", self.rollback)
                raise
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

    def _register(self, name: str, undo: Any, result: Any = None, after: bool = False) -> None:
        if undo is None:
            return
        if isinstance(undo, HttpUndo):
            if after and undo.body is None:
                return                         # nothing new to store
            entry = {"undo_url": undo.url, "undo_action": f"undo_{name}"}
            if after:
                entry["undo_body"] = undo.body_for(result)
        elif isinstance(undo, str):
            if after:
                return
            entry = {"undo_url": undo, "undo_action": f"undo_{name}"}
        elif isinstance(undo, _OnCommit):
            if after:
                return
            entry = {"mode": "on_commit", "undo_action": "none"}
        elif isinstance(undo, Snapshot):
            if undo.restore_url:
                entry = {"undo_url": undo.restore_url, "undo_action": f"restore_{name}"}
                if after:
                    entry["undo_body"] = {"state": result}
            else:
                if after:
                    return
                entry = {"mode": "local", "undo_action": f"restore_{name}"}
        else:
            if after:
                return
            entry = {"mode": "local", "undo_action": getattr(undo, "__name__", f"undo_{name}")}
        r = self.mesh._post("/compensations", {"execution_id": self.execution_id,
                                               "workflow_id": self.workflow_id,
                                               "compensation_map": {name: entry}})
        r.raise_for_status()

    # ---- running one step ----
    def run_step(self, name: str, fn: Callable, args: tuple, kwargs: dict, *,
                 undo: Any, cost: Optional[float], records: int,
                 customers: Optional[list], touches: Optional[list], irreversible: bool,
                 on_commit: bool = False, meters: Optional[dict] = None,
                 data: Optional[list] = None, _committing: bool = False) -> Any:
        if self.status != "running":
            raise MeshError(f"workflow is {self.status}; cannot run '{name}'")
        if on_commit and not _committing:
            undo = ON_COMMIT
        self._register(name, undo)
        body = {"execution_id": self.execution_id, "workflow_id": self.workflow_id,
                "agent_id": name, "policy_id": self.mesh.policy_id,
                "guardrail_set_id": self.mesh.guardrails, "cost": cost,
                "records": records, "customers": customers or [], "touches": touches or [],
                "irreversible": irreversible, "sdk_driven": True,
                "meters": meters or {}, "data": data or [],
                "payload": {"on_commit": True} if on_commit else {}}
        if _committing:
            return self._finish_step(name, fn, args, kwargs, ON_COMMIT, None)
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

        if on_commit:
            # checked and started now; it actually runs only if everything else succeeds
            self._deferred.append((name, fn, args, kwargs))
            return None

        state = _call_fitting(undo.read, args, kwargs) if isinstance(undo, Snapshot) else None
        return self._finish_step(name, fn, args, kwargs, undo, state)

    def _finish_step(self, name, fn, args, kwargs, undo, state):
        self.current_step = name
        self._actual_cost = None
        self._actual_meters = {}
        result = fn(*args, **kwargs)           # an exception here fails the run
        payload = {"sdk_driven": True}
        if isinstance(undo, Snapshot):
            self._register(name, undo, state, after=True)        # durable: state in the ledger
            payload["snapshot"] = _jsonable(state)
            effective = (HttpUndo(undo.restore_url, body={"state": state}) if undo.restore_url
                         else _restorer(undo.restore, state, name))
        else:
            self._register(name, undo, result, after=True)       # store the undo's details
            effective = undo
        if self._actual_cost is not None:
            payload["actual_cost"] = self._actual_cost
        if self._actual_meters:
            payload["actual_meters"] = dict(self._actual_meters)
        done = self._event("AgentCompleted", name, payload)
        self.completed.append((name, effective, result))
        self.current_step = None
        if "guardrail_halt" in done:           # actual cost broke G-02 / G-03
            self.status = "halted"
            raise WorkflowHalted(f"'{name}' halted the run after it ran: "
                                 f"{done['guardrail_halt']['reason']}", done)
        return result

    def _commit(self) -> None:
        """Run the on-commit steps (emails, messages, ...) now that every other
        step succeeded. If one fails, the whole run is rolled back."""
        queued, self._deferred = self._deferred, []
        for name, fn, args, kwargs in queued:
            self.run_step(name, fn, args, kwargs, undo=ON_COMMIT, cost=None, records=0,
                          customers=None, touches=None, irreversible=False,
                          on_commit=True, _committing=True)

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
            if _is_remote(undo):
                r = self.mesh._post(f"/undo/{self.execution_id}/{name}", {"phase": "run"}).json()
                (fired if r.get("ok") else failed).append(name)
            else:
                ok = self._run_local_undo(name, undo, result)
                (fired if ok else failed).append(name)
        close = self.mesh._post(f"/resume_rollback/{self.execution_id}").json()
        self.status = close.get("status") or ("compensated" if not failed else "compensation_failed")
        self.rollback = {"undone": fired, "failed": failed, "status": self.status}

    def _run_local_undo(self, name: str, undo: Callable, result: Any) -> bool:
        r = self.mesh._post(f"/undo/{self.execution_id}/{name}", {"phase": "intent"})
        key = (r.json() if r.content else {}).get("idempotency_key") or \
            f"{self.execution_id}:{name}:undo"
        token = _UNDO_KEY.set(key)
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
        finally:
            _UNDO_KEY.reset(token)


# ------------------------------------------------------------------
# The decorator
# ------------------------------------------------------------------
UndoT = Union[str, HttpUndo, Snapshot, Callable[[Any], Any], None]


def step(undo: UndoT = None, *, name: Optional[str] = None, cost: Optional[float] = None,
         records: int = 0, customers: Optional[list] = None, touches: Optional[list] = None,
         irreversible: bool = False, on_commit: bool = False,
         meters: Optional[dict] = None, data: Optional[list] = None):
    """Mark a function as a workflow step.

    undo          URL, HttpUndo(url, body=...), a Python function (gets the
                  step's return value), or None
    cost          estimated cost, checked against the budget guardrail (G-02)
    records       records this step changes (G-03)
    customers     customer ids it touches (G-03)
    touches       systems it touches (G-03)
    irreversible  cannot be undone: needs an approval gate (G-01 / G-04)
    on_commit     run this step only if every other step succeeds (emails,
                  messages, notifications): a failed run never sends it.
                  Checked by guardrails when called; returns None.
    meters        estimates for named budgets (G-08), e.g. {"llm_tokens": 1200}
    data          data tags (G-11), e.g. ["pii"]

    Outside a workflow, the function just runs normally."""
    if undo is None and not irreversible and not on_commit:
        raise ValueError("a step needs undo=..., on_commit=True, or irreversible=True "
                         "(G-01: no undo, no run)")

    def wrap(fn: Callable) -> Callable:
        step_name = name or fn.__name__

        @functools.wraps(fn)
        def inner(*args, **kwargs):
            wf = _CURRENT.get()
            if wf is None:
                return fn(*args, **kwargs)
            return wf.run_step(step_name, fn, args, kwargs, undo=undo, cost=cost,
                               records=records, customers=customers, touches=touches,
                               irreversible=irreversible, on_commit=on_commit,
                               meters=meters, data=data)
        inner.a2a_step = {"name": step_name, "undo": undo, "irreversible": irreversible,
                          "on_commit": on_commit}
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


def _call_fitting(fn: Callable[..., Any], args: tuple, kwargs: dict) -> Any:
    """Call fn with only the step arguments it asks for: read=lambda deal: ...
    works on a step called as move_deal(deal, stage)."""
    try:
        params = inspect.signature(fn).parameters.values()
    except (TypeError, ValueError):
        return fn(*args, **kwargs)
    if any(p.kind in (p.VAR_POSITIONAL, p.VAR_KEYWORD) for p in params):
        return fn(*args, **kwargs)
    positional = [p for p in params if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)]
    names = {p.name for p in params if p.kind != p.POSITIONAL_ONLY}
    use_args = args[:len(positional)]
    taken = {p.name for p in positional[:len(use_args)]}
    use_kwargs = {k: v for k, v in kwargs.items() if k in names and k not in taken}
    return fn(*use_args, **use_kwargs)


def _restorer(restore: Callable[[Any], Any], state: Any, name: str) -> Callable[[Any], Any]:
    def undo(_result: Any) -> Any:
        return restore(state)
    undo.__name__ = f"restore_{name}"
    return undo


def report_meter(name: str, amount: float) -> None:
    """Report real usage for a named budget (G-08), e.g. report_meter("llm_tokens", 1834).
    Adds up if called more than once in the same step."""
    wf = _CURRENT.get()
    if wf is not None:
        wf._actual_meters[name] = wf._actual_meters.get(name, 0.0) + float(amount)


def undo_key() -> Optional[str]:
    """Inside a Python undo: the stable key for this undo. Pass it to the API
    you call (e.g. Stripe's Idempotency-Key) so a repeat is applied once."""
    return _UNDO_KEY.get()