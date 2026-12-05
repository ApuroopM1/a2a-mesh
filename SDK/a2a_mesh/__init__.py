"""A2A-Mesh Python SDK.

Wrap a multi-step agent workflow so that a failure anywhere rolls back every
completed step, in reverse order, and every step passes your policy and
workflow guardrails (G-01 to G-07) before it runs.

    from a2a_mesh import Mesh, step

    mesh = Mesh("http://127.0.0.1:8100", policy_id="allow_all",
                guardrails="checkout_guardrails")

    @step(undo="http://127.0.0.1:8201/release", cost=0)
    def reserve(order): ...

    @step(undo=lambda result: refund(result["charge_id"]), cost=120.0)
    def charge(order): ...

    with mesh.workflow("checkout"):
        reserve(order)
        charge(order)        # if this raises, reserve is undone

Undo can be:
  - a URL, or HttpUndo(url, body=lambda r: {...}): the coordinator calls it
    (durable: survives an SDK crash)
  - a Python function: the SDK calls it with the step's return value
    (runs in this process; if the process dies mid-rollback, the run is
    flagged compensation_failed and an alert is raised)
  - a snapshot (a2a_mesh.strategies.snapshot / version): put back what was
    there before; for updates, edits and config changes
  - on_commit=True instead of an undo: the step runs only if everything else
    succeeded (emails, messages), so a failed run never sends it
  - None: only for irreversible=True steps (they need an approval gate)
"""

from .client import (
    ApprovalPending,
    HttpUndo,
    Snapshot,
    Mesh,
    MeshError,
    StepBlocked,
    Workflow,
    WorkflowHalted,
    current_workflow,
    idempotency_key,
    report_cost,
    report_meter,
    step,
    undo_key,
)

__all__ = [
    "Mesh", "Workflow", "step", "HttpUndo", "Snapshot", "report_cost", "report_meter",
    "idempotency_key", "undo_key",
    "current_workflow",
    "MeshError", "StepBlocked", "WorkflowHalted", "ApprovalPending",
]
__version__ = "0.4.0"