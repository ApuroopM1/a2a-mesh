# patch_plan.py — Pillar 2 step 2a: add register_plan() + POST /plan.
# Inserts a plan-registration block immediately BEFORE the "/event"
# route-replacement section, so it never interferes with that routing surgery.
# Run once from repo root:  py Scripts/patch_plan.py
# Idempotent: refuses to add twice.

import io
import os

PATH = os.path.join("SRC", "Application", "execution_engine.py")

# Anchor: the comment line that introduces the /event auto-compensate wrapper.
# From your file that block starts with this comment.
ANCHOR = "# ---- Auto-trigger: replace the ledger's /event"

BLOCK = '''# ================================================================
# PILLAR 2 — PLAN PERSISTENCE (step 2a)
# The plan is the ordered list of steps a workflow intends to run, each with
# its real do/undo URLs. Persisting it as an event is what lets a fresh
# coordinator later reconstruct "what remains" after a crash. Stored on its
# own event so it lives in the same ledger and is itself auditable.
# ================================================================
class PlanStep(BaseModel):
    agent_id: str
    do_url: str
    undo_url: str
    undo_action: Optional[str] = None


class PlanIn(BaseModel):
    execution_id: str
    workflow_id: str
    steps: list[PlanStep]


def register_plan(execution_id: str, workflow_id: str, steps: list[dict]) -> dict:
    """Record the ordered step plan (with do/undo URLs) for an execution."""
    append_event(
        execution_id=execution_id,
        workflow_id=workflow_id,
        event_type=CompEventType.WorkflowPlanRegistered.value,
        agent_id=None,
        payload={"kind": "workflow_plan", "steps": steps},
    )
    return {"registered_steps": len(steps), "execution_id": execution_id}


def _load_plan(execution_id: str) -> list[dict]:
    """Recover the ordered step plan from the ledger."""
    for e in get_events(execution_id):
        payload = e.payload or {}
        if payload.get("kind") == "workflow_plan":
            return payload.get("steps", [])
    return []


@app.post("/plan")
def post_plan(body: PlanIn):
    """Persist the ordered step plan for an execution."""
    steps = [s.model_dump() for s in body.steps]
    return register_plan(body.execution_id, body.workflow_id, steps)


'''

with io.open(PATH, "r", encoding="utf-8") as f:
    content = f.read()

if "PILLAR 2 — PLAN PERSISTENCE" in content:
    print("Already present — no change made.")
    raise SystemExit(0)

if ANCHOR not in content:
    print("ERROR: anchor not found (the /event replacement comment). No change made.")
    print("Tell Claude — the insert point differs from expected.")
    raise SystemExit(1)

content = content.replace(ANCHOR, BLOCK + ANCHOR, 1)

with io.open(PATH, "w", encoding="utf-8") as f:
    f.write(content)

print("OK: inserted register_plan() + POST /plan before the /event wrapper.")