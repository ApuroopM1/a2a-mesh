# patch_resume.py — Pillar 2 step 2b: add checkpoint() + resume() + endpoints.
# Inserts before the "/event" route-replacement section (same safe spot as 2a).
# Run once from repo root:  py Scripts/patch_resume.py
# Idempotent: refuses to add twice.

import io
import os

PATH = os.path.join("SRC", "Application", "execution_engine.py")
ANCHOR = "# ---- Auto-trigger: replace the ledger's /event"

BLOCK = '''# ================================================================
# PILLAR 2 — CHECKPOINT & RESUME (step 2b)
# checkpoint(): read the persisted plan and the completed steps from the
#   ledger; "remaining" = planned agents that have not completed, in order.
# resume(): a FRESH coordinator drives the remaining steps to completion —
#   this is the rehydrate-and-continue path the Bible's Pillar 2 claims.
#
# SCOPE (honest): resume handles FORWARD continuation of a workflow that was
# interrupted mid-run. It does NOT resume a workflow that crashed mid-ROLLBACK
# (recovering an interrupted compensation is Pillar 3 territory). Terminal
# executions (completed/failed/compensated) are returned as-is, nothing re-run.
# ================================================================
def checkpoint(execution_id: str) -> dict:
    """Reconstruct resumable state from the ledger: what completed, what
    remains per the persisted plan, and current status."""
    events = get_events(execution_id)
    if not events:
        raise HTTPException(status_code=404, detail=f"No execution '{execution_id}'")

    plan = _load_plan(execution_id)               # ordered list of step dicts
    plan_ids = [s.get("agent_id") for s in plan]

    completed = [e.agent_id for e in events
                 if e.event_type == EventType.AgentCompleted.value and e.agent_id]

    state = get_latest_state(execution_id)
    status = state["status"]

    remaining = [s for s in plan if s.get("agent_id") not in completed]

    return {
        "execution_id": execution_id,
        "plan_found": bool(plan),
        "planned": plan_ids,
        "completed": completed,
        "remaining": [s.get("agent_id") for s in remaining],
        "remaining_steps": remaining,   # full specs for the resumer
        "status": status,
        "terminal": state["terminal"],
    }


def resume(execution_id: str) -> dict:
    """Rehydrate from the ledger and drive the remaining steps to completion.
    Refuses if there is no persisted plan, or if the execution is already
    terminal (nothing to resume)."""
    cp = checkpoint(execution_id)

    if not cp["plan_found"]:
        return {"execution_id": execution_id, "resumed": False,
                "reason": "no persisted plan — cannot know remaining steps"}
    if cp["terminal"]:
        return {"execution_id": execution_id, "resumed": False,
                "reason": f"execution already terminal ({cp['status']}) — nothing to resume"}
    if not cp["remaining_steps"]:
        return {"execution_id": execution_id, "resumed": False,
                "reason": "no remaining steps — plan already fully executed"}

    events = get_events(execution_id)
    workflow_id = events[0].workflow_id

    driven = []
    for step in cp["remaining_steps"]:
        agent = step.get("agent_id")
        do_url = step.get("do_url")
        # perform the real work (mocks accept empty body via defaults),
        # then record start + completion exactly as the original run does
        if do_url:
            try:
                httpx.post(do_url, json={}, timeout=5.0)
            except Exception as e:
                return {"execution_id": execution_id, "resumed": False,
                        "reason": f"do-call failed for {agent}: {e}", "driven": driven}
        append_event(execution_id=execution_id, workflow_id=workflow_id,
                     event_type=EventType.AgentStarted, agent_id=agent)
        append_event(execution_id=execution_id, workflow_id=workflow_id,
                     event_type=EventType.AgentCompleted, agent_id=agent)
        driven.append(agent)

    append_event(execution_id=execution_id, workflow_id=workflow_id,
                 event_type=EventType.WorkflowCompleted, agent_id=None)

    return {"execution_id": execution_id, "resumed": True,
            "drove_to_completion": driven, "count": len(driven)}


@app.get("/checkpoint/{execution_id}")
def get_checkpoint(execution_id: str):
    """Return the resumable checkpoint for an execution."""
    return checkpoint(execution_id)


@app.post("/resume/{execution_id}")
def post_resume(execution_id: str):
    """Rehydrate and drive the remaining steps to completion."""
    return resume(execution_id)


'''

with io.open(PATH, "r", encoding="utf-8") as f:
    content = f.read()

if "PILLAR 2 — CHECKPOINT & RESUME" in content:
    print("Already present — no change made.")
    raise SystemExit(0)

if ANCHOR not in content:
    print("ERROR: anchor not found. No change made.")
    raise SystemExit(1)

content = content.replace(ANCHOR, BLOCK + ANCHOR, 1)

with io.open(PATH, "w", encoding="utf-8") as f:
    f.write(content)

print("OK: inserted checkpoint() + resume() + /checkpoint + /resume endpoints.")
