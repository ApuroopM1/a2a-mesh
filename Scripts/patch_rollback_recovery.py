# patch_rollback_recovery.py — P2 completion: resume an INTERRUPTED rollback.
# Adds resume_rollback() + GET /rollback_checkpoint + POST /resume_rollback.
# Reuses _load_comp_map, get_events, append_event, httpx — no new deps.
# Inserts before the /event route-replacement section.
# Run once:  py Scripts/patch_rollback_recovery.py   (idempotent)

import io, os

PATH = os.path.join("SRC", "Application", "execution_engine.py")
ANCHOR = "# ---- Auto-trigger: replace the ledger's /event"

BLOCK = '''# ================================================================
# PILLAR 2 — MID-ROLLBACK RECOVERY (completes P2)
# resume_rollback(): a fresh coordinator finishes a compensation that was
# interrupted mid-way. It reads which agents already had their compensation
# fired (CompensationFired events) and fires the REMAINING ones in reverse
# order, then closes the execution as WorkflowCompensated.
#
# This is the backward twin of resume() (forward recovery). Together they make
# P2 recovery complete: a crash at ANY point — mid-run OR mid-rollback — can be
# rehydrated from the ledger and driven to a clean terminal state.
# ================================================================
def rollback_checkpoint(execution_id: str) -> dict:
    """What a fresh coordinator sees for an interrupted rollback."""
    events = get_events(execution_id)
    if not events:
        raise HTTPException(status_code=404, detail=f"No execution '{execution_id}'")

    types = [e.event_type for e in events]
    failed = "AgentFailed" in types
    already_terminal = "WorkflowCompensated" in types

    # agents that succeeded (need compensating), in completion order
    completed = [e.agent_id for e in events
                 if e.event_type == "AgentCompleted" and e.agent_id]
    # agents whose compensation already fired before the crash
    compensated = [e.agent_id for e in events
                   if e.event_type == "CompensationFired" and e.agent_id]

    # remaining to compensate = completed minus already-compensated, REVERSE order
    remaining = [a for a in reversed(completed) if a not in compensated]

    return {
        "execution_id": execution_id,
        "is_rolling_back": failed and not already_terminal,
        "already_terminal": already_terminal,
        "completed": completed,
        "compensated": compensated,
        "remaining_to_compensate": remaining,
    }


def resume_rollback(execution_id: str) -> dict:
    """Finish an interrupted rollback: fire the remaining compensations in
    reverse order, then close as WorkflowCompensated."""
    cp = rollback_checkpoint(execution_id)

    if cp["already_terminal"]:
        return {"execution_id": execution_id, "resumed": False,
                "reason": "already WorkflowCompensated — nothing to resume"}
    if not cp["is_rolling_back"]:
        return {"execution_id": execution_id, "resumed": False,
                "reason": "execution is not in a failed/rolling-back state"}
    if not cp["remaining_to_compensate"]:
        # everything was compensated but the terminal event never got written
        events = get_events(execution_id)
        wf = events[0].workflow_id
        append_event(execution_id=execution_id, workflow_id=wf,
                     event_type=CompEventType.WorkflowCompensated.value,
                     agent_id=None,
                     payload={"compensated_steps": len(cp["compensated"]),
                              "note": "closed by resume_rollback (all undos already fired)"})
        return {"execution_id": execution_id, "resumed": True,
                "compensated_now": [], "note": "only the terminal event was missing"}

    events = get_events(execution_id)
    workflow_id = events[0].workflow_id
    comp_map = _load_comp_map(execution_id)

    compensated_now = []
    for agent in cp["remaining_to_compensate"]:
        target = comp_map.get(agent)
        undo_url = target.get("undo_url") if isinstance(target, dict) else None
        undo_action = (target.get("undo_action", f"undo_{agent}")
                       if isinstance(target, dict) else str(target))
        result_state = None
        call_ok = None
        if undo_url:
            try:
                resp = httpx.post(undo_url, json={}, timeout=5.0)
                resp.raise_for_status()
                body = resp.json()
                result_state = body.get("state")
                call_ok = True
                undo_action = body.get("action", undo_action)
            except Exception as e:
                return {"execution_id": execution_id, "resumed": False,
                        "reason": f"undo failed for {agent}: {e}",
                        "compensated_now": compensated_now}
        append_event(execution_id=execution_id, workflow_id=workflow_id,
                     event_type=CompEventType.CompensationFired.value,
                     agent_id=agent,
                     payload={"undo_action": undo_action, "undo_url": undo_url,
                              "called": call_ok, "resulting_state": result_state,
                              "note": "fired by resume_rollback"})
        compensated_now.append(agent)

    append_event(execution_id=execution_id, workflow_id=workflow_id,
                 event_type=CompEventType.WorkflowCompensated.value,
                 agent_id=None,
                 payload={"compensated_steps": len(cp["compensated"]) + len(compensated_now)})

    return {"execution_id": execution_id, "resumed": True,
            "compensated_now": compensated_now,
            "count": len(compensated_now)}


@app.get("/rollback_checkpoint/{execution_id}")
def get_rollback_checkpoint(execution_id: str):
    return rollback_checkpoint(execution_id)


@app.post("/resume_rollback/{execution_id}")
def post_resume_rollback(execution_id: str):
    return resume_rollback(execution_id)


'''

with io.open(PATH, "r", encoding="utf-8") as f:
    content = f.read()

if "MID-ROLLBACK RECOVERY" in content:
    print("Already present — no change made."); raise SystemExit(0)
if ANCHOR not in content:
    print("ERROR: anchor not found. No change made."); raise SystemExit(1)

content = content.replace(ANCHOR, BLOCK + ANCHOR, 1)
with io.open(PATH, "w", encoding="utf-8") as f:
    f.write(content)
print("OK: resume_rollback() + endpoints added (P2 mid-rollback recovery).")
