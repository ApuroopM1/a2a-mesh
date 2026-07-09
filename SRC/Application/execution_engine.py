# SRC/Application/execution_engine.py  (was coordinator.py)
# A2A Mesh — Compensation Coordinator
# Sits ON TOP of the execution ledger. When an agent fails, it undoes the
# completed steps in reverse order and records the rollback in the ledger.
#
# Two operations. Two new event types. One API. Zero new tables.
# It reuses the ledger for everything: it reads completed steps FROM the
# ledger and writes compensation events BACK to the ledger.

from enum import Enum
from typing import Any, Optional

import httpx
from fastapi import HTTPException
from pydantic import BaseModel

# Reuse the running ledger — same app, same Supabase, same table.
# (SRC package structure: ledger lives at SRC/Application/execution_ledger.py)
import SRC.Application.execution_ledger as ledger
from SRC.Application.execution_ledger import app, get_events, append_event, get_latest_state, EventType

# Integration: the coordinator uses the policy engine to gate steps.
# (policy engine lives at SRC/Application/policy_service.py)
import SRC.Application.policy_service as policy_engine


# ------------------------------------------------------------------
# New event types (the ledger keeps its original five).
# We register them on the ledger's EventType so append_event accepts them.
# ------------------------------------------------------------------
class CompEventType(str, Enum):
    CompensationsRegistered = "CompensationsRegistered"
    CompensationFired       = "CompensationFired"
    WorkflowCompensated     = "WorkflowCompensated"
    PolicyChecked           = "PolicyChecked"    # a step passed policy
    PolicyBlocked           = "PolicyBlocked"    # a step was blocked by policy
    WorkflowPlanRegistered  = "WorkflowPlanRegistered"


# ------------------------------------------------------------------
# The compensation map: what "undo" means for each agent.
# Stored on the WorkflowStarted event's payload — so we add NO new table.
#   { "AgentA": "releaseInventory", "AgentB": "voidContract", ... }
# ------------------------------------------------------------------
def register_compensations(execution_id: str, workflow_id: str, comp_map: dict[str, str]) -> dict:
    """Record the compensation map for an execution. Stored as an event so it
    lives in the same ledger and is itself auditable."""
    append_event(
        execution_id=execution_id,
        workflow_id=workflow_id,
        event_type=CompEventType.CompensationsRegistered.value,
        agent_id=None,
        payload={"compensation_map": comp_map, "kind": "compensation_registration"},
    )
    return {"registered": comp_map, "execution_id": execution_id}


def _load_comp_map(execution_id: str) -> dict[str, str]:
    """Recover the compensation map from the ledger."""
    for e in get_events(execution_id):
        payload = e.payload or {}
        if payload.get("kind") == "compensation_registration":
            return payload.get("compensation_map", {})
    return {}


# ------------------------------------------------------------------
# THE CORE OPERATION
# ------------------------------------------------------------------
def compensate(execution_id: str) -> dict[str, Any]:
    """Undo completed steps in reverse order.

    1. Read the timeline from the ledger.
    2. Find every AgentCompleted step.
    3. For each, in REVERSE order, fire its registered compensation.
    4. Record a CompensationFired event per undo (into the ledger).
    5. Close the execution as WorkflowCompensated.
    """
    events = get_events(execution_id)
    if not events:
        raise HTTPException(status_code=404, detail=f"No execution '{execution_id}'")

    workflow_id = events[0].workflow_id
    comp_map = _load_comp_map(execution_id)

    # Completed steps, in the order they completed.
    completed_agents = [
        e.agent_id for e in events
        if e.event_type == EventType.AgentCompleted and e.agent_id
    ]

    # Fire compensations in REVERSE order — last done, first undone.
    # B1: actually CALL each agent's undo endpoint over HTTP, so compensation
    # visibly reverses real state instead of only logging.
    fired = []
    for agent in reversed(completed_agents):
        target = comp_map.get(agent, {})
        undo_url = target.get("undo_url") if isinstance(target, dict) else None
        undo_action = target.get("undo_action", f"undo_{agent}") if isinstance(target, dict) else str(target)

        result_state = None
        call_ok = None
        if undo_url:
            try:
                resp = httpx.post(undo_url, json={}, timeout=5.0)
                resp.raise_for_status()
                body = resp.json()
                result_state = body.get("state")
                undo_action = body.get("action", undo_action)
                call_ok = True
            except Exception as e:
                call_ok = False
                result_state = {"error": str(e)}

        append_event(
            execution_id=execution_id,
            workflow_id=workflow_id,
            event_type=CompEventType.CompensationFired.value,
            agent_id=agent,
            payload={"undo_action": undo_action, "undo_url": undo_url,
                     "called": call_ok, "resulting_state": result_state},
        )
        fired.append({"agent": agent, "undo_action": undo_action,
                      "called": call_ok, "resulting_state": result_state})

    # Close the execution as compensated.
    append_event(
        execution_id=execution_id,
        workflow_id=workflow_id,
        event_type=CompEventType.WorkflowCompensated.value,
        agent_id=None,
        payload={"compensated_steps": len(fired)},
    )

    return {
        "execution_id": execution_id,
        "status": "compensated",
        "compensations_fired": fired,     # already in reverse (undo) order
        "count": len(fired),
    }


# ================================================================
# API — one new endpoint, plus auto-trigger on AgentFailed
# ================================================================
class CompMapIn(BaseModel):
    execution_id: str
    workflow_id: str
    # Each agent maps to { "undo_url": "...", "undo_action": "..." }.
    # Plain-string values are still accepted (action name only, no HTTP call).
    compensation_map: dict[str, Any]


@app.post("/compensations")
def post_register(body: CompMapIn):
    """Register the compensation map for an execution."""
    return register_compensations(body.execution_id, body.workflow_id, body.compensation_map)


@app.post("/compensate/{execution_id}")
def post_compensate(execution_id: str):
    """Manually trigger compensation for an execution."""
    return compensate(execution_id)


# ---- INTEGRATION: policy management on the coordinator's app ----
# The policy engine's own endpoints live on its separate app; the coordinator
# runs the ledger's app. So we expose policy publish/list here, on THIS app, so
# `coordinator:app` is a single unified surface: policy + coordination + ledger.
@app.post("/policy")
def post_policy(policy: policy_engine.Policy):
    """Publish a versioned policy (authoring), exposed through the coordinator."""
    p = policy_engine.publish_policy(policy)
    return {"published": p.policy_id, "version": p.version, "rules": len(p.rules)}


@app.get("/policy/{policy_id}")
def get_policy(policy_id: str):
    return policy_engine.latest_policy(policy_id)


# ---- INTEGRATION: policy-gated step ----
# This is the heart of the integration. Before a step runs, the coordinator asks
# the policy engine whether it's allowed. If blocked, the step never executes:
# a PolicyBlocked event is recorded and the caller is told. If allowed, a
# PolicyChecked event is recorded and the step proceeds (AgentStarted).
class StepIn(BaseModel):
    execution_id: str
    workflow_id: str
    agent_id: str
    policy_id: str
    payload: dict[str, Any] = {}


@app.post("/step")
def post_step(body: StepIn):
    """Run a step through policy enforcement, then start it if allowed."""
    decision = policy_engine.check_step(
        policy_id=body.policy_id, agent_id=body.agent_id, payload=body.payload)
    if not decision["allowed"]:
        # blocked: record it, do NOT start the agent
        append_event(
            execution_id=body.execution_id, workflow_id=body.workflow_id,
            event_type=CompEventType.PolicyBlocked.value, agent_id=body.agent_id,
            payload={"policy_id": decision["policy_id"],
                     "policy_version": decision["policy_version"],
                     "fired_rule": decision["fired_rule"], "reason": decision["reason"]})
        return {"allowed": False, "agent_id": body.agent_id,
                "fired_rule": decision["fired_rule"], "reason": decision["reason"],
                "action": "step blocked — agent not started"}

    # allowed: record the policy pass, then start the agent
    append_event(
        execution_id=body.execution_id, workflow_id=body.workflow_id,
        event_type=CompEventType.PolicyChecked.value, agent_id=body.agent_id,
        payload={"policy_id": decision["policy_id"],
                 "policy_version": decision["policy_version"],
                 "enforced": decision["enforced"], "reason": decision["reason"]})
    append_event(
        execution_id=body.execution_id, workflow_id=body.workflow_id,
        event_type=EventType.AgentStarted, agent_id=body.agent_id, payload=body.payload)
    return {"allowed": True, "agent_id": body.agent_id,
            "reason": decision["reason"], "action": "policy passed — agent started"}


# ================================================================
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


# ================================================================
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


# ================================================================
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


# ---- Auto-trigger: replace the ledger's /event so an AgentFailed rolls back ----
# The ledger registers POST /event first (on import). FastAPI matches the FIRST
# matching route, so we must REMOVE the ledger's /event before registering ours,
# or the auto-compensation wrapper never runs.
from SRC.Application.execution_ledger import EventIn, post_event as _ledger_post_event  # noqa: E402

# Drop the ledger's original POST /event route.
app.router.routes = [
    r for r in app.router.routes
    if not (getattr(r, "path", None) == "/event" and "POST" in getattr(r, "methods", set()))
]


@app.post("/event")
def post_event_with_autocompensate(body: EventIn):
    """Append an event; if it is AgentFailed, automatically compensate."""
    result = _ledger_post_event(body)
    if body.event_type == EventType.AgentFailed:
        comp = compensate(body.execution_id)
        result["auto_compensation"] = comp
    return result


@app.get("/coordinator")
def coordinator_health():
    return {
        "status": "ok",
        "service": "a2a-mesh-compensation-coordinator",
        "sits_on": "execution-ledger",
        "version": "1.0.0",
    }