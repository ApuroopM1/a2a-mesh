# SRC/Application/execution_engine.py  (was coordinator.py)
# Dec 2026: workflow guardrails G-01..G-07 added (guardrail_service.py).
# A2A Mesh — Compensation Coordinator
# Sits ON TOP of the execution ledger. When an agent fails, it undoes the
# completed steps in reverse order and records the rollback in the ledger.
#
# Two operations. Two new event types. One API. Zero new tables.
# It reuses the ledger for everything: it reads completed steps FROM the
# ledger and writes compensation events BACK to the ledger.

import logging
import os
import socket
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime
from enum import Enum
from typing import Any, Optional

import httpx
from fastapi import HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel

# Reuse the running ledger — same app, same Supabase, same table.
# (SRC package structure: ledger lives at SRC/Application/execution_ledger.py)
import SRC.Application.execution_ledger as ledger
from SRC.Application.execution_ledger import app, get_events, append_event, get_latest_state, EventType, create_execution

# Integration: the coordinator uses the policy engine to gate steps.
# (policy engine lives at SRC/Application/policy_service.py)
import SRC.Application.policy_service as policy_engine

# Workflow guardrails (G-01 to G-07): checked in /step after the policy check.
import SRC.Application.guardrail_service as guardrails

# Phase 1 durability: leases so only one worker drives a run.
import SRC.Application.lease_service as lease_service


# ------------------------------------------------------------------
# PHASE 1 DURABILITY SETTINGS (all overridable by environment variables)
# ------------------------------------------------------------------
log = logging.getLogger("a2a.engine")

UNDO_RETRIES = int(os.getenv("A2A_UNDO_RETRIES", "3"))          # tries per undo call
UNDO_BACKOFF_S = float(os.getenv("A2A_UNDO_BACKOFF_S", "0.5"))  # 0.5s, 1s, 2s ...
UNDO_TIMEOUT_S = float(os.getenv("A2A_UNDO_TIMEOUT_S", "5"))
ALERT_WEBHOOK_URL = os.getenv("A2A_ALERT_WEBHOOK_URL")          # optional (Slack etc.)
LEASE_TTL_S = float(os.getenv("A2A_LEASE_TTL_S", "60"))
WORKER_ID = os.getenv("A2A_WORKER_ID") or f"{socket.gethostname()}-{os.getpid()}"

_lease_store = lease_service.make_store(os.getenv("A2A_LEASE_STORE", "memory"), ledger.supabase)
_lease_depth = threading.local()
_ALERTS: list[dict[str, Any]] = []


def _http_post(url: str, json: Optional[dict] = None, headers: Optional[dict] = None):
    """Every outbound do/undo call goes through here (one place to test)."""
    return httpx.post(url, json=json or {}, headers=headers or {}, timeout=UNDO_TIMEOUT_S)


def _owner() -> str:
    return f"{WORKER_ID}:{threading.get_ident()}"


@contextmanager
def _lease(execution_id: str):
    """Hold the execution's lease while driving it. Re-entrant in one thread,
    so compensate() inside resume_rollback() does not deadlock."""
    depths = getattr(_lease_depth, "d", None)
    if depths is None:
        depths = _lease_depth.d = {}
    depth = depths.get(execution_id, 0)
    if depth == 0 and not _lease_store.acquire(execution_id, _owner(), LEASE_TTL_S):
        raise HTTPException(status_code=409,
                            detail=f"execution '{execution_id}' is being driven by another worker")
    depths[execution_id] = depth + 1
    try:
        yield
    finally:
        depths[execution_id] -= 1
        if depths[execution_id] == 0:
            del depths[execution_id]
            _lease_store.release(execution_id, _owner())


def _alert(kind: str, execution_id: str, detail: dict[str, Any]) -> None:
    """Raise an operator alert: log it, keep it for GET /alerts, and post it
    to A2A_ALERT_WEBHOOK_URL if one is set. Never raises."""
    msg = {"kind": kind, "execution_id": execution_id, "at": time.time(), **detail}
    _ALERTS.append(msg)
    del _ALERTS[:-200]
    log.error("A2A ALERT %s execution=%s %s", kind, execution_id, detail)
    print(f"[A2A ALERT] {kind} execution={execution_id} {detail}")
    if ALERT_WEBHOOK_URL:
        try:
            httpx.post(ALERT_WEBHOOK_URL, json=msg, timeout=3)
        except Exception:
            pass


def _idem_key(execution_id: str, agent: str, kind: str = "undo") -> str:
    """Same execution + agent + kind always gives the same key, so a repeated
    call after a crash is recognised by the service and applied only once."""
    return f"{execution_id}:{agent}:{kind}"


def _call_with_retries(url: str, key: str,
                       body: Optional[dict] = None) -> tuple[bool, Optional[dict], int, Optional[str]]:
    """POST with an Idempotency-Key, retrying with exponential backoff.
    `body` carries what the undo needs (e.g. the charge id). Returns
    (ok, response_body, attempts, last_error)."""
    last_err = None
    for attempt in range(1, UNDO_RETRIES + 1):
        try:
            resp = _http_post(url, json={**(body or {}), "idempotency_key": key},
                              headers={"Idempotency-Key": key})
            resp.raise_for_status()
            try:
                body = resp.json()
            except Exception:
                body = {}
            return True, body, attempt, None
        except Exception as e:
            last_err = str(e)
            if attempt < UNDO_RETRIES and UNDO_BACKOFF_S > 0:
                time.sleep(UNDO_BACKOFF_S * (2 ** (attempt - 1)))
    return False, None, UNDO_RETRIES, last_err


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
    # Workflow guardrails (see Guardrails spec: Ledger events)
    GuardrailsAttached      = "GuardrailsAttached"
    GuardrailChecked        = "GuardrailChecked"
    GuardrailTripped        = "GuardrailTripped"
    ApprovalRequested       = "ApprovalRequested"
    ApprovalDecided         = "ApprovalDecided"
    WorkflowHalted          = "WorkflowHalted"
    # Phase 1 durability
    CompensationIntent         = "CompensationIntent"          # written BEFORE an undo call
    CompensationFailed         = "CompensationFailed"          # one undo failed after retries
    WorkflowCompensationFailed = "WorkflowCompensationFailed"  # rollback could not finish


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
    """Recover the compensation map from the ledger. Several registrations
    are merged in order (the SDK registers one step at a time)."""
    merged: dict[str, Any] = {}
    for e in get_events(execution_id):
        payload = e.payload or {}
        if payload.get("kind") == "compensation_registration":
            merged.update(payload.get("compensation_map", {}))
    return merged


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

    with _lease(execution_id):
        events = get_events(execution_id)          # re-read under the lease
        workflow_id = events[0].workflow_id
        if any(e.event_type == CompEventType.WorkflowCompensated.value for e in events):
            return {"execution_id": execution_id, "status": "compensated",
                    "compensations_fired": [], "count": 0,
                    "note": "already compensated, nothing to do"}
        comp_map = _load_comp_map(execution_id)

        # Completed steps, in the order they completed.
        completed_agents = [
            e.agent_id for e in events
            if e.event_type == EventType.AgentCompleted and e.agent_id
        ]
        # Undos already confirmed (e.g. by an earlier, interrupted rollback).
        already = {e.agent_id for e in events
                   if e.event_type == CompEventType.CompensationFired.value and e.agent_id}

        # Fire compensations in REVERSE order: last done, first undone.
        fired, failed = [], []
        for agent in reversed(completed_agents):
            if agent in already:
                continue
            r = _undo_one(execution_id, workflow_id, agent, comp_map)
            (fired if r["ok"] else failed).append(r)

        return _close_rollback(execution_id, workflow_id, fired, failed, len(already))


def _undo_one(execution_id: str, workflow_id: str, agent: str,
              comp_map: dict[str, Any], note: Optional[str] = None) -> dict[str, Any]:
    """Undo one completed step, safely.

    1. Write CompensationIntent first (write-ahead), so a crash mid-call is
       visible to recovery.
    2. Call the undo endpoint with an Idempotency-Key, retrying with backoff.
    3. Success -> CompensationFired. Failure after all retries -> CompensationFailed.
    """
    target = comp_map.get(agent, {})
    undo_url = target.get("undo_url") if isinstance(target, dict) else None
    if isinstance(target, dict):
        undo_action = target.get("undo_action") or f"undo_{agent}"
    else:
        undo_action = str(target) if target else f"undo_{agent}"
    key = _idem_key(execution_id, agent)

    if isinstance(target, dict) and target.get("mode") == "local":
        # an SDK step whose undo is a Python function: only the SDK process
        # can run it. Record that honestly; the SDK finishes it via /undo.
        prior = [e for e in get_events(execution_id)
                 if e.event_type == CompEventType.CompensationFailed.value and e.agent_id == agent
                 and (e.payload or {}).get("note") == "run by SDK"]
        err = ((prior[-1].payload or {}).get("error") if prior else None) or \
            "local undo: must be run by the SDK process (POST /undo phase=done)"
        append_event(execution_id=execution_id, workflow_id=workflow_id,
                     event_type=CompEventType.CompensationFailed.value, agent_id=agent,
                     payload={"undo_action": undo_action, "idempotency_key": key,
                              "attempts": 0, "error": err, "mode": "local"})
        return {"agent": agent, "undo_action": undo_action, "called": False,
                "ok": False, "attempts": 0, "error": err}

    append_event(execution_id=execution_id, workflow_id=workflow_id,
                 event_type=CompEventType.CompensationIntent.value, agent_id=agent,
                 payload={"idempotency_key": key, "undo_url": undo_url,
                          "undo_action": undo_action})

    undo_body = target.get("undo_body") if isinstance(target, dict) else None
    ok, body, attempts, err = True, None, 0, None
    if undo_url:
        ok, body, attempts, err = _call_with_retries(undo_url, key, undo_body)

    if not ok:
        append_event(execution_id=execution_id, workflow_id=workflow_id,
                     event_type=CompEventType.CompensationFailed.value, agent_id=agent,
                     payload={"undo_action": undo_action, "undo_url": undo_url,
                              "idempotency_key": key, "attempts": attempts, "error": err})
        return {"agent": agent, "undo_action": undo_action, "called": False,
                "ok": False, "attempts": attempts, "error": err}

    result_state = (body or {}).get("state")
    undo_action = (body or {}).get("action", undo_action)
    payload = {"undo_action": undo_action, "undo_url": undo_url,
               "called": True if undo_url else None, "resulting_state": result_state,
               "idempotency_key": key, "attempts": attempts}
    if note:
        payload["note"] = note
    append_event(execution_id=execution_id, workflow_id=workflow_id,
                 event_type=CompEventType.CompensationFired.value, agent_id=agent,
                 payload=payload)
    return {"agent": agent, "undo_action": undo_action, "called": payload["called"],
            "ok": True, "attempts": attempts, "resulting_state": result_state}


def _close_rollback(execution_id: str, workflow_id: str, fired: list[dict],
                    failed: list[dict], already_done: int = 0) -> dict[str, Any]:
    """Close a rollback honestly: WorkflowCompensated only if every undo
    succeeded; otherwise WorkflowCompensationFailed plus an operator alert.
    A failed rollback can be retried later with POST /resume_rollback."""
    if failed:
        agents = [f["agent"] for f in failed]
        append_event(execution_id=execution_id, workflow_id=workflow_id,
                     event_type=CompEventType.WorkflowCompensationFailed.value, agent_id=None,
                     payload={"failed_agents": agents, "compensated_steps": len(fired) + already_done,
                              "retry_with": f"/resume_rollback/{execution_id}"})
        _alert("compensation_failed", execution_id,
               {"failed_agents": agents, "errors": {f["agent"]: f.get("error") for f in failed}})
        return {"execution_id": execution_id, "status": "compensation_failed",
                "compensations_fired": fired, "compensations_failed": failed,
                "count": len(fired)}

    append_event(execution_id=execution_id, workflow_id=workflow_id,
                 event_type=CompEventType.WorkflowCompensated.value, agent_id=None,
                 payload={"compensated_steps": len(fired) + already_done})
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
    # Workflow guardrails (all optional; existing callers are unaffected)
    guardrail_set_id: Optional[str] = None   # attaches the run on first step
    cost: Optional[float] = None             # G-02
    records: int = 0                         # G-03
    customers: list[str] = []                # G-03 (customer ids)
    touches: list[str] = []                  # G-03 (systems)
    irreversible: bool = False               # G-01 / G-04
    sdk_driven: bool = False                 # SDK runs the rollback itself (Phase 2)


def _trip_payload(t: "guardrails.Trip") -> dict[str, Any]:
    return {"guardrail": t.guardrail, "name": t.name, "action": t.action.value,
            "reason": t.reason, "limit": t.limit, "actual": t.actual}


def _halt(execution_id: str, workflow_id: str, agent_id: Optional[str],
          trip: "guardrails.Trip", sdk_driven: bool = False) -> dict[str, Any]:
    """A guardrail tripped mid-run: halt, then roll back every completed step.
    With sdk_driven the SDK runs the rollback itself (so its local undos keep
    exact reverse order); the coordinator still records the halt."""
    run = _get_run(execution_id)
    if run:
        guardrails.mark_halted(run)
    append_event(execution_id=execution_id, workflow_id=workflow_id,
                 event_type=CompEventType.WorkflowHalted.value, agent_id=agent_id,
                 payload={"guardrail": trip.guardrail, "reason": trip.reason,
                          "sdk_driven": sdk_driven})
    if sdk_driven:
        return {"execution_id": execution_id, "status": "rollback_by_sdk"}
    return compensate(execution_id)


def _apply_guardrails(body: StepIn) -> Optional[JSONResponse]:
    """Run G-01..G-07 for this step. Returns a response if the step must not
    start now (blocked / halted / paused); returns None if it may start."""
    run = _get_run(body.execution_id)
    if run is None and body.guardrail_set_id:
        run = guardrails.attach(body.execution_id, body.guardrail_set_id)
        gs = guardrails.get_set(run.set_id, run.version)
        append_event(execution_id=body.execution_id, workflow_id=body.workflow_id,
                     event_type=CompEventType.GuardrailsAttached.value, agent_id=None,
                     payload={"set_id": run.set_id, "version": run.version,
                              "mode": gs.mode.value, "started_at": run.started_at,
                              # full copy of the set, so a restart can rebuild it
                              "set": gs.model_dump(mode="json"),
                              "sdk_driven": body.sdk_driven})
    if run is None:
        return None  # no guardrails on this run

    gset = guardrails.get_set(run.set_id, run.version)
    comp_map = _load_comp_map(body.execution_id)
    spec = guardrails.StepSpec(step=body.agent_id, has_undo=body.agent_id in comp_map,
                               irreversible=body.irreversible, cost=body.cost,
                               records=body.records, customers=body.customers,
                               touches=body.touches)
    v = guardrails.evaluate_step(run, gset, spec)

    if v.outcome == "pass":
        append_event(execution_id=body.execution_id, workflow_id=body.workflow_id,
                     event_type=CompEventType.GuardrailChecked.value, agent_id=body.agent_id,
                     payload={"set_id": run.set_id, "version": run.version,
                              "warnings": [_trip_payload(t) for t in v.warnings],
                              "cost_so_far": run.cost,
                              "spec": spec.model_dump(mode="json")})
        guardrails.start_step(run, spec)
        return None

    t = v.primary
    append_event(execution_id=body.execution_id, workflow_id=body.workflow_id,
                 event_type=CompEventType.GuardrailTripped.value, agent_id=body.agent_id,
                 payload=_trip_payload(t))

    if v.outcome == "pause":
        p = guardrails.request_approval(run, gset, spec, t.reason)
        append_event(execution_id=body.execution_id, workflow_id=body.workflow_id,
                     event_type=CompEventType.ApprovalRequested.value, agent_id=body.agent_id,
                     payload={"step": spec.step, "approvers": p.approvers,
                              "expires_at": p.expires_at, "reason": t.reason,
                              "requested_at": p.requested_at,
                              "spec": spec.model_dump(mode="json")})
        return JSONResponse(status_code=202, content={
            "allowed": False, "status": "awaiting_approval", "agent_id": body.agent_id,
            "guardrail": t.guardrail, "reason": t.reason, "expires_at": p.expires_at})

    if v.outcome == "halt":
        comp = _halt(body.execution_id, body.workflow_id, body.agent_id, t,
                     sdk_driven=body.sdk_driven)
        return JSONResponse(status_code=409, content={
            "allowed": False, "status": "halted", "agent_id": body.agent_id,
            "guardrail": t.guardrail, "reason": t.reason, "rollback": comp})

    return JSONResponse(status_code=403, content={
        "allowed": False, "status": "blocked", "agent_id": body.agent_id,
        "guardrail": t.guardrail, "reason": t.reason,
        "action": "step blocked by guardrail, agent not started"})


@app.post("/step")
def post_step(body: StepIn):
    """Run a step through policy enforcement, then workflow guardrails,
    then start it if both allow."""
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

    # workflow guardrails run after the policy check (G-02..G-07 before each step)
    stop = _apply_guardrails(body)
    if stop is not None:
        return stop

    append_event(
        execution_id=body.execution_id, workflow_id=body.workflow_id,
        event_type=EventType.AgentStarted, agent_id=body.agent_id, payload=body.payload)
    return {"allowed": True, "agent_id": body.agent_id,
            "reason": decision["reason"], "action": "policy passed — agent started"}


# ---- Guardrail management (spec: APIs) ----
@app.post("/guardrails")
def post_guardrails(gset: guardrails.GuardrailSet):
    """Publish a versioned guardrail set."""
    g = guardrails.publish_set(gset)
    on = [k for k, val in g.guardrails.model_dump().items()
          if val is not None and (k != "no_undo_no_run" or val.get("enabled"))]
    return {"set_id": g.set_id, "version": g.version, "mode": g.mode.value, "guardrails_on": on}


@app.get("/guardrails/{set_id}")
def get_guardrails(set_id: str):
    return guardrails.latest_set(set_id)


class RegistrationIn(BaseModel):
    steps: list[guardrails.StepSpec]


@app.post("/guardrails/{set_id}/check-registration")
def post_check_registration(set_id: str, body: RegistrationIn):
    """G-01 at registration: refuse a workflow whose steps have no undo."""
    trips = guardrails.check_registration(guardrails.latest_set(set_id), body.steps)
    return {"ok": not trips, "trips": [_trip_payload(t) for t in trips]}


@app.post("/guardrails/{set_id}/shadow-eval")
def post_guardrails_shadow_eval(set_id: str, proposed: guardrails.GuardrailSet):
    """Replay a proposed set against recorded runs before enforcing it."""
    return guardrails.shadow_eval(proposed)


@app.get("/guardrails/runs/{execution_id}")
def get_guardrail_run(execution_id: str):
    """Live counters for one run (cost, systems, customers, steps, approvals)."""
    run = _get_run(execution_id)
    if run is None:
        raise HTTPException(status_code=404, detail=f"No guardrails on '{execution_id}'")
    return {"execution_id": execution_id, "set_id": run.set_id, "version": run.version,
            "cost": run.cost, "records": run.records, "systems": sorted(run.systems),
            "customers": sorted(run.customers), "steps_started": run.steps_started,
            "completed": run.completed, "pending_approvals": list(run.pending),
            "halted": run.halted}


# ---- Approvals (G-04) ----
def _workflow_id_of(execution_id: str) -> str:
    events = get_events(execution_id)
    if not events:
        raise HTTPException(status_code=404, detail=f"No execution '{execution_id}'")
    return events[0].workflow_id


def _deny(execution_id: str, step: str, outcome: str, by: str, reason: str) -> dict[str, Any]:
    wid = _workflow_id_of(execution_id)
    append_event(execution_id=execution_id, workflow_id=wid,
                 event_type=CompEventType.ApprovalDecided.value, agent_id=step,
                 payload={"decision": outcome, "by": by, "reason": reason})
    trip = guardrails.Trip(guardrail="G-04", name="approval",
                           action=guardrails.Action.halt_and_rollback,
                           reason=f"approval {outcome} for '{step}'")
    # an SDK run is waiting on this decision: on a denial it runs the rollback
    # itself (exact reverse order, Python undos included). An expired approval
    # means the SDK has stopped waiting, so the coordinator rolls back.
    sdk = outcome == "denied" and any(
        e.event_type == CompEventType.GuardrailsAttached.value and (e.payload or {}).get("sdk_driven")
        for e in get_events(execution_id))
    comp = _halt(execution_id, wid, step, trip, sdk_driven=sdk)
    return {"status": "rolled_back", "decision": outcome, "rollback": comp}


def _sweep_expired() -> list[dict[str, Any]]:
    """Expired approvals count as deny: roll those runs back."""
    swept = []
    for p in guardrails.expired_approvals():
        run = _get_run(p.execution_id)
        if run and p.step in run.pending:
            run.pending.pop(p.step, None)
            swept.append({"execution_id": p.execution_id, "step": p.step,
                          **_deny(p.execution_id, p.step, "expired", "system", "approval timed out")})
    return swept


@app.get("/approvals")
def get_approvals(status: str = "pending"):
    """Runs waiting for approval. Expired ones are rolled back first."""
    swept = _sweep_expired()
    pending = [{"execution_id": p.execution_id, "step": p.step, "cost": p.spec.cost,
                "approvers": p.approvers, "reason": p.reason, "expires_at": p.expires_at}
               for p in guardrails.pending_approvals()]
    return {"pending": pending, "expired_and_rolled_back": swept}


class DecisionIn(BaseModel):
    approve: bool
    by: str = "unknown"
    reason: str = ""


@app.post("/approvals/{execution_id}/{step}")
def post_approval(execution_id: str, step: str, body: DecisionIn):
    """Approve: the step starts (after the other guardrails pass).
    Deny or expired: the run halts and rolls back."""
    run = _get_run(execution_id)
    if run is None:
        raise HTTPException(status_code=404, detail=f"No guardrails on '{execution_id}'")
    outcome, spec = guardrails.decide(run, step, body.approve)
    if outcome != "approved":
        return _deny(execution_id, step, outcome, body.by, body.reason)

    wid = _workflow_id_of(execution_id)
    append_event(execution_id=execution_id, workflow_id=wid,
                 event_type=CompEventType.ApprovalDecided.value, agent_id=step,
                 payload={"decision": "approved", "by": body.by, "reason": body.reason})
    gset = guardrails.get_set(run.set_id, run.version)
    v = guardrails.evaluate_step(run, gset, spec)
    if v.outcome != "pass":
        t = v.primary
        append_event(execution_id=execution_id, workflow_id=wid,
                     event_type=CompEventType.GuardrailTripped.value, agent_id=step,
                     payload=_trip_payload(t))
        if v.outcome == "halt":
            return JSONResponse(status_code=409, content={
                "status": "halted", "guardrail": t.guardrail, "reason": t.reason,
                "rollback": _halt(execution_id, wid, step, t)})
        return JSONResponse(status_code=403, content={
            "status": "blocked", "guardrail": t.guardrail, "reason": t.reason})
    append_event(execution_id=execution_id, workflow_id=wid,
                 event_type=CompEventType.GuardrailChecked.value, agent_id=step,
                 payload={"set_id": run.set_id, "version": run.version, "approved_by": body.by,
                          "spec": spec.model_dump(mode="json")})
    guardrails.start_step(run, spec)
    append_event(execution_id=execution_id, workflow_id=wid,
                 event_type=EventType.AgentStarted, agent_id=step, payload={})
    return {"status": "approved", "action": "approval granted, agent started", "step": step}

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

    with _lease(execution_id):
        events = get_events(execution_id)
        workflow_id = events[0].workflow_id

        driven = []
        for step in cp["remaining_steps"]:
            agent = step.get("agent_id")
            do_url = step.get("do_url")
            # perform the real work with an idempotency key (a re-run after a
            # crash is applied once), then record start + completion
            if do_url:
                ok, _body, _attempts, err = _call_with_retries(
                    do_url, _idem_key(execution_id, agent, "do"))
                if not ok:
                    return {"execution_id": execution_id, "resumed": False,
                            "reason": f"do-call failed for {agent}: {err}", "driven": driven}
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
    # a rollback is under way if an agent failed, a guardrail halted the run,
    # or an undo was started or failed (WorkflowCompensationFailed is retryable)
    failed = any(t in types for t in ("AgentFailed", "WorkflowHalted",
                                      "CompensationIntent", "CompensationFailed"))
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
    with _lease(execution_id):
        cp = rollback_checkpoint(execution_id)        # re-read under the lease

        if cp["already_terminal"]:
            return {"execution_id": execution_id, "resumed": False,
                    "reason": "already WorkflowCompensated — nothing to resume"}
        if not cp["is_rolling_back"]:
            return {"execution_id": execution_id, "resumed": False,
                    "reason": "execution is not in a failed/rolling-back state"}

        events = get_events(execution_id)
        workflow_id = events[0].workflow_id
        if not cp["remaining_to_compensate"]:
            # everything was compensated but the terminal event never got written
            append_event(execution_id=execution_id, workflow_id=workflow_id,
                         event_type=CompEventType.WorkflowCompensated.value,
                         agent_id=None,
                         payload={"compensated_steps": len(cp["compensated"]),
                                  "note": "closed by resume_rollback (all undos already fired)"})
            return {"execution_id": execution_id, "resumed": True, "status": "compensated",
                    "compensated_now": [], "note": "only the terminal event was missing"}

        comp_map = _load_comp_map(execution_id)
        fired, failed = [], []
        for agent in cp["remaining_to_compensate"]:
            # same idempotency key as the first attempt: if that call already
            # reached the service before the crash, the service ignores this one
            r = _undo_one(execution_id, workflow_id, agent, comp_map,
                          note="fired by resume_rollback")
            (fired if r["ok"] else failed).append(r)

        closed = _close_rollback(execution_id, workflow_id, fired, failed,
                                 len(cp["compensated"]))
        return {"execution_id": execution_id, "resumed": True, "status": closed["status"],
                "compensated_now": [f["agent"] for f in fired],
                "still_failing": [f["agent"] for f in failed],
                "count": len(fired)}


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
        if (body.payload or {}).get("sdk_driven"):
            result["auto_compensation"] = {"status": "rollback_by_sdk"}
        else:
            result["auto_compensation"] = compensate(body.execution_id)
        run = _get_run(body.execution_id)
        if run:
            guardrails.mark_halted(run)
    elif body.event_type == EventType.AgentCompleted and body.agent_id:
        # fold the finished step into the guardrail counters; actual values
        # (payload.actual_cost) can trip G-02 / G-03 mid-run -> halt + rollback
        run = _get_run(body.execution_id)
        if run and not run.halted:
            gset = guardrails.get_set(run.set_id, run.version)
            actual = (body.payload or {}).get("actual_cost")
            v = guardrails.complete_step(run, gset, body.agent_id,
                                         actual_cost=float(actual) if actual is not None else None)
            for w in v.warnings:
                result.setdefault("guardrail_warnings", []).append(_trip_payload(w))
            if v.outcome == "halt":
                t = v.primary
                append_event(execution_id=body.execution_id, workflow_id=body.workflow_id,
                             event_type=CompEventType.GuardrailTripped.value,
                             agent_id=body.agent_id, payload=_trip_payload(t))
                result["guardrail_halt"] = {
                    "guardrail": t.guardrail, "reason": t.reason,
                    "rollback": _halt(body.execution_id, body.workflow_id, body.agent_id, t,
                                      sdk_driven=bool((body.payload or {}).get("sdk_driven")))}
    return result


# ================================================================
# P5 OPERATOR CONSOLE — read-only dashboard over forensics + audit.
# ================================================================
from fastapi.responses import HTMLResponse as _HTMLResponse  # noqa: E402
from SRC.Application.execution_ledger import supabase as _supabase, TABLE as _TABLE  # noqa: E402
from SRC.Application import forensics as _forensics  # noqa: E402
from SRC.Application import audit as _audit  # noqa: E402


@app.get("/api/executions")
def api_executions(limit: int = 50):
    resp = (_supabase.table(_TABLE).select("execution_id, event_type, created_at")
            .order("created_at", desc=True).limit(1500).execute())
    seen = {}
    order = []
    for row in (resp.data or []):
        eid = row["execution_id"]
        if eid not in seen:
            seen[eid] = {"execution_id": eid, "last_event": row["event_type"],
                         "created_at": row["created_at"], "status": "running"}
            order.append(eid)
        et = row["event_type"]
        # rows are newest first: the first terminal state seen is the current one
        if seen[eid].get("_final"):
            continue
        if et in ("WorkflowCompensated", "WorkflowCompleted", "WorkflowCompensationFailed"):
            seen[eid]["status"] = {"WorkflowCompensated": "compensated",
                                   "WorkflowCompleted": "completed",
                                   "WorkflowCompensationFailed": "compensation_failed"}[et]
            seen[eid]["_final"] = True
        elif et in ("AgentFailed", "WorkflowHalted") and seen[eid]["status"] == "running":
            seen[eid]["status"] = "failed" if et == "AgentFailed" else "halted"
    for v in seen.values():
        v.pop("_final", None)
    return {"executions": [seen[e] for e in order[:limit]]}


@app.get("/api/incident/{execution_id}")
def api_incident(execution_id: str):
    return _forensics.incident_report(execution_id)


@app.get("/api/timeline/{execution_id}")
def api_timeline(execution_id: str):
    events = get_events(execution_id)
    return {"execution_id": execution_id,
            "events": [{"seq": e.seq, "event": e.event_type, "agent": e.agent_id}
                       for e in events]}


@app.get("/api/audit/{execution_id}")
def api_audit(execution_id: str):
    return _audit.build_audit_package(execution_id)


@app.get("/console", response_class=_HTMLResponse)
def console_page():
    return _CONSOLE_HTML


_CONSOLE_HTML = """<!doctype html>
<html><head><meta charset="utf-8"><title>A2A Mesh — Operator Console</title>
<style>
 body{margin:0;font-family:system-ui,Segoe UI,Roboto,sans-serif;background:#0f172a;color:#e2e8f0}
 header{padding:14px 20px;background:#1e293b;border-bottom:1px solid #334155}
 header b{color:#5eead4}
 .wrap{display:flex;height:calc(100vh - 52px)}
 .list{width:340px;border-right:1px solid #334155;overflow:auto}
 .row{padding:10px 16px;border-bottom:1px solid #1e293b;cursor:pointer;font-size:13px}
 .row:hover{background:#1e293b}
 .row.sel{background:#334155}
 .id{font-family:monospace;color:#94a3b8;font-size:11px}
 .pill{display:inline-block;padding:1px 8px;border-radius:10px;font-size:11px;margin-top:4px}
 .compensated{background:#78350f;color:#fed7aa}
 .completed{background:#064e3b;color:#a7f3d0}
 .failed{background:#7f1d1d;color:#fecaca}
 .running{background:#1e3a5f;color:#bfdbfe}
 .detail{flex:1;padding:24px;overflow:auto}
 .badge{display:inline-block;padding:4px 12px;border-radius:6px;font-weight:600;font-size:13px}
 .verified{background:#064e3b;color:#6ee7b7}
 .tampered{background:#7f1d1d;color:#fca5a5}
 h2{margin:0 0 4px} .muted{color:#94a3b8;font-size:12px}
 table{border-collapse:collapse;margin-top:14px;width:100%}
 td,th{text-align:left;padding:4px 10px;border-bottom:1px solid #1e293b;font-size:13px}
 button{background:#0d9488;color:#fff;border:0;padding:8px 14px;border-radius:6px;cursor:pointer;margin-top:16px}
 button:hover{background:#0f766e}
 .kv{margin:2px 0}
 .refresh{float:right;font-size:11px;color:#64748b}
</style></head>
<body>
<header><b>A2A Mesh</b> &nbsp;Operator Console <span class="refresh">auto-refresh: on</span></header>
<div class="wrap">
  <div class="list" id="list"></div>
  <div class="detail" id="detail"><p class="muted">Select an execution to view its incident report.</p></div>
</div>
<script>
let selected=null;
async function loadList(){
  const r=await fetch('/api/executions'); const d=await r.json();
  const el=document.getElementById('list'); el.innerHTML='';
  d.executions.forEach(x=>{
    const div=document.createElement('div');
    div.className='row'+(x.execution_id===selected?' sel':'');
    div.innerHTML=`<div class="id">${x.execution_id.slice(0,18)}…</div>
      <span class="pill ${x.status}">${x.status}</span>`;
    div.onclick=()=>{selected=x.execution_id;loadDetail(x.execution_id);loadList();};
    el.appendChild(div);
  });
}
async function loadDetail(id){
  const el=document.getElementById('detail'); el.innerHTML='<p class="muted">Loading…</p>';
  const r=await fetch('/api/incident/'+id); const d=await r.json();
  const t=await (await fetch('/api/timeline/'+id)).json();
  const badge=d.record_integrity==='VERIFIED'
     ?'<span class="badge verified">● RECORD VERIFIED</span>'
     :'<span class="badge tampered">● TAMPERED</span>';
  let rows=t.events.map(e=>`<tr><td>${e.seq}</td><td>${e.event}</td><td>${e.agent||''}</td></tr>`).join('');
  el.innerHTML=`<h2>Incident</h2><div class="id muted">${id}</div><br>${badge}
    <div style="margin-top:16px">
      <div class="kv"><b>Status:</b> ${d.status}</div>
      <div class="kv"><b>Failed agent:</b> ${d.failed_agent||'—'}</div>
      <div class="kv"><b>Compensated:</b> ${(d.compensated_agents||[]).join(', ')||'—'}</div>
      <div class="kv"><b>Policy blocks:</b> ${(d.policy_blocks||[]).length}</div>
      <div class="kv"><b>Events:</b> ${d.event_count}</div>
    </div>
    <table><tr><th>seq</th><th>event</th><th>agent</th></tr>${rows}</table>
    <button onclick="downloadAudit('${id}')">Download signed audit package</button>`;
}
async function downloadAudit(id){
  const r=await fetch('/api/audit/'+id); const pkg=await r.json();
  const blob=new Blob([JSON.stringify(pkg,null,2)],{type:'application/json'});
  const a=document.createElement('a');
  a.href=URL.createObjectURL(blob); a.download='audit_package_'+id.slice(0,8)+'.json'; a.click();
}
loadList(); setInterval(loadList, 4000);
</script>
</body></html>"""


# ================================================================
# TRANSLATE ENDPOINT — wire the Schema Translator live.
# Ingest a framework tool -> mesh-ready PlanStep (strict 4 fields).
# ================================================================
from SRC.Application import schema_translator as _xlate  # noqa: E402


class TranslateIn(BaseModel):
    tool: dict[str, Any]
    framework: str = "langchain"
    base_url: str = ""
    undo_url: Optional[str] = None
    undo_action: Optional[str] = None


@app.post("/translate/langchain")
def translate_langchain(body: TranslateIn):
    """LangChain tool -> mesh-ready PlanStep. Requires operator compensation
    (the framework has none). Returns a step matching /plan's PlanStep exactly,
    or mesh_ready=False with guidance if compensation is missing."""
    step = _xlate.translate_tool_to_step(body.framework, body.tool, base_url=body.base_url)

    if body.undo_url or body.undo_action:
        step = _xlate.declare_compensation(step, undo_url=body.undo_url,
                                           undo_action=body.undo_action)

    ready = _xlate.mesh_ready(step)
    if not ready:
        return {"mesh_ready": False,
                "reason": "compensation UNDECLARED — a LangChain tool has no undo. "
                          "Supply undo_url and/or undo_action to make it mesh-ready.",
                "translated_step_preview": step}

    # map DOWN to the exact 4 fields /plan's strict PlanStep accepts
    plan_step = {
        "agent_id": step["agent_id"],
        "do_url": step["do_url"],
        "undo_url": step["undo_url"] or "",
        "undo_action": step.get("undo_action"),
    }
    return {"mesh_ready": True,
            "plan_step": plan_step,
            "dropped_metadata": {
                "description": step.get("description"),
                "payload_schema": step.get("payload_schema"),
                "source_framework": step.get("source_framework"),
            }}


# ================================================================
# ROUTE SERVICE — persisted, versioned, reusable workflow templates.
# Register a plan once; launch executions from it by route_id.
# ================================================================
from SRC.Application import route_store as _routes  # noqa: E402


class RouteIn(BaseModel):
    route_id: str
    steps: list[PlanStep]
    compensation_map: dict[str, Any] = {}


class ExecuteRouteIn(BaseModel):
    route_id: str
    version: Optional[int] = None


@app.post("/routes")
def create_route(body: RouteIn):
    """Register a new version of a named route."""
    steps = [s.model_dump() for s in body.steps]
    return _routes.register_route(body.route_id, steps, body.compensation_map)


@app.get("/routes")
def list_all_routes():
    return {"routes": _routes.list_routes()}


@app.get("/routes/{route_id}")
def get_one_route(route_id: str, version: Optional[int] = None):
    r = _routes.get_route(route_id, version)
    if not r:
        raise HTTPException(status_code=404, detail=f"No route '{route_id}'"
                            + (f" v{version}" if version else ""))
    return r


@app.get("/routes/{route_id}/versions")
def get_route_versions(route_id: str):
    return {"route_id": route_id, "versions": _routes.list_versions(route_id)}


@app.post("/execute_route")
def execute_route(body: ExecuteRouteIn):
    """Launch a real execution FROM a stored route — by reference, not by
    re-sending the plan. Creates the execution, registers the route's plan
    and compensation map, returns the execution_id."""
    route = _routes.get_route(body.route_id, body.version)
    if not route:
        raise HTTPException(status_code=404, detail=f"No route '{body.route_id}'")

    wf = str(uuid.uuid4())
    eid = create_execution(wf)
    steps = route["steps"]
    comp_map = route.get("compensation_map") or {}

    register_plan(eid, wf, steps)
    if comp_map:
        register_compensations(eid, wf, comp_map)

    return {
        "execution_id": eid,
        "workflow_id": wf,
        "route_id": route["route_id"],
        "route_version": route["version"],
        "steps": len(steps),
    }


# ============================================================
# SNAPSHOT SERVICE — lightweight signed state digests (tamper-evident).
# Capture a signed snapshot; list them; verify one with only the public key.
# ============================================================
from SRC.Application import snapshot_store as _snapshots  # noqa: E402


class SnapshotIn(BaseModel):
    execution_id: str


class SnapshotVerifyIn(BaseModel):
    snapshot: dict[str, Any]
    public_key: Optional[str] = None


@app.post("/snapshots")
def create_snapshot(body: SnapshotIn):
    """Capture + sign a snapshot of the execution's current state."""
    return _snapshots.capture_snapshot(body.execution_id)


@app.get("/snapshots/{execution_id}")
def get_snapshots(execution_id: str):
    return {"execution_id": execution_id,
            "snapshots": _snapshots.list_snapshots(execution_id)}


@app.post("/snapshots/verify")
def verify_snapshot_ep(body: SnapshotVerifyIn):
    """Independently verify a posted snapshot (only the public key needed)."""
    return _snapshots.verify_snapshot(body.snapshot, body.public_key)


# ===============================================================
# MODEL STEP WIRE — run a captured model call inside a live execution.
# LIVE auto-assigns the next seq; REPLAY reproduces a captured call by seq.
# ================================================================
from SRC.Application import replay_wire as _rwire  # noqa: E402


class ModelStepIn(BaseModel):
    execution_id: str
    prompt: str
    mode: str = "live"
    seq: Optional[int] = None


@app.post("/model_step")
def run_model_step_ep(body: ModelStepIn):
    """Run one model step wired into a live execution (LIVE auto-seq or REPLAY)."""
    try:
        return _rwire.run_model_step(
            body.execution_id, body.prompt, mode=body.mode, seq=body.seq)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except RuntimeError as e:
        raise HTTPException(status_code=409, detail=str(e))


@app.get("/model_step/{execution_id}")
def list_model_steps_ep(execution_id: str):
    return {"execution_id": execution_id,
            "captured": _rwire.list_model_steps(execution_id)}


@app.get("/coordinator")
def coordinator_health():
    return {
        "status": "ok",
        "service": "a2a-mesh-compensation-coordinator",
        "sits_on": "execution-ledger",
        "guardrails": "G-01 to G-07",
        "version": "1.2.0",
        "durability": "retries, idempotency, leases, recovery",
    }

# ================================================================
# PHASE 1 DURABILITY: survive a coordinator restart
#   1. Guardrail counters and pending approvals are rebuilt from the ledger.
#   2. recover_all() finds runs stuck mid-rollback and finishes them.
#   3. GET /alerts lists compensation failures for operators.
#   4. GET /execution/{id} knows the new states.
# ================================================================
_ROLLBACK_MARKERS = ("AgentFailed", "WorkflowHalted", "CompensationIntent", "CompensationFailed")
_TERMINAL = ("WorkflowCompleted", "WorkflowCompensated")


def _rebuild_run(execution_id: str) -> Optional["guardrails.RunState"]:
    """Fold the ledger events back into a guardrail RunState. Returns None
    if this execution never had guardrails attached."""
    events = get_events(execution_id)
    run, gset = None, None
    for e in events:
        et, pl = e.event_type, (e.payload or {})
        if et == CompEventType.GuardrailsAttached.value:
            if pl.get("set"):
                gset = guardrails.restore_set(guardrails.GuardrailSet(**pl["set"]))
            else:
                gset = guardrails.get_set(pl["set_id"], pl["version"])
            run = guardrails.RunState(execution_id=execution_id, set_id=pl["set_id"],
                                      version=pl["version"],
                                      started_at=pl.get("started_at") or time.time())
        elif run is None:
            continue
        elif et == CompEventType.GuardrailChecked.value and pl.get("spec"):
            guardrails.start_step(run, guardrails.StepSpec(**pl["spec"]))
        elif et == CompEventType.ApprovalRequested.value and pl.get("spec"):
            spec = guardrails.StepSpec(**pl["spec"])
            run.pending[spec.step] = guardrails.PendingApproval(
                execution_id=execution_id, step=spec.step, spec=spec,
                approvers=pl.get("approvers", []), reason=pl.get("reason", ""),
                requested_at=pl.get("requested_at", run.started_at),
                expires_at=pl["expires_at"])
        elif et == CompEventType.ApprovalDecided.value and e.agent_id:
            run.pending.pop(e.agent_id, None)
            if pl.get("decision") == "approved":
                run.approved.add(e.agent_id)
        elif et == EventType.AgentCompleted and e.agent_id and gset is not None:
            actual = pl.get("actual_cost")
            guardrails.complete_step(run, gset, e.agent_id,
                                     actual_cost=float(actual) if actual is not None else None)
        elif et in ("AgentFailed", "WorkflowHalted", "WorkflowCompensated"):
            guardrails.mark_halted(run)
    return guardrails.register_run(run) if run else None


def _get_run(execution_id: str) -> Optional["guardrails.RunState"]:
    """The run's guardrail state: from memory, or rebuilt from the ledger
    after a restart. Counters and approvals are never lost."""
    run = guardrails.get_run(execution_id)
    if run is not None:
        return run
    try:
        return _rebuild_run(execution_id)
    except HTTPException:
        return None


_RECOVERY_SIGNALS = list(_ROLLBACK_MARKERS) + ["GuardrailsAttached"]


def _all_execution_ids(page: int = 1000) -> list[str]:
    """Executions that might need recovery: those with a rollback marker or
    guardrails attached. Found by event type (not by 'newest N rows'), and
    paged, so old stuck runs are never missed however big the ledger gets."""
    seen, order, start = set(), [], 0
    while True:
        resp = (ledger.supabase.table(ledger.TABLE).select("execution_id, event_type, created_at")
                .in_("event_type", _RECOVERY_SIGNALS)
                .order("created_at", desc=False).range(start, start + page - 1).execute())
        rows = resp.data or []
        for row in rows:
            if row["execution_id"] not in seen:
                seen.add(row["execution_id"])
                order.append(row["execution_id"])
        if len(rows) < page:
            return order
        start += page


def recover_all() -> dict[str, Any]:
    """Run after a crash or restart. For every execution in the ledger:
      - stuck mid-rollback  -> finish the rollback (idempotent undos)
      - waiting on approval -> rebuild its guardrail state so /approvals sees it
    Runs another worker is driving are skipped, not touched."""
    recovered, failed, busy, rebuilt = [], [], [], []
    for eid in _all_execution_ids():
        types_ = [e.event_type for e in get_events(eid)]
        if not types_ or any(t in types_ for t in _TERMINAL):
            continue
        if CompEventType.GuardrailsAttached.value in types_ and guardrails.get_run(eid) is None:
            if _rebuild_run(eid):
                rebuilt.append(eid)
        if not any(t in types_ for t in _ROLLBACK_MARKERS):
            continue                       # still running forward: not ours to touch
        try:
            r = resume_rollback(eid)
        except HTTPException as ex:
            if ex.status_code == 409:
                busy.append(eid)
                continue
            raise
        if r.get("status") == "compensated":
            recovered.append({"execution_id": eid, "compensated_now": r.get("compensated_now", [])})
        elif r.get("status") == "compensation_failed":
            failed.append({"execution_id": eid, "still_failing": r.get("still_failing", [])})
    return {"recovered": recovered, "still_failing": failed, "skipped_busy": busy,
            "guardrail_runs_rebuilt": rebuilt, "worker": WORKER_ID}


@app.post("/recover")
def post_recover():
    """Finish every rollback a crash left half done. Safe to call any time."""
    return recover_all()


if os.getenv("A2A_RECOVER_ON_STARTUP", "0") == "1":
    @app.on_event("startup")
    def _recover_on_startup():
        try:
            out = recover_all()
            print(f"[A2A] startup recovery: {len(out['recovered'])} recovered, "
                  f"{len(out['still_failing'])} still failing")
        except Exception as ex:          # never block startup
            log.exception("startup recovery failed: %s", ex)


@app.get("/alerts")
def get_alerts(limit: int = 50):
    """Recent operator alerts (compensation failures), newest first."""
    return {"alerts": list(reversed(_ALERTS[-limit:])), "webhook": bool(ALERT_WEBHOOK_URL)}


# ---- GET /execution/{id}: replace the ledger's version so it knows the new states
app.router.routes = [
    r for r in app.router.routes
    if not (getattr(r, "path", None) == "/execution/{execution_id}"
            and "GET" in getattr(r, "methods", set()))
]


def _status_of(types_: list[str]) -> str:
    for t in reversed(types_):
        if t == "WorkflowCompleted":
            return "completed"
        if t == "WorkflowCompensated":
            return "compensated"
        if t == "WorkflowCompensationFailed":
            return "compensation_failed"
    if any(t in types_ for t in ("CompensationIntent", "CompensationFired", "CompensationFailed")):
        return "rolling_back"
    if "WorkflowHalted" in types_:
        return "halted"
    if "AgentFailed" in types_:
        return "failed"
    return "running"


@app.get("/execution/{execution_id}")
def get_execution_status(execution_id: str):
    events = get_events(execution_id)
    if not events:
        raise HTTPException(status_code=404, detail=f"No execution '{execution_id}'")
    types_ = [e.event_type for e in events]
    status = _status_of(types_)
    run = _get_run(execution_id)
    if status == "running" and run and run.pending:
        status = "awaiting_approval"
    return {
        "execution_id": execution_id,
        "workflow_id": events[0].workflow_id,
        "event_count": len(events),
        "status": status,
        "started_at": events[0].created_at,
        "ended_at": events[-1].created_at if status in ("completed", "compensated") else None,
        "lease": _lease_store.holder(execution_id),
    }


# ================================================================
# PHASE 2: SDK-DRIVEN ROLLBACK, one undo at a time
#   phase "run"    -> the coordinator runs this step's URL undo (retries, key)
#   phase "intent" -> the SDK is about to run a local (Python) undo
#   phase "done"   -> the SDK reports how its local undo went
# The SDK calls these in exact reverse order, then POST /resume_rollback to
# close the run. If the SDK dies part way, /recover finishes the URL undos and
# flags the local ones as compensation_failed (with an alert).
# ================================================================
class UndoIn(BaseModel):
    phase: str = "run"                   # run | intent | done
    ok: bool = True
    error: Optional[str] = None
    result: Optional[dict[str, Any]] = None


@app.post("/undo/{execution_id}/{agent}")
def post_undo_one(execution_id: str, agent: str, body: UndoIn):
    events = get_events(execution_id)
    if not events:
        raise HTTPException(status_code=404, detail=f"No execution '{execution_id}'")
    with _lease(execution_id):
        events = get_events(execution_id)
        wid = events[0].workflow_id
        if any(e.event_type == CompEventType.CompensationFired.value and e.agent_id == agent
               for e in events):
            return {"agent": agent, "ok": True, "already": True}
        comp_map = _load_comp_map(execution_id)
        if agent not in comp_map:
            raise HTTPException(status_code=404, detail=f"No undo registered for '{agent}'")
        key = _idem_key(execution_id, agent)
        if body.phase == "run":
            return _undo_one(execution_id, wid, agent, comp_map, note="fired by SDK")
        if body.phase == "intent":
            append_event(execution_id=execution_id, workflow_id=wid,
                         event_type=CompEventType.CompensationIntent.value, agent_id=agent,
                         payload={"idempotency_key": key, "mode": "local"})
            return {"agent": agent, "idempotency_key": key}
        if body.phase == "done":
            et = (CompEventType.CompensationFired if body.ok
                  else CompEventType.CompensationFailed).value
            append_event(execution_id=execution_id, workflow_id=wid, event_type=et,
                         agent_id=agent,
                         payload={"mode": "local", "idempotency_key": key,
                                  "called": True, "resulting_state": body.result,
                                  "error": body.error, "note": "run by SDK"})
            return {"agent": agent, "ok": body.ok}
        raise HTTPException(status_code=422, detail="phase must be run, intent or done")