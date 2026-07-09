# SRC/Application/forensics.py
# A2A Mesh — Pillar 5: Reliability Control Plane (forensics query layer)
# The operator surface, done as QUERIES over recorded execution rather than
# log archaeology. Every answer is a read over the ledger (P1) — which is
# content-hash verified (tamper-evident), state-reconstructable (P3 replay),
# and carries policy decisions as events (P4). No new mechanism, no new store.
#
# The Bible's promise: "an AI incident becomes a query against recorded
# execution." This module is that query interface.

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from fastapi import HTTPException

from SRC.Application.execution_ledger import get_events, verify_chain
from SRC.Application.replay_engine import reconstruct_state


# ------------------------------------------------------------------
# Operator question 1: give me the full incident report for an execution.
# ------------------------------------------------------------------
def incident_report(execution_id: str) -> dict:
    """The one-call incident summary: what happened, where it broke, what was
    compensated, final state — over a VERIFIED record."""
    events = get_events(execution_id)
    if not events:
        raise HTTPException(status_code=404, detail=f"No execution '{execution_id}'")

    integrity = verify_chain(execution_id)  # is the record itself trustworthy?
    final = reconstruct_state(execution_id, verify=False)

    types = [e.event_type for e in events]
    failed_agent = next((e.agent_id for e in events if e.event_type == "AgentFailed"), None)
    compensated = [e.agent_id for e in events
                   if e.event_type == "CompensationFired" and e.agent_id]
    policy_blocks = [
        {"seq": e.seq, "agent": e.agent_id, **(e.payload or {})}
        for e in events if e.event_type == "PolicyBlocked"
    ]

    return {
        "execution_id": execution_id,
        "workflow_id": events[0].workflow_id,
        "status": final["status"],
        "event_count": len(events),
        "failed_agent": failed_agent,
        "compensated_agents": compensated,
        "policy_blocks": policy_blocks,
        "started_at": events[0].created_at,
        "ended_at": events[-1].created_at,
        # the differentiator: forensics over a cryptographically verified record
        "record_integrity": "VERIFIED" if integrity.get("valid") else "TAMPERED",
        "integrity_detail": integrity,
    }


# ------------------------------------------------------------------
# Operator question 2: what was the state at step N?
# ------------------------------------------------------------------
def state_at(execution_id: str, seq: int) -> dict:
    """Reconstruct the exact state at a given step (P3 replay)."""
    return reconstruct_state(execution_id, up_to_seq=seq, verify=False)


# ------------------------------------------------------------------
# Operator question 3: what happened right before the failure, and which
# policy decision preceded it?
# ------------------------------------------------------------------
def what_preceded_failure(execution_id: str, window: int = 5) -> dict:
    """The events leading up to the failure, plus the last policy decision
    before it — the 'why did this break' view."""
    events = get_events(execution_id)
    if not events:
        raise HTTPException(status_code=404, detail=f"No execution '{execution_id}'")

    fail_idx = next((i for i, e in enumerate(events)
                     if e.event_type == "AgentFailed"), None)
    if fail_idx is None:
        return {"execution_id": execution_id, "failed": False,
                "note": "no failure in this execution"}

    start = max(0, fail_idx - window)
    preceding = [
        {"seq": e.seq, "event": e.event_type, "agent": e.agent_id, "payload": e.payload}
        for e in events[start:fail_idx + 1]
    ]
    # last policy decision at or before the failure
    last_policy = None
    for e in events[:fail_idx + 1]:
        if e.event_type in ("PolicyChecked", "PolicyBlocked"):
            last_policy = {"seq": e.seq, "event": e.event_type, **(e.payload or {})}

    return {
        "execution_id": execution_id,
        "failed": True,
        "failed_at_seq": events[fail_idx].seq,
        "failed_agent": events[fail_idx].agent_id,
        "preceding_events": preceding,
        "last_policy_decision": last_policy,
    }


# ------------------------------------------------------------------
# Operator question 4: is this incident's record intact / tamper-evident?
# ------------------------------------------------------------------
def verify_integrity(execution_id: str) -> dict:
    """Prove the incident record was not altered (P1 hash chain)."""
    result = verify_chain(execution_id)
    return {
        "execution_id": execution_id,
        "integrity": "VERIFIED" if result.get("valid") else "TAMPERED",
        "detail": result,
    }
