# SRC/Application/replay_engine.py
# A2A Mesh — Pillar 3: Deterministic Replay (minimal)
# Reconstructs the state of an execution at any point by folding the VERIFIED
# event chain from the ledger. Deterministic: same events + same fold = same
# state. Trust comes from verify_chain — replay refuses to run on a broken chain.

import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from SRC.Application.execution_ledger import get_events, verify_chain


def reconstruct_state(execution_id: str, up_to_seq: int | None = None,
                      verify: bool = True) -> dict:
    """Fold events up to `up_to_seq` (inclusive) into a state snapshot.
    up_to_seq=None means fold the whole execution (final state).
    If verify=True, the chain is checked first; replay over a tampered chain
    is refused."""
    if verify:
        v = verify_chain(execution_id)
        if not v.get("valid"):
            return {"execution_id": execution_id, "replay_valid": False,
                    "reason": v.get("reason", "chain invalid")}

    events = get_events(execution_id)
    if up_to_seq is not None:
        events = [e for e in events if e.seq is not None and e.seq <= up_to_seq]

    state = {
        "execution_id": execution_id,
        "replay_valid": True,
        "status": "unknown",
        "completed_agents": [],
        "compensated_agents": [],
        "failed_agent": None,
        "at_seq": None,
        "events_folded": len(events),
    }

    for e in events:
        et = e.event_type
        if et == "WorkflowStarted":
            state["status"] = "running"
        elif et == "AgentCompleted":
            if e.agent_id and e.agent_id not in state["completed_agents"]:
                state["completed_agents"].append(e.agent_id)
        elif et == "AgentFailed":
            state["status"] = "failed"
            state["failed_agent"] = e.agent_id
        elif et == "CompensationFired":
            if e.agent_id:
                if e.agent_id in state["completed_agents"]:
                    state["completed_agents"].remove(e.agent_id)
                if e.agent_id not in state["compensated_agents"]:
                    state["compensated_agents"].append(e.agent_id)
        elif et == "WorkflowCompensated":
            state["status"] = "compensated"
        elif et == "WorkflowCompleted":
            state["status"] = "completed"
        state["at_seq"] = e.seq

    return state


def replay_timeline(execution_id: str) -> list[dict]:
    """State at EVERY step — the reconstruction, step by step. This is the
    demonstrable artifact: state at seq 0, 1, 2 ... N."""
    events = get_events(execution_id)
    max_seq = max((e.seq for e in events if e.seq is not None), default=-1)
    return [reconstruct_state(execution_id, up_to_seq=s, verify=(s == 0))
            for s in range(max_seq + 1)]