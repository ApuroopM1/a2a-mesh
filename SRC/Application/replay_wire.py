# SRC/Application/replay_wire.py
# A2A Mesh - Pillar 3: auto-wire model_call into a live execution.
# Thin wire over replay_store.model_call: validates the execution exists,
# AUTO-ASSIGNS the next model-call seq (from replay_store's own count for that
# execution - deliberately independent of the ledger event seq), then captures
# (LIVE) or reproduces (REPLAY) the call. Additive: no change to how agents run
# or to PlanStep.

from typing import Optional

from SRC.Application.execution_ledger import get_execution
from SRC.Application import replay_store


def _next_seq(execution_id: str) -> int:
    """Next model-call index for this execution = count already captured.
    This is the replay_store's OWN counter, NOT the ledger event seq - the two
    sequences count different things and must not be conflated."""
    return len(replay_store.get_captured(execution_id))


def run_model_step(execution_id: str, prompt: str,
                   mode: str = replay_store.LIVE,
                   seq: Optional[int] = None) -> dict:
    """Run one model step wired into a real execution.

    LIVE   : auto-assign the next seq, call the model, capture it.
    REPLAY : serve the cached response for the given seq without calling the
             model. In REPLAY, seq is required (which captured call to reproduce).
    Returns the model_call result plus the seq that was used.
    """
    get_execution(execution_id)  # raises 404 if the execution is unknown

    if mode == replay_store.REPLAY:
        if seq is None:
            raise ValueError("REPLAY requires an explicit seq to reproduce")
        used_seq = seq
    else:
        # LIVE: auto-assign, unless a caller explicitly pins one
        used_seq = seq if seq is not None else _next_seq(execution_id)

    result = replay_store.model_call(prompt, execution_id, used_seq, mode=mode)
    result["seq"] = used_seq
    return result


def list_model_steps(execution_id: str) -> list[dict]:
    """All captured model calls for an execution, in seq order."""
    return replay_store.get_captured(execution_id)