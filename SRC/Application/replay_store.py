# SRC/Application/replay_store.py
# A2A Mesh — Pillar 3: Model-I/O Replay Store
# Captures each model call (request + response), content-addresses the request,
# and stores it in the replay_store table. On replay, the cached response is
# served WITHOUT calling the model — that is what makes replay deterministic.
#
# COST: the stub model is free (no network, no API). Live mode with the stub
# costs nothing. Only swapping in a real provider would ever cost money, and
# even then replay is always free (served from cache, zero model calls).

import os
import sys
import json
import hashlib
import random

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from SRC.Application.execution_ledger import supabase

REPLAY_TABLE = "replay_store"

LIVE = "live"
REPLAY = "replay"


def _canonical_bytes(obj) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, default=str).encode("utf-8")


def _request_hash(request: dict) -> str:
    return hashlib.sha256(_canonical_bytes(request)).hexdigest()


def _stub_model(prompt: str) -> dict:
    """Free, no-network stand-in for a real LLM. Deterministic in shape but
    includes a random nonce, so two LIVE calls differ — which is exactly what
    makes the replay proof visible: replay must reproduce the SAME nonce."""
    nonce = random.randint(100000, 999999)
    return {
        "text": f"response to: {prompt}",
        "nonce": nonce,
        "model": "stub-model-1",
    }


def model_call(prompt: str, execution_id: str, seq: int,
               mode: str = LIVE, sampling: dict | None = None) -> dict:
    """Perform (LIVE) or reproduce (REPLAY) a model call.

    LIVE   : call the stub model, store request+response in replay_store,
             return the response.
    REPLAY : look up the cached response by (execution_id, seq); serve it
             WITHOUT calling the model. Raises if nothing was captured.
    """
    request = {
        "prompt": prompt,
        "model": "stub-model-1",
        "sampling": sampling or {"temperature": 1.0},
    }
    req_hash = _request_hash(request)

    if mode == REPLAY:
        resp = (supabase.table(REPLAY_TABLE).select("*")
                .eq("execution_id", execution_id).eq("seq", seq)
                .limit(1).execute())
        rows = resp.data or []
        if not rows:
            raise RuntimeError(
                f"replay: no captured model call for execution {execution_id} seq {seq}")
        row = rows[0]
        return {
            "mode": REPLAY,
            "served_from_cache": True,
            "model_called": False,
            "request_hash": row["request_hash"],
            "response": row["response"],
        }

    # LIVE
    response = _stub_model(prompt)
    row = {
        "execution_id": execution_id,
        "seq": seq,
        "request_hash": req_hash,
        "request": request,
        "response": response,
    }
    try:
        supabase.table(REPLAY_TABLE).insert(row).execute()
    except Exception as e:
        # if this (execution_id, seq) was already captured, surface it clearly
        raise RuntimeError(f"replay_store write failed: {e}")

    return {
        "mode": LIVE,
        "served_from_cache": False,
        "model_called": True,
        "request_hash": req_hash,
        "response": response,
    }


def get_captured(execution_id: str) -> list[dict]:
    """All captured model calls for an execution, in order."""
    resp = (supabase.table(REPLAY_TABLE).select("*")
            .eq("execution_id", execution_id).order("seq", desc=False).execute())
    return resp.data or []
