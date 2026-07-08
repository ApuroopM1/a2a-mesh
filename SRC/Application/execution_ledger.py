# execution_ledger.py
# A2A Mesh — Execution Ledger
# Five operations. Four entities. Five event types. One table. Five APIs.
# Pillar 1: every event is content-hashed and chained to the one before it,
# so the recorded history is tamper-evident and verifiably replayable.

import os
import json
import uuid
import hashlib
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Optional

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from supabase import create_client, Client

load_dotenv()

# ------------------------------------------------------------------
# Storage — one table: execution_events
# ------------------------------------------------------------------
SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_KEY = os.getenv("SUPABASE_KEY")
if not SUPABASE_URL or not SUPABASE_KEY:
    raise RuntimeError("Missing SUPABASE_URL or SUPABASE_KEY in .env")

supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)
TABLE = "execution_events"


# ------------------------------------------------------------------
# Event types — only these five
# ------------------------------------------------------------------
class EventType(str, Enum):
    WorkflowStarted   = "WorkflowStarted"
    AgentStarted      = "AgentStarted"
    AgentCompleted    = "AgentCompleted"
    AgentFailed       = "AgentFailed"
    WorkflowCompleted = "WorkflowCompleted"


# ------------------------------------------------------------------
# Every event carries its own content_hash and a prev_hash pointer to the
# previous event in the same execution. seq is a monotonic counter per
# execution (0-based) that fixes ordering deterministically — the chain is
# always built in seq order, never by wall-clock time.
# ------------------------------------------------------------------
class ExecutionEvent(BaseModel):
    id: str
    execution_id: str
    workflow_id: str
    agent_id: Optional[str] = None
    event_type: str
    payload: dict[str, Any] = Field(default_factory=dict)
    created_at: str
    seq: Optional[int] = None
    prev_hash: Optional[str] = None
    content_hash: Optional[str] = None


# ================================================================
# PILLAR 1 — CONTENT ADDRESSING
# ================================================================
# The hash covers every semantic field of the event plus the previous
# event's hash. The surrogate `id` (a random uuid) is deliberately excluded:
# it is a row identifier, not content. Two logically identical events at the
# same chain position would produce the same hash; position differs via
# prev_hash, so the chain hashes stay unique.
#
# ASSUMPTION: one writer per execution. The coordinator drives a single
# execution's events sequentially, so the read-before-write below never races.
# Concurrent writers to the same execution_id would fork the chain.
# ------------------------------------------------------------------

def _canonical_bytes(obj: Any) -> bytes:
    """Deterministic serialization: sorted keys, no incidental whitespace.
    This is the single most important line in Pillar 1 — if one logical event
    can serialize two ways, you get two hashes for one event and verification
    fails intermittently. sort_keys recurses into nested payload dicts."""
    return json.dumps(
        obj,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=str,
    ).encode("utf-8")


def _normalize_ts(ts: str) -> str:
    """Canonicalize a timestamp so the hash is invariant to how Postgres
    stores and renders it. Postgres timestamptz trims trailing zeros from the
    fractional seconds ('.944700' -> '.9447'), so the string written by Python
    and the string read back differ. We parse whatever form we're given and
    re-emit a fixed 6-digit-microsecond UTC ISO string, identical on both the
    write path and the verify path. This is the fix for the seq-N content-hash
    mismatch: without it, the chain fails whenever microseconds end in a zero."""
    dt = datetime.fromisoformat(ts)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f+00:00")


def _compute_hash(
    execution_id: str,
    workflow_id: str,
    agent_id: Optional[str],
    event_type: str,
    payload: dict[str, Any],
    created_at: str,
    prev_hash: Optional[str],
) -> str:
    content = {
        "execution_id": execution_id,
        "workflow_id": workflow_id,
        "agent_id": agent_id,
        "event_type": event_type,
        "payload": payload,
        "created_at": _normalize_ts(created_at),  # invariant to Postgres rendering
        "prev_hash": prev_hash,
    }
    return hashlib.sha256(_canonical_bytes(content)).hexdigest()


def _latest_row(execution_id: str) -> Optional[dict[str, Any]]:
    """Tail of the chain for this execution, by seq. Gives us both the
    prev_hash to chain from and the seq to increment — one query, no extra
    round-trip beyond what chaining already requires."""
    resp = (
        supabase.table(TABLE)
        .select("*")
        .eq("execution_id", execution_id)
        .order("seq", desc=True)
        .limit(1)
        .execute()
    )
    rows = resp.data or []
    return rows[0] if rows else None


# ================================================================
# THE FIVE OPERATIONS
# ================================================================

def create_execution(workflow_id: str) -> str:
    """Begin a new execution of a workflow. Writes WorkflowStarted.
    Returns the new execution_id."""
    execution_id = str(uuid.uuid4())
    _append(
        execution_id=execution_id,
        workflow_id=workflow_id,
        agent_id=None,
        event_type=EventType.WorkflowStarted,
        payload={},
    )
    return execution_id


def append_event(
    execution_id: str,
    workflow_id: str,
    event_type: EventType,
    agent_id: Optional[str] = None,
    payload: Optional[dict[str, Any]] = None,
) -> ExecutionEvent:
    """Append one event to the ledger. Append-only; never updates."""
    return _append(execution_id, workflow_id, agent_id, event_type, payload or {})


def get_execution(execution_id: str) -> dict[str, Any]:
    """Return a summary of one execution: its id, workflow, event count,
    and current status derived from the latest state."""
    events = get_events(execution_id)
    if not events:
        raise HTTPException(status_code=404, detail=f"No execution '{execution_id}'")
    latest = get_latest_state(execution_id)
    return {
        "execution_id": execution_id,
        "workflow_id": events[0].workflow_id,
        "event_count": len(events),
        "status": latest["status"],
        "started_at": events[0].created_at,
        "ended_at": events[-1].created_at if latest["terminal"] else None,
        "head_hash": events[-1].content_hash,
    }


def get_events(execution_id: str) -> list[ExecutionEvent]:
    """Return all events for an execution in chain order (seq ascending)."""
    resp = (
        supabase.table(TABLE)
        .select("*")
        .eq("execution_id", execution_id)
        .order("seq", desc=False)
        .execute()
    )
    return [_row_to_event(r) for r in (resp.data or [])]


def get_latest_state(execution_id: str) -> dict[str, Any]:
    """Derive current state from the latest event. No stored state — the
    ledger is the source of truth; state is a fold over the events."""
    events = get_events(execution_id)
    if not events:
        raise HTTPException(status_code=404, detail=f"No execution '{execution_id}'")
    last = events[-1]
    et = last.event_type
    terminal = et in ("WorkflowCompleted", "AgentFailed", "WorkflowCompensated")
    if et == "WorkflowCompleted":
        status = "completed"
    elif et == "WorkflowCompensated":
        status = "compensated"
    elif et == "AgentFailed":
        status = "failed"
    else:
        status = "running"
    return {
        "execution_id": execution_id,
        "last_event": last.event_type,
        "last_agent": last.agent_id,
        "status": status,
        "terminal": terminal,
        "at": last.created_at,
    }


def verify_chain(execution_id: str) -> dict[str, Any]:
    """Recompute the hash chain for an execution and confirm it is intact.
    Detects three tampering classes: edited content (hash mismatch),
    deleted/reordered events (seq gap or prev_hash break), and a broken link
    anywhere in the chain. Returns valid=True only if all events verify."""
    events = get_events(execution_id)
    if not events:
        raise HTTPException(status_code=404, detail=f"No execution '{execution_id}'")

    prev_hash: Optional[str] = None
    for i, e in enumerate(events):
        if e.seq != i:
            return {
                "valid": False,
                "reason": f"seq gap: expected {i}, found {e.seq} (event {e.id})",
                "broken_at": i,
                "events": len(events),
            }
        if e.prev_hash != prev_hash:
            return {
                "valid": False,
                "reason": f"prev_hash break at seq {e.seq}",
                "broken_at": e.seq,
                "events": len(events),
            }
        expected = _compute_hash(
            e.execution_id, e.workflow_id, e.agent_id,
            e.event_type, e.payload, e.created_at, prev_hash,
        )
        if expected != e.content_hash:
            return {
                "valid": False,
                "reason": f"content hash mismatch at seq {e.seq} — event was edited",
                "broken_at": e.seq,
                "events": len(events),
            }
        prev_hash = e.content_hash

    return {"valid": True, "events": len(events), "head_hash": prev_hash}


# ---- internal helpers ----
def _append(execution_id, workflow_id, agent_id, event_type, payload) -> ExecutionEvent:
    event_type_str = event_type.value if isinstance(event_type, EventType) else event_type
    created_at = datetime.now(timezone.utc).isoformat()

    prev = _latest_row(execution_id)
    prev_hash = prev.get("content_hash") if prev else None
    seq = (prev.get("seq", -1) + 1) if prev else 0

    content_hash = _compute_hash(
        execution_id, workflow_id, agent_id,
        event_type_str, payload, created_at, prev_hash,
    )

    row = {
        "id": str(uuid.uuid4()),
        "execution_id": execution_id,
        "workflow_id": workflow_id,
        "agent_id": agent_id,
        "event_type": event_type_str,
        "payload": payload,
        "created_at": created_at,
        "seq": seq,
        "prev_hash": prev_hash,
        "content_hash": content_hash,
    }
    try:
        supabase.table(TABLE).insert(row).execute()
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Ledger write failed: {e}")
    return _row_to_event(row)


def _row_to_event(r: dict[str, Any]) -> ExecutionEvent:
    return ExecutionEvent(
        id=str(r["id"]),
        execution_id=str(r["execution_id"]),
        workflow_id=str(r["workflow_id"]),
        agent_id=r.get("agent_id"),
        event_type=r["event_type"],
        payload=r.get("payload") or {},
        created_at=str(r["created_at"]),
        seq=r.get("seq"),
        prev_hash=r.get("prev_hash"),
        content_hash=r.get("content_hash"),
    )


# ================================================================
# THE FIVE APIs (+ verify)
# ================================================================
app = FastAPI(title="A2A Mesh — Execution Ledger", version="1.1.0")
app.add_middleware(
    CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"]
)


class WorkflowIn(BaseModel):
    name: str


class ExecuteIn(BaseModel):
    workflow_id: str


class EventIn(BaseModel):
    execution_id: str
    workflow_id: str
    event_type: EventType
    agent_id: Optional[str] = None
    payload: Optional[dict[str, Any]] = None


@app.post("/workflow")
def post_workflow(body: WorkflowIn):
    workflow_id = str(uuid.uuid4())
    return {"workflow_id": workflow_id, "name": body.name}


@app.post("/execute")
def post_execute(body: ExecuteIn):
    execution_id = create_execution(body.workflow_id)
    return {"execution_id": execution_id, "workflow_id": body.workflow_id, "status": "running"}


@app.post("/event")
def post_event(body: EventIn):
    ev = append_event(
        execution_id=body.execution_id,
        workflow_id=body.workflow_id,
        event_type=body.event_type,
        agent_id=body.agent_id,
        payload=body.payload,
    )
    return {
        "appended": ev.id,
        "event_type": ev.event_type,
        "seq": ev.seq,
        "content_hash": ev.content_hash,
        "at": ev.created_at,
    }


@app.get("/execution/{execution_id}")
def get_execution_api(execution_id: str):
    return get_execution(execution_id)


@app.get("/timeline/{execution_id}")
def get_timeline_api(execution_id: str):
    events = get_events(execution_id)
    if not events:
        raise HTTPException(status_code=404, detail=f"No execution '{execution_id}'")
    return {
        "execution_id": execution_id,
        "workflow_id": events[0].workflow_id,
        "timeline": [
            {
                "seq": e.seq,
                "time": e.created_at,
                "event": e.event_type,
                "agent": e.agent_id,
                "payload": e.payload,
                "content_hash": e.content_hash,
            }
            for e in events
        ],
    }


@app.get("/verify/{execution_id}")
def get_verify_api(execution_id: str):
    """Recompute and verify the hash chain for an execution."""
    return verify_chain(execution_id)


@app.get("/")
def health():
    return {"status": "ok", "service": "a2a-mesh-execution-ledger", "version": "1.1.0"}