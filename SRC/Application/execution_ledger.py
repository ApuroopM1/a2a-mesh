# ledger.py
# A2A Mesh — Execution Ledger
# Five operations. Four entities. Five event types. One table. Five APIs.
# Nothing more.

import os
import uuid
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
# Data model — four entities
#   Workflow        : a named sequence of agents (identified by workflow_id)
#   Execution       : one run of a workflow (identified by execution_id)
#   ExecutionEvent  : one row in the ledger
#   Agent           : the actor on an event (identified by agent_id)
# Workflow and Agent are identity-only in this minimal ledger; the ledger
# records their activity as events. No separate tables — the event carries them.
# ------------------------------------------------------------------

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
# Every event has: EventID, ExecutionID, WorkflowID, Timestamp,
#                  AgentID, EventType, Payload, Metadata
# (id, created_at are assigned by the ledger; metadata lives inside payload
#  to honor the one-table rule.)
# ------------------------------------------------------------------
class ExecutionEvent(BaseModel):
    id: str
    execution_id: str
    workflow_id: str
    agent_id: Optional[str] = None
    # Stored as a plain string: the ledger faithfully records whatever event
    # type was written, including types added by layers built on top of it
    # (e.g. the compensation coordinator's CompensationFired). The five core
    # types live in EventType; extensions register their own.
    event_type: str
    payload: dict[str, Any] = Field(default_factory=dict)
    created_at: str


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
    }


def get_events(execution_id: str) -> list[ExecutionEvent]:
    """Return all events for an execution, oldest first (the timeline)."""
    resp = (
        supabase.table(TABLE)
        .select("*")
        .eq("execution_id", execution_id)
        .order("created_at", desc=False)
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
    # Terminal states include the coordinator's WorkflowCompensated (added by
    # the layer on top of the ledger). Compared as strings so the ledger needs
    # no dependency on the coordinator.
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


# ---- internal helpers ----
def _append(execution_id, workflow_id, agent_id, event_type, payload) -> ExecutionEvent:
    row = {
        "id": str(uuid.uuid4()),
        "execution_id": execution_id,
        "workflow_id": workflow_id,
        "agent_id": agent_id,
        "event_type": event_type.value if isinstance(event_type, EventType) else event_type,
        "payload": payload,
        "created_at": datetime.now(timezone.utc).isoformat(),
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
    )


# ================================================================
# THE FIVE APIs
# ================================================================
app = FastAPI(title="A2A Mesh — Execution Ledger", version="1.0.0")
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
    """Create a workflow identity. In the minimal ledger a workflow is just an
    id + name; it becomes real when it is executed."""
    workflow_id = str(uuid.uuid4())
    return {"workflow_id": workflow_id, "name": body.name}


@app.post("/execute")
def post_execute(body: ExecuteIn):
    """Start an execution of a workflow. Writes WorkflowStarted, returns the id."""
    execution_id = create_execution(body.workflow_id)
    return {"execution_id": execution_id, "workflow_id": body.workflow_id, "status": "running"}


@app.post("/event")
def post_event(body: EventIn):
    """Append one event to the ledger."""
    ev = append_event(
        execution_id=body.execution_id,
        workflow_id=body.workflow_id,
        event_type=body.event_type,
        agent_id=body.agent_id,
        payload=body.payload,
    )
    return {"appended": ev.id, "event_type": ev.event_type, "at": ev.created_at}


@app.get("/execution/{execution_id}")
def get_execution_api(execution_id: str):
    """Return the execution summary + current status."""
    return get_execution(execution_id)


@app.get("/timeline/{execution_id}")
def get_timeline_api(execution_id: str):
    """Return the ordered timeline of events for an execution."""
    events = get_events(execution_id)
    if not events:
        raise HTTPException(status_code=404, detail=f"No execution '{execution_id}'")
    return {
        "execution_id": execution_id,
        "workflow_id": events[0].workflow_id,
        "timeline": [
            {
                "time": e.created_at,
                "event": e.event_type,
                "agent": e.agent_id,
                "payload": e.payload,
            }
            for e in events
        ],
    }


@app.get("/")
def health():
    return {"status": "ok", "service": "a2a-mesh-execution-ledger", "version": "1.0.0"}