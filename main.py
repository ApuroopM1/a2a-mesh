# main.py
# A2A Mesh — Phase 0 Alpha: minimal capture proxy
# Listens for incoming agent events, prints them to console, saves to Supabase.

import os
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Header, Depends
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from supabase import create_client, Client

load_dotenv()  # Reads the .env file into environment variables


# ============================================================
# 1) SUPABASE CONFIGURATION — paste your values here
# ============================================================
# In your Supabase dashboard, go to: Project Settings → API
#   • Copy "Project URL"              → paste into SUPABASE_URL below
#   • Copy "service_role secret" key  → paste into SUPABASE_KEY below
#
# IMPORTANT: the service_role key has full admin access to your database.
# Do NOT commit this file to a public Git repo with the key filled in.
# (We'll switch to environment variables before that becomes a problem.)

SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_KEY = os.getenv("SUPABASE_KEY")

if not SUPABASE_URL or not SUPABASE_KEY:
    raise RuntimeError(
        "Missing SUPABASE_URL or SUPABASE_KEY. "
        "Make sure your .env file exists and has both values set."
    )

supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

# ---- API key auth ----
A2A_MESH_API_KEY = os.getenv("A2A_MESH_API_KEY")

if not A2A_MESH_API_KEY:
    raise RuntimeError(
        "Missing A2A_MESH_API_KEY. Set it in .env (local) or as an env var (Cloud Run)."
    )


def require_api_key(x_api_key: Optional[str] = Header(default=None)) -> None:
    """Reject requests without the correct X-API-Key header."""
    if x_api_key != A2A_MESH_API_KEY:
        raise HTTPException(
            status_code=401,
            detail="Missing or invalid API key. Provide a valid 'X-API-Key' header.",
        )


# ============================================================
# 2) DATA SHAPE — what an incoming event looks like
# ============================================================
# This mirrors the A2A Mesh proxy interception interface from your PRD.
# Any caller POSTing to /events must send JSON matching these fields.

class AgentEvent(BaseModel):
    transaction_id: str = Field(..., description="Unique id for this multi-step transaction")
    source_agent: str = Field(..., description="The agent initiating the call")
    target_agent: str = Field(..., description="The agent being called")
    current_step: int = Field(..., description="Step index within the transaction")
    payload: Dict[str, Any] = Field(default_factory=dict, description="Free-form structured payload")
    timestamp: Optional[str] = Field(default=None, description="ISO 8601 timestamp; auto-filled if omitted")

# ============================================================
# 2.5) POLICY DEFINITIONS — rules that gate incoming events
# ============================================================
# Each policy is a function that takes an AgentEvent and returns either:
#   - None, if the event is allowed (policy passes)
#   - A string explaining why the event is rejected (policy fails)
#
# At runtime, every incoming event is evaluated against every policy
# in POLICIES (in order). The first failing policy wins; the event is
# rejected with a 403 Forbidden and never reaches the database.

def policy_no_sensitive_fields(event: AgentEvent) -> Optional[str]:
    """Reject events whose payload contains forbidden field names."""
    FORBIDDEN_FIELDS = {"ssn", "credit_card", "password", "api_key"}
    found = FORBIDDEN_FIELDS.intersection(event.payload.keys())
    if found:
        return f"Payload contains forbidden field(s): {', '.join(sorted(found))}"
    return None


def policy_max_step_budget(event: AgentEvent) -> Optional[str]:
    """Reject events where current_step exceeds a runaway-loop budget."""
    MAX_STEPS = 50
    if event.current_step > MAX_STEPS:
        return f"current_step={event.current_step} exceeds budget of {MAX_STEPS}"
    return None


def policy_allowed_source_agents(event: AgentEvent) -> Optional[str]:
    """Reject events from source agents not in the allow-list."""
    ALLOWED_PREFIXES = ("gemini-", "vertex-", "test-")
    if not event.source_agent.startswith(ALLOWED_PREFIXES):
        return (
            f"source_agent '{event.source_agent}' is not in allow-list "
            f"(must start with one of: {', '.join(ALLOWED_PREFIXES)})"
        )
    return None


# The active policy set. Order matters — first failure wins.
POLICIES = [
    policy_no_sensitive_fields,
    policy_max_step_budget,
    policy_allowed_source_agents,
]


def evaluate_policies(event: AgentEvent) -> Optional[str]:
    """Run an event through every policy. Return None if all pass, or the first
    rejection reason if any fail."""
    for policy in POLICIES:
        reason = policy(event)
        if reason is not None:
            return f"[{policy.__name__}] {reason}"
    return None

def log_policy_decision(
    event: AgentEvent,
    decision: str,
    policy_name: Optional[str] = None,
    reason: Optional[str] = None,
) -> None:
    """
    Write a single policy decision to the audit table.
    Failures are logged to console but do NOT raise — audit logging
    must never block the main flow.
    """
    record = {
        "transaction_id": event.transaction_id,
        "source_agent": event.source_agent,
        "target_agent": event.target_agent,
        "current_step": event.current_step,
        "decision": decision,
        "policy_name": policy_name,
        "reason": reason,
        "payload": event.payload,
    }
    try:
        supabase.table("policy_decisions").insert(record).execute()
    except Exception as e:
        # Audit failure is logged but never breaks the request
        print(f"  [!] Audit log write failed: {e}")

# ============================================================
# 3) THE FASTAPI APP
# ============================================================

app = FastAPI(
    title="A2A Mesh — Capture Proxy",
    description="Phase 0 alpha. Captures agent events, prints them, persists to Supabase.",
    version="0.0.1",
)

# Allow the dashboard (running as a local file or other origin) to read from the proxy.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],          # for local dev / demo; tighten before production
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/")
def health_check():
    """Quick health check so you can confirm the server is running."""
    return {"status": "ok", "service": "a2a-mesh-capture", "version": "0.0.1"}

@app.get("/public/stats")
def public_stats(limit: int = 10):
    """
    PUBLIC, no-auth endpoint for the demo dashboard.

    Returns ONLY aggregate counts and a sanitized recent-activity feed.
    Deliberately excludes: transaction_ids, payloads, tool arguments,
    and source/target agent identities. Anything sensitive stays behind
    the auth-gated /decisions and /events endpoints.
    """
    try:
        response = (
            supabase.table("policy_decisions")
            .select("decision, policy_name, decided_at, payload")
            .order("decided_at", desc=True)
            .limit(200)
            .execute()
        )
    except Exception as e:
        print(f"  [!] Supabase query failed: {e}")
        raise HTTPException(status_code=500, detail="Failed to load public stats.")

    rows = response.data or []

    total = len(rows)
    allowed = sum(1 for d in rows if d.get("decision") == "allowed")
    blocked = sum(1 for d in rows if d.get("decision") == "rejected")

    # Build a sanitized recent feed: only safe-to-expose fields.
    recent = []
    for d in rows[:limit]:
        # Extract just the tool name from the payload, nothing else.
        tool = None
        payload = d.get("payload") or {}
        if isinstance(payload, dict):
            tool = payload.get("tool")
        recent.append({
            "tool": tool or "unknown",
            "decision": "allowed" if d.get("decision") == "allowed" else "blocked",
            "policy": d.get("policy_name"),   # only set on blocks; safe (it's a rule name, not data)
            "timestamp": d.get("decided_at"),
        })

    return {
        "service": "a2a-mesh",
        "total_decisions": total,
        "allowed": allowed,
        "blocked": blocked,
        "recent": recent,
    }


@app.post("/events")
def capture_event(event: AgentEvent, _: None = Depends(require_api_key)):
    """
    Receives an agent event, prints it to your console, and saves it to Supabase.
    """
    # Auto-fill timestamp if the caller didn't provide one.
    if not event.timestamp:
        event.timestamp = datetime.now(timezone.utc).isoformat()

   
    # ---- Policy evaluation: gate the event before any side effects ----
    rejection_reason = evaluate_policies(event)

    if rejection_reason:
        # Parse "[policy_name] reason text" → ("policy_name", "reason text")
        policy_name = None
        reason_text = rejection_reason
        if rejection_reason.startswith("[") and "]" in rejection_reason:
            close = rejection_reason.index("]")
            policy_name = rejection_reason[1:close]
            reason_text = rejection_reason[close + 1:].strip()

        # Audit the rejection BEFORE raising the HTTP exception
        log_policy_decision(
            event,
            decision="rejected",
            policy_name=policy_name,
            reason=reason_text,
        )

        print("\n" + "=" * 60)
        print(f"  EVENT REJECTED BY POLICY")
        print("=" * 60)
        print(f"  transaction_id : {event.transaction_id}")
        print(f"  source_agent   : {event.source_agent}")
        print(f"  policy         : {policy_name}")
        print(f"  reason         : {reason_text}")
        print("=" * 60 + "\n")

        raise HTTPException(
            status_code=403,
            detail={
                "status": "rejected",
                "transaction_id": event.transaction_id,
                "policy_name": policy_name,
                "reason": reason_text,
            },
        )
    
    # ---- Print to console so you can see it working ----
    print("\n" + "=" * 60)
    print(f"  INCOMING AGENT EVENT  ({event.timestamp})")
    print("=" * 60)
    print(f"  transaction_id : {event.transaction_id}")
    print(f"  source_agent   : {event.source_agent}")
    print(f"  target_agent   : {event.target_agent}")
    print(f"  current_step   : {event.current_step}")
    print(f"  payload        : {event.payload}")
    print("=" * 60 + "\n")

    # ---- Save to Supabase ----
    record = {
        "transaction_id": event.transaction_id,
        "source_agent": event.source_agent,
        "target_agent": event.target_agent,
        "current_step": event.current_step,
        "payload": event.payload,
        "event_timestamp": event.timestamp,
    }

    try:
        response = supabase.table("agent_events").insert(record).execute()
    except Exception as e:
        print(f"  [!] Supabase insert failed: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to save event: {e}")
    
    # Audit the allowed decision
    log_policy_decision(event, decision="allowed")

    inserted_row = response.data[0] if response.data else None

    return {
        "status": "captured",
        "transaction_id": event.transaction_id,
        "supabase_row_id": inserted_row.get("id") if inserted_row else None,
    }

@app.get("/decisions/{transaction_id}")
def get_decisions_by_transaction(transaction_id: str):
    """
    Retrieve all policy decisions for a given transaction_id, oldest first.

    Example: GET http://127.0.0.1:8000/decisions/tx_policy_test_002
    """
    try:
        response = (
            supabase.table("policy_decisions")
            .select("*")
            .eq("transaction_id", transaction_id)
            .order("decided_at", desc=False)
            .execute()
        )
    except Exception as e:
        print(f"  [!] Supabase query failed: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to query decisions: {e}")

    decisions = response.data or []

    if not decisions:
        raise HTTPException(
            status_code=404,
            detail=f"No policy decisions found for transaction_id '{transaction_id}'",
        )

    allowed_count = sum(1 for d in decisions if d["decision"] == "allowed")
    rejected_count = sum(1 for d in decisions if d["decision"] == "rejected")

    return {
        "transaction_id": transaction_id,
        "decision_count": len(decisions),
        "allowed_count": allowed_count,
        "rejected_count": rejected_count,
        "decisions": decisions,
    }

@app.get("/events/{transaction_id}")
def get_events_by_transaction(transaction_id: str):
    """
    Retrieve all captured events for a given transaction_id, oldest first.

    Example: GET http://127.0.0.1:8000/events/tx_test_001
    """
    try:
        response = (
            supabase.table("agent_events")
            .select("*")
            .eq("transaction_id", transaction_id)
            .order("current_step", desc=False)
            .execute()
        )
    except Exception as e:
        print(f"  [!] Supabase query failed: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to query events: {e}")

    events = response.data or []

    if not events:
        raise HTTPException(
            status_code=404,
            detail=f"No events found for transaction_id '{transaction_id}'",
        )

    print(f"\n  [Retrieved {len(events)} event(s) for transaction_id={transaction_id}]\n")

    return {
        "transaction_id": transaction_id,
        "event_count": len(events),
        "events": events,
    }

@app.get("/events")
def list_recent_events(limit: int = 50, _: None = Depends(require_api_key)):
    """
    List the most recent captured events (newest first).
    Used by the dashboard to show a live feed.
    """
    try:
        response = (
            supabase.table("agent_events")
            .select("*")
            .order("created_at", desc=True)
            .limit(limit)
            .execute()
        )
    except Exception as e:
        print(f"  [!] Supabase query failed: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to list events: {e}")

    events = response.data or []
    return {"count": len(events), "events": events}


@app.get("/decisions")
def list_recent_decisions(limit: int = 50, _: None = Depends(require_api_key)):
    """
    List the most recent policy decisions (newest first).
    Used by the dashboard to show allowed/blocked activity.
    """
    try:
        response = (
            supabase.table("policy_decisions")
            .select("*")
            .order("decided_at", desc=True)
            .limit(limit)
            .execute()
        )
    except Exception as e:
        print(f"  [!] Supabase query failed: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to list decisions: {e}")

    decisions = response.data or []
    allowed = sum(1 for d in decisions if d["decision"] == "allowed")
    rejected = sum(1 for d in decisions if d["decision"] == "rejected")
    return {
        "count": len(decisions),
        "allowed_count": allowed,
        "rejected_count": rejected,
        "decisions": decisions,
    }