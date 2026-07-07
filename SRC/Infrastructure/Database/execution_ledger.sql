-- execution_ledger.sql
-- The A2A Mesh Execution Ledger — one table. Append-only.
-- Run this in the Supabase SQL editor.

create table if not exists execution_events (
    id           uuid primary key default gen_random_uuid(),
    execution_id uuid not null,
    workflow_id  uuid not null,
    agent_id     text,                       -- null for workflow-level events
    event_type   text not null,              -- WorkflowStarted | AgentStarted | AgentCompleted | AgentFailed | WorkflowCompleted
    payload      jsonb not null default '{}'::jsonb,
    created_at   timestamptz not null default now()
);

-- Read patterns: fetch an execution's events in order; fetch latest state.
create index if not exists idx_exec_events_execution on execution_events (execution_id, created_at);
create index if not exists idx_exec_events_workflow  on execution_events (workflow_id, created_at);

-- Append-only discipline: allow inserts and reads, forbid updates and deletes.
-- (Enforce at the DB level so the ledger cannot be silently rewritten.)
revoke update, delete on execution_events from anon, authenticated;
