# SRC/Application/guardrail_service.py
# A2A-Mesh: Workflow Guardrails (spec: "Guardrails spec" tab, G-01 to G-07)
#
# Workflow guardrails judge the WHOLE run, not one call. They keep running
# counters per execution (cost, records, systems, customers, steps, time)
# and decide, before each step, whether it may start.
#
# Trip actions: block | halt_and_rollback | pause_for_approval | warn
# Modes: enforce | shadow (shadow turns every trip into a warning)
# Fail mode: closed (default, unevaluable check blocks) | open (skip + warn)
#
# This module is pure logic: no web framework routes, no database.
# execution_engine.py calls it from /step and /event and writes the
# ledger events. Counters live in memory for now; Phase 1 (durable state)
# moves them into persisted coordinator state.

import time
from enum import Enum
from typing import Any, Optional

from fastapi import HTTPException
from pydantic import BaseModel, Field


# ------------------------------------------------------------------
# Config model (the JSON a team publishes)
# ------------------------------------------------------------------
class Action(str, Enum):
    block = "block"
    halt_and_rollback = "halt_and_rollback"
    pause_for_approval = "pause_for_approval"
    warn = "warn"


class Mode(str, Enum):
    enforce = "enforce"
    shadow = "shadow"


class FailMode(str, Enum):
    closed = "closed"
    open = "open"


class NoUndoCfg(BaseModel):              # G-01 (always on unless disabled)
    enabled: bool = True
    allow_irreversible: list[str] = Field(default_factory=list)


class BudgetCfg(BaseModel):              # G-02
    max_cost: float
    currency: str = "USD"
    on_trip: Action = Action.block


class BlastCfg(BaseModel):               # G-03
    max_systems: Optional[int] = None
    max_records: Optional[int] = None
    max_customers: Optional[int] = None
    on_trip: Action = Action.halt_and_rollback


class ApprovalCfg(BaseModel):            # G-04
    steps: list[str] = Field(default_factory=list)
    min_cost: Optional[float] = None
    approvers: list[str] = Field(default_factory=list)
    timeout_minutes: float = 30


class OrderRule(BaseModel):
    step: str
    requires: list[str]


class StepOrderCfg(BaseModel):           # G-05
    rules: list[OrderRule] = Field(default_factory=list)
    on_trip: Action = Action.block


class RunawayCfg(BaseModel):             # G-06
    max_steps: Optional[int] = None
    max_repeats_per_step: Optional[int] = None
    on_trip: Action = Action.halt_and_rollback


class TimeCfg(BaseModel):                # G-07
    max_seconds: float
    on_trip: Action = Action.halt_and_rollback


class MetersCfg(BaseModel):              # G-08 named budgets (tokens, API calls, ...)
    limits: dict[str, float]             # e.g. {"llm_tokens": 50000, "api_calls": 200}
    on_trip: Action = Action.block       # before a step; after a step it always halts


class AllowedSystemsCfg(BaseModel):      # G-09 the only systems a run may touch
    systems: list[str]
    on_trip: Action = Action.block


class TimeWindowCfg(BaseModel):          # G-10 when steps may run
    days: list[int] = Field(default_factory=lambda: [0, 1, 2, 3, 4])   # Monday = 0
    start_hour: int = 9                  # inclusive, local time
    end_hour: int = 18                   # exclusive, local time
    utc_offset_minutes: int = 0          # e.g. 330 for India (UTC+5:30)
    on_trip: Action = Action.block


class SensitiveDataCfg(BaseModel):       # G-11 steps handling sensitive data
    tags: list[str] = Field(default_factory=lambda: ["pii"])
    on_trip: Action = Action.pause_for_approval


class Guardrails(BaseModel):
    no_undo_no_run: NoUndoCfg = Field(default_factory=NoUndoCfg)
    budget: Optional[BudgetCfg] = None
    blast_radius: Optional[BlastCfg] = None
    approval: Optional[ApprovalCfg] = None
    step_order: Optional[StepOrderCfg] = None
    runaway: Optional[RunawayCfg] = None
    time_budget: Optional[TimeCfg] = None
    meters: Optional[MetersCfg] = None
    allowed_systems: Optional[AllowedSystemsCfg] = None
    time_window: Optional[TimeWindowCfg] = None
    sensitive_data: Optional[SensitiveDataCfg] = None


class GuardrailSet(BaseModel):
    set_id: str
    version: int = 1
    workflow: Optional[str] = None
    mode: Mode = Mode.shadow            # new sets start in shadow (spec)
    fail_mode: FailMode = FailMode.closed
    guardrails: Guardrails = Field(default_factory=Guardrails)


# ------------------------------------------------------------------
# What a developer declares per step (SDK flags)
# ------------------------------------------------------------------
class StepSpec(BaseModel):
    step: str
    has_undo: bool = True
    irreversible: bool = False
    cost: Optional[float] = None
    records: int = 0
    customers: list[str] = Field(default_factory=list)   # customer ids touched
    touches: list[str] = Field(default_factory=list)     # systems touched
    meters: dict[str, float] = Field(default_factory=dict)  # G-08 estimates, e.g. {"llm_tokens": 1200}
    data: list[str] = Field(default_factory=list)        # G-11 data tags, e.g. ["pii"]


# ------------------------------------------------------------------
# Results
# ------------------------------------------------------------------
class Trip(BaseModel):
    guardrail: str                      # "G-02"
    name: str                           # "budget"
    action: Action
    reason: str
    limit: Optional[Any] = None
    actual: Optional[Any] = None


class Verdict(BaseModel):
    outcome: str = "pass"               # pass | block | halt | pause
    trips: list[Trip] = Field(default_factory=list)       # enforced trips
    warnings: list[Trip] = Field(default_factory=list)    # shadow / warn / fail-open

    @property
    def primary(self) -> Optional[Trip]:
        return self.trips[0] if self.trips else None


_SEVERITY = {"pass": 0, "pause": 1, "block": 2, "halt": 3}
_OUTCOME = {Action.block: "block", Action.halt_and_rollback: "halt",
            Action.pause_for_approval: "pause"}


# ------------------------------------------------------------------
# Run state (per execution)
# ------------------------------------------------------------------
class PendingApproval(BaseModel):
    execution_id: str
    step: str
    spec: StepSpec
    approvers: list[str]
    reason: str
    requested_at: float
    expires_at: float


class RunState(BaseModel):
    execution_id: str
    set_id: str
    version: int
    started_at: float
    cost: float = 0.0
    records: int = 0
    systems: set[str] = Field(default_factory=set)
    customers: set[str] = Field(default_factory=set)
    meters: dict[str, float] = Field(default_factory=dict)
    steps_started: int = 0
    repeats: dict[str, int] = Field(default_factory=dict)
    completed: list[str] = Field(default_factory=list)
    in_flight: dict[str, StepSpec] = Field(default_factory=dict)
    approved: set[str] = Field(default_factory=set)
    pending: dict[str, PendingApproval] = Field(default_factory=dict)
    halted: bool = False
    history: list[dict[str, Any]] = Field(default_factory=list)  # for shadow-eval


# ------------------------------------------------------------------
# Stores (in memory; Phase 1 persists these)
# ------------------------------------------------------------------
_SETS: dict[str, dict[int, GuardrailSet]] = {}
_RUNS: dict[str, RunState] = {}


def _now(now: Optional[float]) -> float:
    return time.time() if now is None else now


def publish_set(gset: GuardrailSet) -> GuardrailSet:
    versions = _SETS.setdefault(gset.set_id, {})
    if gset.version in versions:
        raise HTTPException(status_code=409,
                            detail=f"{gset.set_id} v{gset.version} already published; bump the version")
    versions[gset.version] = gset
    return gset


def latest_set(set_id: str) -> GuardrailSet:
    versions = _SETS.get(set_id)
    if not versions:
        raise HTTPException(status_code=404, detail=f"No guardrail set '{set_id}'")
    return versions[max(versions)]


def get_set(set_id: str, version: int) -> GuardrailSet:
    return _SETS[set_id][version]


def attach(execution_id: str, set_id: str, now: Optional[float] = None) -> RunState:
    """Bind a run to the latest version of a guardrail set. Idempotent."""
    if execution_id in _RUNS:
        return _RUNS[execution_id]
    gset = latest_set(set_id)
    run = RunState(execution_id=execution_id, set_id=gset.set_id,
                   version=gset.version, started_at=_now(now))
    _RUNS[execution_id] = run
    return run


def get_run(execution_id: str) -> Optional[RunState]:
    return _RUNS.get(execution_id)


def reset() -> None:
    """Clear all sets and runs (tests, or to simulate a restart)."""
    _SETS.clear()
    _RUNS.clear()


def restore_set(gset: GuardrailSet) -> GuardrailSet:
    """Put a set back after a restart (from the copy stored in the ledger).
    Unlike publish_set, an existing identical version is not an error."""
    _SETS.setdefault(gset.set_id, {}).setdefault(gset.version, gset)
    return _SETS[gset.set_id][gset.version]


def register_run(run: RunState) -> RunState:
    """Install a run rebuilt from the ledger after a restart."""
    _RUNS[run.execution_id] = run
    return run


# ------------------------------------------------------------------
# G-01 at registration
# ------------------------------------------------------------------
def check_registration(gset: GuardrailSet, specs: list[StepSpec]) -> list[Trip]:
    """Refuse a workflow whose steps break G-01 before anything runs."""
    g = gset.guardrails
    trips: list[Trip] = []
    if not g.no_undo_no_run.enabled:
        return trips
    approval_steps = set(g.approval.steps) if g.approval else set()
    for s in specs:
        if not s.has_undo and not s.irreversible:
            trips.append(Trip(guardrail="G-01", name="no_undo_no_run", action=Action.block,
                              reason=f"step '{s.step}' has no undo and is not marked irreversible"))
        elif s.irreversible and s.step not in g.no_undo_no_run.allow_irreversible \
                and s.step not in approval_steps:
            trips.append(Trip(guardrail="G-01", name="no_undo_no_run", action=Action.block,
                              reason=f"irreversible step '{s.step}' needs an approval gate or an explicit allow"))
    return trips


# ------------------------------------------------------------------
# Before each step: G-01 .. G-07
# ------------------------------------------------------------------
def _trip(trips: list[Trip], gid: str, name: str, action: Action, reason: str,
          limit: Any = None, actual: Any = None) -> None:
    trips.append(Trip(guardrail=gid, name=name, action=action, reason=reason,
                      limit=limit, actual=actual))


def evaluate_step(run: RunState, gset: GuardrailSet, spec: StepSpec,
                  now: Optional[float] = None, force_enforce: bool = False) -> Verdict:
    """Decide whether `spec` may start. Pure: does not change run state."""
    now = _now(now)
    g = gset.guardrails
    raw: list[Trip] = []
    warnings: list[Trip] = []

    if run.halted:
        _trip(raw, "HALT", "workflow_halted", Action.block, "workflow already halted")

    # G-01 no undo, no run
    if g.no_undo_no_run.enabled:
        if not spec.has_undo and not spec.irreversible:
            _trip(raw, "G-01", "no_undo_no_run", Action.block,
                  f"step '{spec.step}' has no undo registered")
        elif spec.irreversible and spec.step not in g.no_undo_no_run.allow_irreversible \
                and spec.step not in run.approved:
            if g.approval is not None:
                _trip(raw, "G-04", "approval", Action.pause_for_approval,
                      f"irreversible step '{spec.step}' needs approval")
            else:
                _trip(raw, "G-01", "no_undo_no_run", Action.block,
                      f"irreversible step '{spec.step}' has no approval gate or allow")

    # G-05 step order
    if g.step_order:
        for rule in g.step_order.rules:
            if rule.step == spec.step:
                missing = [r for r in rule.requires if r not in run.completed]
                if missing:
                    _trip(raw, "G-05", "step_order", g.step_order.on_trip,
                          f"'{spec.step}' requires {missing} to complete first",
                          limit=rule.requires, actual=list(run.completed))

    # G-06 runaway loop
    if g.runaway:
        if g.runaway.max_steps is not None and run.steps_started + 1 > g.runaway.max_steps:
            _trip(raw, "G-06", "runaway", g.runaway.on_trip, "max steps per run exceeded",
                  limit=g.runaway.max_steps, actual=run.steps_started + 1)
        rep = run.repeats.get(spec.step, 0) + 1
        if g.runaway.max_repeats_per_step is not None and rep > g.runaway.max_repeats_per_step:
            _trip(raw, "G-06", "runaway", g.runaway.on_trip,
                  f"step '{spec.step}' repeated too many times",
                  limit=g.runaway.max_repeats_per_step, actual=rep)

    # G-07 time budget
    if g.time_budget:
        elapsed = now - run.started_at
        if elapsed > g.time_budget.max_seconds:
            _trip(raw, "G-07", "time_budget", g.time_budget.on_trip, "workflow ran too long",
                  limit=g.time_budget.max_seconds, actual=round(elapsed, 1))

    # G-02 workflow budget (projected)
    if g.budget:
        if spec.cost is None:
            t = Trip(guardrail="G-02", name="budget", action=Action.block,
                     reason=f"step '{spec.step}' declares no cost; budget cannot be evaluated")
            (raw if gset.fail_mode == FailMode.closed else warnings).append(t)
        elif run.cost + spec.cost > g.budget.max_cost:
            _trip(raw, "G-02", "budget", g.budget.on_trip, "workflow budget would be exceeded",
                  limit=g.budget.max_cost, actual=run.cost + spec.cost)

    # G-03 blast radius (projected)
    if g.blast_radius:
        b = g.blast_radius
        systems = run.systems | set(spec.touches)
        customers = run.customers | set(spec.customers)
        records = run.records + spec.records
        if b.max_systems is not None and len(systems) > b.max_systems:
            _trip(raw, "G-03", "blast_radius", b.on_trip, "too many systems touched",
                  limit=b.max_systems, actual=len(systems))
        if b.max_customers is not None and len(customers) > b.max_customers:
            _trip(raw, "G-03", "blast_radius", b.on_trip, "too many customers touched",
                  limit=b.max_customers, actual=len(customers))
        if b.max_records is not None and records > b.max_records:
            _trip(raw, "G-03", "blast_radius", b.on_trip, "too many records changed",
                  limit=b.max_records, actual=records)

    # G-08 named budgets (projected, on the step's declared estimates)
    if g.meters:
        for name, limit in g.meters.limits.items():
            est = spec.meters.get(name)
            if est is not None and run.meters.get(name, 0.0) + est > limit:
                _trip(raw, "G-08", "meters", g.meters.on_trip,
                      f"'{name}' budget would be exceeded",
                      limit=limit, actual=run.meters.get(name, 0.0) + est)

    # G-09 allowed systems
    if g.allowed_systems:
        outside = sorted(set(spec.touches) - set(g.allowed_systems.systems))
        if outside:
            _trip(raw, "G-09", "allowed_systems", g.allowed_systems.on_trip,
                  f"step '{spec.step}' touches systems outside the allowed list: {outside}",
                  limit=g.allowed_systems.systems, actual=outside)
        elif not spec.touches:
            warnings.append(Trip(guardrail="G-09", name="allowed_systems", action=Action.warn,
                                 reason=f"step '{spec.step}' declares no systems; not checked"))

    # G-10 time window
    if g.time_window:
        w = g.time_window
        local = time.gmtime(now + w.utc_offset_minutes * 60)
        if local.tm_wday not in w.days or not (w.start_hour <= local.tm_hour < w.end_hour):
            _trip(raw, "G-10", "time_window", w.on_trip,
                  f"outside the allowed window ({w.start_hour}:00 to {w.end_hour}:00, "
                  f"days {w.days})", limit=[w.start_hour, w.end_hour],
                  actual=f"day {local.tm_wday} {local.tm_hour:02d}:{local.tm_min:02d}")

    # G-11 sensitive data needs a human OK
    if g.sensitive_data and spec.step not in run.approved:
        hit = sorted(set(spec.data) & set(g.sensitive_data.tags))
        if hit and not any(t.action == Action.pause_for_approval for t in raw):
            _trip(raw, "G-11", "sensitive_data", g.sensitive_data.on_trip,
                  f"step '{spec.step}' handles {hit} and needs approval", actual=hit)

    # G-04 approval gate (configured steps or cost threshold)
    if g.approval and spec.step not in run.approved and not any(t.guardrail == "G-04" for t in raw):
        by_step = spec.step in g.approval.steps
        by_cost = g.approval.min_cost is not None and spec.cost is not None \
            and spec.cost >= g.approval.min_cost
        if by_step or by_cost:
            _trip(raw, "G-04", "approval", Action.pause_for_approval,
                  f"step '{spec.step}' needs approval",
                  limit=g.approval.min_cost, actual=spec.cost)

    return _resolve(gset, raw, warnings, force_enforce)


def _resolve(gset: GuardrailSet, raw: list[Trip], warnings: list[Trip],
             force_enforce: bool = False) -> Verdict:
    shadow = gset.mode == Mode.shadow and not force_enforce
    v = Verdict(warnings=list(warnings))
    for t in raw:
        if shadow or t.action == Action.warn:
            v.warnings.append(t)
            continue
        v.trips.append(t)
        out = _OUTCOME[t.action]
        if _SEVERITY[out] > _SEVERITY[v.outcome]:
            v.outcome = out
    # most severe trip first
    v.trips.sort(key=lambda t: -_SEVERITY[_OUTCOME[t.action]])
    return v


# ------------------------------------------------------------------
# State changes
# ------------------------------------------------------------------
def start_step(run: RunState, spec: StepSpec, now: Optional[float] = None) -> None:
    run.steps_started += 1
    run.repeats[spec.step] = run.repeats.get(spec.step, 0) + 1
    run.in_flight[spec.step] = spec
    run.history.append({"t": _now(now) - run.started_at, "spec": spec.model_dump()})


def complete_step(run: RunState, gset: GuardrailSet, step: str,
                  actual_cost: Optional[float] = None, now: Optional[float] = None,
                  force_enforce: bool = False,
                  actual_meters: Optional[dict[str, float]] = None) -> Verdict:
    """Fold a finished step into the counters. If actual values break G-02 or
    G-03 mid-run, the verdict is 'halt' (always halt: the step already ran)."""
    spec = run.in_flight.pop(step, StepSpec(step=step))
    cost = actual_cost if actual_cost is not None else (spec.cost or 0.0)
    run.cost += cost
    run.records += spec.records
    run.systems |= set(spec.touches)
    run.customers |= set(spec.customers)
    for name, v in {**spec.meters, **(actual_meters or {})}.items():
        run.meters[name] = run.meters.get(name, 0.0) + float(v)
    run.completed.append(step)
    if run.history and run.history[-1]["spec"]["step"] == step and actual_cost is not None:
        run.history[-1]["spec"]["cost"] = actual_cost

    g = gset.guardrails
    raw: list[Trip] = []
    if g.budget and run.cost > g.budget.max_cost:
        _trip(raw, "G-02", "budget", Action.halt_and_rollback,
              "workflow budget exceeded mid-run", limit=g.budget.max_cost, actual=run.cost)
    if g.blast_radius:
        b = g.blast_radius
        if b.max_systems is not None and len(run.systems) > b.max_systems:
            _trip(raw, "G-03", "blast_radius", Action.halt_and_rollback,
                  "too many systems touched", limit=b.max_systems, actual=len(run.systems))
        if b.max_customers is not None and len(run.customers) > b.max_customers:
            _trip(raw, "G-03", "blast_radius", Action.halt_and_rollback,
                  "too many customers touched", limit=b.max_customers, actual=len(run.customers))
        if b.max_records is not None and run.records > b.max_records:
            _trip(raw, "G-03", "blast_radius", Action.halt_and_rollback,
                  "too many records changed", limit=b.max_records, actual=run.records)
    if g.meters:
        for name, limit in g.meters.limits.items():
            if run.meters.get(name, 0.0) > limit:
                _trip(raw, "G-08", "meters", Action.halt_and_rollback,
                      f"'{name}' budget exceeded mid-run", limit=limit,
                      actual=run.meters.get(name, 0.0))
    return _resolve(gset, raw, [], force_enforce)


def mark_halted(run: RunState) -> None:
    run.halted = True
    run.pending.clear()


# ------------------------------------------------------------------
# G-04 approvals
# ------------------------------------------------------------------
def request_approval(run: RunState, gset: GuardrailSet, spec: StepSpec, reason: str,
                     now: Optional[float] = None) -> PendingApproval:
    now = _now(now)
    cfg = gset.guardrails.approval or ApprovalCfg()
    p = PendingApproval(execution_id=run.execution_id, step=spec.step, spec=spec,
                        approvers=cfg.approvers, reason=reason, requested_at=now,
                        expires_at=now + cfg.timeout_minutes * 60)
    run.pending[spec.step] = p
    return p


def decide(run: RunState, step: str, approve: bool,
           now: Optional[float] = None) -> tuple[str, StepSpec]:
    """Returns ('approved' | 'denied' | 'expired', spec). Expired counts as deny."""
    now = _now(now)
    p = run.pending.pop(step, None)
    if p is None:
        raise HTTPException(status_code=404, detail=f"No pending approval for '{step}'")
    if now > p.expires_at:
        return "expired", p.spec
    if approve:
        run.approved.add(step)
        return "approved", p.spec
    return "denied", p.spec


def pending_approvals(now: Optional[float] = None) -> list[PendingApproval]:
    return [p for r in _RUNS.values() for p in r.pending.values()]


def expired_approvals(now: Optional[float] = None) -> list[PendingApproval]:
    now = _now(now)
    return [p for p in pending_approvals() if now > p.expires_at]


# ------------------------------------------------------------------
# Shadow-eval: replay a proposed set against recorded runs
# ------------------------------------------------------------------
def shadow_eval(proposed: GuardrailSet, runs: Optional[list[RunState]] = None) -> dict[str, Any]:
    runs = list(_RUNS.values()) if runs is None else runs
    results = []
    by_guardrail: dict[str, int] = {}
    for r in runs:
        sim = RunState(execution_id=r.execution_id, set_id=proposed.set_id,
                       version=proposed.version, started_at=0.0)
        for h in r.history:
            spec = StepSpec(**h["spec"])
            v = evaluate_step(sim, proposed, spec, now=h["t"], force_enforce=True)
            if v.outcome != "pass":
                t = v.primary
                results.append({"execution_id": r.execution_id, "step": spec.step,
                                "outcome": v.outcome, "guardrail": t.guardrail,
                                "reason": t.reason})
                by_guardrail[t.guardrail] = by_guardrail.get(t.guardrail, 0) + 1
                break
            start_step(sim, spec, now=h["t"])
            cv = complete_step(sim, proposed, spec.step, now=h["t"], force_enforce=True)
            if cv.outcome != "pass":
                t = cv.primary
                results.append({"execution_id": r.execution_id, "step": spec.step,
                                "outcome": cv.outcome, "guardrail": t.guardrail,
                                "reason": t.reason})
                by_guardrail[t.guardrail] = by_guardrail.get(t.guardrail, 0) + 1
                break
    return {"proposed_set": proposed.set_id, "proposed_version": proposed.version,
            "runs_evaluated": len(runs), "runs_affected": len(results),
            "by_guardrail": by_guardrail, "affected": results}