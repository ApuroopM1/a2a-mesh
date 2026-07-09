# policy_engine.py
# A2A Mesh — Policy Engine
# The Enforcement layer, done as real config-driven policy instead of hardcoded checks.
#
# Policies are DATA, not code: authored as rules, versioned, and evaluated against
# a call. Each decision records which policy version applied and the fail mode in
# effect — so enforcement is auditable, not a black box.
#
# Five rule types cover the Bible's policy categories:
#   allowed_source   - source agent must be in an allow-list        (authority)
#   forbidden_field  - a field must NOT be present in the payload   (data-scope)
#   required_field   - a field MUST be present                      (data-scope)
#   max_value        - a numeric field must not exceed a threshold  (rate/cost)
#   value_in_set     - a field's value must be in an allowed set    (temporal/other)

from enum import Enum
from typing import Any, Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

import celpy  # CEL expression evaluation (V1 CEL-lite)


# ------------------------------------------------------------------
# Rule + Policy model — this is the "authoring" format. It's data.
# ------------------------------------------------------------------
class RuleType(str, Enum):
    allowed_source  = "allowed_source"
    forbidden_field = "forbidden_field"
    required_field  = "required_field"
    max_value       = "max_value"
    value_in_set    = "value_in_set"
    cel = "cel"  # a CEL expression; TRUE means BLOCK


class Rule(BaseModel):
    name: str
    type: RuleType
    # parameters depend on type:
    field: Optional[str] = None            # for field-based rules
    allowed: Optional[list[str]] = None    # for allowed_source / value_in_set
    threshold: Optional[float] = None      # for max_value
    message: Optional[str] = None
    expr: Optional[str] = None  # CEL expression string, for type=cel          # human-readable reason on block


class FailMode(str, Enum):
    closed = "closed"   # if a rule can't be evaluated -> BLOCK
    open   = "open"     # if a rule can't be evaluated -> ALLOW


class Policy(BaseModel):
    policy_id: str
    version: int = 1
    fail_mode: FailMode = FailMode.closed
    shadow: bool = False          # shadow mode: evaluate + record, never block
    rules: list[Rule] = Field(default_factory=list)


# ------------------------------------------------------------------
# The call context a policy is evaluated against.
# ------------------------------------------------------------------
class CallContext(BaseModel):
    source_agent: str
    target_agent: str
    payload: dict[str, Any] = Field(default_factory=dict)


# ------------------------------------------------------------------
# Decision — the auditable result. Records WHAT decided and under
# which policy version and fail mode.
# ------------------------------------------------------------------
class Decision(BaseModel):
    allowed: bool                      # what the policy decided
    enforced: bool = True              # whether it was actually enforced (False in shadow)
    shadow: bool = False               # was this a shadow evaluation
    policy_id: str
    policy_version: int
    fail_mode: str
    fired_rule: Optional[str] = None   # the rule that blocked (if blocked)
    reason: str


# ------------------------------------------------------------------
# In-memory policy store. Versioned: publishing the same policy_id with
# a higher version supersedes it; old versions are retained for audit.
# ------------------------------------------------------------------
_POLICIES: dict[str, dict[int, Policy]] = {}   # policy_id -> {version -> Policy}


def publish_policy(policy: Policy) -> Policy:
    """Publish (or version-bump) a policy. Versions are immutable once published."""
    versions = _POLICIES.setdefault(policy.policy_id, {})
    if policy.version in versions:
        raise HTTPException(status_code=409,
            detail=f"{policy.policy_id} v{policy.version} already published; bump the version")
    versions[policy.version] = policy
    return policy


def latest_policy(policy_id: str) -> Policy:
    versions = _POLICIES.get(policy_id)
    if not versions:
        raise HTTPException(status_code=404, detail=f"No policy '{policy_id}'")
    return versions[max(versions)]


# ------------------------------------------------------------------
# DECISION STORE — the queryable history of every evaluated call.
# This is what makes shadow-eval possible (replay a proposed policy
# against real past calls) and is the first piece of the Replay layer:
# each record keeps the full call context, so any policy can be re-run
# against it deterministically.
# ------------------------------------------------------------------
class StoredCall(BaseModel):
    seq: int
    source_agent: str
    target_agent: str
    payload: dict[str, Any]
    decision: Decision


_DECISIONS: list[StoredCall] = []


def record_call(ctx: CallContext, decision: Decision) -> StoredCall:
    rec = StoredCall(seq=len(_DECISIONS) + 1, source_agent=ctx.source_agent,
                     target_agent=ctx.target_agent, payload=ctx.payload, decision=decision)
    _DECISIONS.append(rec)
    return rec


def recent_calls(limit: int = 10000) -> list[StoredCall]:
    return _DECISIONS[-limit:]


# ------------------------------------------------------------------
# THE CORE: evaluate a policy against a call.
# Rules are evaluated in order; the FIRST block wins and short-circuits.
# ------------------------------------------------------------------
def _eval_rule(rule: Rule, ctx: CallContext) -> tuple[Optional[bool], str]:
    """Return (blocked, reason). blocked=True -> BLOCK, False -> pass,
    None -> could-not-evaluate (fail mode decides)."""
    try:
        if rule.type == RuleType.allowed_source:
            if ctx.source_agent in (rule.allowed or []):
                return False, "source allowed"
            return True, rule.message or f"source '{ctx.source_agent}' not in allow-list"

        if rule.type == RuleType.forbidden_field:
            if rule.field in ctx.payload:
                return True, rule.message or f"forbidden field '{rule.field}' present"
            return False, "no forbidden field"

        if rule.type == RuleType.required_field:
            if rule.field in ctx.payload:
                return False, "required field present"
            return True, rule.message or f"required field '{rule.field}' missing"

        if rule.type == RuleType.max_value:
            val = ctx.payload.get(rule.field)
            if val is None:
                return None, f"field '{rule.field}' absent for max_value"
            if float(val) > float(rule.threshold):
                return True, rule.message or f"{rule.field}={val} exceeds {rule.threshold}"
            return False, "within threshold"

        if rule.type == RuleType.value_in_set:
            val = ctx.payload.get(rule.field)
            if val in (rule.allowed or []):
                return False, "value allowed"
            return True, rule.message or f"{rule.field}='{val}' not in allowed set"
        if rule.type == RuleType.cel:
            # Evaluate a CEL expression against the call. Convention: TRUE = BLOCK.
            env = celpy.Environment()
            ast = env.compile(rule.expr)
            prog = env.program(ast)
            activation = {
                "payload": celpy.json_to_cel(ctx.payload),
                "source": ctx.source_agent,
                "target": ctx.target_agent,
            }
            if bool(prog.evaluate(activation)):
                return True, rule.message or f"CEL matched (block): {rule.expr}"
            return False, "CEL expression passed"

    except Exception as e:
        return None, f"rule error: {e}"

    return None, "unknown rule type"


def _raw_decision(policy: Policy, ctx: CallContext) -> Decision:
    """Pure evaluation: what would this policy decide? No shadow logic, no recording.
    Used both for live evaluation and for shadow-eval against historical calls."""
    for rule in policy.rules:
        blocked, reason = _eval_rule(rule, ctx)
        if blocked is True:
            return Decision(allowed=False, policy_id=policy.policy_id,
                policy_version=policy.version, fail_mode=policy.fail_mode.value,
                fired_rule=rule.name, reason=reason)
        if blocked is None:
            if policy.fail_mode == FailMode.closed:
                return Decision(allowed=False, policy_id=policy.policy_id,
                    policy_version=policy.version, fail_mode="closed",
                    fired_rule=rule.name, reason=f"fail-closed: {reason}")
            # fail-open: skip this rule, continue
    return Decision(allowed=True, policy_id=policy.policy_id,
        policy_version=policy.version, fail_mode=policy.fail_mode.value,
        reason="all rules passed")


def evaluate(policy: Policy, ctx: CallContext, record: bool = True) -> Decision:
    """Evaluate a call against a policy.

    - Normal mode: the decision is enforced (allowed True/False is authoritative).
    - Shadow mode: the policy still evaluates, but the call is ALWAYS allowed to
      proceed (enforced=False). The would-be decision is recorded so an operator
      can see what the policy WOULD have done on real traffic before promoting it.
    Every evaluated call is written to the decision store (unless record=False).
    """
    decision = _raw_decision(policy, ctx)
    decision.shadow = policy.shadow
    if policy.shadow:
        # shadow: record what we'd do, but do not enforce -> call proceeds
        decision.enforced = False
        would_have = decision.allowed
        decision.allowed = True  # actual effect: allowed through
        decision.reason = f"[shadow] would {'ALLOW' if would_have else 'BLOCK'}: {decision.reason}"
    else:
        decision.enforced = True
    if record:
        record_call(ctx, decision)
    return decision


# ------------------------------------------------------------------
# SHADOW-EVAL — replay a PROPOSED policy against the stored history of
# real calls, and report what it WOULD have blocked, before enforcing it.
# This is the safe-rollout tool, and it works precisely because the
# decision store kept the full call context of every past call.
# ------------------------------------------------------------------
def shadow_eval(proposed: Policy, limit: int = 10000) -> dict[str, Any]:
    history = recent_calls(limit)
    would_block = []
    for rec in history:
        ctx = CallContext(source_agent=rec.source_agent,
                          target_agent=rec.target_agent, payload=rec.payload)
        d = _raw_decision(proposed, ctx)   # pure eval, no shadow, no record
        if not d.allowed:
            would_block.append({"seq": rec.seq, "source_agent": rec.source_agent,
                                 "fired_rule": d.fired_rule, "reason": d.reason})
    return {
        "proposed_policy": proposed.policy_id,
        "proposed_version": proposed.version,
        "calls_evaluated": len(history),
        "would_block_count": len(would_block),
        "would_block": would_block,
    }


# ------------------------------------------------------------------
# INTEGRATION ADAPTER — the one function the coordinator calls.
# Translates a coordinator "step" (an agent + its payload) into a policy
# evaluation, and returns a plain dict the coordinator can act on and
# write to the ledger. This is the bridge between the enforcement world
# (calls) and the coordination world (steps).
# ------------------------------------------------------------------
def check_step(policy_id: str, agent_id: str, target_agent: str = "downstream",
               payload: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    """Return {allowed, enforced, fired_rule, reason, policy_id, policy_version}.
    If the policy_id is unknown, allow by default (no policy => no gate) but say so."""
    versions = _POLICIES.get(policy_id)
    if not versions:
        return {"allowed": True, "enforced": False, "fired_rule": None,
                "reason": f"no policy '{policy_id}' — allowed by default",
                "policy_id": policy_id, "policy_version": None}
    policy = versions[max(versions)]
    ctx = CallContext(source_agent=agent_id, target_agent=target_agent, payload=payload or {})
    d = evaluate(policy, ctx, record=True)
    return {"allowed": d.allowed, "enforced": d.enforced, "fired_rule": d.fired_rule,
            "reason": d.reason, "policy_id": d.policy_id, "policy_version": d.policy_version}


# ================================================================
# API
# ================================================================
app = FastAPI(title="A2A Mesh — Policy Engine", version="1.1.0")


@app.post("/policy")
def post_policy(policy: Policy):
    """Publish a versioned policy (authoring)."""
    p = publish_policy(policy)
    return {"published": p.policy_id, "version": p.version, "rules": len(p.rules)}


@app.get("/policy/{policy_id}")
def get_policy(policy_id: str):
    """Fetch the latest version of a policy."""
    return latest_policy(policy_id)


class EvaluateIn(BaseModel):
    policy_id: str
    source_agent: str
    target_agent: str
    payload: dict[str, Any] = Field(default_factory=dict)


@app.post("/evaluate")
def post_evaluate(body: EvaluateIn):
    """Evaluate a call against the latest version of a policy."""
    policy = latest_policy(body.policy_id)
    ctx = CallContext(source_agent=body.source_agent,
                      target_agent=body.target_agent, payload=body.payload)
    decision = evaluate(policy, ctx)
    return decision.model_dump()


@app.get("/decisions")
def get_decisions(limit: int = 100):
    """The recorded history of evaluated calls (the decision store)."""
    calls = recent_calls(limit)
    return {"count": len(calls), "decisions": [c.model_dump() for c in calls]}


@app.post("/shadow-eval")
def post_shadow_eval(proposed: Policy, limit: int = 10000):
    """Replay a PROPOSED policy against the stored call history and report what
    it would have blocked — before you enforce it. The safe-rollout tool."""
    return shadow_eval(proposed, limit)


@app.get("/")
def health():
    return {"status": "ok", "service": "a2a-mesh-policy-engine", "version": "1.1.0",
            "policies": {pid: sorted(v.keys()) for pid, v in _POLICIES.items()},
            "decisions_recorded": len(_DECISIONS)}