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


# ------------------------------------------------------------------
# Rule + Policy model — this is the "authoring" format. It's data.
# ------------------------------------------------------------------
class RuleType(str, Enum):
    allowed_source  = "allowed_source"
    forbidden_field = "forbidden_field"
    required_field  = "required_field"
    max_value       = "max_value"
    value_in_set    = "value_in_set"


class Rule(BaseModel):
    name: str
    type: RuleType
    # parameters depend on type:
    field: Optional[str] = None            # for field-based rules
    allowed: Optional[list[str]] = None    # for allowed_source / value_in_set
    threshold: Optional[float] = None      # for max_value
    message: Optional[str] = None          # human-readable reason on block


class FailMode(str, Enum):
    closed = "closed"   # if a rule can't be evaluated -> BLOCK
    open   = "open"     # if a rule can't be evaluated -> ALLOW


class Policy(BaseModel):
    policy_id: str
    version: int = 1
    fail_mode: FailMode = FailMode.closed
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
    allowed: bool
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

    except Exception as e:
        return None, f"rule error: {e}"

    return None, "unknown rule type"


def evaluate(policy: Policy, ctx: CallContext) -> Decision:
    """Evaluate all rules in order; first BLOCK wins. Unevaluatable rules
    resolve per the policy's fail mode."""
    for rule in policy.rules:
        blocked, reason = _eval_rule(rule, ctx)
        if blocked is True:
            return Decision(allowed=False, policy_id=policy.policy_id,
                policy_version=policy.version, fail_mode=policy.fail_mode.value,
                fired_rule=rule.name, reason=reason)
        if blocked is None:
            # cannot evaluate -> fail mode decides
            if policy.fail_mode == FailMode.closed:
                return Decision(allowed=False, policy_id=policy.policy_id,
                    policy_version=policy.version, fail_mode="closed",
                    fired_rule=rule.name, reason=f"fail-closed: {reason}")
            # fail-open: skip this rule, continue
    return Decision(allowed=True, policy_id=policy.policy_id,
        policy_version=policy.version, fail_mode=policy.fail_mode.value,
        reason="all rules passed")


# ================================================================
# API
# ================================================================
app = FastAPI(title="A2A Mesh — Policy Engine", version="1.0.0")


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


@app.get("/")
def health():
    return {"status": "ok", "service": "a2a-mesh-policy-engine", "version": "1.0.0",
            "policies": {pid: sorted(v.keys()) for pid, v in _POLICIES.items()}}