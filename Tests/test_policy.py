# test_policy.py
# Self-contained test of the COMPLETE enforcement layer.
# No server, no ports, no pasting. Just run:  py test_policy.py

import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import SRC.Application.policy_service as pe


print("\n" + "=" * 64)
print("PART 1 - ENFORCING POLICY (blocks in real time)")
print("=" * 64)

enforcing = pe.Policy(
    policy_id="guard", version=1, fail_mode=pe.FailMode.closed, shadow=False,
    rules=[
        pe.Rule(name="no_ssn", type=pe.RuleType.forbidden_field, field="ssn",
                message="SSN may not cross this boundary"),
    ],
)
pe.publish_policy(enforcing)

traffic = [
    ("gemini-proc", {"amount": 1200}),
    ("gemini-proc", {"amount": 8000}),
    ("rogue-agent", {"amount": 500}),
    ("gemini-proc", {"amount": 300, "ssn": "123-45-6789"}),
    ("vertex-proc", {"amount": 50}),
]
for src, pl in traffic:
    d = pe.evaluate(enforcing, pe.CallContext(source_agent=src, target_agent="partner", payload=pl))
    verdict = "ALLOW" if d.allowed else "BLOCK"
    extra = f"  (rule: {d.fired_rule})" if d.fired_rule else ""
    print(f"  {src:12} {str(pl):38} -> {verdict}{extra}")

print(f"\n  Decision store now holds {len(pe.recent_calls())} calls.")

print("\n" + "=" * 64)
print("PART 2 - SHADOW MODE (evaluates + records, never blocks)")
print("=" * 64)

shadow_pol = pe.Policy(
    policy_id="budget_shadow", version=1, fail_mode=pe.FailMode.closed, shadow=True,
    rules=[pe.Rule(name="budget", type=pe.RuleType.max_value, field="amount",
                   threshold=5000, message="amount exceeds 5000")],
)
pe.publish_policy(shadow_pol)
d = pe.evaluate(shadow_pol, pe.CallContext(source_agent="gemini-proc", target_agent="partner",
                                           payload={"amount": 9000}))
print(f"  amount 9000 through shadow policy:")
print(f"    allowed  = {d.allowed}    (call proceeds)")
print(f"    enforced = {d.enforced}   (NOT enforced - shadow)")
print(f"    reason   = {d.reason}")
print("  => In shadow, the policy recorded it WOULD block, but let the call through.")

print("\n" + "=" * 64)
print("PART 3 - SHADOW-EVAL (replay a proposed policy against history)")
print("=" * 64)

proposed = pe.Policy(
    policy_id="strict_v2", version=1, fail_mode=pe.FailMode.closed,
    rules=[
        pe.Rule(name="budget", type=pe.RuleType.max_value, field="amount", threshold=5000),
        pe.Rule(name="only_trusted", type=pe.RuleType.allowed_source,
                allowed=["gemini-proc", "vertex-proc"]),
    ],
)
result = pe.shadow_eval(proposed)
print(f"  Proposed policy 'strict_v2' replayed against {result['calls_evaluated']} past calls.")
print(f"  It WOULD have blocked {result['would_block_count']} of them:\n")
for wb in result["would_block"]:
    print(f"    seq {wb['seq']}: {wb['source_agent']:12} blocked by '{wb['fired_rule']}' - {wb['reason']}")
print("\n  => You can see a stricter policy's impact on REAL traffic before enforcing it.")

print("\n" + "=" * 64)
print("ENFORCEMENT LAYER COMPLETE:")
print("  config policies | versioning | fail-open/closed | shadow mode |")
print("  decision store | shadow-eval")
print("=" * 64 + "\n")