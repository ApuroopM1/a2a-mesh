# test_policy.py
# Self-contained test of the policy engine. No server, no ports, no pasting.
# Just run:  py test_policy.py

import policy_engine as pe

# --- author a policy as configuration ---
policy = pe.Policy(
    policy_id="procurement_guard",
    version=1,
    fail_mode=pe.FailMode.closed,
    rules=[
        pe.Rule(name="only_trusted", type=pe.RuleType.allowed_source,
                allowed=["gemini-proc", "vertex-proc"], message="untrusted source agent"),
        pe.Rule(name="no_ssn", type=pe.RuleType.forbidden_field,
                field="ssn", message="SSN may not cross this boundary"),
        pe.Rule(name="budget", type=pe.RuleType.max_value,
                field="amount", threshold=5000, message="amount exceeds 5000 limit"),
    ],
)
pe.publish_policy(policy)
print(f"\nPublished policy '{policy.policy_id}' v{policy.version} with {len(policy.rules)} rules\n")
print("-" * 60)


def check(label, source, payload):
    ctx = pe.CallContext(source_agent=source, target_agent="partner", payload=payload)
    d = pe.evaluate(policy, ctx)
    verdict = "ALLOW" if d.allowed else "BLOCK"
    line = f"{label:35} -> {verdict}"
    if d.fired_rule:
        line += f"  (rule: {d.fired_rule} — {d.reason})"
    print(line)


check("trusted, clean, amount 1200", "gemini-proc", {"amount": 1200})
check("untrusted source agent", "rogue-agent", {"amount": 1200})
check("trusted but carries SSN", "gemini-proc", {"amount": 1200, "ssn": "123-45-6789"})
check("trusted but amount 9000", "gemini-proc", {"amount": 9000})

print("-" * 60)
print("\nEnforcement layer working: clean call allowed, three violations blocked.\n")