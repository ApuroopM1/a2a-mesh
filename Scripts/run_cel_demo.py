# run_cel_demo.py — prove CEL-lite works through the existing policy engine.
#   py -m Scripts.run_cel_demo

from SRC.Application.policy_service import (
    Policy, Rule, RuleType, CallContext, publish_policy, evaluate,
)


def line(m=""): print(m)


def main():
    line("=" * 60)
    line("V1 — CEL-LITE POLICY DEMO")
    line("=" * 60)

    # A policy expressed as a CEL rule: block high-value calls that are not KYC-verified.
    policy = Policy(
        policy_id="cel-demo",
        version=1,
        rules=[Rule(
            name="high-value-needs-kyc",
            type=RuleType.cel,
            expr='payload.amount > 10000 && !("kyc_verified" in payload)',
            message="high-value transfer requires KYC",
        )],
    )
    publish_policy(policy)
    line("\nPublished CEL policy: block if amount > 10000 and not KYC-verified\n")

    # Case 1: should BLOCK — $25k, no KYC
    ctx1 = CallContext(source_agent="agentA", target_agent="billing",
                       payload={"amount": 25000})
    d1 = evaluate(policy, ctx1)
    line(f"Case 1  amount=25000, no kyc   -> allowed={d1.allowed}  ({d1.reason})")

    # Case 2: should ALLOW — small amount
    ctx2 = CallContext(source_agent="agentA", target_agent="billing",
                       payload={"amount": 500})
    d2 = evaluate(policy, ctx2)
    line(f"Case 2  amount=500             -> allowed={d2.allowed}  ({d2.reason})")

    # Case 3: should ALLOW — high amount but KYC verified
    ctx3 = CallContext(source_agent="agentA", target_agent="billing",
                       payload={"amount": 25000, "kyc_verified": True})
    d3 = evaluate(policy, ctx3)
    line(f"Case 3  amount=25000, kyc=True -> allowed={d3.allowed}  ({d3.reason})")

    line("\n" + "=" * 60)
    ok = (d1.allowed is False) and (d2.allowed is True) and (d3.allowed is True)
    if ok:
        line("PASS: CEL expression policy enforced correctly through evaluate().")
        line("V1 policy layer is now expression-driven (CEL-lite).")
    else:
        line("FAIL: unexpected decisions — check the CEL branch.")
    line("=" * 60)


if __name__ == "__main__":
    main()
