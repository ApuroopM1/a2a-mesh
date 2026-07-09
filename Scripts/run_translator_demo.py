# run_translator_demo.py — Schema Translator proof: LangChain <-> mesh, both ways,
# and the honest compensation-gap flag + operator declaration.
#   py -m Scripts.run_translator_demo

from SRC.Application.schema_translator import (
    translate_tool_to_step, translate_step_to_tool,
    langchain_result_to_event, event_to_langchain_result,
    mesh_ready, declare_compensation,
)


def line(m=""): print(m)


# a realistic LangChain tool definition (wire format — no import needed)
LC_TOOL = {
    "name": "charge_customer",
    "description": "Charge a customer's card for an order.",
    "args_schema": {
        "properties": {
            "customer_id": {"type": "string"},
            "amount_cents": {"type": "integer"},
        },
        "required": ["customer_id", "amount_cents"],
    },
}


def main():
    line("=" * 64)
    line("SCHEMA TRANSLATOR — LangChain <-> A2A Mesh")
    line("=" * 64)

    # 1. LangChain tool -> mesh plan step
    line("\n1) LangChain tool -> mesh PlanStep")
    step = translate_tool_to_step("langchain", LC_TOOL, base_url="http://127.0.0.1:8201")
    line(f"   agent_id     : {step['agent_id']}")
    line(f"   do_url       : {step['do_url']}")
    line(f"   undo_url     : {step['undo_url']}")
    line(f"   compensation : {step['compensation']}   <- honest gap: LangChain has no undo")
    line(f"   payload_schema required: {step['payload_schema']['required']}")
    line(f"   mesh_ready?  : {mesh_ready(step)}   (False until compensation declared)")

    # 2. operator declares the compensation the framework couldn't
    line("\n2) Operator declares compensation -> mesh-ready")
    step2 = declare_compensation(step, undo_url="http://127.0.0.1:8201/refund",
                                 undo_action="refundCustomer")
    line(f"   undo_url     : {step2['undo_url']}")
    line(f"   undo_action  : {step2['undo_action']}")
    line(f"   mesh_ready?  : {mesh_ready(step2)}   (now True)")

    # 3. reverse: mesh step -> LangChain tool
    line("\n3) mesh PlanStep -> LangChain tool (reverse)")
    back = translate_step_to_tool("langchain", step2)
    line(f"   name         : {back['name']}")
    line(f"   args required: {back['args_schema']['required']}")
    line(f"   mesh undo carried in metadata: {back['metadata']['mesh_undo_action']}")

    # 4. round-trip fidelity check (the fields LangChain CAN represent)
    line("\n4) Round-trip fidelity (name + args survive both directions)")
    reround = translate_tool_to_step("langchain", back, base_url="http://127.0.0.1:8201")
    name_ok = reround["agent_id"] == LC_TOOL["name"]
    args_ok = reround["payload_schema"]["required"] == LC_TOOL["args_schema"]["required"]
    line(f"   name preserved: {name_ok}")
    line(f"   args preserved: {args_ok}")

    # 5. result mapping both ways
    line("\n5) Result mapping: LangChain result -> mesh event -> back")
    lc_result = {"tool": "charge_customer", "output": {"txn_id": "tx_123"}, "status": "ok"}
    ev = langchain_result_to_event(lc_result)
    back_result = event_to_langchain_result(ev)
    line(f"   LC result -> event_type: {ev['event_type']}")
    line(f"   event -> LC status     : {back_result['status']}")

    line("\n" + "=" * 64)
    ok = (name_ok and args_ok and not mesh_ready(step) and mesh_ready(step2)
          and ev["event_type"] == "AgentCompleted")
    if ok:
        line("PASS: bidirectional translation works; the compensation gap is")
        line("surfaced honestly (not faked) and closed by operator declaration.")
        line("Adding AutoGen/CrewAI = one FRAMEWORKS entry, same four mappings.")
    else:
        line("FAIL: check the mapping assertions above.")
    line("=" * 64)


if __name__ == "__main__":
    main()
