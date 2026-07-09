# run_translate_live_demo.py — full interop loop:
#   LangChain tool -> /translate/langchain -> mesh step -> /plan -> real execution.
#   py -m Scripts.run_translate_live_demo
# Requires the coordinator running on :8100.

import uuid
import httpx

from SRC.Application.execution_ledger import create_execution, get_events

COORD = "http://127.0.0.1:8100"

LC_TOOL = {
    "name": "charge_customer",
    "description": "Charge a customer's card for an order.",
    "args_schema": {
        "properties": {"customer_id": {"type": "string"},
                       "amount_cents": {"type": "integer"}},
        "required": ["customer_id", "amount_cents"],
    },
}


def line(m=""): print(m)


def main():
    line("=" * 64)
    line("SCHEMA TRANSLATOR — LIVE LOOP (LangChain tool -> real mesh step)")
    line("=" * 64)

    # 0. sanity: first show it REFUSES without compensation (honest gate)
    line("\n0) Translate WITHOUT compensation (must refuse)")
    r0 = httpx.post(f"{COORD}/translate/langchain",
                    json={"tool": LC_TOOL, "base_url": "http://127.0.0.1:8201"},
                    timeout=10).json()
    line(f"   mesh_ready: {r0['mesh_ready']}  (must be False)")
    line(f"   reason: {r0.get('reason','')[:60]}...")

    # 1. translate WITH operator compensation
    line("\n1) Translate WITH operator compensation")
    r = httpx.post(f"{COORD}/translate/langchain", json={
        "tool": LC_TOOL,
        "base_url": "http://127.0.0.1:8201",
        "undo_url": "http://127.0.0.1:8201/undo",
        "undo_action": "refundCustomer",
    }, timeout=10).json()
    line(f"   mesh_ready: {r['mesh_ready']}  (must be True)")
    step = r["plan_step"]
    line(f"   plan_step: {step}")

    # 2. create a real execution
    line("\n2) Create execution + feed the translated step to /plan")
    wf = str(uuid.uuid4())
    eid = create_execution(wf)
    plan_body = {"execution_id": eid, "workflow_id": wf, "steps": [step]}
    rp = httpx.post(f"{COORD}/plan", json=plan_body, timeout=10)
    line(f"   /plan status: {rp.status_code}  (must be 200)")

    # 3. prove the plan persisted as a real ledger event
    line("\n3) Verify the plan is now a real mesh execution record")
    events = get_events(eid)
    plan_events = [e for e in events if e.event_type == "WorkflowPlanRegistered"]
    line(f"   execution: {eid}")
    line(f"   plan events recorded: {len(plan_events)}")
    if plan_events:
        steps_in_ledger = (plan_events[0].payload or {}).get("steps", [])
        agent = steps_in_ledger[0].get("agent_id") if steps_in_ledger else None
        line(f"   step agent_id in ledger: {agent}")

    line("\n" + "=" * 64)
    ok = (not r0["mesh_ready"] and r["mesh_ready"] and rp.status_code == 200
          and len(plan_events) == 1)
    if ok:
        line("PASS: a LangChain tool became a real, compensation-backed mesh step.")
        line("It was refused until compensation was declared, then registered")
        line("into a live execution — the full interop loop, end to end.")
    else:
        line(f"FAIL: refused={not r0['mesh_ready']} ready={r['mesh_ready']} "
             f"plan_status={rp.status_code} plan_events={len(plan_events)}")
    line("=" * 64)


if __name__ == "__main__":
    main()
