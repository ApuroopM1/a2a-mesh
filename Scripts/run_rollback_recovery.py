# run_rollback_recovery.py — P2 completion proof: crash DURING rollback,
# then a fresh coordinator finishes the remaining compensations.
#   py -m Scripts.run_rollback_recovery
#
# Scenario: A and B complete, C fails -> rollback should undo B then A.
# We fire ONLY B's compensation, then "crash". resume_rollback must fire A
# and close the execution as WorkflowCompensated.

import uuid

from SRC.Application.execution_ledger import (
    create_execution, append_event, EventType, get_latest_state,
)
from SRC.Application.execution_engine import (
    register_plan, register_compensations, rollback_checkpoint, resume_rollback,
    CompEventType,
)

INV  = "http://127.0.0.1:8201"
BILL = "http://127.0.0.1:8202"
CRM  = "http://127.0.0.1:8203"

PLAN = [
    {"agent_id": "AgentA", "do_url": INV  + "/do", "undo_url": INV  + "/undo", "undo_action": "releaseInventory"},
    {"agent_id": "AgentB", "do_url": BILL + "/do", "undo_url": BILL + "/undo", "undo_action": "refundAccount"},
    {"agent_id": "AgentC", "do_url": CRM  + "/do", "undo_url": CRM  + "/undo", "undo_action": "revertRecord"},
]
COMP_MAP = {s["agent_id"]: {"undo_url": s["undo_url"], "undo_action": s["undo_action"]} for s in PLAN}


def line(m=""): print(m)


def main():
    line("=" * 62)
    line("PILLAR 2 — MID-ROLLBACK RECOVERY TEST")
    line("=" * 62)

    wf = str(uuid.uuid4())
    eid = create_execution(wf)
    register_plan(eid, wf, PLAN)
    register_compensations(eid, wf, COMP_MAP)
    line(f"\nExecution {eid}")
    line("Plan: AgentA -> AgentB -> AgentC")

    # A and B succeed, C fails
    for agent in ("AgentA", "AgentB"):
        append_event(eid, wf, EventType.AgentStarted, agent_id=agent)
        append_event(eid, wf, EventType.AgentCompleted, agent_id=agent)
    append_event(eid, wf, EventType.AgentStarted, agent_id="AgentC")
    append_event(eid, wf, EventType.AgentFailed, agent_id="AgentC")
    line("\n-- AgentA done, AgentB done, AgentC FAILED --")
    line("-- rollback should undo B then A (reverse order) --")

    # rollback fires ONLY B's compensation, then the coordinator CRASHES
    append_event(eid, wf, CompEventType.CompensationFired.value, agent_id="AgentB",
                 payload={"undo_action": "refundAccount", "note": "fired before crash"})
    line("\n-- CompensationFired: AgentB --")
    line("-- COORDINATOR CRASHES here (AgentA NOT yet compensated) --")

    # what a fresh coordinator sees
    cp = rollback_checkpoint(eid)
    line("\nRollback checkpoint (from ledger):")
    line(f"  is_rolling_back        : {cp['is_rolling_back']}")
    line(f"  completed              : {cp['completed']}")
    line(f"  already compensated    : {cp['compensated']}")
    line(f"  remaining to compensate: {cp['remaining_to_compensate']}")

    if cp["remaining_to_compensate"] != ["AgentA"]:
        line("\nUNEXPECTED: remaining should be ['AgentA'].")
        return

    # fresh coordinator finishes the rollback
    line("\n-- FRESH COORDINATOR RESUMES ROLLBACK --")
    result = resume_rollback(eid)
    if not result.get("resumed"):
        line(f"RESUME REFUSED: {result.get('reason')}")
        return
    line(f"  compensated now : {result['compensated_now']}")

    final = get_latest_state(eid)
    line(f"\nFinal state: {final['status']}")

    line("\n" + "=" * 62)
    if final["status"] == "compensated" and result["compensated_now"] == ["AgentA"]:
        line("PASS: interrupted rollback was resumed and completed cleanly.")
        line("A crash mid-compensation was recovered from the ledger.")
        line("P2 recovery is now complete: forward AND backward.")
    else:
        line(f"FAIL: status={final['status']}, compensated_now={result['compensated_now']}")
    line("=" * 62)


if __name__ == "__main__":
    main()
