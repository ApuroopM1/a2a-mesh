# run_crash_recovery.py — Pillar 2 proof: crash a workflow mid-run, then a
# fresh coordinator rehydrates from the ledger and drives it to completion.
#
#   py -m Scripts.run_crash_recovery
#
# What it demonstrates (the Bible's Pillar 2 claim):
#   "a replacement coordinator rehydrates from persisted state and continues."

import time
import uuid

from SRC.Application.execution_ledger import (
    create_execution, append_event, EventType, get_latest_state,
)
from SRC.Application.execution_engine import register_plan, checkpoint, resume

# Same two-step workflow the chaos testbed uses.
INV = "http://127.0.0.1:8201"
BILL = "http://127.0.0.1:8202"
PLAN = [
    {"agent_id": "AgentA", "do_url": INV + "/do",  "undo_url": INV + "/undo",  "undo_action": "releaseInventory"},
    {"agent_id": "AgentB", "do_url": BILL + "/do", "undo_url": BILL + "/undo", "undo_action": "refundAccount"},
]


def line(msg=""):
    print(msg)


def main():
    line("=" * 60)
    line("PILLAR 2 — CRASH RECOVERY TEST")
    line("=" * 60)

    # 1. Start an execution and persist its plan.
    workflow_id = str(uuid.uuid4())
    execution_id = create_execution(workflow_id)
    register_plan(execution_id, workflow_id, PLAN)
    line(f"\nStarted execution {execution_id}")
    line("Registered plan: AgentA -> AgentB")

    # 2. Run PART of it: AgentA completes, then the 'coordinator crashes'
    #    (we simply stop — AgentB is never driven).
    append_event(execution_id, workflow_id, EventType.AgentStarted, agent_id="AgentA")
    append_event(execution_id, workflow_id, EventType.AgentCompleted, agent_id="AgentA")
    line("\n-- AgentA completed --")
    line("-- COORDINATOR CRASHES here (AgentB never ran) --")

    # 3. Inspect the checkpoint a fresh coordinator would see.
    cp = checkpoint(execution_id)
    line("\nCheckpoint after crash (reconstructed from ledger):")
    line(f"  status    : {cp['status']}")
    line(f"  completed : {cp['completed']}")
    line(f"  remaining : {cp['remaining']}")

    if cp["remaining"] != ["AgentB"]:
        line("\nUNEXPECTED: remaining should be ['AgentB']. Check plan persistence.")
        return

    # 4. A fresh coordinator resumes from persisted state.
    t0 = time.time()
    line("\n-- FRESH COORDINATOR RESUMES from the ledger --")
    result = resume(execution_id)
    elapsed = time.time() - t0

    if not result.get("resumed"):
        line(f"RESUME REFUSED: {result.get('reason')}")
        return

    line(f"  drove to completion: {result['drove_to_completion']}")
    line(f"  rehydrate + finish : {elapsed:.2f}s")

    # 5. Final state.
    final = get_latest_state(execution_id)
    line("\nFinal state after resume:")
    line(f"  status : {final['status']}")

    line("\n" + "=" * 60)
    if final["status"] == "completed":
        line("PASS: crashed workflow rehydrated from the ledger and completed.")
        line("A replacement coordinator continued from persisted state.")
    else:
        line(f"FAIL: expected completed, got {final['status']}.")
    line("=" * 60)


if __name__ == "__main__":
    main()
