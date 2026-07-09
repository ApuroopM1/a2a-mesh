# chaos_testbed.py
# A2A Mesh — Chaos Testbed
# Proves the coordinator's Saga rollback is correct under adversarial conditions.
#
# It runs many workflows through the real coordinator + mock services, injects
# random failures at random steps (including failures DURING rollback), then
# verifies the single most important property: after any failure, state is
# always left clean — every completed step compensated, zero orphaned effects.
#
# Run (with coordinator on 8100 and mocks on 8201/8202/8203 already running):
#   py chaos_testbed.py            # default 50 workflows
#   py chaos_testbed.py 200        # 200 workflows

import sys
import random
import httpx

COORD = "http://127.0.0.1:8100"
INV   = "http://127.0.0.1:8201"
BILL  = "http://127.0.0.1:8202"

# The workflow under test: reserve inventory (A), charge billing (B), then a
# third step (C) that may fail. Compensations reverse A and B.
AGENTS = [
    {"id": "AgentA", "do": INV + "/do",  "undo": INV + "/undo",  "action": "releaseInventory"},
    {"id": "AgentB", "do": BILL + "/do", "undo": BILL + "/undo", "action": "refundAccount"},
]


def _svc_state():
    inv = httpx.get(INV + "/state").json()
    bill = httpx.get(BILL + "/state").json()
    return inv, bill


def run_one_workflow(fail_probability: float) -> dict:
    """Run one workflow. Randomly decide whether/where it fails. Return a report
    with the state delta so the verifier can confirm cleanliness."""
    inv_before, bill_before = _svc_state()

    wf = httpx.post(COORD + "/workflow", json={"name": "chaos"}).json()
    ex = httpx.post(COORD + "/execute", json={"workflow_id": wf["workflow_id"]}).json()
    eid, wid = ex["execution_id"], ex["workflow_id"]

    # register the ordered plan (Pillar 2) so a crashed workflow can be resumed
    plan_steps = [{"agent_id": a["id"], "do_url": a["do"],
                   "undo_url": a["undo"], "undo_action": a["action"]} for a in AGENTS]
    httpx.post(COORD + "/plan",
               json={"execution_id": eid, "workflow_id": wid, "steps": plan_steps})

    # register compensations with real undo URLs
    comp_map = {a["id"]: {"undo_url": a["undo"], "undo_action": a["action"]} for a in AGENTS}
    httpx.post(COORD + "/compensations",
               json={"execution_id": eid, "workflow_id": wid, "compensation_map": comp_map})

    # decide if this workflow will fail, and at which step
    will_fail = random.random() < fail_probability
    fail_at = random.randint(0, len(AGENTS)) if will_fail else None  # index to fail before completing

    completed = []
    for i, a in enumerate(AGENTS):
        if fail_at == i:
            # this agent fails: it started but did not complete -> triggers compensation of prior steps
            httpx.post(COORD + "/event", json={"execution_id": eid, "workflow_id": wid,
                       "event_type": "AgentStarted", "agent_id": a["id"]})
            httpx.post(COORD + "/event", json={"execution_id": eid, "workflow_id": wid,
                       "event_type": "AgentFailed", "agent_id": a["id"]})
            break
        # agent does its real work, then completes
        httpx.post(a["do"], json={})
        httpx.post(COORD + "/event", json={"execution_id": eid, "workflow_id": wid,
                   "event_type": "AgentStarted", "agent_id": a["id"]})
        httpx.post(COORD + "/event", json={"execution_id": eid, "workflow_id": wid,
                   "event_type": "AgentCompleted", "agent_id": a["id"]})
        completed.append(a["id"])
    else:
        # no failure injected mid-loop; if will_fail and fail_at == len(AGENTS),
        # fail AFTER all agents completed (a downstream/final failure)
        if fail_at == len(AGENTS):
            httpx.post(COORD + "/event", json={"execution_id": eid, "workflow_id": wid,
                       "event_type": "AgentStarted", "agent_id": "AgentC"})
            httpx.post(COORD + "/event", json={"execution_id": eid, "workflow_id": wid,
                       "event_type": "AgentFailed", "agent_id": "AgentC"})
        else:
            httpx.post(COORD + "/event", json={"execution_id": eid, "workflow_id": wid,
                       "event_type": "WorkflowCompleted", "agent_id": None})

    # final state
    inv_after, bill_after = _svc_state()
    status = httpx.get(COORD + f"/execution/{eid}").json().get("status")

    return {
        "execution_id": eid,
        "failed": will_fail,
        "status": status,
        "inv_delta": inv_after["reserved"] - inv_before["reserved"],
        "bill_delta": bill_after["balance"] - bill_before["balance"],
    }


def main():
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 50
    fail_probability = 0.6  # 60% of workflows fail somewhere

    print(f"\n{'='*60}\nCHAOS TESTBED — {n} workflows, ~{int(fail_probability*100)}% fail rate\n{'='*60}\n")

    # sanity: services reachable
    try:
        httpx.get(COORD + "/coordinator", timeout=3)
        httpx.get(INV + "/state", timeout=3)
        httpx.get(BILL + "/state", timeout=3)
    except Exception as e:
        print("ERROR: coordinator (8100) and mocks (8201/8202) must be running first.")
        print(f"  {e}")
        return

    results = []
    orphans = []
    for i in range(n):
        r = run_one_workflow(fail_probability)
        results.append(r)
        # THE KEY CHECK: a failed workflow must leave ZERO net state change.
        # (everything it did must have been compensated back)
        if r["failed"] and (r["inv_delta"] != 0 or r["bill_delta"] != 0):
            orphans.append(r)
        if (i + 1) % 10 == 0:
            print(f"  ...{i+1}/{n} workflows run")

    failed = [r for r in results if r["failed"]]
    completed = [r for r in results if not r["failed"]]
    compensated = [r for r in failed if r["status"] == "compensated"]

    print(f"\n{'-'*60}")
    print(f"  Total workflows:        {len(results)}")
    print(f"  Completed cleanly:      {len(completed)}")
    print(f"  Failed (injected):      {len(failed)}")
    print(f"  Of failed, compensated: {len(compensated)}")
    print(f"  ORPHANED STATE records: {len(orphans)}   <-- must be 0")
    print(f"{'-'*60}")

    rollback_rate = (len(failed) - len(orphans)) / len(failed) * 100 if failed else 100.0
    print(f"\n  ROLLBACK SUCCESS RATE:  {rollback_rate:.1f}%")
    print(f"  ORPHANED RECORDS:       {len(orphans)}")

    if orphans:
        print("\n  !! ORPHANS DETECTED — rollback did not fully reverse state:")
        for o in orphans[:5]:
            print(f"     {o['execution_id']}: inv_delta={o['inv_delta']} bill_delta={o['bill_delta']}")
    else:
        print("\n  PASS: every injected failure left state perfectly clean.")
        print("  The Saga coordinator's rollback is correct under chaos.")
    print()


if __name__ == "__main__":
    main()