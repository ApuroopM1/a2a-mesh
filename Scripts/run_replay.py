# run_replay.py  (Scripts/run_replay.py)
# Demo Pillar 3 minimal replay: reconstruct the most recent execution's state
# step by step from the verified chain.
#   py -m Scripts.run_replay            # most recent execution
#   py -m Scripts.run_replay <exec_id>  # a specific execution

import sys

from SRC.Application.execution_ledger import supabase, TABLE
from SRC.Application.replay_engine import reconstruct_state, replay_timeline


def _most_recent_execution_id() -> str | None:
    resp = (supabase.table(TABLE).select("execution_id, created_at")
            .order("created_at", desc=True).limit(50).execute())
    for row in (resp.data or []):
        return row["execution_id"]
    return None


def main() -> None:
    eid = sys.argv[1] if len(sys.argv) > 1 else _most_recent_execution_id()
    if not eid:
        print("No executions found. Run the chaos test first.")
        return

    print(f"Replaying execution {eid}\n")
    for step in replay_timeline(eid):
        print(f"  seq {step['at_seq']:>2}  status={step['status']:<12} "
              f"completed={step['completed_agents']} "
              f"compensated={step['compensated_agents']}")

    final = reconstruct_state(eid)
    print()
    if not final["replay_valid"]:
        print(f"REPLAY REFUSED: chain invalid — {final['reason']}")
        return
    print(f"FINAL STATE: status={final['status']} "
          f"completed={final['completed_agents']} "
          f"compensated={final['compensated_agents']}")
    print("Deterministic replay OK: state reconstructed from the verified chain.")


if __name__ == "__main__":
    main()