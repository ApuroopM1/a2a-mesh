# run_forensics_demo.py — P5 proof: forensics over a real failed execution.
#   py -m Scripts.run_forensics_demo [execution_id]
# With no id, finds the most recent FAILED/compensated execution automatically.

import sys

from SRC.Application.execution_ledger import supabase, TABLE
from SRC.Application.forensics import (
    incident_report, state_at, what_preceded_failure, verify_integrity,
)


def _find_compensated() -> str | None:
    """Most recent execution that has a WorkflowCompensated event."""
    resp = (supabase.table(TABLE).select("execution_id, event_type, created_at")
            .order("created_at", desc=True).limit(500).execute())
    for row in (resp.data or []):
        if row["event_type"] == "WorkflowCompensated":
            return row["execution_id"]
    return None


def line(m=""): print(m)


def main():
    eid = sys.argv[1] if len(sys.argv) > 1 else _find_compensated()
    if not eid:
        print("No compensated execution found. Run the chaos test or a crash-recovery demo first.")
        return

    line("=" * 62)
    line("PILLAR 5 — INCIDENT FORENSICS")
    line("=" * 62)
    line(f"\nIncident: {eid}\n")

    # 1. full incident report
    r = incident_report(eid)
    line("INCIDENT REPORT")
    line(f"  status            : {r['status']}")
    line(f"  failed agent      : {r['failed_agent']}")
    line(f"  compensated agents: {r['compensated_agents']}")
    line(f"  policy blocks     : {len(r['policy_blocks'])}")
    line(f"  record integrity  : {r['record_integrity']}   <-- forensics over a verified ledger")

    # 2. what preceded the failure
    line("\nWHAT PRECEDED THE FAILURE")
    wp = what_preceded_failure(eid)
    if wp.get("failed"):
        line(f"  failed at seq {wp['failed_at_seq']} (agent {wp['failed_agent']})")
        for ev in wp["preceding_events"]:
            line(f"    seq {ev['seq']:>2}  {ev['event']}  {ev['agent'] or ''}")
        lp = wp["last_policy_decision"]
        line(f"  last policy decision: {lp if lp else 'none recorded'}")
    else:
        line("  (no failure in this execution)")

    # 3. state at an early step vs final
    line("\nSTATE RECONSTRUCTION")
    s2 = state_at(eid, 2)
    line(f"  state at seq 2 : status={s2['status']} completed={s2['completed_agents']}")

    # 4. integrity proof
    line("\nINTEGRITY PROOF")
    vi = verify_integrity(eid)
    line(f"  {vi['integrity']}  ({vi['detail'].get('events')} events chained)")

    line("\n" + "=" * 62)
    if r["record_integrity"] == "VERIFIED":
        line("PASS: incident reconstructed from records, over a tamper-evident ledger.")
        line("An AI incident is a query, not log archaeology. (Pillar 5 forensics.)")
    else:
        line("NOTE: record integrity did not verify — investigate the chain.")
    line("=" * 62)


if __name__ == "__main__":
    main()
