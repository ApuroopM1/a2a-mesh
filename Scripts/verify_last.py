# verify_last.py
# Pillar 1 proof: verify the hash chain of the most recent execution(s).
# Run from the repo root:  py Scripts/verify_last.py
# Optional: verify more than one ->  py Scripts/verify_last.py 5

import sys

from SRC.Application.execution_ledger import supabase, TABLE, verify_chain


def recent_execution_ids(limit: int) -> list[str]:
    """Pull the most recent events and return distinct execution_ids,
    newest first."""
    resp = (
        supabase.table(TABLE)
        .select("execution_id, created_at")
        .order("created_at", desc=True)
        .limit(limit * 50)  # over-fetch; one execution spans several events
        .execute()
    )
    seen: list[str] = []
    for row in (resp.data or []):
        eid = row["execution_id"]
        if eid not in seen:
            seen.append(eid)
        if len(seen) >= limit:
            break
    return seen


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    ids = recent_execution_ids(n)

    if not ids:
        print("No executions found. Run the chaos test first.")
        return

    print(f"Verifying {len(ids)} most recent execution(s)\n")
    all_valid = True
    for eid in ids:
        result = verify_chain(eid)
        ok = result.get("valid")
        all_valid = all_valid and ok
        mark = "PASS" if ok else "FAIL"
        detail = (
            f"{result['events']} events, head={result['head_hash'][:12]}..."
            if ok
            else result.get("reason", "unknown")
        )
        print(f"  [{mark}] {eid}  ->  {detail}")

    print()
    if all_valid:
        print("PILLAR 1 VERIFIED: every chain is intact and tamper-evident.")
    else:
        print("CHAIN BROKEN: at least one execution failed verification.")


if __name__ == "__main__":
    main()