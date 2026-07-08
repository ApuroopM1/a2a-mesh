# diagnose_chain.py
# Show exactly where and why a chain fails: dump the seq-4 event's payload
# as stored, and compare the stored content_hash to the recomputed one.
# Run:  py -m Scripts.diagnose_chain <execution_id>

import sys
import json

from SRC.Application.execution_ledger import (
    get_events, _compute_hash, _canonical_bytes,
)


def main() -> None:
    if len(sys.argv) < 2:
        print("Usage: py -m Scripts.diagnose_chain <execution_id>")
        return
    eid = sys.argv[1]
    events = get_events(eid)

    prev_hash = None
    for e in events:
        recomputed = _compute_hash(
            e.execution_id, e.workflow_id, e.agent_id,
            e.event_type, e.payload, e.created_at, prev_hash,
        )
        match = recomputed == e.content_hash
        flag = "OK " if match else "XXX"
        print(f"[{flag}] seq={e.seq} {e.event_type}")
        if not match:
            print("      --- MISMATCH ---")
            print(f"      stored   content_hash: {e.content_hash}")
            print(f"      recomputed          : {recomputed}")
            print(f"      payload type        : {type(e.payload).__name__}")
            print(f"      payload repr        : {repr(e.payload)}")
            print("      canonical bytes fed to hash:")
            content = {
                "execution_id": e.execution_id,
                "workflow_id": e.workflow_id,
                "agent_id": e.agent_id,
                "event_type": e.event_type,
                "payload": e.payload,
                "created_at": e.created_at,
                "prev_hash": prev_hash,
            }
            print(f"      {_canonical_bytes(content).decode('utf-8')}")
        prev_hash = e.content_hash


if __name__ == "__main__":
    main()