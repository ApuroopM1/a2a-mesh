# run_replay_demo.py — Pillar 3: model-I/O replay proof (FREE, stub model).
#   py -m Scripts.run_replay_demo
#
# Proves determinism: two LIVE runs of the same prompt differ (random nonce);
# REPLAY reproduces a captured run EXACTLY, making ZERO model calls.

import uuid

from SRC.Application.execution_ledger import create_execution
from SRC.Application.replay_store import model_call, get_captured, LIVE, REPLAY


def line(m=""):
    print(m)


def main():
    line("=" * 60)
    line("PILLAR 3 — MODEL-I/O REPLAY PROOF  (stub model, $0)")
    line("=" * 60)

    prompt = "classify this transaction as fraud or ok"

    # Two LIVE runs on fresh executions — should differ (non-deterministic model)
    wf = str(uuid.uuid4())
    ex1 = create_execution(wf)
    ex2 = create_execution(wf)

    r1 = model_call(prompt, ex1, seq=0, mode=LIVE)
    r2 = model_call(prompt, ex2, seq=0, mode=LIVE)

    line("\nTwo LIVE runs of the same prompt:")
    line(f"  run 1 response: {r1['response']}")
    line(f"  run 2 response: {r2['response']}")
    differ = r1["response"] != r2["response"]
    line(f"  -> live runs differ: {differ}  (model is non-deterministic)")

    # REPLAY run 1 — must reproduce run 1 EXACTLY, with no model call
    line("\nREPLAY of run 1 (serve from cache, no model call):")
    rp = model_call(prompt, ex1, seq=0, mode=REPLAY)
    line(f"  replay response: {rp['response']}")
    line(f"  model_called   : {rp['model_called']}")
    line(f"  served_from_cache: {rp['served_from_cache']}")

    identical = rp["response"] == r1["response"]
    no_call = rp["model_called"] is False

    line("\n" + "=" * 60)
    if identical and no_call and differ:
        line("PASS: replay reproduced the captured run EXACTLY, zero model calls.")
        line("Live is non-deterministic; replay is deterministic from the cache.")
    else:
        line("FAIL:")
        line(f"  identical to captured run : {identical}")
        line(f"  zero model calls          : {no_call}")
        line(f"  live runs differed        : {differ}")
    line("=" * 60)

    line(f"\nCaptured model calls for run 1: {len(get_captured(ex1))}")


if __name__ == "__main__":
    main()
