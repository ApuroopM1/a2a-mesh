# patch_testbed_plan.py — Pillar 2 step 3: testbed persists the plan.
# Inserts a POST /plan call right after eid/wid are known, before compensations.
# Run once from repo root:  py Scripts/patch_testbed_plan.py
# Idempotent: refuses to add twice.

import io
import os

PATH = "chaos_testbed.py"
ANCHOR = 'eid, wid = ex["execution_id"], ex["workflow_id"]'

INSERT = '''

    # register the ordered plan (Pillar 2) so a crashed workflow can be resumed
    plan_steps = [{"agent_id": a["id"], "do_url": a["do"],
                   "undo_url": a["undo"], "undo_action": a["action"]} for a in AGENTS]
    httpx.post(COORD + "/plan",
               json={"execution_id": eid, "workflow_id": wid, "steps": plan_steps})'''

with io.open(PATH, "r", encoding="utf-8") as f:
    content = f.read()

if "register the ordered plan (Pillar 2)" in content:
    print("Already present — no change made.")
    raise SystemExit(0)

if ANCHOR not in content:
    print("ERROR: anchor not found. No change made.")
    raise SystemExit(1)

content = content.replace(ANCHOR, ANCHOR + INSERT, 1)

with io.open(PATH, "w", encoding="utf-8") as f:
    f.write(content)

print("OK: testbed now posts /plan after /execute.")
