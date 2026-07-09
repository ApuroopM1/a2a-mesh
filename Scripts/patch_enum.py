# patch_enum.py — one-shot: add WorkflowPlanRegistered to CompEventType.
# Run once from repo root:  py Scripts/patch_enum.py
# Idempotent: safe to run twice (won't add a duplicate).

import io
import os

PATH = os.path.join("SRC", "Application", "execution_engine.py")
NEW_LINE = '    WorkflowPlanRegistered  = "WorkflowPlanRegistered"\n'
ANCHOR = 'PolicyBlocked'
ANCHOR2 = 'a step was blocked'

with io.open(PATH, "r", encoding="utf-8") as f:
    lines = f.readlines()

if any("WorkflowPlanRegistered" in ln for ln in lines):
    print("Already present — no change made.")
    raise SystemExit(0)

out = []
inserted = False
for ln in lines:
    out.append(ln)
    if (not inserted) and (ANCHOR in ln) and (ANCHOR2 in ln):
        out.append(NEW_LINE)
        inserted = True

if not inserted:
    print("ERROR: anchor line (PolicyBlocked enum) not found. No change made.")
    raise SystemExit(1)

with io.open(PATH, "w", encoding="utf-8") as f:
    f.writelines(out)

print("OK: inserted WorkflowPlanRegistered into CompEventType.")