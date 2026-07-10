import io, os

PATH = os.path.join("SRC", "Application", "execution_engine.py")

with io.open(PATH, "r", encoding="utf-8") as f:
    c = f.read()

if "create_execution" in c.split("===")[0] and "import create_execution" in c:
    pass

ANCHOR = "from SRC.Application.execution_ledger import app, get_events, append_event, get_latest_state, EventType"

REPLACE = "from SRC.Application.execution_ledger import app, get_events, append_event, get_latest_state, EventType, create_execution"

if "create_execution" in ANCHOR:
    print("ERROR: anchor already mentions create_execution -- check manually.")
    raise SystemExit(1)

cnt = c.count(ANCHOR)
if cnt != 1:
    print("ERROR: anchor found %d times (expected 1). No change." % cnt)
    raise SystemExit(1)

if REPLACE in c:
    print("Already imports create_execution -- no change.")
    raise SystemExit(0)

c = c.replace(ANCHOR, REPLACE, 1)
with io.open(PATH, "w", encoding="utf-8") as f:
    f.write(c)
print("OK: added create_execution to the execution_ledger import.")
