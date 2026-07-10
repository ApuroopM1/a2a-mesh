# patch_snapshot_endpoints.py — Snapshot Store endpoints on the coordinator.
# POST /snapshots (capture+sign), GET /snapshots/{execution_id} (list),
# POST /snapshots/verify (independent verify).
# Inserts before @app.get("/coordinator"). Run once.

import io
import os

PATH = os.path.join("SRC", "Application", "execution_engine.py")
ANCHOR = '@app.get("/coordinator")'

with io.open(PATH, "r", encoding="utf-8") as f:
    content = f.read()

if "SNAPSHOT SERVICE" in content:
    print("Already present — no change made.")
    raise SystemExit(0)
if ANCHOR not in content:
    print("ERROR: anchor not found.")
    raise SystemExit(1)

BLOCK = '''# ============================================================
# SNAPSHOT SERVICE — lightweight signed state digests (tamper-evident).
# Capture a signed snapshot; list them; verify one with only the public key.
# ============================================================
from SRC.Application import snapshot_store as _snapshots  # noqa: E402


class SnapshotIn(BaseModel):
    execution_id: str


class SnapshotVerifyIn(BaseModel):
    snapshot: dict[str, Any]
    public_key: Optional[str] = None


@app.post("/snapshots")
def create_snapshot(body: SnapshotIn):
    """Capture + sign a snapshot of the execution's current state."""
    return _snapshots.capture_snapshot(body.execution_id)


@app.get("/snapshots/{execution_id}")
def get_snapshots(execution_id: str):
    return {"execution_id": execution_id,
            "snapshots": _snapshots.list_snapshots(execution_id)}


@app.post("/snapshots/verify")
def verify_snapshot_ep(body: SnapshotVerifyIn):
    """Independently verify a posted snapshot (only the public key needed)."""
    return _snapshots.verify_snapshot(body.snapshot, body.public_key)


'''

content = content.replace(ANCHOR, BLOCK + ANCHOR, 1)
with io.open(PATH, "w", encoding="utf-8") as f:
    f.write(content)
print("OK: Snapshot Service endpoints added.")