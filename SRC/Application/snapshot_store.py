# SRC/Application/snapshot_store.py
# A2A Mesh - Snapshot Store (Pillar 1/2): lightweight SIGNED state digests.
#
# A "snapshot" is a THIN, tamper-evident fingerprint of an execution's state at
# a moment in time - cheap enough to drop frequently, unlike the heavy per-
# incident audit package. It does NOT restore state; it PROVES what the state
# was. Distinct from audit.py: that signs the full history for an auditor; this
# signs a small digest for a continuous integrity trail.
#
# Reuses the EXISTING Ed25519 signer from audit.py (same .env key, no second
# crypto stack) and reads live chain state from execution_ledger. Backed by the
# `snapshots` Supabase table.
#
# Signed body (deliberately tiny): execution_id, head_hash, status,
# event_count, captured_at. head_hash binds the snapshot to the exact ledger
# chain position, so a snapshot is only valid for one precise state of history.

import os
import hashlib
from datetime import datetime, timezone
from typing import Optional

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from cryptography.exceptions import InvalidSignature

from SRC.Application.execution_ledger import supabase, get_execution
from SRC.Application.audit import _canonical_bytes, _load_private_key  # reuse

SNAPSHOTS_TABLE = "snapshots"


def _snapshot_body(execution_id: str) -> dict:
    """Assemble the tiny signed body from live ledger state. get_execution
    gives us head_hash (chain tail), status, and event_count in one call."""
    ex = get_execution(execution_id)  # raises 404 if unknown
    return {
        "execution_id": execution_id,
        "head_hash": ex["head_hash"],
        "status": ex["status"],
        "event_count": ex["event_count"],
        "captured_at": datetime.now(timezone.utc).isoformat(),
    }


def _envelope(body: dict, sha: str, signature: str, public_key: Optional[str]) -> dict:
    """The self-contained, verifiable snapshot object."""
    return {
        "algorithm": "Ed25519",
        "body": body,
        "snapshot_sha256": sha,
        "signature": signature,
        "public_key": public_key,
    }


def capture_snapshot(execution_id: str) -> dict:
    """Capture, SIGN, and persist a snapshot of the execution's current state.
    Returns the signed envelope (independently verifiable)."""
    body = _snapshot_body(execution_id)
    body_bytes = _canonical_bytes(body)
    sha = hashlib.sha256(body_bytes).hexdigest()

    priv = _load_private_key()
    signature = priv.sign(body_bytes).hex()
    public_key = os.getenv("AUDIT_PUBLIC_KEY")

    supabase.table(SNAPSHOTS_TABLE).insert({
        "execution_id": execution_id,
        "head_hash": body["head_hash"],
        "status": body["status"],
        "event_count": body["event_count"],
        "captured_at": body["captured_at"],
        "snapshot_sha256": sha,
        "signature": signature,
        "public_key": public_key,
        "algorithm": "Ed25519",
    }).execute()

    return _envelope(body, sha, signature, public_key)


def _row_to_envelope(row: dict) -> dict:
    """Rebuild a verifiable envelope from a stored row. The body is
    reconstructed from columns EXACTLY as it was signed, so the persisted
    data is itself verifiable - not just the in-memory return."""
    body = {
        "execution_id": row["execution_id"],
        "head_hash": row["head_hash"],
        "status": row["status"],
        "event_count": row["event_count"],
        "captured_at": row["captured_at"],
    }
    return _envelope(body, row["snapshot_sha256"], row["signature"],
                     row.get("public_key"))


def verify_snapshot(snapshot: dict, public_key_hex: Optional[str] = None) -> dict:
    """Independently verify a signed snapshot with only the public key.
    Checks (1) the body hash matches (not edited) and (2) the Ed25519
    signature verifies. Either failing => valid False (tamper detected)."""
    body = snapshot["body"]
    body_bytes = _canonical_bytes(body)

    recomputed = hashlib.sha256(body_bytes).hexdigest()
    hash_ok = (recomputed == snapshot.get("snapshot_sha256"))

    pub_hex = public_key_hex or snapshot.get("public_key")
    if not pub_hex:
        return {"valid": False, "reason": "no public key available"}
    pub = Ed25519PublicKey.from_public_bytes(bytes.fromhex(pub_hex))
    try:
        pub.verify(bytes.fromhex(snapshot["signature"]), body_bytes)
        sig_ok = True
    except InvalidSignature:
        sig_ok = False

    return {
        "valid": bool(hash_ok and sig_ok),
        "signature_valid": sig_ok,
        "body_hash_matches": hash_ok,
        "algorithm": snapshot.get("algorithm"),
    }


def list_snapshots(execution_id: str) -> list[dict]:
    """All snapshots for an execution, newest first, as verifiable envelopes."""
    resp = (supabase.table(SNAPSHOTS_TABLE)
            .select("*")
            .eq("execution_id", execution_id)
            .order("created_at", desc=True)
            .execute())
    return [_row_to_envelope(r) for r in (resp.data or [])]