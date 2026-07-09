# SRC/Application/audit.py
# A2A Mesh — Pillar 5: Signed Audit Packages
# Produces a self-contained, cryptographically SIGNED incident record that a
# third party (auditor/regulator) can verify independently with only the
# PUBLIC key — no shared secret, no trust in the mesh operator.
#
# Chain of trust (two layers compose):
#   1. P1 hash chain proves the RECORD is intact (events not tampered).
#   2. Ed25519 signature proves the EXPORT is authentic (came from the key
#      holder, unaltered after signing).
# The package embeds the P1 verification result AND is signed over its own
# canonical bytes, so both layers are checkable offline.
#
# KEY CUSTODY (honest): the private key lives in .env for pilot/dev. Production
# would use an HSM/KMS and never a file. Stated plainly, not hidden.

import os
import json
import hashlib
from datetime import datetime, timezone

from dotenv import load_dotenv
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey, Ed25519PublicKey,
)
from cryptography.exceptions import InvalidSignature

from SRC.Application.execution_ledger import get_events, verify_chain
from SRC.Application.forensics import incident_report

load_dotenv()


def _canonical_bytes(obj) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, default=str).encode("utf-8")


def _load_private_key() -> Ed25519PrivateKey:
    hexkey = os.getenv("AUDIT_SIGNING_KEY")
    if not hexkey:
        raise RuntimeError("AUDIT_SIGNING_KEY not set in .env")
    return Ed25519PrivateKey.from_private_bytes(bytes.fromhex(hexkey))


def _load_public_key() -> Ed25519PublicKey:
    hexkey = os.getenv("AUDIT_PUBLIC_KEY")
    if not hexkey:
        raise RuntimeError("AUDIT_PUBLIC_KEY not set in .env")
    return Ed25519PublicKey.from_public_bytes(bytes.fromhex(hexkey))


def build_audit_package(execution_id: str) -> dict:
    """Assemble and SIGN a complete audit package for one execution.
    The returned dict is self-contained and independently verifiable."""
    events = get_events(execution_id)
    if not events:
        raise RuntimeError(f"No execution '{execution_id}'")

    integrity = verify_chain(execution_id)
    report = incident_report(execution_id)

    # the signed body: everything an auditor needs, deterministic
    body = {
        "execution_id": execution_id,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "incident_report": report,
        "ledger_integrity": integrity,
        "events": [
            {"seq": e.seq, "event_type": e.event_type, "agent_id": e.agent_id,
             "content_hash": getattr(e, "content_hash", None),
             "prev_hash": getattr(e, "prev_hash", None)}
            for e in events
        ],
        "event_count": len(events),
    }

    body_bytes = _canonical_bytes(body)
    body_sha256 = hashlib.sha256(body_bytes).hexdigest()

    priv = _load_private_key()
    signature = priv.sign(body_bytes).hex()

    return {
        "audit_package_version": "1.0",
        "algorithm": "Ed25519",
        "body": body,
        "body_sha256": body_sha256,
        "signature": signature,
        # public key embedded for convenience; a real auditor uses their own copy
        "public_key": os.getenv("AUDIT_PUBLIC_KEY"),
    }


def verify_audit_package(package: dict, public_key_hex: str | None = None) -> dict:
    """Independently verify a signed audit package. An auditor runs THIS with
    only the public key. Returns whether the signature is valid and whether the
    embedded ledger integrity held."""
    body_bytes = _canonical_bytes(package["body"])

    # 1. body hash matches (package wasn't edited)
    recomputed = hashlib.sha256(body_bytes).hexdigest()
    hash_ok = (recomputed == package.get("body_sha256"))

    # 2. signature verifies against the public key
    pub_hex = public_key_hex or package.get("public_key")
    if not pub_hex:
        return {"valid": False, "reason": "no public key available"}
    pub = Ed25519PublicKey.from_public_bytes(bytes.fromhex(pub_hex))
    try:
        pub.verify(bytes.fromhex(package["signature"]), body_bytes)
        sig_ok = True
    except InvalidSignature:
        sig_ok = False

    # 3. the embedded ledger integrity (P1) also held at signing time
    ledger_ok = package["body"].get("ledger_integrity", {}).get("valid", False)

    return {
        "valid": bool(hash_ok and sig_ok and ledger_ok),
        "signature_valid": sig_ok,
        "body_hash_matches": hash_ok,
        "ledger_integrity_at_signing": ledger_ok,
        "algorithm": package.get("algorithm"),
    }


def export_audit_package(execution_id: str, path: str | None = None) -> str:
    """Build, sign, and write the package to a .json file. Returns the path."""
    pkg = build_audit_package(execution_id)
    path = path or f"audit_package_{execution_id[:8]}.json"
    with open(path, "w", encoding="utf-8") as f:
        json.dump(pkg, f, indent=2, default=str)
    return path
