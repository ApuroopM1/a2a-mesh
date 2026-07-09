# run_audit_demo.py — P5 proof: sign an audit package, then verify it as an
# auditor would (public key only). Also proves TAMPERING is detected.
#   py -m Scripts.run_audit_demo [execution_id]

import sys
import json

from SRC.Application.execution_ledger import supabase, TABLE
from SRC.Application.audit import (
    build_audit_package, verify_audit_package, export_audit_package,
)


def _find_compensated() -> str | None:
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
        print("No compensated execution found. Run a chaos/crash demo first.")
        return

    line("=" * 64)
    line("PILLAR 5 — SIGNED AUDIT PACKAGE")
    line("=" * 64)
    line(f"\nIncident: {eid}\n")

    # 1. build + sign
    pkg = build_audit_package(eid)
    line("BUILT + SIGNED")
    line(f"  algorithm    : {pkg['algorithm']}")
    line(f"  body sha256  : {pkg['body_sha256'][:32]}...")
    line(f"  signature    : {pkg['signature'][:32]}...")
    line(f"  events sealed: {pkg['body']['event_count']}")

    # 2. verify as an auditor (public key only)
    line("\nAUDITOR VERIFICATION (public key only)")
    v = verify_audit_package(pkg)
    line(f"  signature valid          : {v['signature_valid']}")
    line(f"  body hash matches        : {v['body_hash_matches']}")
    line(f"  ledger integrity (P1)    : {v['ledger_integrity_at_signing']}")
    line(f"  -> PACKAGE VALID         : {v['valid']}")

    # 3. tamper test — alter the body, signature must FAIL
    line("\nTAMPER TEST (alter one field after signing)")
    tampered = json.loads(json.dumps(pkg, default=str))
    tampered["body"]["incident_report"]["status"] = "SUCCESS_FORGED"
    vt = verify_audit_package(tampered)
    line(f"  signature valid after edit: {vt['signature_valid']}  (must be False)")
    line(f"  -> TAMPERED PACKAGE VALID : {vt['valid']}  (must be False)")

    # 4. export to file
    path = export_audit_package(eid)
    line(f"\nExported signed package -> {path}")

    line("\n" + "=" * 64)
    if v["valid"] and not vt["valid"]:
        line("PASS: package verifies with the public key; tampering is detected.")
        line("Regulator-grade: an auditor confirms authenticity offline, and")
        line("any post-hoc edit breaks the Ed25519 signature. (Pillar 5 audit.)")
    else:
        line(f"FAIL: valid={v['valid']} tampered_valid={vt['valid']}")
    line("=" * 64)


if __name__ == "__main__":
    main()
