# Scripts/new_api_key.py
# Make an A2A-Mesh API key.
#
#   py Scripts/new_api_key.py <tenant> <role> [name]
#   roles: viewer | agent | approver | admin      (tenant "*" = platform operator)
#
# Prints the key ONCE (give it to the caller; it is never stored) and the
# entry to add to A2A_API_KEYS (only the key's SHA-256 is stored).

import hashlib
import json
import secrets
import sys

ROLES = ("viewer", "agent", "approver", "admin")

if len(sys.argv) < 3 or sys.argv[2] not in ROLES:
    print(__doc__ if __doc__ else "usage: py Scripts/new_api_key.py <tenant> <role> [name]")
    print("usage: py Scripts/new_api_key.py <tenant> <role> [name]   roles:", ", ".join(ROLES))
    sys.exit(1)

tenant, role = sys.argv[1], sys.argv[2]
name = sys.argv[3] if len(sys.argv) > 3 else f"{tenant}-{role}"
key = "a2a_" + secrets.token_urlsafe(32)
entry = {"tenant": tenant, "role": role, "name": name,
         "sha256": hashlib.sha256(key.encode()).hexdigest()}

print("\nAPI key (shown once, store it safely, e.g. in your password manager):")
print(f"  {key}\n")
print("Add this entry to the A2A_API_KEYS list (in .env or the deploy settings):")
print(f"  {json.dumps(entry)}\n")
print("Example .env lines:")
print("  A2A_AUTH=on")
print(f"  A2A_API_KEYS=[{json.dumps(entry)}]\n")