# Scripts/make_env_yaml.py
# Build env.yaml (the Cloud Run settings) from your .env, and turn auth on.
#
#   py Scripts/make_env_yaml.py
#
# - Copies the settings the coordinator needs from .env into env.yaml.
# - Turns on API keys (A2A_AUTH=on) and startup recovery.
# - Makes two API keys and prints them ONCE:
#     platform admin  (tenant "*": you, the operator, sees every tenant)
#     pilot admin     (tenant you name, for your design partner)
#   Only their SHA-256 hashes go into env.yaml.
#
# env.yaml is in .gitignore and .gcloudignore: it never reaches GitHub or
# Cloud Build. It is only read by:  gcloud run deploy ... --env-vars-file env.yaml

import hashlib
import json
import os
import secrets
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NEEDED = ["SUPABASE_URL", "SUPABASE_KEY", "AUDIT_SIGNING_KEY", "AUDIT_PUBLIC_KEY"]
OPTIONAL = ["GEMINI_API_KEY"]


def read_env(path):
    vals = {}
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            v = v.strip()
            if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
                v = v[1:-1]
            vals[k.strip()] = v
    return vals


def new_key(tenant, role, name):
    key = "a2a_" + secrets.token_urlsafe(32)
    return key, {"tenant": tenant, "role": role, "name": name,
                 "sha256": hashlib.sha256(key.encode()).hexdigest()}


def main():
    tenant = sys.argv[1] if len(sys.argv) > 1 else "pilot"
    env_path = os.path.join(ROOT, ".env")
    out_path = os.path.join(ROOT, "env.yaml")
    if not os.path.exists(env_path):
        sys.exit("No .env found in the project folder.")
    env = read_env(env_path)
    missing = [k for k in NEEDED if not env.get(k)]
    if missing:
        sys.exit(f".env is missing: {', '.join(missing)}")
    if os.path.exists(out_path) and "--force" not in sys.argv:
        sys.exit("env.yaml already exists. Run with --force to replace it (this makes NEW keys).")

    platform_key, platform_entry = new_key("*", "admin", "platform-admin")
    pilot_key, pilot_entry = new_key(tenant, "admin", f"{tenant}-admin")

    settings = {k: env[k] for k in NEEDED}
    settings.update({k: env[k] for k in OPTIONAL if env.get(k)})
    settings.update({
        "A2A_AUTH": "on",
        "A2A_API_KEYS": json.dumps([platform_entry, pilot_entry]),
        "A2A_RECOVER_ON_STARTUP": "1",
        "A2A_LEASE_STORE": "memory",
    })
    with open(out_path, "w", encoding="utf-8") as f:
        f.write("# Cloud Run settings for A2A-Mesh. SECRET: never commit or share.\n")
        for k, v in settings.items():
            f.write(f"{k}: {json.dumps(v)}\n")       # JSON strings are valid YAML

    print("\nWrote env.yaml (secret, ignored by git and Cloud Build).\n")
    print("Your API keys. Shown ONCE: save them in your password manager now.\n")
    print(f"  Platform admin (you, all tenants):  {platform_key}")
    print(f"  {tenant} admin (pilot tenant):        {pilot_key}\n")
    print("Make more keys later with:  py Scripts/new_api_key.py <tenant> <role>")
    print("(add their entries to A2A_API_KEYS in env.yaml, then redeploy)\n")


if __name__ == "__main__":
    main()