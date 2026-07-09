# gen_audit_key.py — one-time: generate an Ed25519 keypair for audit signing.
#   py Scripts/gen_audit_key.py
# Copy the AUDIT_SIGNING_KEY line into your .env (private key — keep secret).
# Save the public key somewhere a verifier can get it (safe to share).
#
# DEV-GRADE KEY CUSTODY: a private key in .env is fine for a pilot/demo.
# Production would use an HSM/KMS, never a file. This is stated honestly.

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives import serialization

priv = Ed25519PrivateKey.generate()
pub = priv.public_key()

priv_hex = priv.private_bytes(
    encoding=serialization.Encoding.Raw,
    format=serialization.PrivateFormat.Raw,
    encryption_algorithm=serialization.NoEncryption(),
).hex()

pub_hex = pub.public_bytes(
    encoding=serialization.Encoding.Raw,
    format=serialization.PublicFormat.Raw,
).hex()

print("=" * 64)
print("ED25519 AUDIT SIGNING KEYPAIR — generated once")
print("=" * 64)
print("\n1) Add this line to your .env file (PRIVATE — keep secret):\n")
print(f"AUDIT_SIGNING_KEY={priv_hex}")
print("\n2) Save this public key for verifiers (safe to share):\n")
print(f"AUDIT_PUBLIC_KEY={pub_hex}")
print("\n" + "=" * 64)
print("Add BOTH lines to .env (the module reads the public key from there too).")
print("=" * 64)
