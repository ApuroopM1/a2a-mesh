# SRC/Application/auth_service.py
# A2A-Mesh: API keys, roles and tenant isolation (Phase 3).
#
# Every request carries an API key:   Authorization: Bearer <key>
# (or the header  X-API-Key: <key>). Each key belongs to one tenant and has
# one role:
#
#   viewer    read only (status, timelines, dashboard)
#   agent     run workflows (execute, step, event, undo, rollback) + viewer
#   approver  approve or deny steps (G-04) + viewer
#   admin     everything in its tenant: publish policies and guardrail sets,
#             run recovery, approve, run workflows
#
# Tenant "*" is the platform operator: sees and manages every tenant.
#
# Isolation: every execution is bound to the tenant that started it. Another
# tenant gets 404 for it on every endpoint (path or JSON body). Policies and
# guardrail sets belong to the tenant that first published them.
#
# Configure with environment variables:
#   A2A_AUTH       off (default) | on
#   A2A_API_KEYS   JSON list: [{"tenant": "acme", "role": "admin",
#                               "sha256": "<hash of the key>", "name": "ci"}]
# Make a key with:  py Scripts/new_api_key.py <tenant> <role>
# Only the SHA-256 of each key is stored, never the key itself.

import contextvars
import hashlib
import json
import os
import re
from typing import Any, Callable, Optional

ROLES = ("viewer", "agent", "approver", "admin")
PLATFORM = "*"
DEFAULT_TENANT = "default"

_UUID = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")

# Paths anyone may call (health and the dashboard page itself; its data needs a key)
OPEN_PATHS = {"/", "/coordinator", "/console", "/docs", "/openapi.json", "/redoc"}
# The public live demo runs inside its own "demo" tenant with an internal key
OPEN_PREFIXES = ("/demo",)

# POST paths by required role (first matching prefix wins); every other POST needs "agent"
POST_ROLES = [
    ("/approvals/", "approver"),
    ("/policy", "admin"),
    ("/guardrails", "admin"),
    ("/recover", "admin"),
    ("/routes", "admin"),
    ("/workflow", "admin"),
]

_caller: contextvars.ContextVar[Optional[dict]] = contextvars.ContextVar("a2a_caller", default=None)


class AuthConfig:
    def __init__(self) -> None:
        self.enabled = False
        self.keys: dict[str, dict] = {}            # sha256 -> {"tenant", "role", "name"}

    def load_env(self) -> None:
        self.enabled = os.getenv("A2A_AUTH", "off").lower() in ("on", "1", "true", "yes")
        raw = os.getenv("A2A_API_KEYS", "").strip()
        self.keys = {}
        if raw:
            for k in json.loads(raw):
                add_key_hash(k["sha256"], k["tenant"], k.get("role", "agent"), k.get("name", ""), self)


CONFIG = AuthConfig()

# Which tenant owns each policy / guardrail set id (first publisher wins)
_CONFIG_OWNER: dict[tuple[str, str], str] = {}


def hash_key(key: str) -> str:
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def add_key_hash(sha256: str, tenant: str, role: str, name: str = "",
                 cfg: Optional[AuthConfig] = None) -> None:
    if role not in ROLES:
        raise ValueError(f"role must be one of {ROLES}")
    (cfg or CONFIG).keys[sha256.lower()] = {"tenant": tenant, "role": role, "name": name}


def configure(enabled: bool, keys: Optional[dict[str, tuple[str, str]]] = None) -> None:
    """For tests and scripts: keys = {plain_key: (tenant, role)}."""
    CONFIG.enabled = enabled
    CONFIG.keys = {}
    _CONFIG_OWNER.clear()
    for k, (tenant, role) in (keys or {}).items():
        add_key_hash(hash_key(k), tenant, role)


def caller() -> Optional[dict]:
    """The authenticated caller for this request, or None when auth is off."""
    return _caller.get()


def current_tenant() -> Optional[str]:
    """Tenant to filter by: None = no filter (auth off, or the platform operator)."""
    c = _caller.get()
    if not c or c["tenant"] == PLATFORM:
        return None
    return c["tenant"]


def tenant_for_new_runs() -> str:
    c = _caller.get()
    if not c or c["tenant"] == PLATFORM:
        return DEFAULT_TENANT
    return c["tenant"]


def _allows(role: str, needed: str) -> bool:
    if role == "admin":
        return True
    if needed == "viewer":
        return True
    return role == needed


def _needed_role(method: str, path: str) -> str:
    if method in ("GET", "HEAD", "OPTIONS"):
        return "viewer"
    for prefix, role in POST_ROLES:
        if path == prefix or path.startswith(prefix.rstrip("/") + "/") or path.startswith(prefix):
            return role
    return "agent"


def _config_refs(path: str, body: Any) -> list[tuple[str, str, bool]]:
    """(kind, id, is_publish) for every policy / guardrail set the request names."""
    refs = []
    parts = [p for p in path.split("/") if p]
    if parts[:1] == ["guardrails"] and len(parts) >= 2 and parts[1] != "runs":
        refs.append(("guardrails", parts[1], False))
    if parts[:1] == ["policy"] and len(parts) >= 2:
        refs.append(("policy", parts[1], False))
    if isinstance(body, dict):
        if path == "/guardrails" and body.get("set_id"):
            refs.append(("guardrails", str(body["set_id"]), True))
        if path == "/policy" and body.get("policy_id"):
            refs.append(("policy", str(body["policy_id"]), True))
        if body.get("guardrail_set_id"):
            refs.append(("guardrails", str(body["guardrail_set_id"]), False))
        if body.get("policy_id") and path != "/policy":
            refs.append(("policy", str(body["policy_id"]), False))
    return refs


def _json_reply(status: int, detail: str):
    body = json.dumps({"detail": detail}).encode()
    return status, [(b"content-type", b"application/json"),
                    (b"content-length", str(len(body)).encode())], body


class AuthMiddleware:
    """Pure ASGI middleware (reads the JSON body once and replays it)."""

    def __init__(self, app, tenant_of: Callable[[str], Optional[str]]):
        self.app = app
        self.tenant_of = tenant_of

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or not CONFIG.enabled:
            return await self.app(scope, receive, send)
        path, method = scope.get("path", "/"), scope.get("method", "GET")
        if path in OPEN_PATHS or path.startswith(OPEN_PREFIXES):
            return await self.app(scope, receive, send)

        headers = {k.decode().lower(): v.decode() for k, v in scope.get("headers", [])}
        key = headers.get("x-api-key") or ""
        auth = headers.get("authorization", "")
        if auth.lower().startswith("bearer "):
            key = auth[7:].strip()
        who = CONFIG.keys.get(hash_key(key)) if key else None
        if not who:
            return await self._reply(send, *_json_reply(401, "missing or invalid API key"))
        if not _allows(who["role"], _needed_role(method, path)):
            return await self._reply(send, *_json_reply(
                403, f"role '{who['role']}' cannot {method} {path}"))

        # read the body (so we can check execution_id / config ids), then replay it
        chunks, more = [], True
        while more:
            msg = await receive()
            chunks.append(msg.get("body", b""))
            more = msg.get("more_body", False)
        raw = b"".join(chunks)
        body = None
        if raw and "json" in headers.get("content-type", ""):
            try:
                body = json.loads(raw)
            except ValueError:
                body = None

        if who["tenant"] != PLATFORM:
            # 1. executions named in the path or the body must belong to the caller
            ids = [p for p in path.split("/") if _UUID.match(p)]
            if isinstance(body, dict) and body.get("execution_id"):
                ids.append(str(body["execution_id"]))
            for eid in ids:
                owner = self.tenant_of(eid)
                if owner is not None and owner != who["tenant"]:
                    return await self._reply(send, *_json_reply(404, f"No execution '{eid}'"))
            # 2. policies and guardrail sets belong to the tenant that published them
            for kind, cid, publish in _config_refs(path, body):
                owner = _CONFIG_OWNER.get((kind, cid))
                if owner is not None and owner != who["tenant"]:
                    if publish:
                        return await self._reply(send, *_json_reply(
                            409, f"{kind} '{cid}' belongs to another tenant; pick another id"))
                    return await self._reply(send, *_json_reply(404, f"No {kind} '{cid}'"))
                if publish and owner is None:
                    _CONFIG_OWNER[(kind, cid)] = who["tenant"]

        sent = {"done": False}

        async def replay():
            if not sent["done"]:
                sent["done"] = True
                return {"type": "http.request", "body": raw, "more_body": False}
            return await receive()

        token = _caller.set(dict(who))
        try:
            await self.app(scope, replay, send)
        finally:
            _caller.reset(token)

    @staticmethod
    async def _reply(send, status, headers, body):
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await send({"type": "http.response.body", "body": body})


CONFIG.load_env()