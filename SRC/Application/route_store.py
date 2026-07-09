# SRC/Application/route_store.py
# A2A Mesh — Route Service (persisted, versioned workflow templates).
# A "route" is a reusable named plan: register once, launch executions from it
# by route_id, with full version history. Backed by the `routes` Supabase table.
# Reuses the shared supabase client from execution_ledger (no second client).

from typing import Any, Optional

from SRC.Application.execution_ledger import supabase

ROUTES_TABLE = "routes"


def register_route(route_id: str, steps: list[dict],
                   compensation_map: Optional[dict] = None) -> dict:
    """Register a new VERSION of a route. Version auto-increments per route_id.
    Returns {route_id, version}."""
    if not route_id:
        raise ValueError("route_id is required")
    if not steps:
        raise ValueError("steps must be a non-empty list")

    # next version = current max for this route_id + 1 (starts at 1)
    existing = (supabase.table(ROUTES_TABLE)
                .select("version")
                .eq("route_id", route_id)
                .order("version", desc=True)
                .limit(1)
                .execute())
    current_max = existing.data[0]["version"] if existing.data else 0
    version = current_max + 1

    supabase.table(ROUTES_TABLE).insert({
        "route_id": route_id,
        "version": version,
        "steps": steps,
        "compensation_map": compensation_map or {},
    }).execute()

    return {"route_id": route_id, "version": version}


def get_route(route_id: str, version: Optional[int] = None) -> Optional[dict]:
    """Fetch a route. Latest version if version is None, else the exact one.
    Returns {route_id, version, steps, compensation_map, created_at} or None."""
    q = supabase.table(ROUTES_TABLE).select("*").eq("route_id", route_id)
    if version is not None:
        q = q.eq("version", version)
    else:
        q = q.order("version", desc=True).limit(1)
    resp = q.execute()
    if not resp.data:
        return None
    return resp.data[0]


def list_versions(route_id: str) -> list[dict]:
    """All versions of a route, newest first (version + created_at only)."""
    resp = (supabase.table(ROUTES_TABLE)
            .select("version, created_at")
            .eq("route_id", route_id)
            .order("version", desc=True)
            .execute())
    return resp.data or []


def list_routes() -> list[dict]:
    """All distinct routes with their latest version."""
    resp = (supabase.table(ROUTES_TABLE)
            .select("route_id, version, created_at")
            .order("created_at", desc=True)
            .execute())
    latest: dict[str, dict] = {}
    for row in (resp.data or []):
        rid = row["route_id"]
        if rid not in latest or row["version"] > latest[rid]["version"]:
            latest[rid] = row
    return list(latest.values())
