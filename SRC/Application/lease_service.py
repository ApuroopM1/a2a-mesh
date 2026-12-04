# SRC/Application/lease_service.py
# A2A-Mesh: execution leases (Phase 1, "only one worker drives a run").
#
# Before a coordinator drives an execution (rollback, resume, recovery) it
# takes a short lease on it. A second worker that tries the same execution is
# refused until the lease is released or expires. An expired lease can be
# taken over, so a crashed worker never blocks a run forever.
#
# Two stores:
#   memory   (default) - correct for one coordinator process.
#   supabase           - correct across several processes. Needs the
#                         execution_leases table (migrate_execution_leases.sql).
# Choose with the env var A2A_LEASE_STORE = memory | supabase.

import threading
import time
from typing import Any, Optional


class MemoryLeaseStore:
    """Leases held in this process. Thread-safe."""

    def __init__(self) -> None:
        self._leases: dict[str, tuple[str, float]] = {}
        self._lock = threading.Lock()

    def acquire(self, execution_id: str, owner: str, ttl_s: float,
                now: Optional[float] = None) -> bool:
        now = time.time() if now is None else now
        with self._lock:
            held = self._leases.get(execution_id)
            if held is None or held[0] == owner or held[1] < now:
                self._leases[execution_id] = (owner, now + ttl_s)
                return True
            return False

    def release(self, execution_id: str, owner: str) -> None:
        with self._lock:
            held = self._leases.get(execution_id)
            if held and held[0] == owner:
                del self._leases[execution_id]

    def holder(self, execution_id: str) -> Optional[dict[str, Any]]:
        held = self._leases.get(execution_id)
        return {"owner": held[0], "expires_at": held[1]} if held else None

    def clear(self) -> None:
        with self._lock:
            self._leases.clear()


class SupabaseLeaseStore:
    """Leases in a Supabase table, taken with compare-and-swap updates so two
    processes cannot both win."""

    def __init__(self, client: Any, table: str = "execution_leases") -> None:
        self.client, self.table = client, table

    def acquire(self, execution_id: str, owner: str, ttl_s: float,
                now: Optional[float] = None) -> bool:
        now = time.time() if now is None else now
        t = self.client.table(self.table)
        rows = t.select("*").eq("execution_id", execution_id).execute().data or []
        if not rows:
            try:
                self.client.table(self.table).insert(
                    {"execution_id": execution_id, "owner": owner,
                     "expires_at": now + ttl_s}).execute()
                return True
            except Exception:
                return False   # another worker inserted first
        row = rows[0]
        if row["owner"] != owner and float(row["expires_at"]) >= now:
            return False
        res = (self.client.table(self.table)
               .update({"owner": owner, "expires_at": now + ttl_s})
               .eq("execution_id", execution_id)
               .eq("owner", row["owner"])
               .eq("expires_at", row["expires_at"])
               .execute())
        return bool(res.data)

    def release(self, execution_id: str, owner: str) -> None:
        (self.client.table(self.table)
         .update({"expires_at": 0})
         .eq("execution_id", execution_id).eq("owner", owner).execute())

    def holder(self, execution_id: str) -> Optional[dict[str, Any]]:
        rows = (self.client.table(self.table).select("*")
                .eq("execution_id", execution_id).execute().data or [])
        return rows[0] if rows else None


def make_store(kind: str, client: Any = None):
    if kind == "supabase":
        return SupabaseLeaseStore(client)
    return MemoryLeaseStore()