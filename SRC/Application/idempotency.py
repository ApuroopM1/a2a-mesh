# SRC/Application/idempotency.py
# A2A-Mesh: idempotency for the services A2A-Mesh calls (Phase 1).
#
# The coordinator sends every do/undo call with an "Idempotency-Key" header.
# If the same key arrives again (a retry, or a re-run after a crash), the
# service must NOT apply the action twice. This middleware does that for any
# FastAPI service: the first response for a key is stored and replayed for
# every repeat, and the handler is not run again.
#
# Use it in a service (for example mock_services.py), two lines:
#     from SRC.Application.idempotency import install_idempotency
#     install_idempotency(app)
#
# The store is in memory: fine for the mocks and for tests. A real service
# should keep keys in its own database, in the same transaction as the change.

import threading
from typing import Any

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import Response

HEADER = "Idempotency-Key"


class IdempotencyMiddleware(BaseHTTPMiddleware):
    def __init__(self, app, store: dict[str, dict[str, Any]]):
        super().__init__(app)
        self.store = store
        self.lock = threading.Lock()

    async def dispatch(self, request, call_next):
        key = request.headers.get(HEADER)
        if request.method != "POST" or not key:
            return await call_next(request)
        scoped = f"{request.url.path}|{key}"
        with self.lock:
            hit = self.store.get(scoped)
        if hit is not None:
            return Response(content=hit["body"], status_code=hit["status"],
                            media_type=hit["media_type"],
                            headers={"Idempotent-Replay": "true"})
        resp = await call_next(request)
        body = b"".join([chunk async for chunk in resp.body_iterator])
        if resp.status_code < 500:          # do not cache server errors: let them retry
            with self.lock:
                self.store.setdefault(scoped, {"body": body, "status": resp.status_code,
                                               "media_type": resp.media_type or "application/json"})
        headers = {k: v for k, v in resp.headers.items() if k.lower() != "content-length"}
        return Response(content=body, status_code=resp.status_code,
                        media_type=resp.media_type, headers=headers)


def install_idempotency(app) -> dict[str, dict[str, Any]]:
    """Add the middleware to a FastAPI app. Returns the key store (for tests)."""
    store: dict[str, dict[str, Any]] = {}
    app.add_middleware(IdempotencyMiddleware, store=store)
    return store