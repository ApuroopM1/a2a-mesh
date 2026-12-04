# SDK/a2a_mesh/adapters.py
# Ready-made steps and undos for common systems.
#
#   http_step     call any HTTP service as a step; its undo is called by the
#                 coordinator (durable), with details taken from the result
#   stripe_refund undo for a Stripe payment: creates a refund, exactly once
#   sql_undo      undo for a database write (Postgres, MySQL, SQLite: any
#                 DB-API connection)
#
# Every adapter sends a stable idempotency key, so a retry or a re-run after
# a crash is applied only once.

from typing import Any, Callable, Optional, Sequence, Union

import httpx

from .client import HttpUndo, idempotency_key, step, undo_key


# ------------------------------------------------------------------
# Generic HTTP / webhook
# ------------------------------------------------------------------
def http_step(name: str, do_url: str, *, undo_url: Optional[str] = None,
              undo_body: Union[dict, Callable[[Any], dict], None] = None,
              method: str = "POST", headers: Optional[dict] = None, timeout_s: float = 10.0,
              cost: Optional[float] = None, records: int = 0,
              customers: Optional[list] = None, touches: Optional[list] = None,
              irreversible: bool = False, client: Optional[httpx.Client] = None):
    """A step that calls an HTTP service.

        book = http_step("book_hotel", "https://hotels/api/book",
                         undo_url="https://hotels/api/cancel",
                         undo_body=lambda r: {"booking_id": r["id"]}, cost=180)
        with mesh.workflow("trip"):
            book({"city": "Goa", "nights": 2})

    The call carries an Idempotency-Key. The JSON response is the step's
    result; undo_body picks from it what the undo needs. The coordinator
    calls the undo, so it survives an SDK crash."""
    http = client or httpx.Client(timeout=timeout_s)
    undo = HttpUndo(undo_url, body=undo_body) if undo_url else None

    @step(undo=undo, name=name, cost=cost, records=records, customers=customers,
          touches=touches, irreversible=irreversible)
    def _do(payload: Optional[dict] = None) -> Any:
        h = {**(headers or {})}
        key = idempotency_key()
        if key:
            h["Idempotency-Key"] = key
        r = http.request(method, do_url, json=payload or {}, headers=h)
        r.raise_for_status()
        try:
            return r.json()
        except ValueError:
            return {"status_code": r.status_code, "text": r.text[:1000]}

    return _do


# ------------------------------------------------------------------
# Stripe
# ------------------------------------------------------------------
def stripe_refund(api_key: str, *, id_field: str = "id", amount_field: Optional[str] = None,
                  reason: str = "requested_by_customer",
                  base_url: str = "https://api.stripe.com",
                  client: Optional[httpx.Client] = None) -> Callable[[Any], dict]:
    """Undo for a Stripe payment: refunds it.

        @step(undo=stripe_refund(STRIPE_KEY), cost=49.0)
        def charge(order):
            return stripe.PaymentIntent.create(...)   # result must hold the id

    The step's result must carry the PaymentIntent id ("pi_...") or charge
    id ("ch_...") in `id_field`. Leave amount_field unset for a full refund.
    The refund is sent with Stripe's Idempotency-Key, so it happens once even
    if the rollback is retried."""
    http = client or httpx.Client(timeout=20.0)

    def refund(result: Any) -> dict:
        r = result if isinstance(result, dict) else getattr(result, "__dict__", {})
        pid = r.get(id_field)
        if not pid:
            raise ValueError(f"stripe_refund: result has no '{id_field}'")
        form = {"reason": reason}
        form["charge" if str(pid).startswith("ch_") else "payment_intent"] = pid
        if amount_field and r.get(amount_field) is not None:
            form["amount"] = str(int(r[amount_field]))
        headers = {"Authorization": f"Bearer {api_key}"}
        key = undo_key()
        if key:
            headers["Idempotency-Key"] = key
        resp = http.post(f"{base_url}/v1/refunds", data=form, headers=headers)
        if resp.status_code >= 400:
            raise RuntimeError(f"Stripe refund failed ({resp.status_code}): {resp.text[:300]}")
        body = resp.json()
        return {"refund_id": body.get("id"), "status": body.get("status")}

    refund.__name__ = "stripe_refund"
    return refund


# ------------------------------------------------------------------
# SQL (Postgres via psycopg, MySQL, SQLite: any DB-API connection)
# ------------------------------------------------------------------
def sql_undo(conn: Any, sql: str,
             params: Union[Sequence, Callable[[Any], Sequence], None] = None) -> Callable[[Any], dict]:
    """Undo for a database write.

        @step(undo=sql_undo(conn, "DELETE FROM orders WHERE id = %s",
                            lambda r: (r["order_id"],)), cost=0)
        def create_order(order): ...       # returns {"order_id": ...}

    Write the undo so running it twice is harmless (DELETE ... WHERE id = x,
    or UPDATE ... SET status = 'cancelled'). Commits on success, rolls back
    the transaction on error."""

    def undo(result: Any) -> dict:
        p = params(result) if callable(params) else (params or ())
        cur = conn.cursor()
        try:
            cur.execute(sql, tuple(p))
            rows = cur.rowcount
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            try:
                cur.close()
            except Exception:
                pass
        return {"rows": rows}

    undo.__name__ = "sql_undo"
    return undo