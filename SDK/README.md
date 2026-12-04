# A2A-Mesh SDK

Rollback and workflow guardrails for multi-agent workflows.

Wrap your agent's steps. If any step fails, every finished step is undone in
reverse order. Before any step runs, it is checked against your policy and
workflow guardrails (budget, blast radius, approvals, step order, runaway
loops, time).

## Quickstart (15 minutes)

1. Start the coordinator:
   ```
   py -m uvicorn SRC.Application.execution_engine:app --port 8100
   ```
2. Install the SDK (once):
   ```
   py -m pip install -e SDK
   ```
3. In a second terminal, run the example:
   ```
   py Examples/quickstart.py
   ```
   It runs a 3-step "book a trip" workflow three times:
   - **A.** Everything works: completed.
   - **B.** The payment fails: the flight and hotel are undone, newest first.
   - **C.** The 300 payment is over the 250 budget: blocked before it runs, then rolled back.

## Protect your own workflow

```python
from a2a_mesh import Mesh, step

mesh = Mesh("http://127.0.0.1:8100", policy_id="allow_all")

@step(undo=lambda r: release_seat(r["seat"]), cost=0)
def book_flight(trip):
    return {"seat": reserve_seat(trip)}

@step(undo=lambda r: refund(r["payment_id"]), cost=300)
def take_payment(trip):
    return {"payment_id": charge(trip)}

with mesh.workflow("book_trip"):
    book_flight(trip)
    take_payment(trip)     # if this raises, book_flight is undone
```

## Kinds of undo

| Undo | Who runs it | Survives an SDK crash? |
|---|---|---|
| `undo="https://svc/cancel"` | Coordinator | Yes |
| `undo=HttpUndo(url, body=lambda r: {"id": r["id"]})` | Coordinator, with details from the result | Yes |
| `undo=some_function` (gets the step's return value) | The SDK | No: flagged `compensation_failed`, with an alert |
| `irreversible=True` (no undo) | Nobody: needs an approval gate (G-04) | n/a |

A step with no undo that is not marked irreversible is refused (G-01).

## Guardrail options on a step

```python
@step(undo=..., cost=120, records=1, customers=["c42"], touches=["billing"],
      irreversible=False)
```

Attach a guardrail set with `Mesh(..., guardrails="checkout_guardrails")`.

| What happens | What your code gets |
|---|---|
| Step blocked (policy, G-01, G-02, G-05) | `StepBlocked`; earlier steps rolled back |
| Run halted (G-03, G-06, G-07, real cost over budget) | `WorkflowHalted`; everything rolled back |
| Approval needed (G-04) | The SDK waits (default 15 min). Approved: the step runs. Denied or no answer: rolled back |

Inside a step, call `report_cost(amount)` to report the real cost. It is
checked against the budget mid-run.

## Adapters

```python
from a2a_mesh.adapters import http_step, stripe_refund, sql_undo

book = http_step("book_hotel", "https://hotels/api/book",
                 undo_url="https://hotels/api/cancel",
                 undo_body=lambda r: {"booking_id": r["id"]}, cost=180)

@step(undo=stripe_refund(STRIPE_KEY), cost=49)
def charge(order): ...                       # result must hold "id": "pi_..."

@step(undo=sql_undo(conn, "DELETE FROM orders WHERE id = %s",
                    lambda r: (r["order_id"],)), cost=0)
def create_order(order): ...
```

Every adapter sends a stable idempotency key, so a retried undo is applied
once. Stripe honours it natively.

## LangGraph

```python
from a2a_mesh.langgraph import mesh_node, run_graph

@mesh_node(undo=lambda r: release(r["reservation"]), cost=0)
def reserve(state): return {"reservation": ...}

graph = builder.compile()
result, wf = run_graph(mesh, "checkout", graph, {"order": 42})
```

Each node passes policy and guardrails before it runs. If a node fails, the
finished nodes are undone in reverse order. Version 0.2 supports graphs whose
nodes run one at a time (no parallel fan-out yet).