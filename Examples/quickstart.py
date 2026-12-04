# Examples/quickstart.py
# A2A-Mesh in 15 minutes: protect a 3-step workflow and watch it roll back.
#
# 1. Start the coordinator (one terminal):
#        py -m uvicorn SRC.Application.execution_engine:app --port 8100
# 2. Install the SDK (once):
#        py -m pip install -e SDK
# 3. Run this file (another terminal):
#        py Examples/quickstart.py
#    If the coordinator has auth on (A2A_AUTH=on), set an admin key first:
#        $env:A2A_API_KEY = "<your key>"
#
# You will see three runs of a small "book a trip" workflow:
#   A. everything works                  -> completed
#   B. the last step fails               -> the first two are undone, newest first
#   C. a step would break the budget     -> blocked by guardrail G-02, rolled back

import os
import sys

from a2a_mesh import Mesh, StepBlocked, step

COORDINATOR = os.getenv("A2A_URL", "http://127.0.0.1:8100")   # or your Cloud Run URL

# A pretend outside world, so you can see what gets done and undone.
WORLD = {"seats": [], "rooms": [], "payments": []}


def show(label: str) -> None:
    print(f"    {label:<28} seats={WORLD['seats']} rooms={WORLD['rooms']} "
          f"payments={WORLD['payments']}")


# ---- three steps, each with its undo --------------------------------
@step(undo=lambda r: WORLD["seats"].remove(r["seat"]), cost=0)
def book_flight(trip):
    WORLD["seats"].append(f"{trip}-12A")
    return {"seat": f"{trip}-12A"}


@step(undo=lambda r: WORLD["rooms"].remove(r["room"]), cost=0)
def book_hotel(trip):
    WORLD["rooms"].append(f"{trip}-204")
    return {"room": f"{trip}-204"}


@step(undo=lambda r: WORLD["payments"].remove(r["payment"]), cost=300)
def take_payment(trip, fail=False):
    if fail:
        raise RuntimeError("card declined")
    WORLD["payments"].append(f"{trip}-$300")
    return {"payment": f"{trip}-$300"}


def setup(mesh: Mesh) -> None:
    """Publish an allow-all policy and a guardrail set with a 250 budget."""
    mesh.post("/policy", {"policy_id": "allow_all", "version": 1, "rules": []})
    r = mesh.post("/guardrails", {
        "set_id": "quickstart_budget", "mode": "enforce",
        "guardrails": {"budget": {"max_cost": 250}}})
    if r.status_code not in (200, 409):     # 409: already published, fine
        r.raise_for_status()


def main(mesh: Mesh) -> dict:
    setup(mesh)
    results = {}

    print("\nA. Everything works")
    with mesh.workflow("book_trip") as wf:
        book_flight("A")
        book_hotel("A")
        take_payment("A")
    show(f"after run ({wf.status})")
    results["A"] = wf.status

    print("\nB. The payment fails: flight and hotel are undone")
    try:
        with mesh.workflow("book_trip") as wf:
            book_flight("B")
            book_hotel("B")
            show("before the failure")
            take_payment("B", fail=True)
    except RuntimeError as e:
        print(f"    error reached our code: {e}")
    show(f"after rollback ({wf.status})")
    print(f"    undone, newest first: {wf.rollback['undone']}")
    results["B"] = wf.status

    print("\nC. Budget guardrail (max 250): the 300 payment is blocked before it runs")
    budget_mesh = Mesh(http=mesh.http, policy_id=mesh.policy_id, guardrails="quickstart_budget")
    budget_mesh._headers = mesh._headers         # same API key
    try:
        with budget_mesh.workflow("book_trip") as wf:
            book_flight("C")
            book_hotel("C")
            take_payment("C")
    except StepBlocked as e:
        print(f"    blocked: {e}")
    show(f"after rollback ({wf.status})")
    results["C"] = wf.status

    print(f"\nLook up any run:  GET {COORDINATOR}/execution/{wf.execution_id}")
    print(f"Open the console: {COORDINATOR}/console\n")
    return results


if __name__ == "__main__":
    m = Mesh(COORDINATOR, policy_id="allow_all")
    try:
        m.http.get("/coordinator").raise_for_status()
    except Exception:
        print(f"Cannot reach the coordinator at {COORDINATOR}. Start it first:\n"
              "    py -m uvicorn SRC.Application.execution_engine:app --port 8100")
        sys.exit(1)
    out = main(m)
    ok = out == {"A": "completed", "B": "compensated", "C": "compensated"}
    print("QUICKSTART PASSED" if ok else f"QUICKSTART: unexpected result {out}")
    sys.exit(0 if ok else 1)