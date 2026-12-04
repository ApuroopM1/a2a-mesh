# mock_services.py
# B1 — three tiny mock enterprise services with REAL state and do/undo endpoints.
# These are what the coordinator actually calls, so compensation visibly reverses state.
#
# Run each on its own port:
#   py -m uvicorn mock_services:inventory --port 8201
#   py -m uvicorn mock_services:billing   --port 8202
#   py -m uvicorn mock_services:crm        --port 8203
#
# Or run all three at once with run_mocks.py (provided).

from fastapi import FastAPI
from pydantic import BaseModel


# ------------------------------------------------------------------
# Mock Inventory — reserves and releases stock
# ------------------------------------------------------------------
inventory = FastAPI(title="Mock Inventory")
_inventory_state = {"available": 100, "reserved": 0}


class ReserveIn(BaseModel):
    sku: str = "SKU-9011"
    qty: int = 1


@inventory.get("/state")
def inv_state():
    return _inventory_state


@inventory.post("/do")            # forward action: reserve stock
def inv_do(body: ReserveIn):
    _inventory_state["available"] -= body.qty
    _inventory_state["reserved"] += body.qty
    return {"action": "reserveInventory", "reserved": body.qty, "state": dict(_inventory_state)}


@inventory.post("/undo")          # compensation: release the reservation
def inv_undo(body: ReserveIn):
    _inventory_state["available"] += body.qty
    _inventory_state["reserved"] -= body.qty
    return {"action": "releaseInventory", "released": body.qty, "state": dict(_inventory_state)}


# ------------------------------------------------------------------
# Mock Billing — charges and refunds an account
# ------------------------------------------------------------------
billing = FastAPI(title="Mock Billing")
_billing_state = {"balance": 0, "charges": []}


class ChargeIn(BaseModel):
    account: str = "acct-1"
    amount: float = 50.0


@billing.get("/state")
def bill_state():
    return _billing_state


@billing.post("/do")              # forward action: charge
def bill_do(body: ChargeIn):
    _billing_state["balance"] += body.amount
    _billing_state["charges"].append(body.amount)
    return {"action": "chargeAccount", "charged": body.amount, "state": dict(_billing_state)}


@billing.post("/undo")            # compensation: refund
def bill_undo(body: ChargeIn):
    _billing_state["balance"] -= body.amount
    if body.amount in _billing_state["charges"]:
        _billing_state["charges"].remove(body.amount)
    return {"action": "refundAccount", "refunded": body.amount, "state": dict(_billing_state)}


# ------------------------------------------------------------------
# Mock CRM — updates and reverts a customer record
# ------------------------------------------------------------------
crm = FastAPI(title="Mock CRM")
from SRC.Application.idempotency import install_idempotency
install_idempotency(inventory)
install_idempotency(billing)
install_idempotency(crm)
_crm_state = {"records": {}}


class RecordIn(BaseModel):
    record_id: str = "cust-1"
    value: str = "onboarded"


@crm.get("/state")
def crm_state():
    return _crm_state


@crm.post("/do")                  # forward action: write record
def crm_do(body: RecordIn):
    _crm_state["records"][body.record_id] = body.value
    return {"action": "updateRecord", "record_id": body.record_id, "state": dict(_crm_state)}


@crm.post("/undo")                # compensation: remove record
def crm_undo(body: RecordIn):
    _crm_state["records"].pop(body.record_id, None)
    return {"action": "revertRecord", "record_id": body.record_id, "state": dict(_crm_state)}