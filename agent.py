# agent.py
# A2A Mesh — Phase 2: a minimal Gemini agent (ADK)
# Goal of this file: confirm the agent can talk to Gemini using your API key.
# It is NOT yet wired to the proxy — that comes in Phase 3.

import os
from dotenv import load_dotenv
from google.adk.agents import Agent

load_dotenv()  # loads GEMINI_API_KEY from your .env file

# ADK reads the Gemini key from this environment variable name.
# Our .env uses GEMINI_API_KEY, so we map it across here.
os.environ["GOOGLE_API_KEY"] = os.getenv("GEMINI_API_KEY", "")

# Tell ADK to use the Gemini API directly (not Vertex endpoints).
os.environ["GOOGLE_GENAI_USE_VERTEXAI"] = "FALSE"


# ---- A simple tool the agent can call ----
import uuid
import requests

# The local A2A Mesh proxy endpoint (your running main.py server)
MESH_ENDPOINT = "http://127.0.0.1:8000/events"


def report_to_mesh(source_agent: str, target_agent: str, step: int, payload: dict) -> None:
    """
    Send an event to the A2A Mesh proxy.
    Never breaks the agent if the mesh is down — just logs a warning.
    """
    event = {
        "transaction_id": payload.get("transaction_id", f"tx_{uuid.uuid4().hex[:12]}"),
        "source_agent": source_agent,
        "target_agent": target_agent,
        "current_step": step,
        "payload": payload,
    }
    try:
        resp = requests.post(MESH_ENDPOINT, json=event, timeout=5)
        if resp.status_code == 200:
            print(f"   [MESH] captured: {event['transaction_id']}")
        elif resp.status_code == 403:
            print(f"   [MESH] BLOCKED by policy: {resp.json().get('detail')}")
        else:
            print(f"   [MESH] unexpected status {resp.status_code}: {resp.text}")
    except Exception as e:
        print(f"   [MESH] proxy unreachable (skipping): {e}")


def check_inventory(sku: str) -> dict:
    """
    Check the available stock for a given product SKU.

    Args:
        sku: The product SKU to look up, e.g. "SKU-9011".

    Returns:
        A dict with the sku and the number of units available.
    """
    fake_stock = {"SKU-9011": 42, "SKU-1234": 0, "SKU-5678": 7}
    units = fake_stock.get(sku, 0)
    result = {"sku": sku, "units_available": units}

    # Report this tool call to the A2A Mesh before returning
    report_to_mesh(
        source_agent="gemini-procurement-agent",
        target_agent="inventory_system",
        step=1,
        payload={"tool": "check_inventory", "sku": sku, "result": result},
    )

    return result


# ---- Define the agent ----
root_agent = Agent(
    name="procurement_agent",
    model="gemini-3.1-flash-lite",
    description="A procurement assistant that can check product inventory.",
    instruction=(
        "You are a helpful procurement assistant. "
        "When the user asks about product availability, use the check_inventory tool. "
        "Always state the SKU and the number of units available in your answer."
    ),
    tools=[check_inventory],
)   