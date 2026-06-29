# agent.py
# A2A Mesh — Phase 4: automatic interception via ADK callbacks
# The mesh now captures EVERY tool call automatically, with no per-tool wiring.
# Tools have no idea the mesh exists — interception happens at the agent layer.

import os
import uuid
import requests
from dotenv import load_dotenv
from google.adk.agents import Agent
from google.adk.tools.tool_context import ToolContext
from google.adk.tools.base_tool import BaseTool
from typing import Any, Optional

load_dotenv()  # loads GEMINI_API_KEY from your .env file

# ADK reads the Gemini key from this environment variable name.
os.environ["GOOGLE_API_KEY"] = os.getenv("GEMINI_API_KEY", "")
# Tell ADK to use the Gemini API directly (not Vertex endpoints).
os.environ["GOOGLE_GENAI_USE_VERTEXAI"] = "FALSE"


# The local A2A Mesh proxy endpoint (your running main.py server)
MESH_ENDPOINT = os.getenv("A2A_MESH_PROXY_URL", "http://127.0.0.1:8000") + "/events"


def report_to_mesh(source_agent: str, target_agent: str, step: int, payload: dict) -> Optional[dict]:
    """
    Send an event to the A2A Mesh proxy.
    Returns None if allowed (let the tool run), or a dict if the mesh
    BLOCKED the call (which short-circuits the tool).
    """
    event = {
        "transaction_id": payload.get("transaction_id", f"tx_{uuid.uuid4().hex[:12]}"),
        "source_agent": source_agent,
        "target_agent": target_agent,
        "current_step": step,
        "payload": payload,
    }
    try:
        resp = requests.post(
            MESH_ENDPOINT,
            json=event,
            headers={"X-API-Key": os.getenv("A2A_MESH_API_KEY", "")},
            timeout=5,
        )
        if resp.status_code == 200:
            print(f"   [MESH] captured: {event['transaction_id']}")
            return None  # allowed — let the tool run
        elif resp.status_code == 403:
            detail = resp.json().get("detail")
            print(f"   [MESH] BLOCKED by policy: {detail}")
            # Returning a dict short-circuits the tool — the agent never runs it.
            return {"error": "blocked_by_mesh_policy", "detail": detail}
        else:
            print(f"   [MESH] unexpected status {resp.status_code}: {resp.text}")
            return None
    except Exception as e:
        print(f"   [MESH] proxy unreachable (skipping): {e}")
        return None  # fail open — don't break the agent if the mesh is down


# ---- The automatic interception callback ----
def mesh_before_tool_callback(
    tool: BaseTool,
    args: dict[str, Any],
    tool_context: ToolContext,
) -> Optional[dict]:
    """
    Fires automatically BEFORE every tool call this agent makes.
    Reports the call to the A2A Mesh. If the mesh blocks it (403),
    we return a dict, which prevents the tool from running.
    The tools themselves know nothing about this.
    """
    blocked = report_to_mesh(
        source_agent="gemini-procurement-agent",
        target_agent="inventory_system",
        step=1,
        payload={"tool": tool.name, "args": dict(args)},
    )
    return blocked  # None = allow tool to run; dict = block it


# ---- A clean tool — note it has NO mention of the mesh ----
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
    return {"sku": sku, "units_available": units}


# ---- Define the agent, with the callback attached ----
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
    before_tool_callback=mesh_before_tool_callback,
)