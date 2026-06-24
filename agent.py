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
def check_inventory(sku: str) -> dict:
    """
    Check the available stock for a given product SKU.

    Args:
        sku: The product SKU to look up, e.g. "SKU-9011".

    Returns:
        A dict with the sku and the number of units available.
    """
    # Fake inventory data for now — a real version would query a system.
    fake_stock = {"SKU-9011": 42, "SKU-1234": 0, "SKU-5678": 7}
    units = fake_stock.get(sku, 0)
    return {"sku": sku, "units_available": units}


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