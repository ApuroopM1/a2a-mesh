# SRC/Application/schema_translator.py
# A2A Mesh — Schema Translator (Pillar IV / interop)
# Bidirectional mapping between an agent framework's native tool/result format
# and the mesh's canonical PlanStep / event format.
#
# DESIGN: format-based, not object-based. We map the WIRE FORMAT a framework
# emits (plain dicts/JSON), so the mesh does NOT depend on the framework being
# installed. Adding a framework = one entry in FRAMEWORKS, not a rewrite.
#
# HONEST NOTE — the compensation gap: a LangChain tool has name/description/
# args but NO concept of an undo. The mesh's core value is that every step has
# a compensation (undo_url/undo_action). So a translated tool is marked
# compensation="UNDECLARED" until an operator supplies it. We SURFACE this gap
# rather than inventing fake undo URLs — it is the real insight of translation.

from typing import Any


# -------------------------------------------------------------------
# Canonical mesh shapes (mirrors PlanStep / StepIn in execution_engine.py):
#   PlanStep: {agent_id, do_url, undo_url, undo_action}
#   step payload: dict[str, Any]
# ------------------------------------------------------------------

_COMPENSATION_UNDECLARED = "UNDECLARED"


# ---- LangChain adapter --------------------------------------------
# A LangChain tool serializes roughly to:
#   {"name": "...", "description": "...",
#    "args_schema": {"properties": {...}, "required": [...]}}
# (or the OpenAI-function shape: {"name","description","parameters":{...}})

def langchain_tool_to_plan_step(tool: dict, *, base_url: str = "") -> dict:
    """LangChain tool dict -> mesh PlanStep (compensation UNDECLARED)."""
    name = tool.get("name") or tool.get("tool_name")
    if not name:
        raise ValueError("LangChain tool has no 'name'")

    # args schema can live under args_schema.properties or parameters.properties
    schema = tool.get("args_schema") or tool.get("parameters") or {}
    props = schema.get("properties", {})
    required = schema.get("required", [])

    do_url = tool.get("do_url") or (f"{base_url.rstrip('/')}/{name}" if base_url else "")

    return {
        "agent_id": name,
        "do_url": do_url,
        "undo_url": None,                     # not derivable from a LangChain tool
        "undo_action": None,
        "compensation": _COMPENSATION_UNDECLARED,   # <- the honest gap flag
        "description": tool.get("description", ""),
        "payload_schema": {"properties": props, "required": required},
        "source_framework": "langchain",
    }


def plan_step_to_langchain_tool(step: dict) -> dict:
    """Mesh PlanStep -> LangChain-shaped tool dict (reverse direction).
    Compensation info is preserved in metadata, since LangChain has no field
    for it — this is where the round-trip is intentionally lossy and we say so.
    """
    schema = step.get("payload_schema") or {"properties": {}, "required": []}
    return {
        "name": step["agent_id"],
        "description": step.get("description", ""),
        "args_schema": {
            "properties": schema.get("properties", {}),
            "required": schema.get("required", []),
        },
        # mesh-only fields carried as metadata (LangChain will ignore them):
        "metadata": {
            "mesh_do_url": step.get("do_url"),
            "mesh_undo_url": step.get("undo_url"),
            "mesh_undo_action": step.get("undo_action"),
        },
    }


def langchain_result_to_event(result: dict) -> dict:
    """A LangChain tool-call result -> a mesh agent event shape.
    LangChain results look like {"tool":"...","output":...,"error":...}.
    """
    name = result.get("tool") or result.get("name")
    errored = ("error" in result and result["error"]) or result.get("status") == "error"
    return {
        "agent_id": name,
        "event_type": "AgentFailed" if errored else "AgentCompleted",
        "payload": {
            "output": result.get("output"),
            "error": result.get("error"),
            "source_framework": "langchain",
        },
    }


def event_to_langchain_result(event: dict) -> dict:
    """A mesh agent event -> a LangChain-shaped result dict (reverse)."""
    payload = event.get("payload") or {}
    failed = event.get("event_type") == "AgentFailed"
    out = {
        "tool": event.get("agent_id"),
        "output": payload.get("output"),
        "status": "error" if failed else "ok",
    }
    if failed:
        out["error"] = payload.get("error", "agent failed")
    return out


# ---- Framework registry (extensible) -----------------------------
# Add a framework by registering its four mapping functions here.
FRAMEWORKS: dict[str, dict[str, Any]] = {
    "langchain": {
        "tool_to_step": langchain_tool_to_plan_step,
        "step_to_tool": plan_step_to_langchain_tool,
        "result_to_event": langchain_result_to_event,
        "event_to_result": event_to_langchain_result,
    },
    # "autogen": {...},   # future: same four keys, AutoGen wire format
    # "crewai":  {...},
}


def translate_tool_to_step(framework: str, tool: dict, **kw) -> dict:
    if framework not in FRAMEWORKS:
        raise ValueError(f"Unsupported framework '{framework}'. "
                         f"Known: {list(FRAMEWORKS)}")
    return FRAMEWORKS[framework]["tool_to_step"](tool, **kw)


def translate_step_to_tool(framework: str, step: dict) -> dict:
    return FRAMEWORKS[framework]["step_to_tool"](step)


def mesh_ready(step: dict) -> bool:
    """A translated step is mesh-ready only once compensation is declared."""
    return (step.get("compensation") != _COMPENSATION_UNDECLARED
            and bool(step.get("undo_url") or step.get("undo_action")))


def declare_compensation(step: dict, undo_url: str | None = None,
                         undo_action: str | None = None) -> dict:
    """Operator supplies the compensation the framework couldn't. Returns a
    mesh-ready PlanStep."""
    step = dict(step)
    step["undo_url"] = undo_url
    step["undo_action"] = undo_action or f"undo_{step['agent_id']}"
    step["compensation"] = "DECLARED"
    return step
