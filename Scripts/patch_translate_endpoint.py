# patch_translate_endpoint.py — wire the Schema Translator live.
# Adds POST /translate/langchain to the coordinator: ingest a LangChain tool,
# require operator compensation, return a mesh-ready PlanStep (exactly the 4
# fields /plan's strict PlanStep model accepts).
# Inserts before @app.get("/coordinator"). Run once: py Scripts/patch_translate_endpoint.py

import io, os

PATH = os.path.join("SRC", "Application", "execution_engine.py")
ANCHOR = '@app.get("/coordinator")'

with io.open(PATH, "r", encoding="utf-8") as f:
    content = f.read()

if "TRANSLATE ENDPOINT" in content:
    print("Already present — no change made."); raise SystemExit(0)
if ANCHOR not in content:
    print("ERROR: anchor not found."); raise SystemExit(1)

BLOCK = '''# ================================================================
# TRANSLATE ENDPOINT — wire the Schema Translator live.
# Ingest a framework tool -> mesh-ready PlanStep (strict 4 fields).
# ================================================================
from SRC.Application import schema_translator as _xlate  # noqa: E402


class TranslateIn(BaseModel):
    tool: dict[str, Any]
    framework: str = "langchain"
    base_url: str = ""
    undo_url: Optional[str] = None
    undo_action: Optional[str] = None


@app.post("/translate/langchain")
def translate_langchain(body: TranslateIn):
    """LangChain tool -> mesh-ready PlanStep. Requires operator compensation
    (the framework has none). Returns a step matching /plan's PlanStep exactly,
    or mesh_ready=False with guidance if compensation is missing."""
    step = _xlate.translate_tool_to_step(body.framework, body.tool, base_url=body.base_url)

    if body.undo_url or body.undo_action:
        step = _xlate.declare_compensation(step, undo_url=body.undo_url,
                                           undo_action=body.undo_action)

    ready = _xlate.mesh_ready(step)
    if not ready:
        return {"mesh_ready": False,
                "reason": "compensation UNDECLARED — a LangChain tool has no undo. "
                          "Supply undo_url and/or undo_action to make it mesh-ready.",
                "translated_step_preview": step}

    # map DOWN to the exact 4 fields /plan's strict PlanStep accepts
    plan_step = {
        "agent_id": step["agent_id"],
        "do_url": step["do_url"],
        "undo_url": step["undo_url"] or "",
        "undo_action": step.get("undo_action"),
    }
    return {"mesh_ready": True,
            "plan_step": plan_step,
            "dropped_metadata": {
                "description": step.get("description"),
                "payload_schema": step.get("payload_schema"),
                "source_framework": step.get("source_framework"),
            }}


'''

content = content.replace(ANCHOR, BLOCK + ANCHOR, 1)
with io.open(PATH, "w", encoding="utf-8") as f:
    f.write(content)
print("OK: /translate/langchain endpoint added.")
