# patch_model_step_endpoints.py — auto-wire model_call into a live execution.
# POST /model_step (run+capture, auto-seq), GET /model_step/{execution_id} (list).
# Inserts before @app.get("/coordinator"). Run once.

import io, os

PATH = os.path.join("SRC", "Application", "execution_engine.py")
ANCHOR = '@app.get("/coordinator")'

with io.open(PATH, "r", encoding="utf-8") as f:
    content = f.read()

if "MODEL STEP WIRE" in content:
    print("Already present — no change made."); raise SystemExit(0)
if ANCHOR not in content:
    print("ERROR: anchor not found."); raise SystemExit(1)

BLOCK = '''# ===============================================================
# MODEL STEP WIRE — run a captured model call inside a live execution.
# LIVE auto-assigns the next seq; REPLAY reproduces a captured call by seq.
# ================================================================
from SRC.Application import replay_wire as _rwire  # noqa: E402


class ModelStepIn(BaseModel):
    execution_id: str
    prompt: str
    mode: str = "live"
    seq: Optional[int] = None


@app.post("/model_step")
def run_model_step_ep(body: ModelStepIn):
    """Run one model step wired into a live execution (LIVE auto-seq or REPLAY)."""
    try:
        return _rwire.run_model_step(
            body.execution_id, body.prompt, mode=body.mode, seq=body.seq)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except RuntimeError as e:
        raise HTTPException(status_code=409, detail=str(e))


@app.get("/model_step/{execution_id}")
def list_model_steps_ep(execution_id: str):
    return {"execution_id": execution_id,
            "captured": _rwire.list_model_steps(execution_id)}


'''

content = content.replace(ANCHOR, BLOCK + ANCHOR, 1)
with io.open(PATH, "w", encoding="utf-8") as f:
    f.write(content)
print("OK: Model Step Wire endpoints added.")
