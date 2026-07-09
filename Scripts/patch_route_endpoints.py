# patch_route_endpoints.py — Route Service endpoints on the coordinator.
# POST /routes, GET /routes, GET /routes/{id}, GET /routes/{id}/versions,
# POST /execute_route (launch an execution from a stored route by reference).
# Inserts before @app.get("/coordinator"). Run once.

import io, os

PATH = os.path.join("SRC", "Application", "execution_engine.py")
ANCHOR = '@app.get("/coordinator")'

with io.open(PATH, "r", encoding="utf-8") as f:
    content = f.read()

if "ROUTE SERVICE" in content:
    print("Already present — no change made."); raise SystemExit(0)
if ANCHOR not in content:
    print("ERROR: anchor not found."); raise SystemExit(1)

BLOCK = '''# ================================================================
# ROUTE SERVICE — persisted, versioned, reusable workflow templates.
# Register a plan once; launch executions from it by route_id.
# ================================================================
from SRC.Application import route_store as _routes  # noqa: E402


class RouteIn(BaseModel):
    route_id: str
    steps: list[PlanStep]
    compensation_map: dict[str, Any] = {}


class ExecuteRouteIn(BaseModel):
    route_id: str
    version: Optional[int] = None


@app.post("/routes")
def create_route(body: RouteIn):
    """Register a new version of a named route."""
    steps = [s.model_dump() for s in body.steps]
    return _routes.register_route(body.route_id, steps, body.compensation_map)


@app.get("/routes")
def list_all_routes():
    return {"routes": _routes.list_routes()}


@app.get("/routes/{route_id}")
def get_one_route(route_id: str, version: Optional[int] = None):
    r = _routes.get_route(route_id, version)
    if not r:
        raise HTTPException(status_code=404, detail=f"No route '{route_id}'"
                            + (f" v{version}" if version else ""))
    return r


@app.get("/routes/{route_id}/versions")
def get_route_versions(route_id: str):
    return {"route_id": route_id, "versions": _routes.list_versions(route_id)}


@app.post("/execute_route")
def execute_route(body: ExecuteRouteIn):
    """Launch a real execution FROM a stored route — by reference, not by
    re-sending the plan. Creates the execution, registers the route's plan
    and compensation map, returns the execution_id."""
    route = _routes.get_route(body.route_id, body.version)
    if not route:
        raise HTTPException(status_code=404, detail=f"No route '{body.route_id}'")

    wf = str(uuid.uuid4())
    eid = create_execution(wf)
    steps = route["steps"]
    comp_map = route.get("compensation_map") or {}

    register_plan(eid, wf, steps)
    if comp_map:
        register_compensations(eid, wf, comp_map)

    return {
        "execution_id": eid,
        "workflow_id": wf,
        "route_id": route["route_id"],
        "route_version": route["version"],
        "steps": len(steps),
    }


'''

content = content.replace(ANCHOR, BLOCK + ANCHOR, 1)
with io.open(PATH, "w", encoding="utf-8") as f:
    f.write(content)
print("OK: Route Service endpoints added.")
