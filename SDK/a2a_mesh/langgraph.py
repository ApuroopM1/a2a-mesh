# SDK/a2a_mesh/langgraph.py
# LangGraph integration: turn graph nodes into A2A-Mesh steps.
#
#   from a2a_mesh.langgraph import mesh_node, run_graph
#
#   @mesh_node(undo=release_stock, cost=0)
#   def reserve(state): return {"reservation": ...}
#
#   g = StateGraph(State)
#   g.add_node("reserve", reserve)
#   ...
#   result, wf = run_graph(mesh, "checkout", g.compile(), {"order": 42})
#
# Every node passes policy and guardrails before it runs. If any node raises,
# the nodes that already finished are undone in reverse order, and the error
# reaches your code. Nodes still work as plain functions outside run_graph.
#
# Version 0.2 supports graphs whose nodes run one at a time. Parallel
# branches (fan-out) are not supported yet.

from typing import Any, Callable, Optional

from .client import _CURRENT, Mesh, Workflow, step

CONFIG_KEY = "a2a_workflow"


def mesh_node(fn: Optional[Callable] = None, *, undo: Any = None, name: Optional[str] = None,
              cost: Optional[float] = None, records: int = 0,
              customers: Optional[list] = None, touches: Optional[list] = None,
              irreversible: bool = False, meters: Optional[dict] = None,
              data: Optional[list] = None):
    """Decorate a LangGraph node function (state -> update dict).
    Same options as @step (undo can also be a snapshot from
    a2a_mesh.strategies). The node's return value is passed to its undo.
    on_commit is not offered for nodes: a later node may need the result."""

    def wrap(f: Callable) -> Callable:
        node_name = name or f.__name__
        guarded = step(undo=undo, name=node_name, cost=cost, records=records,
                       customers=customers, touches=touches, irreversible=irreversible,
                       meters=meters, data=data)(f)

        def node(state, config=None):
            wf = None
            if config:
                wf = (config.get("configurable") or {}).get(CONFIG_KEY)
            wf = wf or _CURRENT.get()
            if wf is None:
                return f(state)                 # not inside run_graph: plain node
            token = _CURRENT.set(wf)            # LangGraph may run nodes in another thread
            try:
                return guarded(state)
            finally:
                _CURRENT.reset(token)

        node.__name__ = node_name
        node.__doc__ = f.__doc__
        node.a2a_step = guarded.a2a_step
        return node

    return wrap(fn) if fn is not None else wrap


def run_graph(mesh: Mesh, workflow_id: str, graph: Any, inputs: Any,
              config: Optional[dict] = None) -> tuple[Any, Workflow]:
    """Run a compiled LangGraph graph as one A2A-Mesh workflow.
    Returns (graph result, workflow). On failure the completed nodes are
    rolled back and the error is re-raised (the workflow is on the error's
    __a2a_workflow__ attribute)."""
    cfg = dict(config or {})
    cfg["configurable"] = {**(cfg.get("configurable") or {})}
    wf = mesh.workflow(workflow_id)
    try:
        with wf:
            cfg["configurable"][CONFIG_KEY] = wf
            out = graph.invoke(inputs, cfg)
    except BaseException as e:
        try:
            e.__a2a_workflow__ = wf
        except Exception:
            pass
        raise
    return out, wf