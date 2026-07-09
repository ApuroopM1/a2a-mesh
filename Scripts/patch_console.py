# patch_console.py — P5 operator console (fixed anchor: insert before the
# @app.get("/coordinator") DECORATOR, not between decorator and def).
import io, os

PATH = os.path.join("SRC", "Application", "execution_engine.py")
ANCHOR = '@app.get("/coordinator")'

with io.open(PATH, "r", encoding="utf-8") as f:
    content = f.read()

if "P5 OPERATOR CONSOLE" in content:
    print("Already present — no change made."); raise SystemExit(0)
if ANCHOR not in content:
    print("ERROR: anchor '@app.get(\"/coordinator\")' not found. No change made."); raise SystemExit(1)

BLOCK = '''# ================================================================
# P5 OPERATOR CONSOLE — read-only dashboard over forensics + audit.
# ================================================================
from fastapi.responses import HTMLResponse as _HTMLResponse  # noqa: E402
from SRC.Application.execution_ledger import supabase as _supabase, TABLE as _TABLE  # noqa: E402
from SRC.Application import forensics as _forensics  # noqa: E402
from SRC.Application import audit as _audit  # noqa: E402


@app.get("/api/executions")
def api_executions(limit: int = 50):
    resp = (_supabase.table(_TABLE).select("execution_id, event_type, created_at")
            .order("created_at", desc=True).limit(1500).execute())
    seen = {}
    order = []
    for row in (resp.data or []):
        eid = row["execution_id"]
        if eid not in seen:
            seen[eid] = {"execution_id": eid, "last_event": row["event_type"],
                         "created_at": row["created_at"], "status": "running"}
            order.append(eid)
        et = row["event_type"]
        if et == "WorkflowCompensated":
            seen[eid]["status"] = "compensated"
        elif et == "WorkflowCompleted":
            seen[eid]["status"] = "completed"
        elif et == "AgentFailed" and seen[eid]["status"] == "running":
            seen[eid]["status"] = "failed"
    return {"executions": [seen[e] for e in order[:limit]]}


@app.get("/api/incident/{execution_id}")
def api_incident(execution_id: str):
    return _forensics.incident_report(execution_id)


@app.get("/api/timeline/{execution_id}")
def api_timeline(execution_id: str):
    events = get_events(execution_id)
    return {"execution_id": execution_id,
            "events": [{"seq": e.seq, "event": e.event_type, "agent": e.agent_id}
                       for e in events]}


@app.get("/api/audit/{execution_id}")
def api_audit(execution_id: str):
    return _audit.build_audit_package(execution_id)


@app.get("/console", response_class=_HTMLResponse)
def console_page():
    return _CONSOLE_HTML


_CONSOLE_HTML = """<!doctype html>
<html><head><meta charset="utf-8"><title>A2A Mesh — Operator Console</title>
<style>
 body{margin:0;font-family:system-ui,Segoe UI,Roboto,sans-serif;background:#0f172a;color:#e2e8f0}
 header{padding:14px 20px;background:#1e293b;border-bottom:1px solid #334155}
 header b{color:#5eead4}
 .wrap{display:flex;height:calc(100vh - 52px)}
 .list{width:340px;border-right:1px solid #334155;overflow:auto}
 .row{padding:10px 16px;border-bottom:1px solid #1e293b;cursor:pointer;font-size:13px}
 .row:hover{background:#1e293b}
 .row.sel{background:#334155}
 .id{font-family:monospace;color:#94a3b8;font-size:11px}
 .pill{display:inline-block;padding:1px 8px;border-radius:10px;font-size:11px;margin-top:4px}
 .compensated{background:#78350f;color:#fed7aa}
 .completed{background:#064e3b;color:#a7f3d0}
 .failed{background:#7f1d1d;color:#fecaca}
 .running{background:#1e3a5f;color:#bfdbfe}
 .detail{flex:1;padding:24px;overflow:auto}
 .badge{display:inline-block;padding:4px 12px;border-radius:6px;font-weight:600;font-size:13px}
 .verified{background:#064e3b;color:#6ee7b7}
 .tampered{background:#7f1d1d;color:#fca5a5}
 h2{margin:0 0 4px} .muted{color:#94a3b8;font-size:12px}
 table{border-collapse:collapse;margin-top:14px;width:100%}
 td,th{text-align:left;padding:4px 10px;border-bottom:1px solid #1e293b;font-size:13px}
 button{background:#0d9488;color:#fff;border:0;padding:8px 14px;border-radius:6px;cursor:pointer;margin-top:16px}
 button:hover{background:#0f766e}
 .kv{margin:2px 0}
 .refresh{float:right;font-size:11px;color:#64748b}
</style></head>
<body>
<header><b>A2A Mesh</b> &nbsp;Operator Console <span class="refresh">auto-refresh: on</span></header>
<div class="wrap">
  <div class="list" id="list"></div>
  <div class="detail" id="detail"><p class="muted">Select an execution to view its incident report.</p></div>
</div>
<script>
let selected=null;
async function loadList(){
  const r=await fetch('/api/executions'); const d=await r.json();
  const el=document.getElementById('list'); el.innerHTML='';
  d.executions.forEach(x=>{
    const div=document.createElement('div');
    div.className='row'+(x.execution_id===selected?' sel':'');
    div.innerHTML=`<div class="id">${x.execution_id.slice(0,18)}…</div>
      <span class="pill ${x.status}">${x.status}</span>`;
    div.onclick=()=>{selected=x.execution_id;loadDetail(x.execution_id);loadList();};
    el.appendChild(div);
  });
}
async function loadDetail(id){
  const el=document.getElementById('detail'); el.innerHTML='<p class="muted">Loading…</p>';
  const r=await fetch('/api/incident/'+id); const d=await r.json();
  const t=await (await fetch('/api/timeline/'+id)).json();
  const badge=d.record_integrity==='VERIFIED'
     ?'<span class="badge verified">● RECORD VERIFIED</span>'
     :'<span class="badge tampered">● TAMPERED</span>';
  let rows=t.events.map(e=>`<tr><td>${e.seq}</td><td>${e.event}</td><td>${e.agent||''}</td></tr>`).join('');
  el.innerHTML=`<h2>Incident</h2><div class="id muted">${id}</div><br>${badge}
    <div style="margin-top:16px">
      <div class="kv"><b>Status:</b> ${d.status}</div>
      <div class="kv"><b>Failed agent:</b> ${d.failed_agent||'—'}</div>
      <div class="kv"><b>Compensated:</b> ${(d.compensated_agents||[]).join(', ')||'—'}</div>
      <div class="kv"><b>Policy blocks:</b> ${(d.policy_blocks||[]).length}</div>
      <div class="kv"><b>Events:</b> ${d.event_count}</div>
    </div>
    <table><tr><th>seq</th><th>event</th><th>agent</th></tr>${rows}</table>
    <button onclick="downloadAudit('${id}')">Download signed audit package</button>`;
}
async function downloadAudit(id){
  const r=await fetch('/api/audit/'+id); const pkg=await r.json();
  const blob=new Blob([JSON.stringify(pkg,null,2)],{type:'application/json'});
  const a=document.createElement('a');
  a.href=URL.createObjectURL(blob); a.download='audit_package_'+id.slice(0,8)+'.json'; a.click();
}
loadList(); setInterval(loadList, 4000);
</script>
</body></html>"""


'''

content = content.replace(ANCHOR, BLOCK + ANCHOR, 1)
with io.open(PATH, "w", encoding="utf-8") as f:
    f.write(content)
print("OK: operator console added (fixed anchor).")
