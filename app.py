"""Persistent single-worker automation DAG with approval and audit history."""
import json, os, sqlite3, time, uuid, hmac
from pathlib import Path
from fastapi import FastAPI, HTTPException, Header
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

app=FastAPI(title="AI Workflow Automation Engine",version="0.1.0")
DB=os.getenv("WORKFLOW_DB","workflows.db")
KEY=os.getenv("WORKFLOW_KEY","demo-local-key")
TYPES={"input","template","tool","llm","approval","output"}
def db():
    c=sqlite3.connect(DB); c.row_factory=sqlite3.Row
    c.executescript("""CREATE TABLE IF NOT EXISTS workflows(id TEXT PRIMARY KEY,definition TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS runs(id TEXT PRIMARY KEY,workflow_id TEXT,definition TEXT,input TEXT,outputs TEXT,status TEXT,waiting TEXT,created REAL);
    CREATE TABLE IF NOT EXISTS logs(id INTEGER PRIMARY KEY,run_id TEXT,node TEXT,event TEXT,detail TEXT,created REAL);""")
    return c
def auth(key):
    if not hmac.compare_digest(KEY,key):raise HTTPException(401,"Invalid key")
class Node(BaseModel):
    id:str=Field(pattern=r"^[a-zA-Z][a-zA-Z0-9_-]{0,63}$")
    type:str
    depends_on:list[str]=Field(default_factory=list)
    config:dict=Field(default_factory=dict)
class Workflow(BaseModel):
    name:str=Field(min_length=1,max_length=120)
    nodes:list[Node]=Field(min_length=1,max_length=50)
class Inputs(BaseModel):
    data:dict=Field(default_factory=dict)
class Approval(BaseModel):
    approved:bool
def order(nodes):
    ids={n["id"] for n in nodes}
    if len(ids)!=len(nodes):raise ValueError("Duplicate node IDs")
    for n in nodes:
        if n["type"] not in TYPES or not set(n["depends_on"])<=ids:raise ValueError("Invalid node type or dependency")
    result=[]; done=set()
    while len(result)<len(nodes):
        ready=[n for n in nodes if n["id"] not in done and set(n["depends_on"])<=done]
        if not ready:raise ValueError("Graph contains a cycle")
        result.extend(ready);done.update(n["id"] for n in ready)
    return result
def event(c,r,n,e,d=""):
    c.execute("INSERT INTO logs(run_id,node,event,detail,created) VALUES(?,?,?,?,?)",(r,n,e,d,time.time()))
def process(c,r,n,data,out):
    kind=n["type"];cfg=n["config"];deps={x:out[x] for x in n["depends_on"]}
    if kind=="input":return data
    if kind in {"template","llm"}:
        from string import Template
        text=Template(str(cfg.get("template","$input"))).safe_substitute(input=json.dumps(data,ensure_ascii=False),dependencies=json.dumps(deps,ensure_ascii=False))
        if kind=="llm":return {"text":text,"provider":"offline-template-demo","tokens":0,"cost_usd":0}
        return text
    if kind=="tool":
        value=cfg.get("value",deps)
        tool=cfg.get("name")
        if tool=="uppercase":return str(value).upper()
        if tool=="json":return json.dumps(value,ensure_ascii=False,sort_keys=True)
        if tool=="count":return len(value)
        raise ValueError("Tool not allowlisted")
    if kind=="output":return deps
    raise ValueError("Unsupported action")
def execute_run(run_id):
    with db() as c:
        c.execute("BEGIN IMMEDIATE")
        r=c.execute("SELECT * FROM runs WHERE id=?",(run_id,)).fetchone()
        if not r:raise HTTPException(404,"Run not found")
        if r["status"]!="queued":return
        out=json.loads(r["outputs"]);data=json.loads(r["input"])
        for n in order(json.loads(r["definition"])["nodes"]):
            nid=n["id"]
            if nid in out:continue
            if n["type"]=="approval":
                event(c,run_id,nid,"approval_requested")
                c.execute("UPDATE runs SET outputs=?,status='waiting',waiting=? WHERE id=?",(json.dumps(out),nid,run_id));return
            event(c,run_id,nid,"started")
            for attempt in range(1,4):
                try:
                    out[nid]=process(c,run_id,n,data,out)
                    event(c,run_id,nid,"completed",f"attempt {attempt}");break
                except Exception as exc:
                    event(c,run_id,nid,"retry" if attempt<3 else "failed",type(exc).__name__)
                    if attempt==3:
                        c.execute("UPDATE runs SET outputs=?,status='failed' WHERE id=?",(json.dumps(out),run_id));return
        c.execute("UPDATE runs SET outputs=?,status='completed',waiting=NULL WHERE id=?",(json.dumps(out),run_id))
def detail(id):
    with db() as c:
        r=c.execute("SELECT id,workflow_id,status,waiting,outputs,created FROM runs WHERE id=?",(id,)).fetchone()
        if not r:raise HTTPException(404,"Run not found")
        result=dict(r);result["outputs"]=json.loads(result["outputs"])
        result["logs"]=[dict(x) for x in c.execute("SELECT node,event,detail,created FROM logs WHERE run_id=? ORDER BY id",(id,))]
        return result
@app.get("/",response_class=HTMLResponse)
def home():return Path(__file__).with_name("index.html").read_text()
@app.get("/health")
def health():return {"status":"ok","execution":"local"}
@app.post("/workflows")
def create(body:Workflow,x_workflow_key:str=Header(default="")):
    auth(x_workflow_key);d=body.model_dump()
    try:order(d["nodes"])
    except ValueError as e:raise HTTPException(422,str(e))
    id=str(uuid.uuid4())
    with db() as c:c.execute("INSERT INTO workflows VALUES(?,?)",(id,json.dumps(d)))
    return {"id":id}
@app.get("/workflows")
def workflows(x_workflow_key:str=Header(default="")):
    auth(x_workflow_key)
    with db() as c:return [{"id":r["id"],**json.loads(r["definition"])} for r in c.execute("SELECT * FROM workflows")]
@app.post("/workflows/{id}/runs")
@app.post("/webhooks/{id}")
def enqueue(id:str,body:Inputs,x_workflow_key:str=Header(default="")):
    auth(x_workflow_key);run=str(uuid.uuid4())
    with db() as c:
        w=c.execute("SELECT definition FROM workflows WHERE id=?",(id,)).fetchone()
        if not w:raise HTTPException(404,"Workflow not found")
        c.execute("INSERT INTO runs VALUES(?,?,?,?,?,'queued',NULL,?)",(run,id,w["definition"],json.dumps(body.data),"{}",time.time()))
        event(c,run,"","queued")
    return detail(run)
@app.post("/worker/tick")
def tick(x_workflow_key:str=Header(default="")):
    auth(x_workflow_key)
    with db() as c:r=c.execute("SELECT id FROM runs WHERE status='queued' ORDER BY created LIMIT 1").fetchone()
    if not r:return {"status":"idle"}
    execute_run(r["id"]);return detail(r["id"])
@app.get("/runs/{id}")
def get_run(id:str,x_workflow_key:str=Header(default="")):
    auth(x_workflow_key);return detail(id)
@app.post("/runs/{id}/approval")
def approve(id:str,body:Approval,x_workflow_key:str=Header(default="")):
    auth(x_workflow_key)
    with db() as c:
        c.execute("BEGIN IMMEDIATE")
        r=c.execute("SELECT status,waiting,outputs FROM runs WHERE id=?",(id,)).fetchone()
        if not r:raise HTTPException(404,"Run not found")
        if r["status"]!="waiting":raise HTTPException(409,"Not waiting")
        out=json.loads(r["outputs"]);out[r["waiting"]]=body.approved
        event(c,id,r["waiting"],"approved" if body.approved else "rejected")
        c.execute("UPDATE runs SET outputs=?,status=?,waiting=NULL WHERE id=?",(json.dumps(out),"queued" if body.approved else "rejected",id))
    return detail(id)
