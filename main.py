from __future__ import annotations

import uuid
from collections.abc import AsyncIterable
from contextlib import asynccontextmanager
from typing import Annotated

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import HTMLResponse
from fastapi.sse import EventSourceResponse, ServerSentEvent

from jobs import JobManager
from models import EnrichRequest, EnrichResponse, JobStatus
from pipeline import run_pipeline


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with httpx.AsyncClient(headers={"User-Agent": "enricher/1.0"}) as client:
        app.state.client = client
        app.state.jobs = JobManager()
        try:
            yield
        finally:
            await app.state.jobs.shutdown()


app = FastAPI(lifespan=lifespan)

def _jobs(r: Request) -> JobManager: return r.app.state.jobs
def _client(r: Request) -> httpx.AsyncClient: return r.app.state.client

JobsDep = Annotated[JobManager, Depends(_jobs)]
ClientDep = Annotated[httpx.AsyncClient, Depends(_client)]


@app.post("/enrich", status_code=202)
async def enrich(req: EnrichRequest, jobs: JobsDep, client: ClientDep) -> EnrichResponse:
    job_id = uuid.uuid4().hex[:12]
    job = jobs.create(job_id, str(req.url))
    jobs.spawn(run_pipeline(job, str(req.url), client))
    return EnrichResponse(job_id=job_id)


@app.get("/enrich/{job_id}", response_model_exclude_none=True)
async def get_status(job_id: str, jobs: JobsDep) -> JobStatus:
    job = jobs.get(job_id)
    if job is None:
        raise HTTPException(404, "unknown job")
    return job.status


@app.get("/enrich/{job_id}/stream", response_class=EventSourceResponse)
async def stream(
    job_id: str,
    jobs: JobsDep,
    last_event_id: Annotated[int | None, Header(alias="Last-Event-ID")] = None,
) -> AsyncIterable[ServerSentEvent]:
    job = jobs.get(job_id)
    if job is None:
        raise HTTPException(404, "unknown job")
    start = (last_event_id + 1) if last_event_id is not None else 0
    async for event in job.feed.tail(from_seq=start):
        name = event.kind if event.kind == "done" else event.step
        yield ServerSentEvent(
            raw_data=event.model_dump_json(exclude_none=True),
            event=name,
            id=str(event.seq),
        )


INDEX_HTML = """<!doctype html>
<meta charset=utf-8><title>Enrich</title>
<style>
 body{font:14px ui-sans-serif,system-ui;max-width:720px;margin:2rem auto;padding:0 1rem}
 input,button{padding:.5rem;font:inherit}input{width:70%}
 #o>div{border-left:3px solid #ccc;padding:.5rem .75rem;margin:.5rem 0}
 .err{border-color:#e55}.ok{border-color:#3a3}
 pre{margin:.25rem 0 0;white-space:pre-wrap;font-size:12px;color:#555}
</style>
<form id=f><input id=u type=url required value="https://example.com"><button>Enrich</button></form>
<div id=o></div>
<script>
const o=document.getElementById('o');let es;
f.onsubmit=async e=>{
  e.preventDefault();o.innerHTML='';if(es)es.close();
  const r=await fetch('/enrich',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({url:u.value})});
  if(!r.ok)return alert('submit failed');
  const {job_id}=await r.json();
  es=new EventSource(`/enrich/${job_id}/stream`);
  const add=(label,e)=>{
    const d=JSON.parse(e.data);
    const cls=d.status==='error'||d.final==='failed'?'err':d.final==='success'?'ok':'';
    const el=document.createElement('div');el.className=cls;
    el.innerHTML=`<b>${label}</b><pre>${JSON.stringify(d,null,2)}</pre>`;
    o.appendChild(el);
  };
  ['scrape','parse','score'].forEach(s=>es.addEventListener(s,e=>add(s,e)));
  es.addEventListener('done',e=>{add('done',e);es.close()});
};
</script>
"""


@app.get("/", response_class=HTMLResponse)
async def index() -> HTMLResponse:
    return HTMLResponse(INDEX_HTML)
