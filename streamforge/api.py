"""HTTP API and dashboard. Has no login, so it should only listen on this computer."""
import json
import zlib
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from . import config
from .jobs import JOBS, trace
from .store import CONNECTION_ERRORS, Store, partition_of

WEB = Path(__file__).parent / "web"
app = FastAPI(title="StreamForge")
app.mount("/static", StaticFiles(directory=WEB), name="static")
store = Store()


class Source(BaseModel):
    type: Literal["file", "generator", "redis"]
    path: str = ""
    name: str = ""
    count: int = Field(0, ge=0)
    rate: int = Field(0, ge=0)
    seed: int = 1


class NewJob(BaseModel):
    job: str
    source: Source
    partitions: int = Field(4, ge=1, le=64)
    chunk_lines: int = Field(500, ge=1, le=20000)
    window_chunks: int = Field(20, ge=1, le=1000)
    window_s: float = Field(2.0, gt=0, le=3600)


class Injection(BaseModel):
    command: str = Field(pattern=r"^(crash|normal|(slow|freeze):\d+(\.\d+)?)$")


class TraceInput(BaseModel):
    job: str
    text: str = Field(max_length=4000)
    lines_per_task: int = Field(1, ge=1, le=40)
    partitions: int = Field(3, ge=1, le=6)


for error in CONNECTION_ERRORS:
    @app.exception_handler(error)
    def redis_down(_request, _exc):
        return JSONResponse({"detail": "Redis is not reachable"}, 503)


@app.get("/")
def dashboard():
    return FileResponse(WEB / "index.html")


@app.get("/api/state")
def state():
    r = store.r
    return {
        "leader": r.get("sf:leader"),
        "deaths": int(r.get("sf:deaths") or 0),
        "workers": store.workers(),
        "jobs": [{**store.job(j), "id": j} for j in store.job_ids(12)],
        "events": store.events(),
        "samples": [json.loads(s) for s in reversed(r.lrange("sf:samples", 0, 120))],
    }


@app.get("/api/options")
def options():
    files = sorted(p.name for p in config.DATA_DIR.glob("*") if p.is_file() and not p.name.startswith("."))
    return {"files": files, "jobs": [{"name": j.name, "description": j.description} for j in JOBS.values()]}


@app.get("/api/jobs/{job_id}/results")
def results(job_id: str, top: int = 10):
    """The largest keys, split into groups when values of different kinds must not share one scale."""
    data = store.results(job_id)
    job = JOBS.get(store.job(job_id).get("job"))
    groups = {}
    for key, value in sorted(data.items(), key=lambda kv: (-kv[1], kv[0])):
        group, name = key.split(" ", 1) if job and job.grouped and " " in key else ("", key)
        rows = groups.setdefault(group, [])
        if len(rows) < max(top, 1):
            rows.append({"key": name, "value": value})
    return {"keys": len(data), "groups": [{"name": g, "rows": r} for g, r in sorted(groups.items())]}


@app.post("/api/trace")
def trace_job(body: TraceInput):
    """Run the real map, partition and reduce code on a few lines and return every step."""
    if body.job not in JOBS:
        raise HTTPException(422, "Unknown job type")
    lines = [line for line in body.text.splitlines() if line.strip()]
    if not 1 <= len(lines) <= 40:
        raise HTTPException(422, "Enter between 1 and 40 lines")
    if body.job == "factors" and any(len(line.strip()) > 12 for line in lines):
        raise HTTPException(422, "Use numbers of at most 12 digits")
    out = trace(JOBS[body.job], lines, body.lines_per_task, body.partitions, partition_of)
    out["crc"] = {k: zlib.crc32(k.encode()) for k in out["partition"]}
    return out


@app.post("/api/jobs")
def submit(body: NewJob):
    if body.job not in JOBS:
        raise HTTPException(422, "Unknown job type")
    if body.source.type == "file":
        path = (config.DATA_DIR / body.source.path).resolve()
        if not path.is_relative_to(config.DATA_DIR) or not path.is_file():
            raise HTTPException(422, "No such file in the data folder")
    if body.source.type == "redis" and not body.source.name:
        raise HTTPException(422, "A live stream needs a name")
    return {"id": store.submit(body.job, body.source.model_dump(), body.partitions, body.chunk_lines,
                               body.window_chunks, body.window_s)}


@app.post("/api/jobs/{job_id}/stop")
def stop(job_id: str):
    if not store.job(job_id):
        raise HTTPException(404, "No such job")
    store.stop_ingest(job_id)
    return {"ok": True}


@app.post("/api/workers/{worker}/inject")
def inject(worker: str, body: Injection):
    if not store.alive(worker):
        raise HTTPException(404, "No such live worker")
    store.inject(worker, body.command)
    text = "Slow mode switched off on" if body.command == "normal" else f"Fault injected ({body.command}) into"
    store.event("info", f"{text} {worker}")
    return {"ok": True}
