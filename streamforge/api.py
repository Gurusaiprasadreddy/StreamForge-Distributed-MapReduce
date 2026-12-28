"""HTTP API and dashboard. Has no login, so it should only listen on this computer."""
import json
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

from . import config
from .jobs import JOBS
from .store import CONNECTION_ERRORS, Store

app = FastAPI(title="StreamForge")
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


for error in CONNECTION_ERRORS:
    @app.exception_handler(error)
    def redis_down(_request, _exc):
        return JSONResponse({"detail": "Redis is not reachable"}, 503)


@app.get("/")
def dashboard():
    return FileResponse(Path(__file__).parent / "dashboard.html")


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
def results(job_id: str, top: int = 12):
    data = store.results(job_id)
    best = sorted(data.items(), key=lambda kv: (-kv[1], kv[0]))[:max(top, 1)]
    return {"keys": len(data), "top": [{"key": k, "value": v} for k, v in best]}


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
    store.event("info", f"Fault injected into {worker}: {body.command}")
    return {"ok": True}
