"""Command line: python -m streamforge <command> --help"""
import argparse
import json
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

from . import config
from .ingest import file_source, generator_source, make_record
from .jobs import JOBS, run_map
from .store import CONNECTION_ERRORS, Store


def cmd_up(a):
    """Run a whole cluster on this computer, one process per node."""
    Store().r.ping()
    me = [sys.executable, "-m", "streamforge"]
    cmds = [me + ["coordinator"] for _ in range(a.coordinators)]
    cmds += [me + ["worker", "--role", "map"] for _ in range(a.map)]
    cmds += [me + ["worker", "--role", "reduce"] for _ in range(a.reduce)]
    api = subprocess.Popen(me + ["api", "--port", str(a.port)])
    print(f"\nDashboard: http://127.0.0.1:{a.port}   (Ctrl+C stops everything)\n", flush=True)
    try:
        keep_running(cmds, threading.Event())
    except KeyboardInterrupt:
        pass
    finally:
        api.terminate()


def keep_running(cmds, stop):
    """Run every command and replace the ones that die, so a job never waits forever for a lost worker.

    The delay is longer than the heartbeat timeout: the failure is detected and recovered first.
    """
    procs, due = [subprocess.Popen(c) for c in cmds], {}
    try:
        while not stop.wait(0.25):
            for i, p in enumerate(procs):
                if p.poll() is None:
                    continue
                if time.monotonic() >= due.setdefault(i, time.monotonic() + config.RESTART_S):
                    procs[i] = subprocess.Popen(cmds[i])
                    del due[i]
    finally:
        for p in procs:
            p.terminate()


def cmd_coordinator(_a):
    from .coordinator import Coordinator
    Coordinator().run()


def cmd_worker(a):
    from .worker import Worker
    Worker(a.role).run()


def cmd_api(a):
    import uvicorn
    uvicorn.run("streamforge.api:app", host=a.host, port=a.port, log_level="warning")


def cmd_submit(a):
    if a.file:
        path = Path(a.file).resolve()
        if not path.is_file():
            sys.exit(f"No such file: {path}")
        if not path.is_relative_to(config.DATA_DIR):
            target = config.DATA_DIR / path.name
            if target.exists():
                sys.exit(f"{target} already exists; submit that one, or rename your file")
            config.DATA_DIR.mkdir(exist_ok=True)
            shutil.copy(path, target)
            path = target
        source = {"type": "file", "path": path.relative_to(config.DATA_DIR).as_posix()}
    elif a.stream:
        source = {"type": "redis", "name": a.stream}
    else:
        source = {"type": "generator", "count": a.count, "rate": a.rate, "seed": a.seed}
    store = Store()
    job_id = store.submit(a.job, source, a.partitions, a.chunk_lines, a.window_chunks, a.window_s)
    print(job_id)
    if a.wait:
        info = wait(store, job_id)
        show(store, job_id, info)


def wait(store, job_id, timeout=None):
    start = time.time()
    while (info := store.job(job_id)).get("status") == "running":
        if timeout and time.time() - start > timeout:
            raise TimeoutError(f"{job_id} still running after {timeout} s: {info}")
        time.sleep(0.05)
    return info


def show(store, job_id, info):
    print(f"{job_id}: {info['status']}  {info.get('error', '')}")
    for name in ("records_done", "maps_done", "reduces_done", "windows_done", "retries", "backups", "backup_wins",
                 "duplicates"):
        print(f"  {name:13} {info.get(name, 0)}")
    if "finished" in info:
        print(f"  seconds       {float(info['finished']) - float(info['created']):.2f}")
    top = sorted(store.results(job_id).items(), key=lambda kv: -kv[1])[:10]
    for k, v in top:
        print(f"    {k:30} {v:g}")


def require_job(store, job_id):
    info = store.job(job_id)
    if not info:
        sys.exit(f"No such job: {job_id}")
    return info


def cmd_status(a):
    store = Store()
    if a.id:
        show(store, a.id, require_job(store, a.id))
        return
    for w in store.workers():
        print(f"{w['id']:16} {'alive' if w['alive'] else 'DEAD':6} done={w.get('done', 0):6} {w.get('task', '')}")
    for j in store.job_ids():
        print(f"{j:24} {store.job(j).get('status')}")


def cmd_stop(a):
    store = Store()
    require_job(store, a.id)
    store.stop_ingest(a.id)


def sequential(info) -> dict[str, float]:
    """The same job on one CPU with no framework: the ground truth."""
    src = json.loads(info["source"])
    if src["type"] == "file":
        records = file_source(config.DATA_DIR / src["path"], "0")
    elif src["type"] == "generator":
        records = generator_source(info["job"], src.get("seed", 1), int(info["offset"]), 0, "0") \
            if int(info["offset"]) else ()
    else:
        sys.exit("Live streams cannot be verified: the input is not kept")
    return run_map(JOBS[info["job"]], [r[0] for r in records if r])


def differences(expected, actual) -> list[str]:
    return [k for k in expected.keys() | actual.keys()
            if k not in expected or k not in actual or abs(expected[k] - actual[k]) > 1e-6]


def cmd_verify(a):
    store = Store()
    info = require_job(store, a.id)
    if info["status"] != "completed":
        sys.exit(f"Job is {info['status']}; only completed jobs can be verified")
    expected, actual = sequential(info), store.results(a.id)
    bad = differences(expected, actual)
    if bad:
        sys.exit(f"MISMATCH in {len(bad)} keys, for example {bad[:5]}")
    print(f"OK: all {len(expected)} keys match a sequential run "
          f"(retries={info.get('retries', 0)}, duplicates rejected={info.get('duplicates', 0)})")


def cmd_generate(a):
    with open(a.out, "x", encoding="utf-8", newline="\n") as f:   # "x": never overwrite
        for i in range(a.count):
            f.write(make_record(a.job, a.seed, i) + "\n")


def cmd_produce(a):
    """Act as an outside program sending live records."""
    r = Store().r
    start = time.monotonic()
    for i in range(a.count):
        r.xadd(f"sf:in:{a.stream}", {"line": make_record(a.job, a.seed, i)}, maxlen=1_000_000, approximate=True)
        time.sleep(max(0.0, start + (i + 1) / a.rate - time.monotonic()))


def main():
    p = argparse.ArgumentParser(prog="streamforge", description=__doc__)
    sub = p.add_subparsers(required=True, metavar="command")

    def add(name, fn, help_text):
        c = sub.add_parser(name, help=help_text)
        c.set_defaults(fn=fn)
        return c

    c = add("up", cmd_up, "run a full local cluster and dashboard")
    c.add_argument("--map", type=int, default=4)
    c.add_argument("--reduce", type=int, default=2)
    c.add_argument("--coordinators", type=int, default=2)
    c.add_argument("--port", type=int, default=8000)
    add("coordinator", cmd_coordinator, "run one coordinator")
    c = add("worker", cmd_worker, "run one worker")
    c.add_argument("--role", choices=["map", "reduce", "both"], default="both")
    c = add("api", cmd_api, "run the API and dashboard")
    c.add_argument("--host", default="127.0.0.1")
    c.add_argument("--port", type=int, default=8000)
    c = add("submit", cmd_submit, "submit a job")
    c.add_argument("job", choices=JOBS)
    c.add_argument("--file", help="input file (copied into data/ if it is elsewhere)")
    c.add_argument("--stream", help="read live records from this stream")
    c.add_argument("--count", type=int, default=100_000, help="synthetic records (0 = endless)")
    c.add_argument("--rate", type=int, default=0, help="synthetic records per second (0 = maximum)")
    c.add_argument("--seed", type=int, default=1)
    c.add_argument("--partitions", type=int, default=4)
    c.add_argument("--chunk-lines", type=int, default=500)
    c.add_argument("--window-chunks", type=int, default=20)
    c.add_argument("--window-s", type=float, default=2.0)
    c.add_argument("--wait", action="store_true", help="wait and print the result")
    c = add("status", cmd_status, "show workers and jobs, or one job")
    c.add_argument("id", nargs="?")
    c = add("stop", cmd_stop, "end ingestion of a streaming job")
    c.add_argument("id")
    c = add("verify", cmd_verify, "compare a finished job with a sequential run")
    c.add_argument("id")
    c = add("generate", cmd_generate, "write a synthetic input file")
    c.add_argument("job", choices=JOBS)
    c.add_argument("out")
    c.add_argument("--count", type=int, default=100_000)
    c.add_argument("--seed", type=int, default=1)
    c = add("produce", cmd_produce, "send live records to a stream")
    c.add_argument("job", choices=JOBS)
    c.add_argument("stream")
    c.add_argument("--count", type=int, default=10_000)
    c.add_argument("--rate", type=float, default=500)
    c.add_argument("--seed", type=int, default=1)

    a = p.parse_args()
    try:
        a.fn(a)
    except KeyboardInterrupt:
        pass
    except CONNECTION_ERRORS as e:
        sys.exit(f"Cannot reach Redis at {config.REDIS_URL}: {e}\nStart it with: docker compose up -d redis")
