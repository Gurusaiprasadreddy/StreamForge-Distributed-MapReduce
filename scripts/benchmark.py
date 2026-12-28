"""Measure scaling, straggler mitigation and the cost of a crash. Takes about a minute.

    python scripts/benchmark.py        (uses and wipes Redis database 14; close other heavy programs first)
"""
import json
import os
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TMP = tempfile.TemporaryDirectory()
os.environ.update(SF_REDIS="redis://127.0.0.1:6379/14", SF_DATA=TMP.name)
sys.path.insert(0, str(ROOT))

from streamforge.cli import differences, sequential, wait  # noqa: E402
from streamforge.ingest import make_record  # noqa: E402
from streamforge.store import Store  # noqa: E402

# job -> (lines, lines per chunk). Word count moves much data and computes little; factors is the opposite.
WORK = {"wordcount": (300_000, 5000), "factors": (8_000, 100)}
EXPECTED, SEQUENTIAL = {}, {}


def run(job, maps, repeats=1, fault=None, backups=True):
    """Run a job on a fresh cluster. Returns (median seconds, last job info)."""
    store = Store()
    foreign = [k for k in store.r.scan_iter(count=1000) if not k.startswith("sf:")]
    if foreign:
        sys.exit(f"Redis database 14 holds other data, for example {foreign[0]}")
    store.r.flushdb()
    env = dict(os.environ)
    if not backups:
        env.update(SF_STRAGGLER_MIN="9999", SF_STRAGGLER_BLIND="9999")
    cmds = [["coordinator"]] + [["worker", "--role", "map"]] * maps + [["worker", "--role", "reduce"]] * 2
    procs = [subprocess.Popen([sys.executable, "-m", "streamforge", *c], cwd=ROOT, env=env,
                              stdout=subprocess.DEVNULL) for c in cmds]
    try:
        while len(store.workers()) < maps + 2 or not store.r.get("sf:leader"):
            time.sleep(0.05)
        if fault:
            victim = next(w["id"] for w in store.workers() if w["role"] == "map")
            store.inject(victim, "slow:8")
            while not any(w["slow"] == "8.0" for w in store.workers()):
                time.sleep(0.05)
        seconds = []
        for _ in range(repeats):
            job_id = store.submit(job, {"type": "file", "path": f"{job}.txt"},
                                  chunk_lines=WORK[job][1], window_chunks=30)
            if fault == "crash":
                while not any(p["consumer"] == victim for p in store.pending("map")):
                    time.sleep(0.02)
                store.inject(victim, "crash")
            info = wait(store, job_id, 120)
            assert info["status"] == "completed", info
            assert not differences(EXPECTED[job], store.results(job_id)), "wrong result"
            seconds.append(float(info["finished"]) - float(info["created"]))
        return statistics.median(seconds), info
    finally:
        for p in procs:
            p.kill()
        for p in procs:
            p.wait()


for job, (lines, _) in WORK.items():
    unique = min(lines, 20_000)
    block = "".join(make_record(job, 1, i) + "\n" for i in range(unique))
    (Path(TMP.name) / f"{job}.txt").write_text(block * (lines // unique), newline="\n")
    times = []
    for _ in range(3):
        t = time.perf_counter()
        EXPECTED[job] = sequential({"job": job, "source": json.dumps({"type": "file", "path": f"{job}.txt"})})
        times.append(time.perf_counter() - t)
    SEQUENTIAL[job] = statistics.median(times)

print("Every run is checked against the sequential result. Seconds are the median of 3 runs.\n")
print("| Job | Setup | Seconds | Speedup over sequential |\n|---|---|---|---|")
for job, sizes in (("factors", (1, 2, 4, 8)), ("wordcount", (1, 4))):
    print(f"| {job} | sequential, no framework | {SEQUENTIAL[job]:.2f} | 1.0x |")
    for n in sizes:
        s, _ = run(job, n, repeats=3)
        print(f"| {job} | {n} map worker(s) | {s:.2f} | {SEQUENTIAL[job] / s:.1f}x |", flush=True)

print("\n| Fault (factors, 4 map workers, 1 run each) | Seconds | Retries | Backups won |\n|---|---|---|---|")
for name, kw in (("None", {}), ("One worker crashes mid-task", {"fault": "crash"}),
                 ("One worker 8 s slower per task, backups on", {"fault": "slow"}),
                 ("One worker 8 s slower per task, backups off", {"fault": "slow", "backups": False})):
    s, info = run("factors", 4, **kw)
    print(f"| {name} | {s:.2f} | {info.get('retries', 0)} | {info.get('backup_wins', 0)} |", flush=True)
