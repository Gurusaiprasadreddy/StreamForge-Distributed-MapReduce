"""Whole clusters of real processes, with real failures. Every result is compared with a sequential run."""
import sys
import threading

import pytest
from conftest import until

from streamforge.cli import differences, keep_running, sequential, wait
from streamforge.config import DATA_DIR
from streamforge.jobs import JOBS, Job
from streamforge.store import Store


def check(store, job_id, timeout=40):
    info = wait(store, job_id, timeout)
    assert info["status"] == "completed", info.get("error")
    expected = sequential(info)
    assert expected and differences(expected, store.results(job_id)) == []
    return info


def gen(count, rate=0):
    return {"type": "generator", "count": count, "rate": rate, "seed": 7}


def test_normal_every_job_type(cluster, store):
    cluster.start("coordinator")
    cluster.workers("both", 3)
    ids = [store.submit(name, gen(5000), chunk_lines=200, window_chunks=5) for name in JOBS]
    ids.append(store.submit("wordcount", {"type": "file", "path": "sample.txt"}, chunk_lines=2))
    for i in ids:
        check(store, i)
    assert (DATA_DIR / "sample.txt").exists()


def test_crash_workers_killed_mid_task(cluster, store, monkeypatch):
    # Backups off, or one may rescue the task before the worker is declared dead.
    monkeypatch.setenv("SF_STRAGGLER_MIN", "9999")
    cluster.start("coordinator")
    cluster.workers("both", 4)
    victims = cluster.wait_workers(4)[:2]
    for v in victims:
        store.inject(v, "slow:20")
    until(lambda: all(w["slow"] == "20.0" for w in store.workers() if w["id"] in victims), "slow mode")
    job = store.submit("wordcount", gen(6000), chunk_lines=100, window_chunks=10)
    busy = lambda: {p["consumer"] for k in ("map", "reduce") for p in store.pending(k)}  # noqa: E731
    until(lambda: set(victims) <= busy(), "both victims to hold a task")
    for v in victims:
        store.inject(v, "crash")
    info = check(store, job)
    assert int(info["retries"]) >= 2
    assert store.r.get("sf:deaths") == "2"


def test_freeze_worker_returns_from_the_dead(cluster, store):
    cluster.start("coordinator")
    cluster.workers("both", 3)
    zombie = cluster.wait_workers(3)[0]
    job = store.submit("weblog", gen(8000, rate=1000), chunk_lines=50, window_chunks=10)
    until(lambda: store.job(job).get("maps_done"), "the job to start")
    store.inject(zombie, "freeze:4")
    until(lambda: zombie not in [w["id"] for w in store.workers()], "the zombie to be declared dead")
    until(lambda: int(store.job(job).get("duplicates", 0)) >= 1, "its late commit to be rejected")
    check(store, job)
    assert zombie in [w["id"] for w in store.workers()]          # it rejoined


def test_straggler_backup_wins(cluster, store):
    cluster.start("coordinator")
    cluster.workers("both", 3)
    slow = cluster.wait_workers(3)[0]
    store.inject(slow, "slow:25")
    until(lambda: any(w["slow"] == "25.0" for w in store.workers()), "slow mode")
    info = check(store, store.submit("wordcount", gen(5000), chunk_lines=100, window_chunks=10))
    assert int(info["backup_wins"]) >= 1
    assert float(info["finished"]) - float(info["created"]) < 20   # did not wait 25 s for it


def test_leader_killed_during_ingestion(cluster, store):
    first = cluster.start("coordinator")[0]
    until(lambda: store.r.get("sf:leader"), "a leader")
    old = store.r.get("sf:leader")
    cluster.start("coordinator")
    cluster.workers("both", 2)
    job = store.submit("wordcount", gen(6000, rate=1000), chunk_lines=70, window_chunks=8)
    until(lambda: int(store.job(job).get("records_in", 0)) > 500, "ingestion to start")
    first.kill()
    info = check(store, job)
    assert info["records_in"] == "6000"
    assert store.r.get("sf:leader") not in (None, old)


def test_live_stream_updates_before_it_ends(cluster, store):
    cluster.start("coordinator")
    cluster.workers("both", 2)
    job = store.submit("wordcount", {"type": "redis", "name": "t"}, window_s=0.3)
    store.r.xadd("sf:in:t", {"line": "hello world"})
    until(lambda: store.results(job) == {"hello": 1, "world": 1}, "the first result")
    store.r.xadd("sf:in:t", {"line": "hello again"})
    until(lambda: store.results(job).get("hello") == 2, "the second result")
    assert store.job(job)["status"] == "running"
    store.stop_ingest(job)
    assert wait(store, job, 10)["status"] == "completed"


@pytest.mark.filterwarnings("ignore")
def test_normal_bad_user_code_fails_the_job(cluster, store, monkeypatch):
    from streamforge.worker import Worker

    def broken(line):
        raise RuntimeError("bug in map")
        yield

    monkeypatch.setitem(JOBS, "wordcount", Job("wordcount", "", broken, sum, "sum"))
    cluster.start("coordinator")
    w = Worker("both")
    thread = threading.Thread(target=w.run, daemon=True)
    thread.start()
    job = store.submit("wordcount", gen(10))
    info = wait(store, job, 20)
    w.stop.set()
    thread.join(5)
    assert info["status"] == "failed" and "bug in map" in info["error"]
    until(lambda: not list(Store().r.scan_iter("sf:j:*:chunk:*")), "cleanup")


def test_normal_every_worker_killed_and_replaced(store):
    """The "up" command must bring workers back, or the job would wait forever."""
    me = [sys.executable, "-m", "streamforge"]
    cmds = [me + ["coordinator"]] + [me + ["worker", "--role", role] for role in ("map", "map", "reduce")]
    stop = threading.Event()
    nodes = threading.Thread(target=keep_running, args=(cmds, stop))
    nodes.start()
    try:
        until(lambda: sum(w["alive"] for w in store.workers()) == 3, "workers to start")
        first = {w["id"] for w in store.workers()}
        job_id = store.submit("wordcount", gen(60000, rate=10000))
        until(lambda: int(store.job(job_id).get("reduces_done", 0)) > 0, "the first reduce")
        for w in first:
            store.inject(w, "crash")
        check(store, job_id)
        assert not first & {w["id"] for w in store.workers() if w["alive"]}
    finally:
        stop.set()
        nodes.join()
