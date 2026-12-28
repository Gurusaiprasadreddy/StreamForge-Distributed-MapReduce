"""Kill Redis itself in the middle of a job. Uses its own throwaway container on port 6390."""
import os
import shutil
import subprocess

import pytest
from conftest import Cluster, until
from test_cluster import check, gen

from streamforge.store import Store

NAME, URL = "streamforge-test-redis", "redis://127.0.0.1:6390/0"


def docker(*args, check=True):
    return subprocess.run(["docker", *args], check=check, capture_output=True, text=True)


@pytest.mark.skipif(not shutil.which("docker"), reason="needs Docker")
def test_redis_killed_mid_job(monkeypatch):
    docker("rm", "-fv", NAME, check=False)
    docker("run", "-d", "--name", NAME, "-p", "127.0.0.1:6390:6379", "redis:7-alpine",
           "redis-server", "--appendonly", "yes", "--appendfsync", "always")
    monkeypatch.setitem(os.environ, "SF_REDIS", URL)      # inherited by the node processes
    store = Store(URL)

    def up():
        try:
            return store.r.ping()
        except Exception:
            return False

    until(up, "Redis")
    c = Cluster(store)
    try:
        c.start("coordinator")
        c.workers("both", 3)
        c.wait_workers(3)
        job = store.submit("wordcount", gen(8000, rate=1500), chunk_lines=50, window_chunks=10)
        until(lambda: int(store.job(job).get("maps_done", 0)) > 20, "progress")
        docker("kill", NAME)                              # SIGKILL: no clean shutdown
        docker("start", NAME)
        until(up, "Redis to return")
        check(store, job)
    finally:
        c.close()
        docker("rm", "-fv", NAME, check=False)
