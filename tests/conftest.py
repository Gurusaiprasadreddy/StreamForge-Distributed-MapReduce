"""Tests use real Redis and real processes. Database 15 is wiped (SF_TEST_DB picks another, which lets
several pytest runs work side by side)."""
import os
import subprocess
import sys
import time
from pathlib import Path

DB = os.getenv("SF_TEST_DB", "15")
FAST = {"SF_REDIS": os.getenv("SF_TEST_REDIS", f"redis://127.0.0.1:6379/{DB}"), "SF_HEARTBEAT": "0.2",
        "SF_WORKER_TTL": "1.5", "SF_LEASE": "1.5", "SF_STRAGGLER_MIN": "1", "SF_STRAGGLER_BLIND": "3",
        "SF_RESTART": "2"}
os.environ.update(FAST)      # before streamforge.config is imported

import pytest  # noqa: E402

from streamforge.store import Store  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture
def store():
    s = Store()
    foreign = [k for k in s.r.scan_iter(count=1000) if not k.startswith("sf:")]
    assert not foreign, f"test database holds other data: {foreign[:3]}"
    s.r.flushdb()
    s.setup()
    return s


class Cluster:
    def __init__(self, store):
        self.store, self.procs = store, []

    def start(self, *args, n=1):
        new = [subprocess.Popen([sys.executable, "-m", "streamforge", *args], cwd=ROOT) for _ in range(n)]
        self.procs += new
        return new

    def workers(self, role, n):
        self.start("worker", "--role", role, n=n)

    def wait_workers(self, n):
        until(lambda: sum(w["alive"] for w in self.store.workers()) >= n, "workers to start")
        return [w["id"] for w in self.store.workers()]

    def close(self):
        for p in self.procs:
            p.kill()
        for p in self.procs:
            p.wait()


def until(check, what, timeout=30):
    end = time.time() + timeout
    while time.time() < end:
        if value := check():
            return value
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for {what}")


@pytest.fixture
def cluster(store):
    c = Cluster(store)
    yield c
    c.close()
