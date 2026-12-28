"""A worker node: take a task, compute, commit atomically, repeat."""
import os
import socket
import threading
import time
import uuid

import redis

from . import config
from .jobs import JOBS, run_map, run_reduce
from .store import CONNECTION_ERRORS, Store, Task


class Worker:
    def __init__(self, role="both", url=None, name=None):
        self.store = Store(url)
        self.role = role
        self.id = f"{name or role}-{uuid.uuid4().hex[:5]}"   # new id per start: a restart is a new worker
        self.kinds = {"map": ["map"], "reduce": ["reduce"], "both": ["reduce", "map"]}[role]
        self.task = ""
        self.done = 0
        self.slow_s = 0.0
        self.frozen_until = 0.0
        self.stop = threading.Event()

    # --- heartbeat thread: proves the process is alive even during a long task ---
    def _beat(self):
        self.store.heartbeat(self.id, {
            "role": self.role, "host": socket.gethostname(), "pid": os.getpid(),
            "task": self.task, "done": self.done, "slow": self.slow_s,
        })

    def _heartbeat_loop(self):
        while not self.stop.wait(config.HEARTBEAT_S):
            try:
                if time.time() < self.frozen_until:
                    continue
                self._beat()
                self._obey(self.store.take_injection(self.id))
            except CONNECTION_ERRORS:
                pass

    def _obey(self, command):
        if not command:
            return
        verb, _, arg = command.partition(":")
        if verb == "crash":
            os._exit(1)                      # like kill -9: no cleanup, no goodbye
        elif verb == "freeze":
            self.frozen_until = time.time() + float(arg)
        elif verb == "slow":
            self.slow_s = float(arg)
        elif verb == "normal":
            self.slow_s = 0.0

    # --- main loop ---
    def run(self):
        self._retry(self.store.setup)
        self._retry(self._beat)              # register before taking work, or we would look dead
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()
        print(f"worker {self.id} ready", flush=True)
        while not self.stop.is_set():
            try:
                task = self._next()
            except CONNECTION_ERRORS:
                time.sleep(0.5)
                continue
            except redis.ResponseError as e:
                if "NOGROUP" not in str(e):
                    raise
                self._retry(self.store.setup)   # Redis was wiped
                continue
            if task:
                self.task = task.label
                self._execute(task)
                self.task = ""

    def _next(self) -> Task | None:
        for kind in self.kinds[:-1]:
            if task := self.store.next_task(kind, self.id):
                return task
        return self.store.next_task(self.kinds[-1], self.id, block_ms=200 if self.role == "both" else 1000)

    def _execute(self, t: Task):
        s = self.store
        start = time.perf_counter()
        info = self._retry(lambda: s.job(t.job))
        load = s.load_chunk if t.kind == "map" else s.load_partition
        data = self._retry(lambda: load(t)) if info.get("status") == "running" else None
        if data is None:
            self._retry(lambda: s.discard(t))
            return
        try:
            job = JOBS[info["job"]]
            output = (run_map if t.kind == "map" else run_reduce)(job, data)
        except Exception as e:  # user code: anything can happen
            reason = f"{type(e).__name__}: {e}"
            self._retry(lambda: s.requeue(t.kind, t.entry_id, reason))
            self._retry(lambda: s.event("warning", f"{t.label} of {t.job} raised {reason} on {self.id}"))
            time.sleep(0.2)
            return
        self._pause()
        ms = round((time.perf_counter() - start) * 1000, 1)
        # Retrying a commit is safe: if the first try got through, the second is a no-op.
        if t.kind == "map":
            won = self._retry(lambda: s.commit_map(t, output, int(info["partitions"]), ms))
        else:
            won = self._retry(lambda: s.commit_reduce(t, output, job.merge, ms))
        if won:
            self.done += 1
        else:
            self._retry(lambda: s.event("info", f"{t.label} from {self.id} rejected: already committed"))

    def _pause(self):
        """Injected delays. A crash or freeze ordered during the delay still takes effect."""
        end = time.time() + self.slow_s
        while time.time() < max(end, self.frozen_until):
            time.sleep(0.05)

    def _retry(self, fn):
        while True:
            try:
                return fn()
            except CONNECTION_ERRORS:
                time.sleep(0.5)
