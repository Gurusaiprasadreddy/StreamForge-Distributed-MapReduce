"""The coordinator: elects a leader, ingests jobs, recovers lost tasks, backs up slow ones.

It keeps no private state. Everything it decides on is read from Redis, so a standby can take over.
"""
import json
import threading
import time
import uuid

from . import config
from .ingest import ingest
from .store import CONNECTION_ERRORS, GROUP, Store

# Extend the lease only if we still own it.
RENEW = "if redis.call('GET',KEYS[1])==ARGV[1] then return redis.call('PEXPIRE',KEYS[1],ARGV[2]) end return 0"


class Coordinator:
    def __init__(self, url=None):
        self.store = Store(url)
        self.id = f"coord-{uuid.uuid4().hex[:5]}"
        self.lease_until = 0.0
        self.ingesters: dict[str, threading.Thread] = {}
        self.reported: set[str] = set()
        self.last_sample = 0.0
        self.stop = threading.Event()

    def is_leader(self):
        return time.monotonic() < self.lease_until

    def _lease(self):
        was, asked, ms = self.is_leader(), time.monotonic(), int(config.LEASE_S * 1000)
        r = self.store.r
        got = r.eval(RENEW, 1, "sf:leader", self.id, ms) or r.set("sf:leader", self.id, nx=True, px=ms)
        self.lease_until = asked + config.LEASE_S if got else 0.0
        if got and not was:
            self.store.event("info", f"{self.id} is now the leader")

    def run(self):
        print(f"coordinator {self.id} ready", flush=True)
        while not self.stop.wait(0.25):
            try:
                self._lease()
                if self.is_leader():
                    self.step()
            except CONNECTION_ERRORS:
                time.sleep(0.5)

    def step(self):
        self.store.setup()
        self._supervise_jobs()
        workers = self.store.workers()
        self._recover_dead(workers)
        self._back_up_stragglers(workers)
        self._sample(workers)

    # --- jobs ---
    def _supervise_jobs(self):
        for job_id in self.store.job_ids(100):
            if job_id in self.reported:
                continue
            info = self.store.job(job_id)
            if info.get("status") == "running":
                thread = self.ingesters.get(job_id)
                if info["ingest_done"] != "1" and not (thread and thread.is_alive()):
                    thread = threading.Thread(target=self._ingest, args=(job_id,), daemon=True)
                    self.ingesters[job_id] = thread
                    thread.start()
                continue
            self.reported.add(job_id)
            if self.store.r.hsetnx(self.store.jk(job_id), "reported", 1):
                if info.get("status") == "failed":
                    self.store.drop_intermediate(job_id)
                    self.store.event("critical", f"Job {job_id} failed: {info.get('error')}")
                else:
                    seconds = float(info["finished"]) - float(info["created"])
                    self.store.event("good", f"Job {job_id} completed in {seconds:.1f} s")

    def _ingest(self, job_id):
        try:
            ingest(self.store, job_id, self.is_leader)
        except CONNECTION_ERRORS:
            pass                            # restarted by the next step, from the saved offset
        except Exception as e:
            self.store.r.hset(self.store.jk(job_id), mapping={
                "status": "failed", "finished": self.store.now(), "error": f"ingestion: {type(e).__name__}: {e}"})

    # --- fault tolerance ---
    def _recover_dead(self, workers):
        dead = {w["id"] for w in workers if not w["alive"]}
        for w in dead:
            for kind in ("map", "reduce"):
                moved = 0
                for p in self.store.r.xpending_range(self.store.queue(kind), GROUP, "-", "+", 1000, consumername=w):
                    if self.store.requeue(kind, p["message_id"], f"worker {w} died"):
                        moved += 1
                if moved:
                    self.store.event("warning", f"Recovered {moved} {kind} task(s) from {w}")
                if not self.store.alive(w):
                    self.store.r.xgroup_delconsumer(self.store.queue(kind), GROUP, w)
            if self.store.r.srem("sf:workers", w):
                self.store.event("critical", f"Worker {w} is dead (no heartbeat)")
                self.store.r.incr("sf:deaths")
                self.store.r.expire(f"sf:w:{w}", 60)

    def _back_up_stragglers(self, workers):
        idle = [w for w in workers if w["alive"] and not w.get("task")]
        for kind in ("map", "reduce"):
            if not any(w["role"] in (kind, "both") for w in idle):
                continue                    # a backup would only wait in the queue
            queue = self.store.queue(kind)
            for p in self.store.pending(kind):
                running_ms = p["time_since_delivered"]
                if running_ms < config.STRAGGLER_MIN_S * 1000:
                    continue
                entry = self.store.r.xrange(queue, p["message_id"], p["message_id"])
                if not entry:
                    continue
                f = entry[0][1]
                median = self.store.median_ms(f["job"], kind)
                limit = (max(config.STRAGGLER_MIN_S * 1000, config.STRAGGLER_FACTOR * median)
                         if median is not None else config.STRAGGLER_BLIND_S * 1000)
                if running_ms > limit and self.store.backup(kind, p["message_id"]):
                    self.store.event("warning", f"{kind} {f['w']}/{f['n']} is slow on {p['consumer']} "
                                                f"({running_ms / 1000:.1f} s); backup started")

    # --- monitoring ---
    def _sample(self, workers):
        if time.time() - self.last_sample < 1:
            return
        self.last_sample = time.time()
        r = self.store.r
        sample = {"t": self.last_sample, "records": int(r.get("sf:records") or 0),
                  "map": r.xlen("sf:q:map"), "reduce": r.xlen("sf:q:reduce"),
                  "workers": sum(w["alive"] for w in workers)}
        with r.pipeline() as p:
            p.lpush("sf:samples", json.dumps(sample))
            p.ltrim("sf:samples", 0, 299)
            p.execute()
