"""Everything that touches Redis. Other modules never build keys themselves.

Keys (prefix "sf"):
  sf:q:map, sf:q:reduce      task queues (Redis Streams, consumer group "workers")
  sf:j:<job>                 job hash: status, source offset, counters
  sf:j:<job>:chunk:<w>:<n>   input lines of map task n in window w
  sf:j:<job>:mo:<w>:<r>      map output for partition r, one field per map task
  sf:j:<job>:win:<w>         window hash: how many tasks are expected and done
  sf:j:<job>:res:<r>         running result of partition r
  sf:hb:<worker>             heartbeat, disappears when the worker goes silent
"""
import json
import time
import uuid
import zlib
from dataclasses import dataclass
from pathlib import Path

import redis

from . import config

GROUP = "workers"
LUA = Path(__file__).parent / "lua"
CONNECTION_ERRORS = (redis.ConnectionError, redis.TimeoutError, redis.BusyLoadingError, ConnectionError)


@dataclass
class Task:
    entry_id: str
    job: str
    kind: str      # "map" or "reduce"
    w: int         # window
    n: int         # map task number, or reduce partition
    records: int
    attempt: int
    spec: str      # "1" for a backup copy

    @property
    def label(self):
        return f"{self.kind} {self.w}/{self.n}"


def partition_of(key: str, parts: int) -> int:
    # Not hash(): Python randomises it per process, so workers would disagree.
    return zlib.crc32(key.encode()) % parts


class Store:
    def __init__(self, url: str | None = None):
        self.r = redis.Redis.from_url(
            url or config.REDIS_URL, decode_responses=True, protocol=2,
            socket_timeout=10, socket_connect_timeout=3,
        )
        common = (LUA / "common.lua").read_text()
        self.lua = {
            name: self.r.register_script(common + (LUA / f"{name}.lua").read_text())
            for name in ("add_chunk", "seal", "commit_map", "commit_reduce", "requeue", "backup")
        }

    def setup(self):
        for kind in ("map", "reduce"):
            try:
                self.r.xgroup_create(self.queue(kind), GROUP, id="0", mkstream=True)
            except redis.ResponseError as e:
                if "BUSYGROUP" not in str(e):
                    raise

    # --- keys ---
    @staticmethod
    def queue(kind):
        return f"sf:q:{kind}"

    @staticmethod
    def jk(job_id):
        return f"sf:j:{job_id}"

    def now(self) -> float:
        """Redis time, as the Lua scripts use: the clock of this computer may differ from it."""
        seconds, micros = self.r.time()
        return seconds + micros / 1e6

    # --- jobs ---
    def submit(self, job: str, source: dict, partitions=4, chunk_lines=500, window_chunks=20, window_s=2.0) -> str:
        job_id = f"{job}-{uuid.uuid4().hex[:6]}"
        with self.r.pipeline() as p:
            p.hset(self.jk(job_id), mapping={
                "job": job, "source": json.dumps(source), "status": "running", "created": self.now(),
                "partitions": partitions, "chunk_lines": chunk_lines, "window_chunks": window_chunks,
                "window_s": window_s, "offset": "0", "window": 0, "windows_done": 0, "ingest_done": 0,
            })
            p.lpush("sf:jobs", job_id)
            p.execute()
        self.event("info", f"Job {job_id} submitted")
        return job_id

    def job(self, job_id) -> dict:
        return self.r.hgetall(self.jk(job_id))

    def job_ids(self, limit=20) -> list[str]:
        return self.r.lrange("sf:jobs", 0, limit - 1)

    def stop_ingest(self, job_id):
        self.r.hset(self.jk(job_id), "stop", 1)

    def results(self, job_id) -> dict[str, float]:
        parts = int(self.r.hget(self.jk(job_id), "partitions") or 0)
        with self.r.pipeline(transaction=False) as p:
            for i in range(parts):
                p.hgetall(f"{self.jk(job_id)}:res:{i}")
            return {k: float(v) for d in p.execute() for k, v in d.items()}

    def drop_intermediate(self, job_id):
        """Free chunks and map output left by a failed job."""
        for pattern in ("chunk", "mo", "win"):
            for key in self.r.scan_iter(f"{self.jk(job_id)}:{pattern}:*", count=500):
                self.r.unlink(key)

    # --- ingestion ---
    def add_chunk(self, job_id, old_offset, new_offset, lines) -> int:
        return self.lua["add_chunk"](
            keys=[self.jk(job_id), self.queue("map")],
            args=[self.jk(job_id), job_id, old_offset, new_offset, len(lines), json.dumps(lines)])

    def seal(self, job_id, offset, last=False) -> int:
        return self.lua["seal"](keys=[self.jk(job_id), self.queue("reduce")],
                                args=[self.jk(job_id), job_id, offset, int(last)])

    # --- tasks ---
    def next_task(self, kind, worker, block_ms=None) -> Task | None:
        reply = self.r.xreadgroup(GROUP, worker, {self.queue(kind): ">"}, count=1, block=block_ms)
        if not reply:
            return None
        entry_id, f = reply[0][1][0]
        return Task(entry_id, f["job"], f["kind"], int(f["w"]), int(f["n"]), int(f["records"]), int(f["attempt"]),
                    f["spec"])

    def load_chunk(self, t: Task) -> list[str] | None:
        """None means another copy of this task has already committed."""
        raw = self.r.get(f"{self.jk(t.job)}:chunk:{t.w}:{t.n}")
        return None if raw is None else json.loads(raw)

    def load_partition(self, t: Task) -> list[dict] | None:
        # Read first, check second: a commit in between is then always noticed.
        raw = self.r.hvals(f"{self.jk(t.job)}:mo:{t.w}:{t.n}")
        win = f"{self.jk(t.job)}:win:{t.w}"
        if self.r.hget(win, "status") != "reducing" or self.r.sismember(f"{win}:done", f"reduce:{t.n}"):
            return None
        return [json.loads(x) for x in raw]

    def discard(self, t: Task):
        with self.r.pipeline() as p:
            p.xack(self.queue(t.kind), GROUP, t.entry_id)
            p.xdel(self.queue(t.kind), t.entry_id)
            p.execute()

    def commit_map(self, t: Task, output: dict[str, float], parts: int, ms: float) -> bool:
        split = [{} for _ in range(parts)]
        for k, v in output.items():
            split[partition_of(k, parts)][k] = v
        args = [self.jk(t.job), t.job, t.entry_id, t.w, t.n, ms, t.spec, t.records]
        for i, d in enumerate(split):
            if d:
                args += [i, json.dumps(d)]
        keys = [self.jk(t.job), self.queue("map"), self.queue("reduce"), "sf:records"]
        return bool(self.lua["commit_map"](keys=keys, args=args))

    def commit_reduce(self, t: Task, output: dict[str, float], merge: str, ms: float) -> bool:
        args = [self.jk(t.job), t.job, t.entry_id, t.w, t.n, ms, t.spec, merge]
        for k, v in output.items():
            args += [k, repr(v)]
        return bool(self.lua["commit_reduce"](keys=[self.jk(t.job), self.queue("reduce")], args=args))

    def requeue(self, kind, entry_id, reason) -> int:
        return self.lua["requeue"](keys=[self.queue(kind)], args=["sf", entry_id, config.MAX_ATTEMPTS, reason[:300]])

    def backup(self, kind, entry_id) -> int:
        return self.lua["backup"](keys=[self.queue(kind)], args=["sf", entry_id])

    def pending(self, kind) -> list[dict]:
        """Tasks handed to a worker but not acknowledged yet."""
        return self.r.xpending_range(self.queue(kind), GROUP, "-", "+", 1000)

    def median_ms(self, job_id, kind) -> float | None:
        ms = sorted(map(float, self.r.lrange(f"{self.jk(job_id)}:ms:{kind}", 0, -1)))
        return ms[len(ms) // 2] if len(ms) >= 3 else None

    # --- workers ---
    def heartbeat(self, worker, info: dict):
        with self.r.pipeline() as p:
            p.set(f"sf:hb:{worker}", 1, px=int(config.WORKER_TTL_S * 1000))
            p.hset(f"sf:w:{worker}", mapping=info)
            p.persist(f"sf:w:{worker}")
            p.sadd("sf:workers", worker)
            p.execute()

    def alive(self, worker) -> bool:
        return bool(self.r.exists(f"sf:hb:{worker}"))

    def workers(self) -> list[dict]:
        ids = sorted(self.r.smembers("sf:workers"))
        with self.r.pipeline(transaction=False) as p:
            for i in ids:
                p.hgetall(f"sf:w:{i}")
                p.exists(f"sf:hb:{i}")
            out = p.execute()
        return [{**out[2 * n], "id": i, "alive": bool(out[2 * n + 1])} for n, i in enumerate(ids)]

    # --- fault injection for demos and tests: "crash", "freeze:<s>", "slow:<s>", "normal" ---
    def inject(self, worker, command):
        self.r.set(f"sf:chaos:{worker}", command, ex=30)

    def take_injection(self, worker) -> str | None:
        return self.r.getdel(f"sf:chaos:{worker}")

    # --- events and samples for the dashboard ---
    def event(self, level, text):
        with self.r.pipeline() as p:
            p.lpush("sf:events", json.dumps({"t": time.time(), "level": level, "text": text}))
            p.ltrim("sf:events", 0, 199)
            p.execute()

    def events(self, n=40):
        return [json.loads(e) for e in self.r.lrange("sf:events", 0, n - 1)]
