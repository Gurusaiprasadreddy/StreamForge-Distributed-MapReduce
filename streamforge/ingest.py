"""Streaming ingestion: turn a source into chunks and windows.

A source yields (record, offset_after_record), or None when it is idle. Offsets are strings that let a
new coordinator resume exactly where the last committed chunk ended.
"""
import json
import random
import time

from . import config
from .store import Store

PATHS = ["/", "/login", "/products", "/cart", "/checkout", "/api/orders", "/api/users", "/search"]
CITIES = ["Chennai", "Coimbatore", "Delhi", "Mumbai", "Kolkata", "Bengaluru", "Hyderabad", "Pune"]
WORDS = ("data stream worker map reduce key value cluster node task fault retry commit window partition "
         "coordinator redis queue shuffle result the a of and to in is for").split()


def make_record(job: str, seed: int, i: int) -> str:
    """Record i of a synthetic stream. Same inputs give the same record, so it can be replayed."""
    rnd = random.Random(f"{seed}:{i}")
    if job == "weblog":
        status = rnd.choices([200, 304, 404, 500], [85, 7, 6, 2])[0]
        return f"10.0.{rnd.randrange(256)}.{rnd.randrange(256)} GET {rnd.choice(PATHS)} {status} {rnd.randrange(200, 9000)}"
    if job == "maxtemp":
        return f"{rnd.choice(CITIES)},{rnd.uniform(12, 46):.1f}"
    if job == "factors":
        return str(rnd.randrange(10**9, 10**10))
    return " ".join(rnd.choices(WORDS, k=10))


def file_source(path, offset):
    with open(path, "rb") as f:
        position = int(offset)
        f.seek(position)
        for line in f:
            position += len(line)           # much cheaper than f.tell() for every line
            yield line.decode("utf-8", "replace").rstrip("\r\n"), str(position)


def generator_source(job, seed, count, rate, offset):
    start, first = time.monotonic(), int(offset)
    i = first
    while count == 0 or i < count:          # count 0 = endless
        if rate and (i - first) / rate > time.monotonic() - start:
            yield None
            continue
        yield make_record(job, seed, i), str(i + 1)
        i += 1


def redis_source(store: Store, name, offset):
    """Live records pushed by other programs with XADD sf:in:<name> * line '<record>'."""
    while True:
        for entry_id, fields in store.r.xrange(f"sf:in:{name}", f"({offset}" if offset != "0" else "-", "+", 1000):
            offset = entry_id
            yield fields.get("line", ""), entry_id
        yield None


def open_source(store, info):
    src, offset = json.loads(info["source"]), info["offset"]
    if src["type"] == "file":
        path = (config.DATA_DIR / src["path"]).resolve()
        if not path.is_relative_to(config.DATA_DIR):
            raise ValueError("file is outside the data folder")
        return file_source(path, offset)
    if src["type"] == "generator":
        return generator_source(info["job"], src.get("seed", 1), src.get("count", 0), src.get("rate", 0), offset)
    if src["type"] == "redis":
        return redis_source(store, src["name"], offset)
    raise ValueError(f"unknown source type {src['type']}")


def ingest(store: Store, job_id: str, still_leader) -> None:
    """Feed one job until its source ends, it is stopped, or we lose leadership."""
    info = store.job(job_id)
    chunk_lines, window_chunks = int(info["chunk_lines"]), int(info["window_chunks"])
    window_s = float(info["window_s"])
    offset = info["offset"]                 # end of the last committed chunk
    chunk, chunk_end = [], offset
    chunks_in_window, opened, checked = 0, time.monotonic(), 0.0

    def flush():
        nonlocal chunk, offset, chunks_in_window
        if chunk:
            if store.add_chunk(job_id, offset, chunk_end, chunk) < 0:
                return False                # job ended, or another coordinator took over
            chunk, offset = [], chunk_end
            chunks_in_window += 1
        return True

    for item in open_source(store, info):
        if item:
            chunk.append(item[0])
            chunk_end = item[1]
        now = time.monotonic()
        if item is None or now - checked > 0.25:
            checked = now
            if not still_leader():
                return
            stop, status = store.r.hmget(store.jk(job_id), "stop", "status")
            if status != "running":
                return
            if stop:
                break
            if item is None:
                time.sleep(0.02)
        window_over = now - opened >= window_s
        if len(chunk) >= chunk_lines or (chunk and window_over):
            if not flush():
                return
            while store.r.xlen(store.queue("map")) > config.MAX_BACKLOG:   # backpressure
                if not still_leader():
                    return
                time.sleep(0.05)
        if chunks_in_window >= window_chunks or window_over:
            # Also when we added nothing: a previous leader may have left a part-filled window.
            if not store.seal(job_id, offset):
                return
            chunks_in_window, opened = 0, time.monotonic()
    if flush():
        store.seal(job_id, offset, last=True)
