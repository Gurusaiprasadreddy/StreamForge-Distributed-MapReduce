"""The user's side of the framework: map and reduce functions.

A job is three things:
  map(line)            -> yields (key, number) pairs
  reduce(key, values)  -> one number
  merge                -> how results of different windows combine: "sum" or "max"

reduce() must match merge (adding for "sum", largest for "max"), because it is also used as the
combiner on map workers. Both functions must be deterministic: a task may run more than once.
"""
import re
from collections import defaultdict
from dataclasses import dataclass
from typing import Callable, Iterable

WORD = re.compile(r"[a-z0-9']+")


@dataclass(frozen=True)
class Job:
    name: str
    description: str
    map: Callable[[str], Iterable[tuple[str, float]]]
    reduce: Callable[[str, list], float]
    merge: str
    grouped: bool = False   # keys look like "<group> <name>"; show each group separately


def _sum(_key, values):
    return sum(values)


def _max(_key, values):
    return max(values)


def wordcount(line):
    for word in WORD.findall(line.lower()):
        yield word, 1


def wordlength(line):
    for word in WORD.findall(line.lower()):
        yield f"{len(word)} letters", 1


def longest(line):
    """Length of the longest word for each first letter."""
    for word in WORD.findall(line.lower()):
        yield word[0], len(word)


def weblog(line):
    """'<ip> <method> <path> <status> <bytes>' -> requests per status and path, bytes per path."""
    parts = line.split()
    if len(parts) != 5 or not parts[4].isdigit():
        yield "malformed lines", 1
        return
    _ip, _method, path, status, size = parts
    yield f"status {status}", 1
    yield f"hits {path}", 1
    yield f"bytes {path}", int(size)


def maxtemp(line):
    """'<city>,<temperature>' -> highest temperature per city."""
    city, _, temp = line.partition(",")
    try:
        yield city.strip(), float(temp)
    except ValueError:
        return


def factors(line):
    """Smallest prime factor by trial division: little data, a lot of CPU."""
    if not line.isdigit() or (n := int(line)) < 2:
        return
    d = 2
    while d * d <= n:
        if n % d == 0:
            yield f"divisible by {d}" if d < 100 else "divisible by 100 or more", 1
            return
        d += 1
    yield "prime", 1


JOBS = {
    j.name: j
    for j in (
        Job("wordcount", "Count each word", wordcount, _sum, "sum"),
        Job("wordlength", "Count words by length", wordlength, _sum, "sum"),
        Job("longest", "Longest word per first letter", longest, _max, "max"),
        Job("weblog", "Requests and bytes from access logs", weblog, _sum, "sum", grouped=True),
        Job("maxtemp", "Highest temperature per city", maxtemp, _max, "max"),
        Job("factors", "Smallest prime factor (CPU-heavy)", factors, _sum, "sum"),
    )
}


def run_map(job: Job, lines: list[str]) -> dict[str, float]:
    """Map every line, then combine locally so far less data crosses the network."""
    groups = defaultdict(list)
    for line in lines:
        for key, value in job.map(line):
            groups[key].append(value)
    return {k: job.reduce(k, v) for k, v in groups.items()}


def run_reduce(job: Job, outputs: Iterable[dict[str, float]]) -> dict[str, float]:
    groups = defaultdict(list)
    for output in outputs:
        for key, value in output.items():
            groups[key].append(value)
    return {k: job.reduce(k, v) for k, v in groups.items()}


def trace(job: Job, lines: list[str], lines_per_task: int, parts: int, partition_of) -> dict:
    """Run a small job in one process and keep every intermediate step, for the Algorithms page."""
    tasks = []
    for i in range(0, len(lines), lines_per_task):
        chunk = lines[i:i + lines_per_task]
        emitted = sum(1 for line in chunk for _ in job.map(line))
        tasks.append({"lines": chunk, "emitted": emitted, "output": run_map(job, chunk)})
    keys = {k for t in tasks for k in t["output"]}
    where = {k: partition_of(k, parts) for k in keys}
    reducers = []
    for p in range(parts):
        inputs = [{k: v for k, v in t["output"].items() if where[k] == p} for t in tasks]
        result = run_reduce(job, inputs)
        reducers.append([{"key": k, "values": [d[k] for d in inputs if k in d], "result": result[k]}
                         for k in sorted(result)])
    return {"tasks": tasks, "partition": where, "reducers": reducers, "merge": job.merge}
