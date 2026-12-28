# StreamForge: design and implementation plan

## 1. The idea in one paragraph

A long stream of records is cut into small **chunks**. Many **map workers** process chunks in parallel and emit
`(key, value)` pairs. Pairs are split by key into **partitions**, and **reduce workers** combine each partition.
Every task lives in Redis until a worker proves it finished. If a worker dies, its task is given to another one.
If a worker is slow, a backup copy is started and the first to finish wins. Each result is counted **exactly once**.

## 2. Architecture

```
 file / generator / live stream
            |
   +--------v---------+   map tasks    +-------------+
   |   COORDINATOR    |--------------->|             |   +--------------+
   | leader election  |                |    REDIS    |<->| MAP workers  |
   | ingestion        |<-- heartbeats -|  Streams    |   +--------------+
   | failure detector |                |  Hashes     |   +--------------+
   | straggler detect |--- requeue --->|  Lua (atomic|<->| REDUCE workers|
   +------------------+    / backup    |  commits)   |   +--------------+
                                       +------^------+
                                              |
                                    API + web dashboard
```

Workers never talk to each other or to the coordinator directly. Redis is the only shared state, so any
worker or coordinator can disappear at any time.

## 3. Life of a record

1. The coordinator reads ~500 lines, stores them as a chunk, and queues a map task (one atomic script, which also
   saves the source offset, so a restarted coordinator continues from the right line).
2. After N chunks, or T seconds, the current **window** (micro-batch) is *sealed*. Mapping does not wait for this.
3. A map worker takes a task, runs `map()` on each line, pre-combines, and splits output with `crc32(key) % R`.
4. `commit_map.lua` atomically: rejects duplicates, stores the output, acknowledges the task, counts it. The
   last map of a sealed window also queues the R reduce tasks. This is the shuffle barrier.
5. A reduce worker reads its partition from every map task and runs `reduce()`.
6. `commit_reduce.lua` atomically: rejects duplicates, merges into the running result, acknowledges, and
   closes the window. The last window completes the job.

## 4. Why atomic commits matter

"Save result" then "acknowledge" as two calls has a gap. A crash between them leaves the result saved but the task
unacknowledged, so it is re-run and **counted twice**. In the other order the result is **lost**.
A Lua script runs in Redis as one indivisible step, so there is no gap.
Tasks may *execute* more than once; their *effect* is applied once.

## 5. Failures and responses

| Failure | Detection | Response |
|---|---|---|
| Worker crashes | heartbeat key expires (3 s) | its pending tasks are requeued |
| Every worker of one kind dies | `up` sees that the process ended | the job waits, `up` starts replacements after 5 s |
| Worker freezes, then returns | same | late commit is rejected as a duplicate |
| Worker is slow (straggler) | task runs > 3x the median time | backup copy, first commit wins |
| `map()`/`reduce()` raises | worker reports it | retried, job fails after 4 attempts |
| Coordinator crashes | leader lease expires (3 s) | standby takes over from the saved offset |
| Redis restarts | connection errors | everyone retries; state reloads from the append-only file |

## 6. Modules and build order

| Step | Module from the proposal | File |
|---|---|---|
| 1 | Atomic acknowledgement | `streamforge/lua/*.lua`, `store.py` |
| 2 | Map and reduce functions | `jobs.py` |
| 3 | Streaming ingestion | `ingest.py` |
| 4 | Worker nodes | `worker.py` |
| 5 | Coordinator, recovery, stragglers | `coordinator.py` |
| 6 | Dashboard and API | `api.py`, `web/` |
| 7 | Command line | `cli.py` |
| 8 | Tests with real crashes | `tests/` |
| 9 | Measurements | `scripts/benchmark.py` |

## 7. Known limits

- Redis is a single point of failure for *availability*. It survives a restart, but work pauses while it is down.
  The IIT Delhi project used RedisRaft for this; replication is the natural extension.
- `map()` and `reduce()` must be deterministic, and results must merge by `sum` or `max`. An average is done as
  sum and count.
- Sources must be replayable (file, seeded generator, Redis stream). A raw socket is not.
- Windows are by arrival order, not by event timestamps.
