# StreamForge-Distributed-MapReduce

A fault-tolerant distributed streaming MapReduce framework featuring parallel data processing, Redis-based task coordination, atomic acknowledgements, automatic worker failure recovery, straggler detection, speculative execution, and real-time performance monitoring.

The design and the reasoning behind it are in [docs/PLAN.md](docs/PLAN.md).

## Report and slides

- Project report: [PDF](docs/report.pdf), [Word](docs/report.docx)
- Presentation: [PDF](docs/slides.pdf)

## Demo video

[![StreamForge demo: map workers slowed, killed and still finishing the job](docs/demo.jpg)](docs/demo.mp4)

[Watch the demo](docs/demo.mp4). It is a recording of the running system: three workers are broken during a job, and
the result is then checked against a sequential run.

## Run it

Needs Python 3.10+ and Docker Desktop (for Redis).

```powershell
pip install -r requirements.txt
docker compose up -d redis
python -m streamforge up --map 4 --reduce 2
```

Open http://127.0.0.1:8000. The site has two pages:

- **Live cluster**: the pipeline, jobs, results and events, with buttons that break workers on purpose.
- **Algorithms**: runs the real map, shuffle and reduce code on your own text, and simulates failures with and
  without atomic commits.

In a second terminal:

```powershell
python -m streamforge submit wordcount --file data/sample.txt --wait
python -m streamforge verify <job-id>      # compare with a plain sequential run
python -m streamforge worker --role map    # add a worker at any time
```

Live data from another program:

```powershell
python -m streamforge submit weblog --stream clicks
python -m streamforge produce weblog clicks --count 20000 --rate 500
python -m streamforge stop <job-id>
```

Every node in its own container (stop `up` first, both use port 8000):

```powershell
docker compose --profile cluster up --build
```

## Demonstration

1. Start a job on the dashboard: synthetic data, 200,000 records, 10,000 per second.
2. Click **Slow** in the row of a map worker. After about 2 s the event log shows a backup, then the late original being rejected.
3. Click **Kill** on another worker. After 3 s it is declared dead, and any task it held is requeued.
   After 5 s `up` starts a replacement, so a job continues even if every reduce worker is killed.
4. **Freeze** a third one while it is working. It is declared dead, returns, and its late commit is rejected.
5. When the job completes, run `verify`: the result still equals the sequential run.

## Write your own job

Add a map function and an entry in `JOBS` in `streamforge/jobs.py`. The reduce function must be a sum or a maximum.

## Test and measure

```powershell
python -m pytest                    # wipes Redis database 15
node tests/simulator.test.mjs       # needs Node.js
python scripts/benchmark.py         # wipes Redis database 14, takes about 90 s
```

Results on a 16-thread Windows laptop with Redis in Docker, median of 3 runs. Every result matched the sequential run.

| Job | Sequential | 1 map worker | 2 | 4 | 8 |
|---|---|---|---|---|---|
| `factors` (CPU-heavy) | 3.02 s | 4.93 s | 2.65 s | 1.78 s | **1.30 s (2.3x)** |
| `wordcount` (light map) | 1.56 s | 3.19 s | - | 1.80 s | - |

`wordcount` gains nothing on one machine. Its map is so cheap that one coordinator reading and distributing the
input is the bottleneck.

| Fault, 4 map workers, single runs | Seconds |
|---|---|
| None | 1.93 |
| One worker crashes mid-task | 2.90 |
| One worker 8 s slower per task, backups on | 2.70 |
| One worker 8 s slower per task, backups off | 8.67 |

Differences of about half a second between single runs are noise. The speedup also varies with the load on the
laptop: another run on the same day gave 2.6x with 8 workers.

## Security

The dashboard and Redis have no login. They listen on this computer only; do not expose them to a network.
