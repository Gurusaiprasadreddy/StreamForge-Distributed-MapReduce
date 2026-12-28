"""Settings, each overridable with an environment variable."""
import os
from pathlib import Path

REDIS_URL = os.getenv("SF_REDIS", "redis://127.0.0.1:6379/0")
DATA_DIR = Path(os.getenv("SF_DATA", Path(__file__).resolve().parent.parent / "data")).resolve()

HEARTBEAT_S = float(os.getenv("SF_HEARTBEAT", "0.5"))     # how often a worker says "alive"
WORKER_TTL_S = float(os.getenv("SF_WORKER_TTL", "3"))     # silence that counts as dead
RESTART_S = float(os.getenv("SF_RESTART", "5"))            # "up" replaces a dead node after this long
LEASE_S = float(os.getenv("SF_LEASE", "3"))               # coordinator leader lease
MAX_ATTEMPTS = int(os.getenv("SF_MAX_ATTEMPTS", "4"))
STRAGGLER_FACTOR = float(os.getenv("SF_STRAGGLER_FACTOR", "3"))   # x median task time
STRAGGLER_MIN_S = float(os.getenv("SF_STRAGGLER_MIN", "2"))       # never back up faster tasks
STRAGGLER_BLIND_S = float(os.getenv("SF_STRAGGLER_BLIND", "10"))  # used before a median exists
MAX_BACKLOG = int(os.getenv("SF_MAX_BACKLOG", "200"))     # queued map tasks before ingestion waits
