"""One place for every setting. Each value can be overridden with an environment variable LAB_<NAME>."""
import json
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RUN_DIR = Path(os.environ.get("LAB_RUN_DIR", ROOT / "run"))
DATA_DIR = Path(os.environ.get("LAB_DATA_DIR", ROOT / "data"))

KAFKA = os.environ.get("LAB_KAFKA", "127.0.0.1:19092")
TOPIC_TASKS = "tasks"
TOPIC_BROWSER = "browser"
TOPIC_ITEMS = "items"
TOPIC_DLQ = "tasks.dlq"
TOPIC_PACE = "pace"  # compacted: the latest learned pace per source, shared by the workers
SEED = int(os.environ.get("LAB_SEED", "7"))

# Size of the simulated web. LAB_SCALE multiplies every catalogue (0.01 for quick tests).
SCALE = float(os.environ.get("LAB_SCALE", "1"))

# The six sources. "kind" decides how the collector reads them.
#   html          plain HTML pages, newest first
#   api           JSON API with an API key and a hard rate limit (429 + Retry-After)
#   html_login    HTML behind a login form (CSRF token, session that expires)
#   js            the page is an empty shell filled by JavaScript; its data comes from an internal API
#   html_guarded  an anti-bot guard: too many requests per second and it serves a challenge page for a while
#   screenshot    article pages whose product is a screenshot
SOURCES = {
    "shop":     {"port": 8101, "kind": "html",         "page_size": 50,  "base_items": 300_000, "new_per_min": 120, "server_rps": 400},
    "market":   {"port": 8102, "kind": "api",          "page_size": 200, "base_items": 600_000, "new_per_min": 600, "server_rps": 60},
    "forum":    {"port": 8103, "kind": "html_login",   "page_size": 25,  "base_items": 60_000,  "new_per_min": 30,  "server_rps": 200},
    "listings": {"port": 8104, "kind": "js",           "page_size": 40,  "base_items": 100_000, "new_per_min": 60,  "server_rps": 200},
    "jobs":     {"port": 8105, "kind": "html_guarded", "page_size": 20,  "base_items": 40_000,  "new_per_min": 20,  "server_rps": 25},
    "news":     {"port": 8106, "kind": "screenshot",   "page_size": 30,  "base_items": 3_000,   "new_per_min": 6,   "server_rps": 100},
}

# Faults the simulator injects on every source (share of requests).
FAULTS = {
    "error_5xx": float(os.environ.get("LAB_FAULT_5XX", "0.02")),
    "slow": float(os.environ.get("LAB_FAULT_SLOW", "0.01")),           # answers after 2 to 5 s
    "truncated": float(os.environ.get("LAB_FAULT_TRUNCATED", "0.005")),  # HTML cut in the middle
}
SLOW_SECONDS = (2.0, 5.0)

FORUM_USER = "collector"
FORUM_PASSWORD = "local-test-only"          # a test account of the local simulator, nothing else
FORUM_SESSION_SECONDS = int(os.environ.get("LAB_FORUM_SESSION_SECONDS", "90"))
MARKET_API_KEY = "local-test-key"           # idem
JOBS_BLOCK_SECONDS = int(os.environ.get("LAB_JOBS_BLOCK_SECONDS", "20"))
MARKET_OUTAGE_EVERY = int(os.environ.get("LAB_MARKET_OUTAGE_EVERY", "300"))  # a 20 s 503 window every N seconds
MARKET_OUTAGE_SECONDS = 20


def items_at_start(source: str) -> int:
    return max(1, int(SOURCES[source]["base_items"] * SCALE))


def url(source: str) -> str:
    return f"http://127.0.0.1:{SOURCES[source]['port']}"


def sim_state() -> dict:
    """Written by the simulator when it starts: start time and planned events. The collector never reads it;
    only the evaluator does, to know the truth."""
    return json.loads((RUN_DIR / "sim.json").read_text())


def stop_requested() -> bool:
    """Processes stop cleanly when run/stop exists (Windows has no gentle SIGTERM for child processes)."""
    return (RUN_DIR / "stop").exists()
