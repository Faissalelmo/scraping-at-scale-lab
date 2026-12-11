"""Prometheus metrics. Each process serves its own /metrics port; Prometheus adds them up."""
from prometheus_client import Counter, Gauge, Histogram, start_http_server

REQUESTS = Counter("lab_requests_total", "Requests by result (ok, http_5xx, timeout, rate_limited, blocked, ...)",
                   ["source", "outcome"])
LATENCY = Histogram("lab_request_seconds", "Response time", ["source"],
                    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10))
PAGES = Counter("lab_pages_total", "Tasks finished, by result (done, dead_letter)", ["source", "result"])
ITEMS_EXTRACTED = Counter("lab_items_extracted_total", "Items read from pages (before deduplication)", ["source"])
LAYOUT = Counter("lab_layout_total", "Pages read, by the layout that matched", ["source", "layout"])
DEAD_LETTER = Counter("lab_dead_letter_total", "Tasks sent to the dead-letter topic, by reason", ["source", "reason"])
LOGINS = Counter("lab_logins_total", "Logins", ["source"])
SESSION_EXPIRED = Counter("lab_session_expired_total", "Requests that found the session expired", ["source"])
RATE = Gauge("lab_pace_rps", "Current pace chosen by the limiter (requests/s)", ["source"])
CEILING = Gauge("lab_pace_ceiling_rps", "Ceiling learned after blocks (requests/s)", ["source"])
KAFKA_ERRORS = Counter("lab_kafka_write_errors_total", "Writes to Kafka that failed and were retried")
IN_FLIGHT = Gauge("lab_tasks_in_flight", "Tasks being worked on", ["source"])

# sink
ITEMS_STORED = Counter("lab_items_stored_total", "New items written to the store", ["source"])
DUPLICATES = Counter("lab_items_duplicate_total", "Items received again and ignored (deduplication)", ["source"])
LAST_NEW_ITEM = Gauge("lab_last_new_item_timestamp", "When the newest item of a source was stored (unix time)", ["source"])
FRESHNESS = Histogram("lab_freshness_seconds", "Delay between an item's publication and its storage (items "
                      "published after the start)", ["source"], buckets=(5, 10, 20, 30, 60, 120, 300, 600, 1800))
GAPS = Gauge("lab_gaps", "Missing ids found by the completeness check", ["source"])
REPAIRS = Counter("lab_repair_tasks_total", "Pages queued again by the completeness check", ["source"])
QUEUE_LAG = Gauge("lab_queue_lag", "Tasks waiting in the queue (end offset - committed offset)", ["source"])
STORED_TOTAL = Gauge("lab_items_in_store", "Items in the store", ["source"])

# browser
SHOTS = Counter("lab_screenshots_total", "Screenshots by result (ok, blank, failed, duplicate)", ["result"])
RENDERS = Counter("lab_renders_total", "Pages rendered in the browser, by result", ["source", "result"])


def serve(port: int):
    start_http_server(port, addr="127.0.0.1")
