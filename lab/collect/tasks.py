"""A task is one request to make: a page of a listing, a cursor of an API, or a page to render or screenshot.

Tasks travel through Kafka. Each source has its own partition of the "tasks" topic, so all requests to one
site are handled by one worker, which keeps the per-site politeness (rate limit, backoff) in one place.
"""
import json
from dataclasses import asdict, dataclass, field

from lab import config

SOURCE_PARTITION = {name: i for i, name in enumerate(config.SOURCES)}
PARTITIONS = len(SOURCE_PARTITION)


@dataclass
class Task:
    source: str
    op: str                      # list | api | head | render | shot
    page: int = 1
    after: int | None = None     # cursor for the market API
    item_id: int | None = None   # for screenshots
    expand: bool = False         # page 1 of a full crawl: queue all the other pages
    attempt: int = 0
    reason: str = ""             # why it was sent again (repair, replay)
    meta: dict = field(default_factory=dict)

    def key(self) -> str:
        return f"{self.source}:{self.op}:{self.page}:{self.after}:{self.item_id}"

    def dumps(self) -> bytes:
        return json.dumps(asdict(self), separators=(",", ":")).encode()

    @staticmethod
    def loads(raw: bytes) -> "Task":
        return Task(**json.loads(raw))


class PermanentError(Exception):
    """Retrying will not help (the page layout changed, the item is gone...). The task goes to the dead-letter topic."""

    def __init__(self, kind: str, detail: str = ""):
        super().__init__(f"{kind}: {detail}")
        self.kind = kind


class TransientError(Exception):
    """Worth retrying after a pause (5xx, timeout, truncated page, rate limit, block...)."""

    def __init__(self, kind: str, detail: str = "", wait: float | None = None):
        super().__init__(f"{kind}: {detail}")
        self.kind = kind
        self.wait = wait
