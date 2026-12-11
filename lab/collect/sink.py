"""Sink: reads pages of items from Kafka and stores each item once in DuckDB (primary key = source + id).

    python -m lab.collect.sink           # metrics on port 9300

Offsets are committed after the database write, so a crash replays pages instead of losing them; the primary key
turns the replays into counted duplicates.

It is also the completeness monitor. Every CHECK_EVERY seconds, for each source whose task queue is empty, it looks
for missing ids between the oldest and newest stored item. Missing ids on a live list are normal (new items push
older ones to the next page while the crawl runs), so it queues those pages again and counts what it found.
"""
import asyncio
import calendar
import json
import logging
import signal
import time

import duckdb
import pyarrow as pa
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.structs import TopicPartition

from lab import config
from lab.collect import metrics
from lab.collect.tasks import SOURCE_PARTITION, Task

log = logging.getLogger("sink")
FLUSH_SECONDS = 1.0
FLUSH_ITEMS = 20_000
CHECK_EVERY = 20
MAX_REPAIR_PAGES = 3000
IDLE_LAG = 10  # tasks waiting: at or under this, a source counts as idle for the completeness check

SCHEMA = """CREATE TABLE IF NOT EXISTS items (
  source VARCHAR, id BIGINT, created_at VARCHAR, fetched_at DOUBLE, stored_at DOUBLE, data VARCHAR,
  PRIMARY KEY (source, id));
CREATE TABLE IF NOT EXISTS repairs (ts DOUBLE, source VARCHAR, missing BIGINT, pages BIGINT);"""


def ts(iso: str) -> float:
    return calendar.timegm(time.strptime(iso, "%Y-%m-%dT%H:%M:%SZ"))


class Sink:
    def __init__(self):
        config.DATA_DIR.mkdir(parents=True, exist_ok=True)
        self.db = duckdb.connect(str(config.DATA_DIR / "items.duckdb"))
        self.db.execute(SCHEMA).fetchall()
        self.started = time.time()
        self.running = True
        self.buffer: dict = {}
        self.batch_dups: dict = {}

    def flush(self) -> None:
        if not self.buffer:
            return
        rows = list(self.buffer.values())
        self.buffer = {}
        now = time.time()
        tbl = pa.table({"source": [r[0] for r in rows], "id": [r[1] for r in rows], "created_at": [r[2] for r in rows],
                        "fetched_at": [r[3] for r in rows], "stored_at": [now] * len(rows), "data": [r[4] for r in rows]})
        self.db.register("batch", tbl)
        new = self.db.execute("""SELECT b.source, b.id, b.created_at FROM batch b ANTI JOIN items i
                                 ON i.source = b.source AND i.id = b.id""").fetchall()
        self.db.execute("INSERT INTO items SELECT * FROM batch ON CONFLICT DO NOTHING").fetchall()
        self.db.unregister("batch")
        per_source: dict = {}
        for s, _, created in new:
            per_source[s] = per_source.get(s, 0) + 1
            c = ts(created)
            if c >= self.started:
                metrics.FRESHNESS.labels(s).observe(max(0.0, now - c))
        for s in set(config.SOURCES) | {r[0] for r in rows}:  # lab sources and real ones (books)
            got = per_source.get(s, 0)
            seen = sum(1 for r in rows if r[0] == s) + self.batch_dups.get(s, 0)
            if got:
                metrics.ITEMS_STORED.labels(s).inc(got)
                metrics.LAST_NEW_ITEM.labels(s).set(now)
            if seen - got:
                metrics.DUPLICATES.labels(s).inc(seen - got)
        self.batch_dups = {}

    def add(self, env: dict):
        s = env["source"]
        for it in env["items"]:
            k = (s, it["id"])
            if k in self.buffer:
                self.batch_dups[s] = self.batch_dups.get(s, 0) + 1
            self.buffer[k] = (s, it["id"], it["created_at"], env["fetched_at"], json.dumps(it, separators=(",", ":")))

    async def idle_sources(self) -> set[str]:
        """Sources with (almost) no task waiting in the fetchers group."""
        tps = [TopicPartition(config.TOPIC_TASKS, p) for p in SOURCE_PARTITION.values()]
        ends = await self.offsets_client.end_offsets(tps)
        committed = await self.admin.list_consumer_group_offsets("fetchers")
        idle = set()
        for s, p in SOURCE_PARTITION.items():
            tp = TopicPartition(config.TOPIC_TASKS, p)
            c = committed.get(tp)
            metrics.QUEUE_LAG.labels(s).set(ends[tp] - (c.offset if c is not None and c.offset >= 0 else 0))
            # "Nearly idle" is enough: repairs are cheap to repeat (deduplication absorbs them), and waiting for an
            # exact 0 failed once: after a broker restart one partition kept a lag of 1 with nothing to consume,
            # and the check never ran again for that source (finding F6).
            if c is not None and c.offset >= 0 and ends[tp] - c.offset <= IDLE_LAG:
                idle.add(s)
        return idle

    async def completeness_check(self):
        idle = await self.idle_sources()
        for s in config.SOURCES:
            lo, hi, n = self.db.execute("SELECT min(id), max(id), count(*) FROM items WHERE source = ?", [s]).fetchall()[0]
            metrics.STORED_TOTAL.labels(s).set(n)
            if n == 0:
                continue
            missing_count = (hi - lo + 1) - n
            if s not in idle:  # while pages are still queued, holes are only work in progress
                continue
            metrics.GAPS.labels(s).set(missing_count)
            if s != "market":
                # Holes between stored ids are found below; a missing TAIL is not a hole. Ask again for the page
                # just after the oldest stored item: if the list grew, the tail task follows the new pages.
                size = config.SOURCES[s]["page_size"]
                await self.producer.send(config.TOPIC_TASKS, Task(s, "list", page=(hi - lo) // size + 1, reason="tail",
                                                                  meta={"tail": True}).dumps(),
                                         partition=SOURCE_PARTITION[s])
            if missing_count == 0:
                continue
            missing = [r[0] for r in self.db.execute(
                "SELECT r.range FROM range(?, ?) r ANTI JOIN (SELECT id FROM items WHERE source = ?) i ON i.id = r.range",
                [lo, hi + 1, s]).fetchall()]
            tasks = []
            if s == "market":  # cursor API: one cursor chain per run of missing ids, stopping at its end
                runs = []
                for m in missing:
                    if runs and runs[-1][1] == m - 1:
                        runs[-1][1] = m
                    else:
                        runs.append([m, m])
                tasks = [Task(s, "api", after=a - 1, reason="repair", meta={"until": b + 1}) for a, b in runs]
            else:
                size = config.SOURCES[s]["page_size"]
                pages = sorted({p for m in missing for p in ((hi - m) // size + 1, (hi - m) // size + 2)})
                tasks = [Task(s, "list", page=p, reason="repair") for p in pages]
            tasks = tasks[:MAX_REPAIR_PAGES]
            for t in tasks:
                await self.producer.send(config.TOPIC_TASKS, t.dumps(), partition=SOURCE_PARTITION[s])
            await self.producer.flush()
            metrics.REPAIRS.labels(s).inc(len(tasks))
            self.db.execute("INSERT INTO repairs VALUES (?, ?, ?, ?)", [time.time(), s, len(missing), len(tasks)]).fetchall()
            log.warning("completeness: %s has %d missing ids, %d pages queued again", s, len(missing), len(tasks))

    async def run(self):
        metrics.serve(9300)
        self.producer = AIOKafkaProducer(bootstrap_servers=config.KAFKA)
        await self.producer.start()
        self.admin = AIOKafkaAdminClient(bootstrap_servers=config.KAFKA)
        await self.admin.start()
        self.offsets_client = AIOKafkaConsumer(bootstrap_servers=config.KAFKA)
        await self.offsets_client.start()
        consumer = AIOKafkaConsumer(config.TOPIC_ITEMS, bootstrap_servers=config.KAFKA, group_id="sink",
                                    enable_auto_commit=False, auto_offset_reset="earliest",
                                    max_partition_fetch_bytes=8 * 1024 * 1024, fetch_max_bytes=64 * 1024 * 1024)
        await consumer.start()
        last_flush = last_check = time.monotonic()
        try:
            while self.running and not config.stop_requested():
                batch = await consumer.getmany(timeout_ms=200, max_records=2000)
                for msgs in batch.values():
                    for m in msgs:
                        self.add(json.loads(m.value))
                if len(self.buffer) >= FLUSH_ITEMS or time.monotonic() - last_flush >= FLUSH_SECONDS:
                    self.flush()
                    await consumer.commit()
                    last_flush = time.monotonic()
                if time.monotonic() - last_check >= CHECK_EVERY:
                    last_check = time.monotonic()
                    try:
                        await self.completeness_check()
                    except Exception:
                        log.exception("completeness check failed")
        finally:
            self.flush()
            await consumer.commit()
            await consumer.stop()
            await self.offsets_client.stop()
            await self.admin.close()
            await self.producer.stop()
            self.db.close()


def main():
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    s = Sink()
    try:
        signal.signal(signal.SIGTERM, lambda *_: setattr(s, "running", False))
    except ValueError:
        pass
    asyncio.run(s.run())


if __name__ == "__main__":
    main()
