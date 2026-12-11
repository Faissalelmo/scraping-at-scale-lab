"""HTTP worker: takes tasks from Kafka, fetches, extracts, sends items and follow-up tasks back to Kafka.

    python -m lab.collect.worker 1        # worker number 1, metrics on port 9201

Start several: Kafka shares the sources' partitions between them, and moves a partition to another worker when
one dies. A task's offset is committed only after its items and follow-up tasks are safely in Kafka (see
offsets.py), so a crash repeats work but never loses it.
"""
import asyncio
import json
import logging
import signal
import sys
import time
from collections import defaultdict

import aiohttp
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.abc import ConsumerRebalanceListener
from aiokafka.structs import OffsetAndMetadata, TopicPartition

from lab import config
from lab.collect import metrics
from lab.collect.fetch import HEADERS, TIMEOUT, SourceClient
from lab.collect.offsets import OffsetTracker
from lab.collect.tasks import SOURCE_PARTITION, PermanentError, Task

log = logging.getLogger("worker")
SOURCE_OF = {p: s for s, p in SOURCE_PARTITION.items()}
CAP = {"shop": 400, "market": 50, "forum": 200, "listings": 200, "jobs": 60, "news": 100}  # tasks in progress


async def read_pace() -> dict:
    """Latest learned pace per source, from the compacted "pace" topic (one small record per source)."""
    c = AIOKafkaConsumer(bootstrap_servers=config.KAFKA, enable_auto_commit=False)
    await c.start()
    out = {}
    try:
        tps = [TopicPartition(config.TOPIC_PACE, p) for p in (c.partitions_for_topic(config.TOPIC_PACE) or {0})]
        c.assign(tps)
        await c.seek_to_beginning(*tps)
        ends = await c.end_offsets(tps)
        async def behind():  # (an await inside any(...) would make an async generator, which any() cannot read)
            for tp in tps:
                if await c.position(tp) < ends[tp]:
                    return True
            return False
        while await behind():
            for msgs in (await c.getmany(timeout_ms=1000)).values():
                for m in msgs:
                    out[m.key.decode()] = json.loads(m.value)
    finally:
        await c.stop()
    return out


class Worker:
    def __init__(self, wid: int):
        self.wid = wid
        self.tracker = OffsetTracker()
        self.in_flight = defaultdict(int)
        self.paused = set()
        self.running = True
        self.shared_pace = {}  # source -> what this worker last published to the pace topic
        self.blocks_shared = {}

    async def send_tasks(self, tasks: list[Task]):
        futs = []
        for t in tasks:
            topic = config.TOPIC_BROWSER if t.op in ("render", "shot") else config.TOPIC_TASKS
            part = None if topic == config.TOPIC_BROWSER else SOURCE_PARTITION[t.source]
            futs.append(await self.producer.send(topic, t.dumps(), partition=part))
        if futs:
            await asyncio.gather(*futs)

    async def dead_letter(self, task: Task, kind: str, detail: str):
        task.reason = kind
        task.meta = {"error": detail[:300], "at": time.time()}
        await self.producer.send_and_wait(config.TOPIC_DLQ, task.dumps())
        metrics.DEAD_LETTER.labels(task.source, kind).inc()
        metrics.PAGES.labels(task.source, "dead_letter").inc()

    async def publish(self, task: Task, res):
        if res.items:
            env = {"source": task.source, "fetched_at": time.time(), "task": task.key(), "items": res.items}
            await self.producer.send_and_wait(config.TOPIC_ITEMS, json.dumps(env, separators=(",", ":")).encode(),
                                              partition=SOURCE_PARTITION[task.source])
        follow = list(res.follow)
        if task.source == "news":  # every story found gets a screenshot task (the browser skips ones it has)
            follow += [Task("news", "shot", item_id=it["id"]) for it in res.items]
        await self.send_tasks(follow)

    async def handle(self, tp, offset: int, task: Task):
        """Fetch, then write the result to Kafka. The task counts as done only once its result is in Kafka: if
        Kafka is down, the worker waits and tries again (finding F6: marking it done anyway lost 154 items)."""
        try:
            res, failure = await self.clients[task.source].run(task), None
        except PermanentError as e:
            res, failure = None, (e.kind, str(e))
        except Exception as e:  # a bug must not stop the worker; the task is kept for analysis
            log.exception("task %s crashed", task.key())
            res, failure = None, ("crash", f"{type(e).__name__}: {e}")
        delay = 0.5
        try:
            while True:
                try:
                    if failure:
                        await self.dead_letter(task, *failure)
                    else:
                        await self.publish(task, res)
                        metrics.ITEMS_EXTRACTED.labels(task.source).inc(len(res.items))
                        metrics.PAGES.labels(task.source, "done").inc()
                    self.tracker.finish(tp, offset)
                    return
                except Exception as e:
                    if not self.running or config.stop_requested():
                        return  # not finished: its offset is not committed, the next owner redoes it
                    metrics.KAFKA_ERRORS.inc()
                    log.warning("could not write to Kafka (%s): retrying in %.1f s", type(e).__name__, delay)
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, 10)
        finally:
            self.in_flight[task.source] -= 1

    async def commit(self):
        offsets = self.tracker.committable()
        if offsets:
            try:
                await self.consumer.commit({tp: OffsetAndMetadata(o, "") for tp, o in offsets.items()})
            except Exception as e:  # rebalance in progress: the offsets will be committed next time
                log.warning("commit failed: %s", e)

    async def run(self):
        metrics.serve(9200 + self.wid)
        session = aiohttp.ClientSession(timeout=TIMEOUT, headers=HEADERS,
                                        connector=aiohttp.TCPConnector(limit=1000, ttl_dns_cache=300))
        self.clients = {s: SourceClient(s, session) for s in config.SOURCES}
        self.producer = AIOKafkaProducer(bootstrap_servers=config.KAFKA, linger_ms=5, max_request_size=8 * 1024 * 1024)
        await self.producer.start()
        self.consumer = AIOKafkaConsumer(bootstrap_servers=config.KAFKA, group_id="fetchers", enable_auto_commit=False,
                                         auto_offset_reset="earliest", max_poll_interval_ms=900_000,
                                         session_timeout_ms=20_000, heartbeat_interval_ms=3_000)
        worker = self

        class Listener(ConsumerRebalanceListener):
            async def on_partitions_revoked(self, revoked):
                await worker.commit()
                worker.tracker.forget(revoked)
                worker.paused -= set(revoked)

            async def on_partitions_assigned(self, assigned):
                sources = sorted(SOURCE_OF[tp.partition] for tp in assigned)
                log.warning("worker %s now owns sources: %s", worker.wid, sources)
                try:  # start from the pace other workers learned, instead of finding the block again
                    pace = await read_pace()
                except Exception as e:
                    log.warning("could not read the pace topic: %s", e)
                    pace = {}
                for s in sources:
                    if s in pace and pace[s] != worker.shared_pace.get(s):
                        worker.clients[s].limiter.adopt(pace[s])
                        log.warning("worker %s adopts the learned pace of %s: %.1f req/s", worker.wid, s,
                                    worker.clients[s].limiter.ceiling)

        self.consumer.subscribe([config.TOPIC_TASKS], listener=Listener())
        await self.consumer.start()
        last_commit = time.monotonic()
        try:
            while self.running and not config.stop_requested():
                batch = await self.consumer.getmany(timeout_ms=200, max_records=500)
                for tp, msgs in batch.items():
                    for m in msgs:
                        task = Task.loads(m.value)
                        self.tracker.start(tp, m.offset)
                        self.in_flight[task.source] += 1
                        asyncio.create_task(self.handle(tp, m.offset, task))
                for tp in self.consumer.assignment():
                    s = SOURCE_OF[tp.partition]
                    if tp not in self.paused and self.in_flight[s] >= CAP[s]:
                        self.consumer.pause(tp)
                        self.paused.add(tp)
                    elif tp in self.paused and self.in_flight[s] < CAP[s] // 2:
                        self.consumer.resume(tp)
                        self.paused.discard(tp)
                for s, c in self.clients.items():
                    if c.limiter.blocks != self.blocks_shared.get(s, 0):  # a new block taught a new ceiling
                        self.blocks_shared[s] = c.limiter.blocks
                        learned = self.shared_pace[s] = c.limiter.learned()
                        await self.producer.send(config.TOPIC_PACE, json.dumps(learned).encode(), key=s.encode())
                    metrics.RATE.labels(s).set(c.limiter.rate)
                    metrics.CEILING.labels(s).set(c.limiter.ceiling)
                    metrics.IN_FLIGHT.labels(s).set(self.in_flight[s])
                if time.monotonic() - last_commit > 1:
                    await self.commit()
                    last_commit = time.monotonic()
        finally:
            await self.commit()
            await self.consumer.stop()
            await self.producer.stop()
            for c in self.clients.values():
                await c.close()
            await session.close()


def main():
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    w = Worker(int(sys.argv[1]) if len(sys.argv) > 1 else 1)
    try:
        signal.signal(signal.SIGTERM, lambda *_: setattr(w, "running", False))
    except ValueError:
        pass
    asyncio.run(w.run())


if __name__ == "__main__":
    main()
