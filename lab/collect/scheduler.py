"""Starts a full crawl of every source, then asks every REFRESH seconds for the newest items.

    python -m lab.collect.scheduler [--no-seed] [--refresh 10]
"""
import argparse
import asyncio
import os

from aiokafka import AIOKafkaProducer

from lab import config
from lab.collect.tasks import SOURCE_PARTITION, Task

LISTINGS_MODE = os.environ.get("LAB_LISTINGS_MODE", "api")  # api (the internal API) or browser (render the page)


def seed_tasks() -> list[Task]:
    out = []
    for s in config.SOURCES:
        if s == "market":
            out.append(Task(s, "api", after=-1, expand=True))
        elif s == "listings" and LISTINGS_MODE == "browser":
            out.append(Task(s, "render", page=1, expand=True))
        else:
            out.append(Task(s, "list", page=1, expand=True))
    return out


def refresh_tasks() -> list[Task]:
    out = []
    for s in config.SOURCES:
        if s == "market":
            out.append(Task(s, "head"))
        elif s == "listings" and LISTINGS_MODE == "browser":
            out.append(Task(s, "render", page=1))
        else:
            out.append(Task(s, "list", page=1))
    return out


async def send(producer, tasks):
    for t in tasks:
        topic = config.TOPIC_BROWSER if t.op in ("render", "shot") else config.TOPIC_TASKS
        part = None if topic == config.TOPIC_BROWSER else SOURCE_PARTITION[t.source]
        await producer.send(topic, t.dumps(), partition=part)
    await producer.flush()


async def main(seed: bool, refresh: float):
    producer = AIOKafkaProducer(bootstrap_servers=config.KAFKA)
    await producer.start()
    try:
        if seed:
            await send(producer, seed_tasks())
        while True:
            await asyncio.sleep(refresh)
            await send(producer, refresh_tasks())
    finally:
        await producer.stop()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-seed", action="store_true")
    ap.add_argument("--refresh", type=float, default=10)
    a = ap.parse_args()
    asyncio.run(main(not a.no_seed, a.refresh))
