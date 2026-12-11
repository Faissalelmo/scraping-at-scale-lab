"""Send dead-letter tasks back to the work queue, after the cause was fixed (a new parser, a source back online).

    python -m lab.collect.replay --source shop [--reason layout]

Each source has its own replay consumer group, so replaying one source never skips another one's dead letters.
"""
import argparse
import asyncio

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from lab import config
from lab.collect.tasks import SOURCE_PARTITION, Task


async def replay(source: str, reason: str | None) -> int:
    consumer = AIOKafkaConsumer(config.TOPIC_DLQ, bootstrap_servers=config.KAFKA, group_id=f"replay-{source}",
                                enable_auto_commit=False, auto_offset_reset="earliest")
    producer = AIOKafkaProducer(bootstrap_servers=config.KAFKA)
    await consumer.start()
    await producer.start()
    sent = 0
    try:
        while True:
            batch = await consumer.getmany(timeout_ms=2000, max_records=1000)
            if not batch:
                break
            for msgs in batch.values():
                for m in msgs:
                    t = Task.loads(m.value)
                    if t.source != source or (reason and t.reason != reason):
                        continue
                    t.attempt, t.reason, t.meta = 0, "replay", {}
                    await producer.send(config.TOPIC_TASKS, t.dumps(), partition=SOURCE_PARTITION[source])
                    sent += 1
            await producer.flush()
            await consumer.commit()
    finally:
        await consumer.stop()
        await producer.stop()
    print(f"replayed {sent} dead-letter tasks of {source}")
    return sent


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", required=True)
    ap.add_argument("--reason")
    a = ap.parse_args()
    asyncio.run(replay(a.source, a.reason))
