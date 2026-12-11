"""Create (or reset) the Kafka topics."""
import asyncio

from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from lab import config
from lab.collect.tasks import PARTITIONS

TOPICS = {config.TOPIC_TASKS: PARTITIONS, config.TOPIC_ITEMS: PARTITIONS, config.TOPIC_BROWSER: 4,
          config.TOPIC_DLQ: 1, config.TOPIC_PACE: 1}


async def ensure(reset: bool = False):
    admin = AIOKafkaAdminClient(bootstrap_servers=config.KAFKA)
    await admin.start()
    try:
        existing = set(await admin.list_topics())
        if reset:
            old = [t for t in TOPICS if t in existing]
            if old:
                await admin.delete_topics(old)
                await asyncio.sleep(2)
            existing -= set(old)
            groups = [g[0] for g in await admin.list_consumer_groups()]
            if groups:
                await admin.delete_consumer_groups(groups)
        new = [NewTopic(t, num_partitions=n, replication_factor=1,
                        topic_configs={"cleanup.policy": "compact"} if t == config.TOPIC_PACE else {})
               for t, n in TOPICS.items() if t not in existing]
        if new:
            await admin.create_topics(new)
    finally:
        await admin.close()


if __name__ == "__main__":
    import sys
    asyncio.run(ensure(reset="--reset" in sys.argv))
