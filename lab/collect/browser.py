"""Browser worker: a pool of Playwright pages for what plain HTTP cannot do.

    python -m lab.collect.browser          # metrics on port 9310

Two kinds of task, from the "browser" topic:
- shot:   screenshot a news article once its body has rendered; refuse blank or half-rendered captures; skip an
          article already captured; store PNG files named by article id, with their SHA-256 in an index.
- render: open a listings page, let its JavaScript fill it, then read items from the rendered DOM. This is the
          slow way the "api" mode avoids; it is kept to measure the difference.

Each batch of tasks is finished (or sent to the dead-letter topic) before its offsets are committed.
"""
import asyncio
import hashlib
import json
import logging
import os
import time

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from playwright.async_api import async_playwright

from lab import config
from lab.collect import extract, metrics
from lab.collect.fetch import crawl_pages
from lab.collect.tasks import SOURCE_PARTITION, PermanentError, Task, TransientError

log = logging.getLogger("browser")
POOL = int(os.environ.get("LAB_BROWSER_POOL", "6"))
MAX_ATTEMPTS = 3
MIN_PNG_BYTES = 15_000  # a blank or unstyled page compresses far below this


class BrowserWorker:
    def __init__(self):
        self.shots_dir = config.DATA_DIR / "screens"
        self.shots_dir.mkdir(parents=True, exist_ok=True)
        self.index = open(self.shots_dir / "index.jsonl", "a", encoding="utf-8")
        self.claimed: set[int] = set()

    async def shot(self, page, task: Task):
        path = self.shots_dir / f"{task.item_id}.png"
        # Claimed before the capture: the same article can come twice in one batch, and both copies would pass a
        # file check made before either is written (253 double captures in one run before this).
        if task.item_id in self.claimed or path.exists():
            metrics.SHOTS.labels("duplicate").inc()
            return
        self.claimed.add(task.item_id)
        try:
            await self._capture(page, task, path)
        except BaseException:
            self.claimed.discard(task.item_id)  # failed: another attempt may capture it
            raise

    async def _capture(self, page, task: Task, path):
        r = await page.goto(f"{config.url('news')}/articles/{task.item_id}", wait_until="domcontentloaded", timeout=15000)
        if r is None or r.status >= 500:
            raise TransientError("http_5xx", str(r.status if r else "no response"))
        if r.status == 404:
            raise PermanentError("not_found", "404")
        await page.wait_for_selector("#article-body.ready", timeout=10000)
        png = await page.screenshot(full_page=True, type="png")
        if len(png) < MIN_PNG_BYTES:
            metrics.SHOTS.labels("blank").inc()
            raise TransientError("blank", f"{len(png)} bytes")
        path.write_bytes(png)
        self.index.write(json.dumps({"id": task.item_id, "bytes": len(png), "sha256": hashlib.sha256(png).hexdigest(),
                                     "at": time.time()}) + "\n")
        self.index.flush()
        metrics.SHOTS.labels("ok").inc()

    async def render(self, page, task: Task):
        r = await page.goto(f"{config.url('listings')}/?page={task.page}", wait_until="domcontentloaded", timeout=15000)
        if r is None or r.status >= 500:
            raise TransientError("http_5xx", str(r.status if r else "no response"))
        await page.wait_for_selector("footer[data-count]", state="attached", timeout=10000)
        items, last, layout = extract.html_page("listings", await page.content())
        env = {"source": "listings", "fetched_at": time.time(), "task": task.key(), "items": items}
        await self.producer.send_and_wait(config.TOPIC_ITEMS, json.dumps(env, separators=(",", ":")).encode(),
                                          partition=SOURCE_PARTITION["listings"])
        metrics.ITEMS_EXTRACTED.labels("listings").inc(len(items))
        metrics.RENDERS.labels("listings", "ok").inc()
        follow = []
        if task.expand and last:
            follow = crawl_pages("listings", "render", 2, last)
        elif task.meta.get("tail") and last and last > task.page:
            follow = crawl_pages("listings", "render", task.page + 1, last)
        for t in follow:
            await self.producer.send(config.TOPIC_BROWSER, t.dumps())

    async def run_one(self, page, task: Task):
        attempt = 0
        while True:
            try:
                if task.op == "shot":
                    await self.shot(page, task)
                else:
                    await self.render(page, task)
                return
            except (TransientError, PermanentError, Exception) as e:
                kind = getattr(e, "kind", type(e).__name__)
                attempt += 1
                if isinstance(e, PermanentError) or attempt >= MAX_ATTEMPTS:
                    metrics.SHOTS.labels("failed").inc() if task.op == "shot" else \
                        metrics.RENDERS.labels(task.source, "failed").inc()
                    task.reason, task.meta = kind, {"error": str(e)[:300], "at": time.time()}
                    await self.producer.send_and_wait(config.TOPIC_DLQ, task.dumps())
                    metrics.DEAD_LETTER.labels(task.source, kind).inc()
                    return
                await asyncio.sleep(1.0 * attempt)

    async def run(self):
        metrics.serve(9310)
        self.producer = AIOKafkaProducer(bootstrap_servers=config.KAFKA)
        await self.producer.start()
        consumer = AIOKafkaConsumer(config.TOPIC_BROWSER, bootstrap_servers=config.KAFKA, group_id="browsers",
                                    enable_auto_commit=False, auto_offset_reset="earliest",
                                    max_poll_interval_ms=900_000)
        await consumer.start()
        async with async_playwright() as pw:
            browser = await pw.chromium.launch()
            ctx = await browser.new_context(viewport={"width": 1280, "height": 900})
            pages = asyncio.Queue()
            for _ in range(POOL):
                pages.put_nowait(await ctx.new_page())

            async def with_page(task):
                page = await pages.get()
                try:
                    await self.run_one(page, task)
                finally:
                    pages.put_nowait(page)
            try:
                while not config.stop_requested():
                    batch = await consumer.getmany(timeout_ms=500, max_records=POOL * 4)
                    tasks = [Task.loads(m.value) for msgs in batch.values() for m in msgs]
                    if tasks:
                        try:
                            await asyncio.gather(*(with_page(t) for t in tasks))
                            await consumer.commit()
                        except Exception as e:  # Kafka unavailable: rewind and redo the batch (captures are skipped
                            log.warning("batch not finished (%s): redoing it", e)  # if their file already exists)
                            for tp, msgs in batch.items():
                                consumer.seek(tp, msgs[0].offset)
                            await asyncio.sleep(2)
            finally:
                await consumer.stop()
                await self.producer.stop()
                await browser.close()
                self.index.close()


def main():
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    asyncio.run(BrowserWorker().run())


if __name__ == "__main__":
    main()
