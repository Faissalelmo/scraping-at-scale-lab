"""The same pipeline on a real website: a Scrapy spider for books.toscrape.com (a site built for scraping practice).

    python -m lab.real.books            # sink must be running; Kafka must be up

What is adapted in Scrapy, rather than rewritten:
- ChallengeMiddleware: a downloader middleware that reuses the lab's challenge detection, so a challenge page served
  with status 200 is retried later instead of being parsed as an empty page.
- KafkaPipeline: an item pipeline that groups the items of one page into one Kafka message on the "items" topic,
  the same envelope the lab's workers send, so the sink stores and deduplicates them the same way.
- Errors that Scrapy gives up on go to the dead-letter topic, like the lab's tasks.
Politeness: robots.txt obeyed, 2 requests at a time, AutoThrottle on, a User-Agent that says what it is.
"""
import hashlib
import json
import re
import time
from collections import defaultdict

import scrapy
from aiokafka import AIOKafkaProducer
from scrapy.crawler import CrawlerProcess
from scrapy.exceptions import DropItem, IgnoreRequest

from lab import config
from lab.collect import extract
from lab.collect.tasks import TransientError

RATINGS = {"One": 1, "Two": 2, "Three": 3, "Four": 4, "Five": 5}
PRICE = re.compile(r"^\d+\.\d{2}$")


def stable_id(url: str) -> int:
    """A numeric id from the book's URL: the same book always gets the same id, so a second crawl adds nothing."""
    return int.from_bytes(hashlib.blake2b(url.encode(), digest_size=8).digest(), "big") >> 1


class ChallengeMiddleware:
    def __init__(self):
        self.seen = 0

    def process_response(self, request, response, spider):
        try:
            extract.check_not_challenge(response.text if hasattr(response, "text") else "")
        except TransientError:
            self.seen += 1
            spider.logger.warning("challenge page on %s: retrying later", request.url)
            retry = request.copy()
            retry.dont_filter = True
            retry.meta["challenge_retries"] = request.meta.get("challenge_retries", 0) + 1
            if retry.meta["challenge_retries"] > 3:
                raise IgnoreRequest("blocked")
            return retry
        return response


class KafkaPipeline:
    """Validates each item and sends one envelope per page (Scrapy gives items one by one)."""

    def __init__(self, crawler):
        self.crawler = crawler

    @classmethod
    def from_crawler(cls, crawler):
        return cls(crawler)

    async def open_spider(self):
        self.producer = AIOKafkaProducer(bootstrap_servers=config.KAFKA)
        await self.producer.start()
        self.pages = defaultdict(list)
        self.sent = self.dropped = 0

    async def process_item(self, item):
        if not item["title"] or not PRICE.match(item["price"]) or item["rating"] not in range(1, 6):
            self.dropped += 1
            raise DropItem(f"invalid item {item}")
        page = item.pop("_page")
        self.pages[page].append(item)
        if len(self.pages[page]) == item.pop("_on_page"):
            await self.flush(page)
        else:
            item.pop("_on_page", None)
        return item

    async def flush(self, page):
        items = self.pages.pop(page)
        env = {"source": "books", "fetched_at": time.time(), "task": f"books:list:{page}", "items": items}
        await self.producer.send_and_wait(config.TOPIC_ITEMS, json.dumps(env).encode())
        self.sent += len(items)

    async def close_spider(self):
        for page in list(self.pages):
            await self.flush(page)
        await self.producer.stop()
        self.crawler.spider.logger.warning("sent %d books to Kafka, dropped %d invalid", self.sent, self.dropped)


class BooksSpider(scrapy.Spider):
    name = "books"
    start_urls = ["https://books.toscrape.com/catalogue/page-1.html"]
    custom_settings = {
        "ROBOTSTXT_OBEY": True,
        "CONCURRENT_REQUESTS_PER_DOMAIN": 2,
        "AUTOTHROTTLE_ENABLED": True,
        "AUTOTHROTTLE_TARGET_CONCURRENCY": 1.0,
        "DOWNLOAD_DELAY": 0.5,
        "USER_AGENT": "scraping-at-scale-lab (portfolio project; polite test crawl)",
        "DOWNLOADER_MIDDLEWARES": {"lab.real.books.ChallengeMiddleware": 600},
        "ITEM_PIPELINES": {"lab.real.books.KafkaPipeline": 300},
        "LOG_LEVEL": "WARNING",
        "TWISTED_REACTOR": "twisted.internet.asyncioreactor.AsyncioSelectorReactor",
    }

    def parse(self, response):
        books = response.css("article.product_pod")
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        page = response.url
        for b in books:
            url = response.urljoin(b.css("h3 a::attr(href)").get())
            yield {
                "id": stable_id(url), "url": url, "title": b.css("h3 a::attr(title)").get(),
                "price": (b.css("p.price_color::text").get() or "").lstrip("£Â"),
                "currency": "GBP", "in_stock": "In stock" in " ".join(b.css("p.availability::text").getall()),
                "rating": RATINGS.get((b.css("p.star-rating::attr(class)").get() or "").split()[-1], 0),
                "created_at": now, "_page": page, "_on_page": len(books),
            }
        nxt = response.css("li.next a::attr(href)").get()
        if nxt:
            yield response.follow(nxt, self.parse)


if __name__ == "__main__":
    process = CrawlerProcess()
    process.crawl(BooksSpider)
    process.start()
