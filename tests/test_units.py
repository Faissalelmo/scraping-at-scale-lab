"""Unit tests: the truth, the parsers, the pacing and the offset bookkeeping. No network, no Kafka."""
import asyncio
import time

import pytest
from aiohttp.test_utils import make_mocked_request

from lab import config
from lab.collect import extract
from lab.collect.limiter import Limiter
from lab.collect.offsets import OffsetTracker
from lab.collect.tasks import PermanentError, TransientError
from lab.web import catalog, sites

T0 = 1_800_000_000.0


# ------------------------------------------------------------------ truth
def test_truth_is_the_same_every_time():
    assert catalog.item("shop", 123, T0) == catalog.item("shop", 123, T0)
    assert catalog.item("shop", 123, T0) != catalog.item("shop", 124, T0)


def test_new_items_appear_at_the_configured_pace():
    start = config.items_at_start("market")
    assert catalog.count_at("market", T0, T0) == start
    assert catalog.count_at("market", T0 + 60, T0) == start + config.SOURCES["market"]["new_per_min"]


def test_pages_are_newest_first_and_contiguous():
    size = config.SOURCES["shop"]["page_size"]
    p1, p2 = catalog.page_ids("shop", 1, 1000), catalog.page_ids("shop", 2, 1000)
    assert p1[0] == 999 and len(p1) == size and p2[0] == p1[-1] - 1


# ------------------------------------------------------------------ parsers
class FakeSrc(sites.Source):
    def __init__(self, name, layout=1):
        super().__init__(name, T0, {})
        self._layout = layout

    def total(self):
        return 1000

    def layout(self):
        return self._layout


def test_shop_page_is_read_exactly_as_the_truth():
    items, last, layout = extract.html_page("shop", sites.shop_page(FakeSrc("shop"), 3))
    assert layout == "v1" and last == 20 and len(items) == 50
    assert items == [{k: catalog.item("shop", i, T0)[k] for k in catalog.FIELDS["shop"]} for i in range(899, 849, -1)]


def test_truncated_page_is_retried_not_stored():
    page = sites.shop_page(FakeSrc("shop"), 1)
    with pytest.raises(TransientError) as e:
        extract.html_page("shop", page[: len(page) // 2])
    assert e.value.kind == "truncated"


def test_challenge_page_is_a_block_even_with_status_200():
    with pytest.raises(TransientError) as e:
        extract.html_page("jobs", sites.CHALLENGE)
    assert e.value.kind == "blocked"


def test_unknown_layout_is_a_permanent_error_not_an_empty_page():
    with pytest.raises(PermanentError) as e:
        extract.html_page("shop", sites.shop_page(FakeSrc("shop", layout=2), 1))
    assert e.value.kind == "layout"


def test_the_v2_parser_reads_the_redesigned_page(monkeypatch):
    monkeypatch.setitem(extract.LAYOUTS, "shop", [("v1", extract.shop_v1), ("v2", extract.shop_v2)])
    items, _, layout = extract.html_page("shop", sites.shop_page(FakeSrc("shop", layout=2), 1))
    assert layout == "v2" and items[0] == {k: catalog.item("shop", 999, T0)[k] for k in catalog.FIELDS["shop"]}


def test_an_item_with_a_bad_price_refuses_the_page():
    page = sites.shop_page(FakeSrc("shop"), 1).replace(catalog.item("shop", 999, T0)["price"], "12,50", 1)
    with pytest.raises(PermanentError) as e:
        extract.html_page("shop", page)
    assert e.value.kind == "invalid_item"


@pytest.mark.parametrize("source,page", [("forum", sites.forum_page), ("jobs", sites.jobs_page)])
def test_other_html_sources_match_the_truth(source, page):
    items, _, _ = extract.html_page(source, page(FakeSrc(source), 1))
    assert items[0] == {k: catalog.item(source, 999, T0)[k] for k in catalog.FIELDS[source]}


# ------------------------------------------------------------------ pacing
def test_pace_rises_while_requests_succeed():
    lim = Limiter(start=10, max_rate=100, step=5)
    for _ in range(50):
        lim.on_success()
    assert lim.rate > 10


def test_pace_halves_and_pauses_on_429():
    lim = Limiter(start=40, max_rate=100)
    lim.on_throttle(2)
    assert lim.rate == 20 and lim.paused()


def test_after_a_block_the_pace_stays_under_a_learned_ceiling():
    lim = Limiter(start=30, max_rate=100, step=5)
    lim.on_block(0)
    assert lim.ceiling == 24 and lim.rate == 15
    for _ in range(500):
        lim.on_success()
    assert lim.rate <= lim.ceiling < 25


def test_limiter_spaces_requests():
    lim = Limiter(start=20, max_rate=20)

    async def go():
        t = time.monotonic()
        for _ in range(11):
            await lim.acquire()
        return time.monotonic() - t
    assert 0.45 < asyncio.run(go()) < 0.8


# ------------------------------------------------------------------ offsets
def test_offsets_commit_only_what_is_finished_without_holes():
    t = OffsetTracker()
    for o in range(5):
        t.start("p", o)
    t.finish("p", 1)
    t.finish("p", 2)
    assert t.committable() == {}            # 0 is not finished: committing 3 would lose it after a crash
    t.finish("p", 0)
    assert t.committable() == {"p": 3}      # 0, 1, 2 done; 3 is the next to redo after a crash
    t.finish("p", 4)
    t.finish("p", 3)
    assert t.committable() == {"p": 5}


# ------------------------------------------------------------------ crawl plan
def test_only_the_last_page_of_a_crawl_checks_for_new_pages():
    from lab.collect.fetch import crawl_pages
    pages = crawl_pages("shop", "list", 2, 5)
    assert [t.page for t in pages] == [2, 3, 4, 5]
    assert [bool(t.meta.get("tail")) for t in pages] == [False, False, False, True]


def test_the_tail_grows_while_items_are_published():
    # 1,000 items, 50 per page: 20 pages. 120 new items later, the oldest items sit on pages 21-23.
    assert catalog.last_page("shop", 1000) == 20
    assert catalog.last_page("shop", 1120) == 23
    assert catalog.page_ids("shop", 23, 1120) == list(range(19, -1, -1))


# ------------------------------------------------------------------ Scrapy adapter
def test_scrapy_middleware_retries_a_challenge_served_with_status_200():
    import logging
    from scrapy.http import HtmlResponse, Request
    from lab.real.books import ChallengeMiddleware

    class Spider:
        logger = logging.getLogger("test")
    mw, req = ChallengeMiddleware(), Request("https://example.test/page-1.html")
    retry = mw.process_response(req, HtmlResponse(req.url, body=sites.CHALLENGE.encode(), encoding="utf-8"), Spider)
    assert isinstance(retry, Request) and retry.meta["challenge_retries"] == 1 and retry.dont_filter
    page = HtmlResponse(req.url, body=b"<html><body><article>ok</article></body></html>", encoding="utf-8")
    assert mw.process_response(req, page, Spider) is page


def test_book_ids_are_stable_so_a_second_crawl_adds_nothing():
    from lab.real.books import stable_id
    url = "https://books.toscrape.com/catalogue/a-light-in-the-attic_1000/index.html"
    assert stable_id(url) == stable_id(url) and 0 <= stable_id(url) < 2 ** 63


def test_a_new_worker_starts_from_the_pace_another_worker_learned():
    first = Limiter(start=30, max_rate=100)
    first.on_block(0)
    learned = first.learned()
    second = Limiter(start=30, max_rate=100)       # the worker that takes the source over after a crash
    second.adopt(learned)
    assert second.ceiling == pytest.approx(24, rel=0.01) and second.rate <= second.ceiling
    assert Limiter(start=5, max_rate=100).learned() is None   # nothing learned, nothing to share
