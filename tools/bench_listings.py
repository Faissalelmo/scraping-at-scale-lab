"""API or browser? The same 200 listings pages read both ways, with the same concurrency (6).

    python -m lab.web.run --sources listings      # in another terminal
    python tools/bench_listings.py                # writes results/runs/api-vs-browser.json
"""
import asyncio
import json
import sys
import time
from pathlib import Path

import aiohttp
from playwright.async_api import async_playwright

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from lab import config  # noqa: E402
from lab.collect import extract  # noqa: E402
from lab.collect.fetch import HEADERS, TIMEOUT, SourceClient  # noqa: E402
from lab.collect.tasks import Task  # noqa: E402

PAGES = range(100, 300)   # deep pages: their content does not move during the test
CONC = 6


async def via_api():
    async with aiohttp.ClientSession(timeout=TIMEOUT, headers=HEADERS) as s:
        c = SourceClient("listings", s)
        c.limiter.rate = c.limiter.max_rate = 1000   # measure the method, not the politeness setting
        sem, items = asyncio.Semaphore(CONC), {}

        async def one(p):
            async with sem:
                items[p] = (await c.run(Task("listings", "list", page=p))).items
        t = time.perf_counter()
        await asyncio.gather(*(one(p) for p in PAGES))
        return time.perf_counter() - t, items


async def via_browser():
    async with async_playwright() as pw:
        b = await pw.chromium.launch()
        ctx = await b.new_context()
        pool = asyncio.Queue()
        for _ in range(CONC):
            pool.put_nowait(await ctx.new_page())
        items, reloads = {}, [0]

        async def one(p):
            page = await pool.get()
            try:
                for attempt in range(3):  # the page's own API call fails sometimes (2% of 5xx): reload
                    await page.goto(f"{config.url('listings')}/?page={p}", wait_until="domcontentloaded")
                    try:
                        await page.wait_for_selector("footer[data-count]", state="attached", timeout=5000)
                        break
                    except Exception:
                        reloads[0] += 1
                items[p] = extract.html_page("listings", await page.content())[0]
            finally:
                pool.put_nowait(page)
        t = time.perf_counter()
        await asyncio.gather(*(one(p) for p in PAGES))
        el = time.perf_counter() - t
        await b.close()
        return el, items, reloads[0]


async def main():
    api_s, api_items = await via_api()
    br_s, br_items, reloads = await via_browser()
    n = sum(len(v) for v in api_items.values())
    a = {it["id"]: it for v in api_items.values() for it in v}
    b = {it["id"]: it for v in br_items.values() for it in v}
    common = a.keys() & b.keys()   # new items shift the pages a little between the two passes
    out = {"pages": len(PAGES), "items": n, "concurrency": CONC, "items_in_both": len(common),
           "identical": all(a[i] == b[i] for i in common),
           "api": {"seconds": round(api_s, 2), "pages_per_s": round(len(PAGES) / api_s, 1)},
           "browser": {"seconds": round(br_s, 2), "pages_per_s": round(len(PAGES) / br_s, 1), "reloads": reloads},
           "browser_slower_x": round(br_s / api_s, 1)}
    print(json.dumps(out, indent=2))
    Path("results/runs/api-vs-browser.json").write_text(json.dumps(out, indent=2))


asyncio.run(main())
