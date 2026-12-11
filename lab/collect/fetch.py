"""One client per source: how to ask, how to log in, how to read the answer, when to retry.

Every request goes through the source's Limiter. Errors are sorted into:
- transient (5xx, timeout, connection, truncated page, 429, challenge page): retried with exponential backoff and
  jitter, up to MAX_ATTEMPTS, after which the task goes to the dead-letter topic;
- auth (session expired): log in again once, then retry at once, without counting an attempt;
- permanent (layout change, invalid item): no retry, dead-letter topic at once.
"""
import asyncio
import json
import random
import re
import time

import aiohttp

from lab import config
from lab.collect import extract, metrics
from lab.collect.limiter import Limiter
from lab.collect.tasks import PermanentError, Task, TransientError

MAX_ATTEMPTS = 6
SHARDS = 8          # parallel cursor chains for the market API
MAX_SLOWDOWNS = 40  # 429s and blocks one task may wait through before giving up
TIMEOUT = aiohttp.ClientTimeout(total=15, sock_connect=5)
HEADERS = {"User-Agent": "scraping-at-scale-lab/1.0 (local simulator)", "Accept-Language": "en"}

# Starting pace and upper bound per source (requests/second). The collector does not know the sites' real limits:
# the Limiter finds them.
PACE = {"shop": (40, 600), "market": (20, 200), "forum": (20, 300), "listings": (20, 300), "jobs": (5, 100),
        "news": (10, 100)}


def crawl_pages(source: str, op: str, first: int, last: int) -> list[Task]:
    """Pages first..last of a crawl; the last one is marked so that it checks for pages added meanwhile."""
    return [Task(source, op, page=p, meta={"tail": True} if p == last else {}) for p in range(first, last + 1)]


class Result:
    def __init__(self, items=None, follow=None, last_page=None, layout=""):
        self.items = items or []
        self.follow = follow or []
        self.last_page = last_page
        self.layout = layout


class SourceClient:
    def __init__(self, source: str, session: aiohttp.ClientSession):
        self.source = source
        self.base = config.url(source)
        self.session = session
        start, top = PACE[source]
        self.limiter = Limiter(start=start, max_rate=top, step=max(1.0, start / 10))
        self.cookies = aiohttp.CookieJar(unsafe=True)
        self.http = aiohttp.ClientSession(cookie_jar=self.cookies, timeout=TIMEOUT, headers=HEADERS,
                                          connector=aiohttp.TCPConnector(limit=200)) if source == "forum" else session
        self._login_lock = asyncio.Lock()
        self._logged_in_at = 0.0
        self._token = None  # listings: the client token the page's JavaScript sends to the internal API

    # ------------------------------------------------------------ one HTTP exchange
    async def _get(self, path: str, headers=None, allow_redirects=True) -> tuple[int, str, dict]:
        await self.limiter.acquire()
        t = time.perf_counter()
        try:
            async with self.http.get(self.base + path, headers=headers, allow_redirects=allow_redirects) as r:
                body = await r.text()
                metrics.LATENCY.labels(self.source).observe(time.perf_counter() - t)
                return r.status, body, dict(r.headers)
        except asyncio.TimeoutError:
            raise TransientError("timeout", path)
        except aiohttp.ClientError as e:
            raise TransientError("connection", f"{path}: {type(e).__name__}")

    def _check_status(self, status: int, body: str, headers: dict):
        if status == 429:
            wait = float(headers.get("Retry-After", "1"))
            self.limiter.on_throttle(wait)
            raise TransientError("rate_limited", "429", wait=wait)
        if "Checking your browser" in body:  # with any status, 200 included
            self.limiter.on_block(config.JOBS_BLOCK_SECONDS)
            raise TransientError("blocked", f"challenge page ({status})", wait=config.JOBS_BLOCK_SECONDS)
        if status >= 500:
            raise TransientError("http_5xx", str(status))
        if status in (401, 403):
            raise TransientError("auth", str(status))
        if status == 404:
            raise PermanentError("not_found", "404")
        if status != 200:
            raise TransientError("http_other", str(status))

    # ------------------------------------------------------------ logins and tokens
    async def _forum_login(self, seen_at: float):
        async with self._login_lock:
            if self._logged_in_at > seen_at:  # another request already logged in again
                return
            status, body, _ = await self._get("/login")
            m = re.search(r'name="csrf" value="([0-9a-f]+)"', body)
            if status != 200 or not m:
                raise TransientError("auth", "no login form")
            await self.limiter.acquire()
            async with self.http.post(self.base + "/login", allow_redirects=False,
                                      data={"csrf": m.group(1), "user": config.FORUM_USER,
                                            "password": config.FORUM_PASSWORD}) as r:
                if r.status != 302:
                    raise TransientError("auth", f"login answered {r.status}")
            self._logged_in_at = time.monotonic()
            metrics.LOGINS.labels(self.source).inc()

    async def _listings_token(self, refresh=False) -> str:
        if self._token is None or refresh:
            status, body, headers = await self._get("/")
            self._check_status(status, body, headers)
            m = re.search(r'name="client-token" content="([0-9a-f]+)"', body)
            if not m:
                raise PermanentError("layout", "listings: client token not found in the page")
            self._token = m.group(1)
        return self._token

    # ------------------------------------------------------------ one attempt of a task
    async def _attempt(self, task: Task) -> Result:
        s = self.source
        if s == "market":
            q = f"/api/items?after={task.after}" if task.op == "api" else "/api/items"
            status, body, headers = await self._get(q, headers={"X-Api-Key": config.MARKET_API_KEY})
            self._check_status(status, body, headers)
            data = json.loads(body)
            until = task.meta.get("until")
            items = [it for it in extract.json_items(s, data["items"]) if until is None or it["id"] < until]
            follow = []
            if task.op == "api" and not task.meta.get("no_follow"):
                if task.expand:
                    # One cursor chain is one request at a time. The API gives its total, so the id range is cut
                    # into SHARDS chains that run side by side, each stopping at its upper bound.
                    start = items[-1]["id"] + 1 if items else 0
                    step = -(-(data["total"] - start) // SHARDS)
                    follow = [Task(s, "api", after=start + k * step - 1,
                                   meta={"until": min(data["total"], start + (k + 1) * step)})
                              for k in range(SHARDS) if start + k * step < data["total"]]
                elif data["next_after"] is not None and (until is None or data["next_after"] + 1 < until):
                    follow = [Task(s, "api", after=data["next_after"], meta={"until": until} if until else {})]
            return Result(items, follow)

        if s == "listings":  # the page is an empty shell: read the internal API its JavaScript calls
            token = await self._listings_token()
            status, body, headers = await self._get(f"/api/listings?page={task.page}", headers={"X-Client-Token": token})
            if status == 403:
                await self._listings_token(refresh=True)
            self._check_status(status, body, headers)
            data = json.loads(body)
            items = extract.json_items(s, data["items"])
            return Result(items, last_page=data["last_page"], layout="api")

        if s == "forum":
            seen = time.monotonic()
            status, body, headers = await self._get(f"/threads?page={task.page}", allow_redirects=False)
            if status in (301, 302) and "/login" in headers.get("Location", ""):
                metrics.SESSION_EXPIRED.labels(s).inc()
                await self._forum_login(seen)
                status, body, headers = await self._get(f"/threads?page={task.page}", allow_redirects=False)
            self._check_status(status, body, headers)
        else:  # shop, jobs, news: plain HTML
            status, body, headers = await self._get(f"/?page={task.page}")
            self._check_status(status, body, headers)
        items, last, layout = extract.html_page(s, body)
        return Result(items, last_page=last, layout=layout)

    # ------------------------------------------------------------ a task, with retries
    async def run(self, task: Task) -> Result:
        attempt = task.attempt
        slowed = 0
        while True:
            try:
                res = await self._attempt(task)
                self.limiter.on_success()
                metrics.REQUESTS.labels(self.source, "ok").inc()
                if res.layout:
                    metrics.LAYOUT.labels(self.source, res.layout).inc()
                if task.expand and res.last_page:  # page 1 of a full crawl: queue the other pages
                    res.follow += crawl_pages(self.source, task.op, 2, res.last_page)
                elif task.meta.get("tail") and res.last_page and res.last_page > task.page:
                    # The planned last page of a crawl. On a newest-first list, items published during the crawl
                    # push the oldest ones onto pages that did not exist at the start: follow them.
                    res.follow += crawl_pages(self.source, task.op, task.page + 1, res.last_page)
                return res
            except TransientError as e:
                metrics.REQUESTS.labels(self.source, e.kind).inc()
                if e.kind in ("rate_limited", "blocked"):  # the site asks us to slow down: not the page's fault
                    slowed += 1
                    if slowed > MAX_SLOWDOWNS:
                        raise PermanentError(f"gave_up_{e.kind}", str(e))
                    await asyncio.sleep(e.wait or 1)
                    continue
                attempt += 1
                if attempt >= MAX_ATTEMPTS:
                    raise PermanentError(f"gave_up_{e.kind}", str(e))
                backoff = min(60.0, 0.5 * 2 ** attempt) * random.uniform(0.5, 1.5)
                await asyncio.sleep(max(backoff, e.wait or 0))
            except PermanentError as e:
                metrics.REQUESTS.labels(self.source, e.kind).inc()
                raise

    async def close(self):
        if self.http is not self.session:
            await self.http.close()
