"""The hostile web: one aiohttp app per source, each with its own difficulty, plus faults on every source.

Every app counts what it served at /__stats, so tests can check what the collector really did.
"""
import asyncio
import json
import random
import secrets
import time

from aiohttp import web

from lab import config
from lab.web import catalog

CHALLENGE = ("<!DOCTYPE html><html><head><title>Just a moment...</title></head><body>"
             "<h1>Checking your browser before accessing the site.</h1><div id=\"challenge-stage\"></div></body></html>")


class Source:
    """State shared by the request handlers of one source."""

    def __init__(self, name: str, t0: float, plan: dict):
        self.name = name
        self.t0 = t0
        self.plan = plan
        self.cfg = config.SOURCES[name]
        self.rng = random.Random(config.SEED * 1000 + self.cfg["port"])
        self.stats = {"requests": 0, "ok": 0, "5xx": 0, "slow": 0, "truncated": 0, "429": 0, "blocked": 0,
                      "login": 0, "login_redirect": 0, "unauthorized": 0}
        self.window_start = time.monotonic()
        self.window_count = 0
        self.blocked_until = 0.0
        self.sessions: dict[str, float] = {}
        self.csrf: set[str] = set()
        self.down_until = 0.0  # set by /__down for the "source goes down" scenario

    def total(self) -> int:
        return catalog.count_at(self.name, time.time(), self.t0)

    def over_rate(self) -> bool:
        now = time.monotonic()
        if now - self.window_start >= 1.0:
            self.window_start, self.window_count = now, 0
        self.window_count += 1
        return self.window_count > self.cfg["server_rps"]

    def layout(self) -> int:
        at = self.plan.get("layout_change_at", {}).get(self.name)
        return 2 if at is not None and time.time() >= self.t0 + at else 1


def html_page(body: str, title: str = "") -> str:
    return f"<!DOCTYPE html><html><head><meta charset=\"utf-8\"><title>{title}</title></head><body>{body}</body></html>"


def pager(page: int, last: int, count: int) -> str:
    nxt = f'<a rel="next" href="?page={page + 1}">Next</a>' if page < last else ""
    return f'<nav class="pager">{nxt}<span class="last" data-page="{last}"></span></nav><footer data-count="{count}"></footer>'


# ---------------------------------------------------------------- per-source page bodies

def shop_page(src: Source, page: int) -> str:
    total = src.total()
    ids = catalog.page_ids("shop", page, total)
    rows = []
    for i in ids:
        it = catalog.item("shop", i, src.t0)
        stock = "in stock" if it["in_stock"] else "sold out"
        if src.layout() == 1:
            rows.append(f'<article class="product-card" data-id="{i}"><h2 class="title">{it["title"]}</h2>'
                        f'<span class="price" data-currency="{it["currency"]}">{it["price"]}</span>'
                        f'<span class="stock">{stock}</span><time datetime="{it["created_at"]}"></time></article>')
        else:  # the redesign: new class names, price in data attributes, list instead of articles
            rows.append(f'<li class="item-tile" data-sku="{i}"><h3>{it["title"]}</h3>'
                        f'<div class="cost" data-amount="{it["price"]}" data-cur="{it["currency"]}">{it["price"]} {it["currency"]}</div>'
                        f'<p class="availability">{stock}</p><time datetime="{it["created_at"]}"></time></li>')
    wrap = '<div class="catalog">{}</div>' if src.layout() == 1 else '<ul class="grid">{}</ul>'
    return html_page(wrap.format("".join(rows)) + pager(page, catalog.last_page("shop", total), len(ids)), "Shop")


def forum_page(src: Source, page: int) -> str:
    total = src.total()
    ids = catalog.page_ids("forum", page, total)
    rows = "".join(
        f'<tr class="thread" data-id="{i}"><td class="subject"><a href="/t/{i}">{it["title"]}</a></td>'
        f'<td class="author">{it["author"]}</td><td class="replies">{it["replies"]}</td>'
        f'<td><time datetime="{it["created_at"]}"></time></td></tr>'
        for i in ids for it in [catalog.item("forum", i, src.t0)])
    return html_page(f'<table class="threads">{rows}</table>' + pager(page, catalog.last_page("forum", total), len(ids)), "Forum")


def jobs_page(src: Source, page: int) -> str:
    total = src.total()
    ids = catalog.page_ids("jobs", page, total)
    rows = "".join(
        f'<div class="job" data-id="{i}"><a class="job-title">{it["title"]}</a><span class="company">{it["company"]}</span>'
        f'<span class="city">{it["city"]}</span><span class="salary">{it["salary"]}</span>'
        f'<time datetime="{it["created_at"]}"></time></div>'
        for i in ids for it in [catalog.item("jobs", i, src.t0)])
    return html_page(f'<section class="jobs">{rows}</section>' + pager(page, catalog.last_page("jobs", total), len(ids)), "Jobs")


LISTINGS_SHELL = """<!DOCTYPE html><html><head><meta charset="utf-8"><title>Listings</title>
<meta name="client-token" content="{token}"></head><body><div id="app">Loading…</div>
<script>
const page = new URLSearchParams(location.search).get('page') || '1';
fetch('/api/listings?page=' + page, {{headers: {{'X-Client-Token': document.querySelector('meta[name=client-token]').content}}}})
  .then(r => r.json()).then(d => {{
    document.getElementById('app').innerHTML = d.items.map(it =>
      `<div class="listing" data-id="${{it.id}}"><b class="t">${{it.title}}</b><i class="c">${{it.city}}</i>` +
      `<span class="p">${{it.price}}</span><time datetime="${{it.created_at}}"></time></div>`).join('') +
      `<span class="last" data-page="${{d.last_page}}"></span><footer data-count="${{d.items.length}}"></footer>`;
  }});
</script></body></html>"""

NEWS_ARTICLE = """<!DOCTYPE html><html><head><meta charset="utf-8"><title>{title}</title><style>
body{{font-family:Georgia,serif;margin:0;background:#faf7f0;color:#222}} header{{background:#7a1f1f;color:#fff;padding:18px 32px;font:700 22px Arial}}
main{{max-width:760px;margin:24px auto;padding:0 24px}} h1{{font-size:34px;line-height:1.15}} .meta{{color:#666;font:14px Arial}}
.fig{{height:220px;border-radius:8px;background:linear-gradient(135deg,hsl({hue},60%,55%),hsl({hue2},60%,35%));margin:18px 0}}
p{{font-size:18px;line-height:1.6}}</style></head><body><header>The Daily Lab</header><main>
<h1>{title}</h1><div class="meta">Published <time datetime="{created}">{created}</time> · {words} words</div>
<div class="fig"></div><div id="article-body">Loading…</div></main>
<script>setTimeout(() => {{ const b = document.getElementById('article-body');
b.innerHTML = {paragraphs}; b.classList.add('ready'); }}, {delay});</script></body></html>"""


# ---------------------------------------------------------------- app

def make_app(name: str, t0: float, plan: dict) -> web.Application:
    src = Source(name, t0, plan)
    app = web.Application()
    app["src"] = src

    @web.middleware
    async def faults(request, handler):
        if request.path.startswith("/__"):
            return await handler(request)
        src.stats["requests"] += 1
        if time.time() < src.down_until:
            src.stats["5xx"] += 1
            return web.Response(status=503, text="down for maintenance")
        if name == "jobs":  # the anti-bot guard
            if time.monotonic() < src.blocked_until or src.over_rate():
                if time.monotonic() >= src.blocked_until:
                    src.blocked_until = time.monotonic() + config.JOBS_BLOCK_SECONDS
                src.stats["blocked"] += 1
                # half the challenges come back as 200: a scraper that only checks the status stores junk
                return web.Response(status=403 if src.rng.random() < 0.5 else 200, text=CHALLENGE, content_type="text/html")
        elif src.over_rate():
            src.stats["429"] += 1
            return web.Response(status=429, text="too many requests", headers={"Retry-After": "1"})
        if name == "market" and config.MARKET_OUTAGE_EVERY > 0:
            phase = (time.time() - t0) % config.MARKET_OUTAGE_EVERY
            if config.MARKET_OUTAGE_EVERY - config.MARKET_OUTAGE_SECONDS <= phase:
                src.stats["5xx"] += 1
                return web.Response(status=503, text="upstream unavailable")
        r = src.rng.random()
        if r < config.FAULTS["error_5xx"]:
            src.stats["5xx"] += 1
            return web.Response(status=src.rng.choice([500, 502, 503]), text="server error")
        if r < config.FAULTS["error_5xx"] + config.FAULTS["slow"]:
            src.stats["slow"] += 1
            await asyncio.sleep(src.rng.uniform(*config.SLOW_SECONDS))
        resp = await handler(request)
        if (r > 1 - config.FAULTS["truncated"] and isinstance(resp, web.Response) and resp.text
                and resp.content_type == "text/html"):
            src.stats["truncated"] += 1
            cut = int(len(resp.text) * src.rng.uniform(0.4, 0.9))
            return web.Response(status=200, text=resp.text[:cut], content_type="text/html")
        src.stats["ok"] += 1
        return resp

    app.middlewares.append(faults)

    def page_of(request) -> int:
        try:
            return max(1, int(request.query.get("page", "1")))
        except ValueError:
            return 1

    async def stats(request):
        return web.json_response({"source": name, "total": src.total(), "layout": src.layout(), **src.stats})

    async def down(request):  # test hook: the source answers 503 for N seconds
        src.down_until = time.time() + float(request.query.get("seconds", "60"))
        return web.json_response({"down_until": src.down_until})

    app.router.add_get("/__stats", stats)
    app.router.add_post("/__down", down)

    if name in ("shop", "jobs"):
        body = shop_page if name == "shop" else jobs_page

        async def listing(request):
            return web.Response(text=body(src, page_of(request)), content_type="text/html")
        app.router.add_get("/", listing)

    elif name == "market":
        async def api(request):
            if request.headers.get("X-Api-Key") != config.MARKET_API_KEY:
                src.stats["unauthorized"] += 1
                return web.json_response({"error": "missing or wrong API key"}, status=401)
            total = src.total()
            limit = config.SOURCES["market"]["page_size"]
            if "after" in request.query:  # oldest first, from a cursor: the full crawl
                after = int(request.query["after"])
                ids = list(range(after + 1, min(total, after + 1 + limit)))
            else:  # newest first: the head, for new items
                ids = list(range(total - 1, max(-1, total - 1 - limit), -1))
            items = [catalog.item("market", i, src.t0) for i in ids]
            nxt = ids[-1] if "after" in request.query and ids and ids[-1] < total - 1 else None
            return web.json_response({"items": items, "next_after": nxt, "total": total})
        app.router.add_get("/api/items", api)

    elif name == "forum":
        def session_ok(request) -> bool:
            sid = request.cookies.get("sid")
            return sid is not None and src.sessions.get(sid, 0) > time.time()

        async def login_form(request):
            token = secrets.token_hex(8)
            src.csrf.add(token)
            return web.Response(text=html_page(
                f'<form method="post" action="/login"><input type="hidden" name="csrf" value="{token}">'
                f'<input name="user"><input name="password" type="password"></form>', "Login"), content_type="text/html")

        async def login(request):
            form = await request.post()
            if form.get("csrf") not in src.csrf or form.get("user") != config.FORUM_USER \
                    or form.get("password") != config.FORUM_PASSWORD:
                return web.Response(status=403, text="bad login")
            src.csrf.discard(form.get("csrf"))
            sid = secrets.token_hex(16)
            src.sessions[sid] = time.time() + config.FORUM_SESSION_SECONDS
            src.stats["login"] += 1
            resp = web.Response(status=302, headers={"Location": "/threads"})
            resp.set_cookie("sid", sid)
            return resp

        async def threads(request):
            if not session_ok(request):
                src.stats["login_redirect"] += 1
                raise web.HTTPFound("/login")
            return web.Response(text=forum_page(src, page_of(request)), content_type="text/html")
        app.router.add_get("/login", login_form)
        app.router.add_post("/login", login)
        app.router.add_get("/threads", threads)

    elif name == "listings":
        token = secrets.token_hex(12)

        async def shell(request):
            return web.Response(text=LISTINGS_SHELL.format(token=token), content_type="text/html")

        async def data(request):
            if request.headers.get("X-Client-Token") != token:
                src.stats["unauthorized"] += 1
                return web.json_response({"error": "forbidden"}, status=403)
            total = src.total()
            page = page_of(request)
            ids = catalog.page_ids("listings", page, total)
            return web.json_response({"items": [catalog.item("listings", i, src.t0) for i in ids],
                                      "last_page": catalog.last_page("listings", total)})
        app.router.add_get("/", shell)
        app.router.add_get("/api/listings", data)

    elif name == "news":
        async def index(request):
            total = src.total()
            page = page_of(request)
            ids = catalog.page_ids("news", page, total)
            rows = "".join(f'<li class="story" data-id="{i}"><a href="/articles/{i}">{it["title"]}</a>'
                           f'<time datetime="{it["created_at"]}"></time></li>'
                           for i in ids for it in [catalog.item("news", i, src.t0)])
            return web.Response(text=html_page(f'<ul class="stories">{rows}</ul>' +
                                               pager(page, catalog.last_page("news", total), len(ids)), "News"),
                                content_type="text/html")

        async def article(request):
            i = int(request.match_info["id"])
            if i >= src.total():
                raise web.HTTPNotFound()
            it = catalog.item("news", i, src.t0)
            paras = json.dumps("".join(f"<p>Paragraph {k + 1} of story {i}. " + "Lorem ipsum dolor sit amet. " * 6 + "</p>"
                                       for k in range(4)))
            return web.Response(text=NEWS_ARTICLE.format(title=it["title"], created=it["created_at"], words=it["words"],
                                                         hue=i * 37 % 360, hue2=(i * 37 + 60) % 360,
                                                         paragraphs=paras, delay=100 + i % 5 * 100),
                                content_type="text/html")
        app.router.add_get("/", index)
        app.router.add_get("/articles/{id}", article)
    return app
