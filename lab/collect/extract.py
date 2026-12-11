"""Turn a response into items, and refuse anything that does not look right.

Checks, in this order, for every page:
1. a challenge page ("Checking your browser") is a block, even when it comes with status 200;
2. a page without its footer, or with fewer items than the footer announces, is truncated: retry it;
3. a page whose footer announces items but where no known layout matches is a layout change: stop, send the
   page to the dead-letter topic, and raise the alarm (retrying the same parser would only repeat the failure);
4. every item must pass field checks (number formats, dates), or the page is refused.

Known layouts are listed per source. A new layout is added as a new entry, and the pages that failed meanwhile are
replayed from the dead-letter topic, so a site redesign costs time but no data.
"""
import os
import re

from selectolax.lexbor import LexborHTMLParser as HTMLParser

from lab.collect.tasks import PermanentError, TransientError

PRICE = re.compile(r"^\d+(\.\d{2})?$")
ISO = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")
CHALLENGE_MARKERS = ("Checking your browser", "challenge-stage", "Just a moment...")


def check_not_challenge(text: str):
    if any(m in text for m in CHALLENGE_MARKERS):
        raise TransientError("blocked", "challenge page")


def footer(tree) -> tuple[int, int | None]:
    """(items announced, last page) from the page footer; a missing footer means a truncated page."""
    f = tree.css_first("footer[data-count]")
    if f is None:
        raise TransientError("truncated", "no footer")
    last = tree.css_first("span.last[data-page]")
    return int(f.attributes["data-count"]), int(last.attributes["data-page"]) if last else None


def _text(node, sel: str) -> str:
    n = node.css_first(sel)
    return n.text(strip=True) if n else ""


def _attr(node, sel: str, name: str) -> str:
    n = node.css_first(sel) if sel else node
    return (n.attributes.get(name) or "") if n else ""


# ------------------------------------------------------------------ shop layouts

def shop_v1(tree):
    for n in tree.css("article.product-card"):
        yield {"id": int(n.attributes["data-id"]), "title": _text(n, "h2.title"), "price": _text(n, "span.price"),
               "currency": _attr(n, "span.price", "data-currency"), "in_stock": _text(n, "span.stock") == "in stock",
               "created_at": _attr(n, "time", "datetime")}


def shop_v2(tree):
    for n in tree.css("li.item-tile"):
        yield {"id": int(n.attributes["data-sku"]), "title": _text(n, "h3"), "price": _attr(n, "div.cost", "data-amount"),
               "currency": _attr(n, "div.cost", "data-cur"), "in_stock": _text(n, "p.availability") == "in stock",
               "created_at": _attr(n, "time", "datetime")}


# The v2 parser is the "fix" an engineer would write after the alarm. It ships switched off, so the layout-change
# scenario can show the alarm, the fix and the replay; LAB_EXTRA_LAYOUTS=shop:v2 switches it on.
SHOP_LAYOUTS = [("v1", shop_v1)]
if "shop:v2" in os.environ.get("LAB_EXTRA_LAYOUTS", ""):
    SHOP_LAYOUTS.append(("v2", shop_v2))


def forum_v1(tree):
    for n in tree.css("tr.thread"):
        yield {"id": int(n.attributes["data-id"]), "title": _text(n, "td.subject a"), "author": _text(n, "td.author"),
               "replies": int(_text(n, "td.replies") or -1), "created_at": _attr(n, "time", "datetime")}


def jobs_v1(tree):
    for n in tree.css("div.job"):
        yield {"id": int(n.attributes["data-id"]), "title": _text(n, "a.job-title"), "company": _text(n, "span.company"),
               "city": _text(n, "span.city"), "salary": _text(n, "span.salary"), "created_at": _attr(n, "time", "datetime")}


def news_v1(tree):
    for n in tree.css("li.story"):
        yield {"id": int(n.attributes["data-id"]), "title": _text(n, "a"), "created_at": _attr(n, "time", "datetime")}


def listings_dom(tree):  # the page after JavaScript ran (browser mode)
    for n in tree.css("div.listing"):
        yield {"id": int(n.attributes["data-id"]), "title": _text(n, "b.t"), "city": _text(n, "i.c"),
               "price": _text(n, "span.p"), "created_at": _attr(n, "time", "datetime")}


LAYOUTS = {"shop": SHOP_LAYOUTS, "forum": [("v1", forum_v1)], "jobs": [("v1", jobs_v1)], "news": [("v1", news_v1)],
           "listings": [("dom", listings_dom)]}


def validate(source: str, it: dict) -> dict:
    ok = bool(it.get("title")) and ISO.match(it.get("created_at", "")) is not None
    if source in ("shop", "market"):
        ok = ok and PRICE.match(str(it.get("price", ""))) is not None
    if source == "shop":
        ok = ok and it.get("currency") in ("EUR", "USD", "MAD", "CHF")
    if source in ("listings", "jobs"):
        ok = ok and str(it.get("price", it.get("salary", ""))).isdigit()
    if source == "forum":
        ok = ok and it.get("replies", -1) >= 0
    if not ok:
        raise PermanentError("invalid_item", f"{source} {it}")
    return it


def html_page(source: str, text: str) -> tuple[list[dict], int | None, str]:
    """Items, last page, layout name. Raises TransientError (blocked, truncated) or PermanentError (layout)."""
    check_not_challenge(text)
    tree = HTMLParser(text)
    announced, last = footer(tree)
    for name, parser in LAYOUTS[source]:
        items = list(parser(tree))
        if items:
            if len(items) != announced:
                raise TransientError("truncated", f"{len(items)} of {announced} items")
            return [validate(source, it) for it in items], last, name
    if announced == 0:
        return [], last, "empty"
    raise PermanentError("layout", f"{source}: footer announces {announced} items, no known layout matches")


def json_items(source: str, items: list[dict]) -> list[dict]:
    return [validate(source, it) for it in items]
