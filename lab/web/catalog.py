"""The truth: every item of every simulated source, computed from (seed, source, id), so the simulator and the
evaluator always agree without sharing a database.

Item ids start at 0. At start time T0 a source holds items_at_start(source) items; after that a new item appears
every 60 / new_per_min seconds. Listings are newest first, so new items push older ones to later pages.
"""
import hashlib
from datetime import datetime, timezone

from lab import config

CITIES = ["Casablanca", "Rabat", "Tangier", "Marrakesh", "Fes", "Agadir", "Paris", "Lyon", "Madrid", "Geneva"]
WORDS = ["blue", "fast", "solid", "compact", "smart", "classic", "silent", "light", "pro", "eco", "urban", "prime"]
NOUNS = ["lamp", "chair", "phone", "jacket", "kettle", "bike", "desk", "watch", "speaker", "backpack", "camera"]
COMPANIES = ["Atlas Data", "Noor Systems", "Riad Labs", "Sahara Cloud", "Medina Soft", "Oasis Analytics"]
JOBS = ["Data Engineer", "QA Analyst", "Backend Developer", "SRE", "Data Analyst", "ML Engineer"]
CURRENCIES = ["EUR", "USD", "MAD", "CHF"]


def _h(source: str, i: int) -> bytes:
    return hashlib.blake2b(f"{config.SEED}:{source}:{i}".encode(), digest_size=16).digest()


def count_at(source: str, t: float, t0: float) -> int:
    """Number of items the source holds at time t (seconds since epoch)."""
    start = config.items_at_start(source)
    if t <= t0:
        return start
    return start + int((t - t0) * config.SOURCES[source]["new_per_min"] / 60)


def created_at(source: str, i: int, t0: float) -> float:
    start = config.items_at_start(source)
    if i < start:
        return t0 - (start - i) * 3.0  # existing items: one every 3 s before the start
    return t0 + (i - start) * 60 / config.SOURCES[source]["new_per_min"]


def iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def item(source: str, i: int, t0: float) -> dict:
    """The item with id i, as the collector should store it."""
    b = _h(source, i)
    n = int.from_bytes(b, "big")
    base = {"id": i, "created_at": iso(created_at(source, i, t0))}
    if source == "shop":
        base |= {"title": f"{WORDS[b[0] % 12].title()} {NOUNS[b[1] % 11]} {b[2] % 90 + 10}",
                 "price": f"{(n % 50_000) / 100 + 1:.2f}", "currency": CURRENCIES[b[3] % 4], "in_stock": b[4] % 5 != 0}
    elif source == "market":
        base |= {"title": f"{NOUNS[b[0] % 11]}-{b[1]:02x}{b[2]:02x}", "price": f"{(n % 2_000_000) / 100 + 0.5:.2f}",
                 "volume": n % 100_000, "seller": f"seller_{b[3] % 500}"}
    elif source == "forum":
        base |= {"title": f"How to fix my {NOUNS[b[0] % 11]} ({b[1] % 50})", "author": f"user{b[2] * 7 + b[3]}",
                 "replies": b[4] % 120}
    elif source == "listings":
        base |= {"title": f"{WORDS[b[0] % 12].title()} flat, {b[1] % 5 + 1} rooms", "city": CITIES[b[2] % 10],
                 "price": f"{(n % 400_000) + 20_000}"}
    elif source == "jobs":
        base |= {"title": JOBS[b[0] % 6], "company": COMPANIES[b[1] % 6], "city": CITIES[b[2] % 10],
                 "salary": f"{(b[3] % 40 + 20) * 1000}"}
    elif source == "news":
        base |= {"title": f"{WORDS[b[0] % 12].title()} {NOUNS[b[1] % 11]}s are back in {CITIES[b[2] % 10]}",
                 "words": 200 + n % 800}
    return base


FIELDS = {
    "shop": ["id", "title", "price", "currency", "in_stock", "created_at"],
    "market": ["id", "title", "price", "volume", "seller", "created_at"],
    "forum": ["id", "title", "author", "replies", "created_at"],
    "listings": ["id", "title", "city", "price", "created_at"],
    "jobs": ["id", "title", "company", "city", "salary", "created_at"],
    "news": ["id", "title", "words", "created_at"],
}


def page_ids(source: str, page: int, total: int) -> list[int]:
    """Ids shown on a newest-first page (page 1 = newest)."""
    size = config.SOURCES[source]["page_size"]
    hi = total - 1 - (page - 1) * size
    return list(range(hi, max(-1, hi - size), -1))


def last_page(source: str, total: int) -> int:
    size = config.SOURCES[source]["page_size"]
    return max(1, -(-total // size))
