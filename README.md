# Scraping at Scale Lab

A distributed web collector built around Kafka, tested against a local "hostile web" whose true content is known.
Every number on this page comes from a run that compared what was stored with that truth.

**1,111,373 items collected in 10 minutes from 6 sources: all correct, none missing, no duplicates in the store.**
**The same, with a worker killed, a site redesign, an API outage and a 30 s broker outage injected during the run:
1,115,258 items, 0 wrong, 0 missing.**

![Grafana during the failure run](docs/grafana-scenarios.png)

## What it covers

| Need | How the lab does it | Measured |
|---|---|---|
| Millions of items | async workers, pages as Kafka messages, DuckDB store | 1.11 M items, crawl of all 6 sources done in 245 s |
| API or browser? | the JavaScript site's internal API is read directly; Playwright only where a browser is needed | API 2.7× faster than the browser on the same 200 pages, same items ([benchmark](#api-or-browser)) |
| Logins | form login with CSRF token, session that expires every 90 s, re-login | 421 requests met an expired session, 12 logins, forum 100% complete |
| Anti-bot, rate limits | challenge pages detected (also with status 200), 429 + Retry-After, adaptive pace that learns a ceiling | jobs: blocked once, then stays at 22.7 req/s under the 25 req/s limit |
| Queues, recovery | Kafka: per-source partitions, offsets committed only after the work is safe, dead-letter topic + replay | worker killed: 0 items lost, its sources moved to the others in seconds |
| Deduplication | primary key (source, id); duplicates counted, never stored | 711,799 duplicates received and ignored in the failure run; 2 crawls of a real site → 1,000 rows |
| Completeness | the store is checked for missing ids; missing pages are queued again | 137 missing → 0 (finding F3) |
| Monitoring | Prometheus metrics, Grafana dashboard, 9 alert rules | detection times below |
| Screenshots at scale | Playwright page pool, refuses blank captures, skips already captured pages | 3,089 articles captured in the failure run, 0 twice, 3.5 per second with 6 browser pages |
| An existing engine | a Scrapy spider adapted with a middleware and a pipeline that feed the same Kafka pipeline | 1,000 / 1,000 books from books.toscrape.com |

## How it works

```mermaid
flowchart LR
  S[scheduler] -->|tasks| T[(Kafka: tasks<br/>1 partition per source)]
  T --> W1[worker 1] & W2[worker 2] & W3[worker 3]
  W1 & W2 & W3 -->|HTTP| WEB[6 simulated sites]
  W1 & W2 & W3 -->|pages of items| I[(Kafka: items)]
  W1 & W2 & W3 -->|next pages| T
  W1 & W2 & W3 -->|gave up| D[(Kafka: dead letters)]
  W1 & W2 & W3 <-->|learned pace| P[(Kafka: pace)]
  W1 & W2 & W3 -->|screenshots, rendering| B[(Kafka: browser)] --> PW[Playwright pool]
  I --> K[sink: DuckDB, dedup, completeness check]
  K -->|missing pages| T
  D -->|after a fix| R[replay] --> T
```

- **One partition per source.** A source's pace is decided by the one worker that owns it, so politeness never
  depends on how many workers run. Kafka moves the partition to another worker when one dies.
- **At-least-once, then deduplicated.** A task's offset is committed only when everything it produced is in Kafka;
  a crash repeats work, never loses it. The store's primary key turns repeats into counted duplicates.
- **One Kafka message per page**, not per item: 22,000 messages for 1.1 million items in the failure run, instead
  of 1.1 million.
- **Errors are sorted.** Timeouts, 5xx, 429 and blocks are retried with backoff (blocks and 429 slow the source down
  and do not use up retries). A page that no parser understands, or an item that fails validation, is not retried:
  it goes to the dead-letter topic, and the alert says so.

## The hostile web

Six local sites (aiohttp), each with its own trap. Their content is computed from a seed, so the truth of any item
at any time is known; new items are published during the run.

| Source | Size | What it does to a collector |
|---|---|---|
| shop | 300,000 items | HTML; changes its page layout during the failure run |
| market | 600,000 items | JSON API with a key; 60 req/s limit with 429 + Retry-After; down 20 s every 5 min |
| forum | 60,000 items | login form with CSRF token; the session expires every 90 s |
| listings | 100,000 items | the page is an empty shell filled by JavaScript; its internal API needs a token from the page |
| jobs | 40,000 items | anti-bot guard: above 25 req/s, a 20 s block with a challenge page (status 403 or 200) |
| news | 3,000 articles | articles to screenshot; the body appears only after the page's script runs |

On every site: 2% of answers are 5xx, 1% are slow (2–5 s), 0.5% are cut in the middle (caught by a footer that
announces the item count).

## Failure run: what was injected, what was seen

15 minutes, 3 workers, everything running. Detection time = first alert of Prometheus' history minus the moment
of the fault.

| Fault (time) | What it did | First alert | Seen after | Outcome |
|---|---|---|---|---|
| Worker 1 killed without warning (150 s) | its sources stop until Kafka gives them to another worker | `CollectorDown` | 22 s | the next owner of "jobs" adopted the learned pace (21.6 req/s): no new block, nothing lost |
| Shop redesigns its pages (240 s) | no parser matches: 26 pages to the dead-letter topic | `LayoutChanged` | 22 s | v2 parser deployed at 421 s, 27 dead letters replayed; new shop items flowing again 25 s later |
| Market API down for 150 s (500 s) | 503 on every call; 11 tasks give up | `SourceErrors` | 28 s | after it came back, the completeness check found the gap and refilled it |
| Kafka broker stopped for 30 s (751 s) | no task can be written or read | `KafkaDown` | 17 s | workers waited; the alert cleared 9 s after the broker restarted; nothing lost |
| (built in) jobs anti-bot guard | 20 s block when a client goes over 25 req/s | `Blocked` | at 118 s | one block in the whole run; ceiling learned |

**Result: 1,115,258 items, all correct, 0 missing; all six sources 100% complete.**
Raw data: [`results/runs/05-failures-final.json`](results/runs/05-failures-final.json).

## Findings

Seven problems were found by measuring, not by reading the code: [docs/FINDINGS.md](docs/FINDINGS.md).
The first full run looked fine (1.09 M items, 0 wrong) until it was compared with the truth: one source was 41%
complete, and the oldest items of every source were missing.

## API or browser?

The "listings" site sends an empty page; its JavaScript then calls an internal API with a token found in the page.
Two ways to collect it, on the same 200 pages with 6 at a time ([`tools/bench_listings.py`](tools/bench_listings.py)):

| | Pages/s | Notes |
|---|---|---|
| Internal API (token read from the page, then JSON) | 25.6 | one request per page |
| Browser (Playwright renders, then the DOM is read) | 9.6 | 16 reloads: when the page's own API call fails, the page stays empty and only a timeout tells |

Same items both ways (7,877 compared, all identical). The lab reads the API and keeps the browser for what needs
one: screenshots, and the render mode (`LAB_LISTINGS_MODE=browser`) kept to compare. The browser's extra CPU and
memory were not measured.

## Real website: Scrapy

[`lab/real/books.py`](lab/real/books.py) runs Scrapy on books.toscrape.com, a site made for scraping practice:
robots.txt obeyed, 2 requests at a time, AutoThrottle, a User-Agent that says what it is. A downloader middleware
reuses the lab's challenge detection; an item pipeline validates the items and sends them to the same Kafka topic,
in the same envelope, so the sink stores and deduplicates them like the rest. Result: 1,000 of 1,000 books in 47 s,
0 invalid; a second crawl sends 1,000 more, all counted as duplicates: 1,000 rows in the store.

## Run it

Requires Docker and Python 3.14.

```bash
python -m venv .venv && .venv/Scripts/activate      # Linux: source .venv/bin/activate
pip install -r requirements.txt && playwright install chromium
docker compose up -d                                 # Kafka (Redpanda), Prometheus :9090, Grafana :3000
python -m lab.run --minutes 10                       # everything, then the comparison with the truth
python -m lab.run --minutes 15 --kill-worker-at 150 --layout-change shop=240 --fix-layout-at 420 \
  --down market=150@500 --kafka-down 30@750          # the failure run
LAB_SCALE=0.02 python -m lab.run --minutes 3 --no-browser   # small and quick
pytest                                               # 21 unit tests, no network
```

CI runs the unit tests and a 3-minute end-to-end run against a real broker, and fails if any stored item is wrong or
any source is under 99.9% complete.

## Limits

- **The web is simulated and local.** No network latency, no real anti-bot vendor, no CAPTCHA. The throughput shows
  what the pipeline can carry; on real sites the limit is what each site allows, which is the reason for the
  adaptive pace.
- **The lab never bypasses protections.** A challenge page is detected and the collector backs off; it does not
  solve or evade it. That is the only approach I would use on real sites without the owner's agreement.
- **One machine.** Workers are separate processes talking only through Kafka, so they could run on several
  machines, but that was not tested. One broker, no replication.
- **Volumes:** about 1.1 million items per 10-minute run here. Tens of millions per day would mean more partitions
  and workers and a bigger store than a local DuckDB file; I did not measure that.
- **Freshness** is measured for items published during the run (their publication time is known); the alert on
  freshness is "no new item for 2 minutes", not a percentile.

Built with AI assistance (Claude); the design, the runs and the findings were checked step by step.
