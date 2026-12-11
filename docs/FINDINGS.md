# Findings

Each problem below was found by a measurement: a run compared with the simulator's truth, or an alert timeline
compared with the faults injected. Each one has its fix and the number before and after. The raw results are in
[`results/runs/`](../results/runs).

| # | What went wrong | Found by | Before | After |
|---|---|---|---|---|
| F1 | One block slowed the collector to its floor | completeness vs truth | jobs 41.3% complete | 100% |
| F2 | The API crawl ran one request at a time | crawl time | market 348 s | 86–147 s |
| F3 | The oldest items were never collected | missing ids vs truth | 137 missing | 0 |
| F4 | A worker crash made the collector learn the block again | alert timeline | blocked again 2 min after failover | blocked once |
| F5 | Some faults were invisible or slow to see | alert timeline | outage seen after 80 s; Kafka outage not seen | 28 s; 17 s |
| F6 | A Kafka outage lost the pages fetched while it lasted | completeness vs truth | 154 items lost | 0 |
| F7 | Some articles were captured twice | screenshot index | 253 double captures | 0 |

## F1: one block slowed the collector to its floor

**Seen:** the first full run stored 1.09 million items with no wrong value, but only 41.3% of the "jobs" source.
**Cause:** "jobs" blocks a client that goes above 25 requests/s. When it blocks, about 60 requests are already in
flight and all of them come back as challenge pages. The limiter treated each one as a new block and halved its
speed each time: one block took the pace from 25 to 0.5 requests/s, where it stayed.
**Fix:** a 429 or a block slows the pace once per episode; answers that arrive during the pause are ignored.
**After:** the pace drops once to 14 requests/s, then climbs back and stays just under the learned ceiling
(22.7 requests/s); "jobs" is 100% complete.

## F2: the API crawl ran one request at a time

**Seen:** the market API (600,000 items) took 348 s to crawl while its rate limit allowed much more.
**Cause:** a cursor API gives the next cursor only in the previous answer, so one chain is strictly serial.
**Fix:** the first answer gives the total; the id range is cut into 8 chains that run side by side, each stopping at
its upper bound.
**After:** 86 s alone, 147 s alongside the other sources.

## F3: the oldest items were never collected

**Seen:** after F1 and F2, 137 items were still missing, and all were the oldest of their source (ids 0, 1, 2...).
**Cause:** the lists are newest first. The crawl reads the number of pages once, at the start; while it runs, new
items push the oldest ones onto pages that did not exist yet. The completeness check did not see it either: it
looked for holes between the oldest and the newest stored id, and a missing tail is not a hole.
**Fix:** the last page of a crawl checks the pager again and follows any new pages; the completeness check also asks
for the page after the oldest stored item every 20 s.
**After:** 0 missing on all six sources, in the plain run and in the run with failures.

## F4: a worker crash made the collector learn the block again

**Seen:** in the failure run, "jobs" was blocked at 78 s (expected: that is how the ceiling is learned). Worker 1
was killed at 150 s, another worker took "jobs" over, and "jobs" was blocked again at 282 s.
**Cause:** the learned ceiling lived in the memory of the worker that died.
**Fix:** a worker that learns a ceiling writes it to a compacted Kafka topic, `pace`, one record per source; a
worker that receives a source reads it first.
**After:** in the final failure run, worker 2 took "jobs" over and adopted the learned 21.6 requests/s (and again
after the restart for the parser fix); "jobs" was blocked once in the whole run.

## F5: some faults were invisible or slow to see

**Seen:** the market API went down at 502 s; the first alert came 80 s later (LowSuccessRate needs a 2-minute
window and 1 minute of confirmation). The Kafka broker restart raised no alert. Alerts still firing from the
previous run were counted as detections of this one.
**Fix:** a `SourceErrors` alert (more than half of the requests fail, over 30 s, confirmed for 10 s); Prometheus
scrapes the broker and `KafkaDown` fires when it stops answering; detection times come from Prometheus' own alert
history, counting only alerts that started during the run.
**After:** the 150 s market outage was seen after 28 s (`SourceErrors`); a 30 s broker outage was seen after 17 s
and cleared 9 s after the broker came back. (A plain `docker restart` of the broker takes about 3 s: shorter than
the 5 s scrape interval, so no alert, and nothing was lost. The test now stops the broker for 30 s.)

## F6: a Kafka outage lost the pages fetched while it lasted

**Seen:** in the failure run with the broker stopped for 30 s, 154 items were missing, all published between 746 s
and 763 s: the broker stopped at 751 s.
**Cause:** a page fetched during the outage could not be written to Kafka; writing the task to the dead-letter
topic failed too (same broker), and the `finally` block marked the task as done anyway. Its offset was committed,
so nobody did it again. The "at-least-once" promise was broken exactly when it mattered.
**Fix:** a task is marked done only after its result (or its dead letter) is in Kafka. While Kafka is down the
worker waits and retries with backoff; if it stops first, the offset stays uncommitted and the next owner redoes it.
The browser worker rewinds a batch it could not finish.
**Then:** the next run lost 27 shop items instead of 154: no write failed this time (the client buffered through
the outage), but the refresh reads only the newest page, 25 s of shop items, and the broker was down for 30 s. The
completeness check is there for this, and did not run: it waited for the source's queue to be exactly empty, and
after the broker restart one partition kept a lag of 1 with nothing left to consume. The check now runs when 10
tasks or fewer are waiting (repairs are cheap to repeat: deduplication absorbs them).
**After:** the final failure run (worker killed, redesign, API outage, 30 s broker outage) stored 1,115,258 items,
all correct, 0 missing.

## F7: some articles were captured twice

**Seen:** 3,342 successful captures for 3,089 articles; 253 articles had two files' worth of work.
**Cause:** the same article can arrive twice in one batch (from a list page and from a refresh). Both copies checked
"does the file exist?" before either had written it.
**Fix:** the article id is claimed in memory before the capture, and released if the capture fails.
**After:** 3,089 captures for 3,089 articles.
