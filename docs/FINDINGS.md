# Findings

Each problem below was found by a measurement: a run compared with the simulator's truth, or an alert timeline
compared with the faults injected. Each one has its fix and the number before and after. The raw results are in
[`results/runs/`](../results/runs).

| # | What went wrong | Found by | Before | After |
|---|---|---|---|---|
| F1 | One block slowed the collector to its floor | completeness vs truth | jobs 41.3% complete | 100% |
| F2 | The API crawl ran one request at a time | crawl time | market 348 s | 86–147 s |
| F3 | The oldest items were never collected | missing ids vs truth | 137 missing | 0 |
| F4 | A worker crash made the collector learn the block again | alert timeline | blocked again 2 min after failover | __F4__ |
| F5 | Some faults were invisible or slow to see | alert timeline | outage seen after 80 s; Kafka restart not seen | __F5__ |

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
**After:** __F4_AFTER__

## F5: some faults were invisible or slow to see

**Seen:** the market API went down at 502 s; the first alert came 80 s later (LowSuccessRate needs a 2-minute
window and 1 minute of confirmation). The Kafka broker restart raised no alert. Alerts still firing from the
previous run were counted as detections of this one.
**Fix:** a `SourceErrors` alert (more than half of the requests fail, over 30 s, confirmed for 10 s); Prometheus
scrapes the broker and `KafkaDown` fires when it stops answering; detection times come from Prometheus' own alert
history, counting only alerts that started during the run.
**After:** __F5_AFTER__
