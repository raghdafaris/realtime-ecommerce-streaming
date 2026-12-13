# Proof log

Evidence collected while building, for the README.

## 1. Kafka broker restart mid-stream (13 Dec 2026)
- Setup: generator ~20 events/s, bronze stream (10 s trigger), Kafka data on a Docker volume.
- Action: `docker compose restart kafka` while everything was running.
- During the outage: Spark logged "Broker may not be available" and retried; no crash.
- After restart: offsets continued (clicks partitions 1177/1085/1125 -> 1337/1231/1296), never reset.
- Recovery: slow batch during the outage (33 s), next batch absorbed the backlog (557 rows vs ~200 normal).
- Generator after restart: sent=6710 acked=6709 failed=0 (producer buffered events during the outage and delivered them; acks=all + idempotence).

## Lessons learned the hard way
- Delta tables + checkpoints on a Windows bind mount: ~50 s per 10 s batch. Moved to Docker volumes: batches ~10 s.
- Kafka without a volume lost all events when its container was recreated. Added `kafka-data` volume.
- A checkpoint must match its source: after Kafka was reset, the old bronze checkpoint pointed at offsets that no longer existed, so the checkpoint and tables were reset together.
- Memory limits per container (Kafka 1 GB, Spark 2 GB, UI 512 MB) after Docker froze from memory pressure.

## Silver layer (13 Dec 2026, GitHub Codespaces 2-core / 8 GB)

Why Codespaces: the local laptop has 3.9 GB RAM. Docker got ~1.5 GB, so Kafka + two Spark JVMs
swapped constantly (GBs of disk reads, first silver batch never finished). Same compose file runs
unchanged in Codespaces.

- First batch: 67 s (JVM warm-up, three queries compiling). Later batches 10-15 s on a 10 s trigger.
- Watermark tracks ~10 minutes behind the newest event (e.g. 21:45:00 at 21:55:30).
- `late_dropped` > 0 in most batches: generator events 10-15 min late are dropped; 2-10 min late are kept.
- Batch 0: clicks in=1431 -> 1390 unique valid; orders in=263 -> 255 (rest = bad events + duplicates).
- Dead-letter topic `events-dlq` after ~3 minutes: invalid_json 30, missing_event_time 18, invalid_amount 6.
  Each record keeps reject_reason, source topic/partition/offset and the raw payload.

## Gold layer, first run (13 Dec 2026, Codespaces 2-core / 8 GB)

- Batch 0 read all silver history: sales 2,741 orders -> 28 one-minute windows; funnel 9,703 clicks -> 33 windows; product_sales 257 rows. Took 160 s.
- Later batches: 60-80 s against a 30 s trigger (stable, not growing).
- Gold state stays bounded: sales windows held in state 28 -> 17 -> 13 -> 14 (watermark closes old minutes).
- docker stats: CPU ~210% of 200% (gold 65%, silver 53%, bronze 48%, kafka 43%; kafka-ui idle).
  spark-gold memory 1.43 / 1.5 GB (95%) -> GC pressure. Raised gold mem_limit to 2 GB.
- Conclusion: CPU-bound on 2 cores. Next: same pipeline on a 4-core codespace for comparison.

## Full machine restart (13 Dec 2026): 2-core -> 4-core codespace

- Codespace stopped and restarted on new hardware (4 cores / 16 GB). Docker volumes survived.
- Kafka, bronze, silver and gold all resumed from their checkpoints; gold logged
  "Reading snapshot file and delta files" = restoring its aggregation state (version 12)
  instead of recomputing or double-counting.

## Capacity comparison: gold batch time (30 s trigger)

| Machine | Gold batch time | Keeps up? |
|---|---|---|
| Codespaces 2-core / 8 GB | 60-80 s | No (stable, but ~2 min end-to-end delay) |
| Codespaces 4-core / 16 GB | ~28 s (catch-up batch after restart: 31 s, 923 orders) | Yes |

Bottleneck was CPU: four JVMs (Kafka + three Spark apps) on 2 cores.

## Dashboard (13 Dec 2026, 4-core codespace, 22:35 UTC)

- Streamlit reads gold Delta tables with delta-rs (no Spark); refreshes every 10 s.
- Last 5 min: revenue $476,922 CAD, 1,156 orders, AOV $412.56, conversion 30.7%.
- Spike alert fired: 22:33 UTC, 393 orders vs recent median 164 (2.4x).
- 8 spikes detected in 30 min; the generator injects one every 3 min (10 per 30 min) -> 8/10 caught at a 2x threshold.
- Gold freshness on screen: last updated 35 s ago (30 s trigger).
- Note: conversion is high because the generator's order share (~15%) is far above real e-commerce (~2-3%). Simulated, not realistic.

## Crash test: silver killed with SIGKILL (13 Dec 2026, 4-core codespace)

Measured with `tools/measure.py` (reads the Delta tables directly).

| When | bronze rows | silver.clicks | silver.orders | dupes (clicks / orders) |
|---|---|---|---|---|
| Before `docker kill spark-silver` | 51,879 | 39,067 | 11,006 | 0 / 0 |
| ~1 min after restart (still starting) | 53,084 | 39,067 | 11,006 | 0 / 0 |
| ~2 min after restart (caught up) | 54,494 | 40,769 | 11,647 | 0 / 0 |

- Silver resumed from its checkpoint and caught up; no event_id appears twice in either table.
- Generator deliberately resends 2% of events, and the pipeline was restarted several times today: still 0 duplicates.
- Median latency: Kafka -> bronze ~6 s; Kafka -> silver ~24 s (10 s + 20 s triggers).
  p95/max in this window include restart catch-up, so they are not steady-state numbers.

## Steady-state latency (13 Dec 2026 ~23:05 UTC, 4-core codespace, no restarts in window)

| Path | rows (total) | p50 | p95 | max | dupes |
|---|---|---|---|---|---|
| Kafka -> bronze | 81,524 | 5.0 s | 9.5 s | 10.0 s | - |
| Kafka -> silver.clicks | 60,592 | 20.3 s | 29.3 s | 30.6 s | 0 |
| Kafka -> silver.orders | 17,542 | 20.4 s | 29.3 s | 30.4 s | 0 |

Max latency matches the trigger design: bronze <= 10 s trigger; silver <= 10 s + 20 s.
Input rate: generator at 20 events/s.
