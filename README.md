# Real-time e-commerce streaming pipeline

[![CI](https://github.com/raghdafaris/realtime-ecommerce-streaming/actions/workflows/ci.yml/badge.svg)](https://github.com/raghdafaris/realtime-ecommerce-streaming/actions/workflows/ci.yml)
[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/raghdafaris/realtime-ecommerce-streaming)

Online-shop events (page views, add-to-carts, orders) stream through **Kafka** into a
**Spark Structured Streaming** medallion pipeline on **Delta Lake**, and a live dashboard
shows revenue, conversion and order-spike alerts, refreshed every 10 seconds.

The data is simulated, but the generator deliberately sends the messy parts of real
event streams: **duplicates, late events, broken records and sudden order spikes**.
The pipeline has to handle all four, and every claim below was measured on a running system.

## Architecture

```mermaid
flowchart LR
    G["Event generator<br/>(Python, 20 events/s)<br/>duplicates · late · bad · spikes"]
    subgraph K["Kafka (KRaft)"]
        C[clicks<br/>3 partitions]
        O[orders<br/>3 partitions]
        D[events-dlq]
    end
    subgraph L["Delta Lake"]
        B[(bronze<br/>raw events)]
        S[(silver<br/>clicks · orders)]
        GO[(gold<br/>per-minute metrics)]
    end
    G -->|key = customer_id<br/>acks=all, idempotent| C & O
    C & O -->|Spark, 10 s| B
    B -->|Spark, 20 s<br/>validate · dedup · watermark| S
    B -.->|silver job: rejected + reason| D
    S -->|Spark, 30 s<br/>windowed aggregates + MERGE| GO
    GO --> DB["Streamlit dashboard<br/>KPIs · charts · spike alert"]
```

| Layer | What happens |
|---|---|
| **Kafka** | Events keyed by `customer_id`, so each customer's events stay in order within a partition. Producer uses `acks=all` and idempotence. |
| **Bronze** | Raw Kafka records land in Delta exactly as received, with topic, partition, offset and timestamps. Nothing is dropped. |
| **Silver** | JSON parsed against a schema. Invalid events get a `reject_reason` and go to the `events-dlq` topic with their source offset. Valid events are deduplicated on `event_id` within a 10-minute watermark; events later than that are dropped. |
| **Gold** | One-minute windows: sales (orders, revenue, units, average order value), funnel (page views, add-to-carts) and product sales. Upserted with `MERGE`, so late updates overwrite a minute instead of double-counting it. |
| **Dashboard** | Reads gold with the `deltalake` library (no Spark). Flags a minute as a spike when orders reach 2× the median of the previous 10 minutes. |

## Results (measured)

All numbers come from [`docs/proof-log.md`](docs/proof-log.md), measured in GitHub Codespaces (4 cores / 16 GB) with [`tools/measure.py`](tools/measure.py).

**Steady-state latency** (Kafka timestamp → row committed in Delta, last 10 minutes, ~78,000 events)

| Path | Median | p95 | Max |
|---|---|---|---|
| Kafka → bronze | 5.0 s | 9.5 s | 10.0 s |
| Kafka → silver (validated, deduplicated) | 20.3 s | 29.3 s | 30.6 s |

The maximum matches the trigger design: bronze ≤ its 10 s trigger, silver ≤ 10 s + 20 s.

**Failure tests**

| Test | Result |
|---|---|
| Kill Spark silver with `SIGKILL` mid-stream, restart | Resumed from checkpoint and caught up (clicks 39,067 → 40,769). **0 duplicate `event_id`s.** |
| Stop Kafka while the producer is sending | Producer buffered and delivered everything after Kafka returned: `sent=6710 acked=6709 failed=0` (one event still in flight when the line printed). |
| Move the whole machine (2-core → 4-core codespace) | Every Spark job resumed from its checkpoint; gold restored its open windows from the state store. |
| Duplicates the generator sends on purpose (2%) | 0 duplicates in silver across ~78,000 events. |

**Data quality.** In the first ~3 minutes, the dead-letter topic received 30 `invalid_json`, 18 `missing_event_time` and 6 `invalid_amount` records, each with its original topic, partition and offset so it can be inspected or replayed.

**Spike detection.** The generator injects an order spike every 3 minutes. Over 30 minutes the dashboard flagged 8 minutes as spikes while 10 were injected (e.g. 393 orders vs a median of 164). I haven't yet matched each flag to an injected spike, so precision is not measured; a lower threshold would catch more at the risk of false alarms.

**Capacity.** On 2 cores, gold batches took 60–80 s against a 30 s trigger: four JVMs (Kafka + three Spark apps) were competing for the CPU. On 4 cores they take ~28 s and keep up. On my own 4 GB laptop the stack didn't fit at all, which is why it runs in Codespaces.

## Design decisions

- **Bronze keeps raw strings.** Parsing happens in silver, so a schema bug never loses data; bronze can always be replayed.
- **Dead-letter topic instead of dropping bad rows.** Bad data is visible, countable and replayable.
- **Watermark of 10 minutes.** Bounds both how late an event may arrive and how long dedup state is kept; gold's state stayed at ~13–20 open windows instead of growing.
- **`foreachBatch` + `MERGE` in gold.** A one-minute window keeps changing while late events arrive. Update mode emits new totals and MERGE overwrites the row, so re-running a batch after a crash is idempotent.
- **Different triggers per layer (10 / 20 / 30 s).** Each layer does more work per batch; slower triggers on a small machine kept the pipeline stable.
- **Dashboard reads Delta with delta-rs.** Opening a table takes about a second, with no JVM.

## Run it

**In the browser (recommended):** click **Open in GitHub Codespaces** above (it asks for a 4-core machine), then in the terminal:

```bash
docker compose up -d --build
```

- Dashboard: **Ports** tab → port **8501**
- Kafka UI: port **8080**
- Latency and duplicate check: `docker compose exec -T dashboard python - < tools/measure.py`
- Logs per layer: `docker compose logs -f spark-silver`
- Crash test: `docker kill spark-silver`, wait, `docker compose start spark-silver`, then run the measure script again.

**On your own machine:** Docker with at least ~8 GB of memory for Docker, ideally 4+ CPU cores; same commands.

Stop and delete everything: `docker compose down -v`.

## Tests and CI

```bash
pip install -r requirements-dev.txt
ruff check .
pytest -q
```

15 unit tests cover the silver validation rules and dead-letter payloads (run on a local Spark session), the spike detector, and the generator. GitHub Actions runs lint, tests and a `docker compose config` check on every push.

## Project structure

```
generator/            Kafka producer with duplicates, late and bad events, spikes
spark/jobs/
  bronze.py           Kafka -> bronze Delta
  silver_logic.py     parsing + validation rules (unit-tested)
  silver.py           bronze -> silver + dead-letter topic
  gold.py             silver -> per-minute metrics with MERGE
  common.py, peek.py  Spark setup, quick table inspection
dashboard/            Streamlit app + spike logic (metrics.py)
tools/measure.py      latency and duplicate check against the Delta tables
docs/proof-log.md     every test run, with numbers
tests/                pytest suite
```

## Limitations and what I'd change in production

- **Simulated data.** Order share is ~15% of events so the charts move; real stores convert closer to 2–3%, so the dashboard's conversion rate is not realistic.
- **Single Kafka broker, Spark in local mode.** Fine for a demo; production would use a replicated cluster (e.g. Confluent Cloud or MSK) and a Spark cluster or Databricks with Delta Live Tables / Lakeflow.
- **Local Delta storage.** Production would write to object storage (S3 / ADLS) with a catalog such as Unity Catalog.
- **Spike rule is a simple median ratio.** A seasonal baseline (hour-of-day, weekday) would cut misses.
- **Dedup is per watermark.** A duplicate arriving more than 10 minutes after the original would pass; exact long-range dedup would need a MERGE on `event_id` into silver.

## Tech

Python · Apache Kafka 3.9 (KRaft) · Spark 3.5 Structured Streaming · Delta Lake 3.2 · delta-rs · Streamlit · Docker Compose · GitHub Codespaces · GitHub Actions · pytest · ruff
