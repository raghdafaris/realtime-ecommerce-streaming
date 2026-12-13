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
