"""Measure latency and check for duplicates, straight from the Delta tables.

Run inside the dashboard container (it has the `deltalake` reader):
    docker compose exec -T dashboard python - < tools/measure.py
"""

from datetime import timedelta

from deltalake import DeltaTable

WINDOW_MIN = 10  # only the most recent minutes, so restarts don't skew latency


def pct(s, q):
    return s.quantile(q)


print(f"Latency over the last {WINDOW_MIN} minutes (seconds)\n")
print(f"{'layer':<16}{'rows':>8}{'p50':>8}{'p95':>8}{'max':>8}{'dupes':>8}")

checks = [
    ("bronze", "events", "ingested_at", None),
    ("silver", "clicks", "processed_at", "event_id"),
    ("silver", "orders", "processed_at", "event_id"),
]
for layer, name, arrived, key in checks:
    cols = ["kafka_timestamp", arrived] + ([key] if key else [])
    df = DeltaTable(f"/data/{layer}/{name}").to_pandas(columns=cols)
    dupes = (len(df) - df[key].nunique()) if key else "-"
    recent = df[df["kafka_timestamp"] >= df["kafka_timestamp"].max() - timedelta(minutes=WINDOW_MIN)]
    lat = (recent[arrived] - recent["kafka_timestamp"]).dt.total_seconds()
    print(f"{layer + '.' + name:<16}{len(df):>8,}{pct(lat, .5):>8.1f}{pct(lat, .95):>8.1f}{lat.max():>8.1f}{dupes:>8}")

print("\nbronze latency = Kafka -> bronze Delta; silver latency = Kafka -> silver Delta (end of silver).")
print("dupes = rows whose event_id appears more than once in the whole table (should be 0).")
