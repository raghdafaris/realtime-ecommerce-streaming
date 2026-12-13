"""E-commerce event generator.

Sends realistic shop activity into Kafka:
  - topic `clicks`: page views and add-to-cart events
  - topic `orders`: purchases
Every event is keyed by customer_id, so one customer's events stay in order
inside one partition.

On purpose it also sends "problem" events so the streaming job can prove it
handles them:
  - duplicates  (same event_id sent twice)      -> deduplication in silver
  - late events (event_time minutes in the past) -> watermark in silver
  - bad events  (broken JSON / invalid values)   -> dead-letter topic
  - order spikes (short bursts of many orders)   -> anomaly alerts in gold
"""

import json
import os
import random
import signal
import time
import uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "kafka:29092")
EVENTS_PER_SEC = float(os.getenv("EVENTS_PER_SEC", "20"))
ORDER_SHARE = float(os.getenv("ORDER_SHARE", "0.15"))      # share of events that are orders
DUPLICATE_RATE = float(os.getenv("DUPLICATE_RATE", "0.02"))
LATE_RATE = float(os.getenv("LATE_RATE", "0.03"))
BAD_RATE = float(os.getenv("BAD_RATE", "0.01"))
SPIKE_EVERY_SEC = int(os.getenv("SPIKE_EVERY_SEC", "180"))  # an order spike every 3 minutes
SPIKE_LENGTH_SEC = int(os.getenv("SPIKE_LENGTH_SEC", "20"))
SPIKE_MULTIPLIER = float(os.getenv("SPIKE_MULTIPLIER", "6"))
SEED = os.getenv("SEED")

if SEED:
    random.seed(int(SEED))

CUSTOMERS = [f"c{n:04d}" for n in range(1, 501)]
PRODUCTS = [
    # (product_id, category, price in CAD)
    ("p001", "electronics", 129.99), ("p002", "electronics", 49.99),
    ("p003", "electronics", 899.00), ("p004", "home", 35.50),
    ("p005", "home", 89.00), ("p006", "home", 15.25),
    ("p007", "fashion", 59.90), ("p008", "fashion", 24.99),
    ("p009", "fashion", 120.00), ("p010", "sports", 74.95),
    ("p011", "sports", 19.99), ("p012", "books", 18.50),
    ("p013", "books", 42.00), ("p014", "beauty", 27.80),
    ("p015", "beauty", 9.99),
]

stats = {"sent": 0, "acked": 0, "failed": 0, "duplicates": 0, "late": 0, "bad": 0,
         "clicks": 0, "orders": 0}
running = True


def stop(*_):
    global running
    running = False


signal.signal(signal.SIGINT, stop)
signal.signal(signal.SIGTERM, stop)


def on_delivery(err, msg):
    """Called once Kafka confirms (or rejects) each event."""
    if err is None:
        stats["acked"] += 1
    else:
        stats["failed"] += 1
        print(f"DELIVERY FAILED: {err}", flush=True)


def now_utc():
    return datetime.now(timezone.utc)


def event_time(late=False):
    t = now_utc()
    if late:
        # 2 to 15 minutes in the past; some will be older than the watermark
        t -= timedelta(seconds=random.randint(120, 900))
    return t.isoformat(timespec="milliseconds")


def make_click(customer, late=False):
    product_id, category, _ = random.choice(PRODUCTS)
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": random.choices(["page_view", "add_to_cart"], weights=[85, 15])[0],
        "customer_id": customer,
        "product_id": product_id,
        "category": category,
        "event_time": event_time(late),
    }


def make_order(customer, late=False):
    items = []
    for product_id, category, price in random.sample(PRODUCTS, k=random.randint(1, 3)):
        qty = random.randint(1, 3)
        items.append({"product_id": product_id, "category": category,
                      "quantity": qty, "unit_price": price})
    total = round(sum(i["quantity"] * i["unit_price"] for i in items), 2)
    return {
        "event_id": str(uuid.uuid4()),
        "order_id": f"o-{uuid.uuid4().hex[:12]}",
        "customer_id": customer,
        "items": items,
        "total_amount": total,
        "currency": "CAD",
        "event_time": event_time(late),
    }


def make_bad(topic, customer):
    """Events the streaming job must NOT accept."""
    kind = random.choice(["broken_json", "missing_field", "negative_amount"])
    if kind == "broken_json":
        return '{"event_id": "' + str(uuid.uuid4()) + '", "customer_id": '   # cut off
    if kind == "missing_field":
        event = make_order(customer) if topic == "orders" else make_click(customer)
        event.pop("event_time")
        return json.dumps(event)
    event = make_order(customer)
    event["total_amount"] = -abs(event["total_amount"])
    return json.dumps(event)


def send(producer, topic, key, value):
    producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
    stats["sent"] += 1
    producer.poll(0)   # trigger delivery callbacks


def main():
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks": "all",                # wait for Kafka to confirm every event
        "enable.idempotence": True,   # retries never create duplicates inside Kafka
        "linger.ms": 20,
        "compression.type": "lz4",
    })
    print(f"Generator started -> {BOOTSTRAP} at ~{EVENTS_PER_SEC} events/sec", flush=True)

    start = time.time()
    last_report = start
    while running:
        elapsed = time.time() - start
        in_spike = SPIKE_EVERY_SEC > 0 and (elapsed % SPIKE_EVERY_SEC) < SPIKE_LENGTH_SEC and elapsed > SPIKE_LENGTH_SEC
        order_share = min(0.9, ORDER_SHARE * SPIKE_MULTIPLIER) if in_spike else ORDER_SHARE

        customer = random.choice(CUSTOMERS)
        topic = "orders" if random.random() < order_share else "clicks"

        if random.random() < BAD_RATE:
            send(producer, topic, customer, make_bad(topic, customer))
            stats["bad"] += 1
        else:
            late = random.random() < LATE_RATE
            event = make_order(customer, late) if topic == "orders" else make_click(customer, late)
            value = json.dumps(event)
            send(producer, topic, customer, value)
            stats[topic] += 1
            stats["late"] += int(late)
            if random.random() < DUPLICATE_RATE:
                send(producer, topic, customer, value)   # exact same event again
                stats["duplicates"] += 1

        if time.time() - last_report >= 10:
            spike = " [ORDER SPIKE]" if in_spike else ""
            print(f"sent={stats['sent']} acked={stats['acked']} failed={stats['failed']} "
                  f"clicks={stats['clicks']} orders={stats['orders']} dup={stats['duplicates']} "
                  f"late={stats['late']} bad={stats['bad']}{spike}", flush=True)
            last_report = time.time()

        time.sleep(random.expovariate(EVENTS_PER_SEC))

    print("Stopping: waiting for Kafka to confirm the remaining events...", flush=True)
    producer.flush(10)
    print(f"Final: {json.dumps(stats)}", flush=True)


if __name__ == "__main__":
    main()
