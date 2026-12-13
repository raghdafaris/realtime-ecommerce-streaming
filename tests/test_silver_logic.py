"""Silver validation rules: every bad event gets a reason, good events pass."""

import json
from datetime import datetime

from silver_logic import parse, rejected_for_dlq, valid_rows

CLICK = {"event_id": "e1", "event_type": "page_view", "customer_id": "c0001",
         "product_id": "p001", "category": "electronics",
         "event_time": "2026-12-13T21:00:00.000+00:00"}
ORDER = {"event_id": "e2", "order_id": "o-1", "customer_id": "c0001",
         "items": [{"product_id": "p001", "category": "electronics", "quantity": 2, "unit_price": 10.0}],
         "total_amount": 20.0, "currency": "CAD", "event_time": "2026-12-13T21:00:00.000+00:00"}


def bronze(spark, topic, raw_values):
    rows = [(topic, 0, i, datetime(2026, 12, 13, 21, 0, 1), "c0001", v) for i, v in enumerate(raw_values)]
    schema = ("topic string, partition int, offset long, kafka_timestamp timestamp, "
              "customer_id string, raw_value string")
    return spark.createDataFrame(rows, schema)


def reasons(spark, topic, events):
    raws = [e if isinstance(e, str) else json.dumps(e) for e in events]
    return [r.reject_reason for r in parse(bronze(spark, topic, raws), topic).orderBy("offset").collect()]


def test_valid_click_and_order_pass(spark):
    assert reasons(spark, "clicks", [CLICK]) == [None]
    assert reasons(spark, "orders", [ORDER]) == [None]


def test_broken_json_is_rejected(spark):
    assert reasons(spark, "clicks", ['{"event_id": "x", "customer_id": ']) == ["invalid_json"]


def test_missing_event_time_is_rejected(spark):
    click = {k: v for k, v in CLICK.items() if k != "event_time"}
    assert reasons(spark, "clicks", [click]) == ["missing_event_time"]


def test_negative_and_zero_amounts_are_rejected(spark):
    assert reasons(spark, "orders", [dict(ORDER, total_amount=-5.0), dict(ORDER, total_amount=0.0)]) \
        == ["invalid_amount", "invalid_amount"]


def test_missing_ids_are_rejected(spark):
    assert reasons(spark, "orders", [{k: v for k, v in ORDER.items() if k != "order_id"}]) == ["missing_order_id"]
    assert reasons(spark, "clicks", [{k: v for k, v in CLICK.items() if k != "customer_id"}]) == ["missing_customer_id"]


def test_unknown_click_type_is_rejected(spark):
    assert reasons(spark, "clicks", [dict(CLICK, event_type="checkout")]) == ["unknown_event_type"]


def test_valid_rows_adds_event_date(spark):
    out = valid_rows(parse(bronze(spark, "orders", [json.dumps(ORDER)]), "orders"), "orders").collect()
    assert len(out) == 1 and str(out[0].event_date) == "2026-12-13"


def test_dead_letter_record_keeps_reason_and_source(spark):
    parsed = parse(bronze(spark, "orders", [json.dumps(ORDER), "not json"]), "orders")
    dlq = rejected_for_dlq(parsed).collect()
    assert len(dlq) == 1
    payload = json.loads(dlq[0].value)
    assert payload["reject_reason"] == "invalid_json"
    assert payload["source_topic"] == "orders" and payload["source_offset"] == 1
    assert payload["raw_value"] == "not json"
