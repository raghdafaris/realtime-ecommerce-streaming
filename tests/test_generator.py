import json

import producer


def test_click_has_required_fields():
    c = producer.make_click("c0001")
    assert set(c) >= {"event_id", "event_type", "customer_id", "product_id", "event_time"}
    assert c["event_type"] in ("page_view", "add_to_cart")


def test_order_total_matches_items():
    o = producer.make_order("c0001")
    assert round(sum(i["quantity"] * i["unit_price"] for i in o["items"]), 2) == o["total_amount"]
    assert 1 <= len(o["items"]) <= 3 and o["currency"] == "CAD"


def test_bad_events_are_really_bad():
    for _ in range(50):
        raw = producer.make_bad("orders", "c0001")
        try:
            e = json.loads(raw)
        except json.JSONDecodeError:
            continue                                   # broken JSON
        assert "event_time" not in e or e["total_amount"] < 0
