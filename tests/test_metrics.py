import pandas as pd

from metrics import conversion_rate, flag_spikes


def sales(orders):
    return pd.DataFrame({"window_start": pd.date_range("2026-12-13 21:00", periods=len(orders), freq="min"),
                         "orders": orders})


def test_spike_is_flagged_against_previous_minutes():
    out = flag_spikes(sales([100, 110, 90, 105, 100, 260]))
    assert out["spike"].tolist() == [False] * 5 + [True]


def test_normal_variation_is_not_a_spike():
    assert not flag_spikes(sales([100, 120, 90, 130, 110, 150]))["spike"].any()


def test_needs_three_minutes_of_history():
    assert not flag_spikes(sales([10, 100]))["spike"].any()


def test_conversion_rate_handles_zero_views():
    assert conversion_rate(5, 0) == 0.0
    assert conversion_rate(5, 100) == 0.05
