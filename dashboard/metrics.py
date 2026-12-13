"""Pure metric logic for the dashboard (unit-tested, no Streamlit)."""

import pandas as pd

SPIKE_RATIO = 2.0        # a minute is a spike if orders >= 2x the recent median
BASELINE_MINUTES = 10


def flag_spikes(sales: pd.DataFrame, ratio: float = SPIKE_RATIO,
                baseline_minutes: int = BASELINE_MINUTES) -> pd.DataFrame:
    """Add `baseline` (median orders of the previous minutes) and `spike` columns.

    The current minute is never part of its own baseline (shift(1)), so one big
    minute cannot hide itself.
    """
    s = sales.sort_values("window_start").copy()
    s["baseline"] = s["orders"].shift(1).rolling(baseline_minutes, min_periods=3).median()
    s["spike"] = s["orders"] >= ratio * s["baseline"]
    return s


def conversion_rate(orders: int, page_views: int) -> float:
    return orders / page_views if page_views else 0.0
