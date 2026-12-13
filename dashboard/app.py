"""Live dashboard over the gold Delta tables.

Reads Delta directly with delta-rs (the `deltalake` library): no Spark, no JVM,
so it opens in about a second. Refreshes every 10 seconds.
"""

import os
from datetime import timedelta

import pandas as pd
import streamlit as st
from deltalake import DeltaTable

LAKE = os.getenv("DATA_DIR", "/data")
REFRESH_SECONDS = 10
LOOKBACK_MIN = 30
SPIKE_RATIO = 2.0        # a minute is a spike if orders >= 2x the recent median
BASELINE_MINUTES = 10

st.set_page_config(page_title="Real-time e-commerce", layout="wide")
st.title("Real-time e-commerce pipeline")
st.caption("Kafka → Spark Structured Streaming → Delta Lake (bronze / silver / gold). "
           "Simulated data. Refreshes every 10 s.")


def load(name):
    path = f"{LAKE}/gold/{name}"
    try:
        return DeltaTable(path).to_pandas()
    except Exception:
        return pd.DataFrame()


def flag_spikes(sales):
    """Mark minutes whose order count is far above the recent median."""
    s = sales.sort_values("window_start").copy()
    baseline = s["orders"].shift(1).rolling(BASELINE_MINUTES, min_periods=3).median()
    s["baseline"] = baseline
    s["spike"] = s["orders"] >= SPIKE_RATIO * baseline
    return s


@st.fragment(run_every=REFRESH_SECONDS)
def live():
    sales, funnel, products = load("sales_per_minute"), load("funnel_per_minute"), load("product_sales")
    if sales.empty or funnel.empty:
        st.info("Waiting for the gold tables… (gold writes its first batch a minute or two after start)")
        return

    latest = sales["window_start"].max()
    since = latest - timedelta(minutes=LOOKBACK_MIN)
    # the newest minute is still filling up, so KPIs use complete minutes only
    complete = sales[(sales["window_start"] < latest) & (sales["window_start"] >= since)]
    fun = funnel[(funnel["window_start"] < latest) & (funnel["window_start"] >= since)]
    last5 = complete[complete["window_start"] >= latest - timedelta(minutes=5)]
    fun5 = fun[fun["window_start"] >= latest - timedelta(minutes=5)]

    revenue5 = last5["revenue"].sum()
    orders5 = int(last5["orders"].sum())
    aov5 = revenue5 / orders5 if orders5 else 0
    views5 = int(fun5["page_views"].sum())
    conv5 = orders5 / views5 if views5 else 0

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Revenue, last 5 min", f"${revenue5:,.0f} CAD")
    c2.metric("Orders, last 5 min", f"{orders5:,}")
    c3.metric("Average order value", f"${aov5:,.2f}")
    c4.metric("Conversion (orders / page views)", f"{conv5:.1%}")

    flagged = flag_spikes(complete)
    spikes = flagged[flagged["spike"]]
    if not spikes.empty and spikes["window_start"].max() >= latest - timedelta(minutes=3):
        row = spikes.sort_values("window_start").iloc[-1]
        st.error(f"🚨 Order spike at {row['window_start']:%H:%M} UTC: {int(row['orders'])} orders "
                 f"vs a recent median of {row['baseline']:.0f}.")
    else:
        st.success("No order spike in the last 3 minutes.")

    left, right = st.columns(2)
    with left:
        st.subheader("Orders per minute")
        chart = flagged.set_index("window_start")[["orders", "baseline"]]
        st.line_chart(chart)
        st.caption(f"Spikes in the last {LOOKBACK_MIN} min: {len(spikes)} "
                   f"(minutes with ≥ {SPIKE_RATIO:.0f}× the median of the previous {BASELINE_MINUTES}).")
    with right:
        st.subheader("Revenue per minute (CAD)")
        st.bar_chart(complete.set_index("window_start")[["revenue"]])

    left, right = st.columns(2)
    with left:
        st.subheader(f"Funnel, last {LOOKBACK_MIN} min")
        orders_total = int(complete["orders"].sum())
        st.dataframe(pd.DataFrame({
            "step": ["Page views", "Add to cart", "Orders"],
            "events": [int(fun["page_views"].sum()), int(fun["add_to_carts"].sum()), orders_total],
        }), hide_index=True, use_container_width=True)
    with right:
        st.subheader(f"Top products, last {LOOKBACK_MIN} min")
        recent = products[products["window_start"] >= since] if not products.empty else products
        if not recent.empty:
            top = (recent.groupby(["product_id", "category"], as_index=False)[["units", "revenue"]].sum()
                   .sort_values("revenue", ascending=False).head(10))
            st.dataframe(top, hide_index=True, use_container_width=True)

    lag = pd.Timestamp.now(tz="UTC").tz_localize(None) - pd.Timestamp(sales["updated_at"].max()).tz_localize(None)
    st.caption(f"Latest minute in gold: {latest:%H:%M} UTC · gold last updated {lag.total_seconds():.0f} s ago")


live()
