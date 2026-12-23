"""Live KPI dashboard. It runs the same aggregation pipelines as node 3."""
import pandas as pd
import streamlit as st

import common as c
import node3_queries as q

st.set_page_config(page_title="Wind farm KPIs", layout="wide")


@st.cache_resource
def collection():
    return c.connect_mongo()


def frame(pipeline):
    """Aggregation result as a table, with the grouped _id split into columns."""
    rows = []
    for doc in collection().aggregate(pipeline):
        key = doc.pop("_id")
        rows.append({**(key if isinstance(key, dict) else {"turbine": key}), **doc})
    return pd.DataFrame(rows)


@st.fragment(run_every="5s")
def kpis():
    wind, daily = frame(q.pipeline_avg_wind("hour")), frame(q.pipeline_daily_energy())
    total, efficiency = frame(q.pipeline_total_exported()), frame(q.pipeline_efficiency())
    if total.empty or efficiency.empty:
        st.info("Waiting for readings...")
        return
    columns = st.columns(3)
    columns[0].metric("Readings stored", f"{collection().count_documents({}):,}")
    columns[1].metric("Exported energy, measured", f"{total.energy_kwh.sum() / 1000:,.1f} MWh")
    columns[2].metric("Estimated, missing power filled", f"{total.estimated_kwh.sum() / 1000:,.1f} MWh")

    st.subheader("Average wind speed per hour (m/s), last 48 hours")
    st.line_chart(wind.pivot(index="period", columns="turbine", values="avg_wind").tail(48))
    left, right = st.columns(2)
    left.subheader("Energy per day (kWh)")
    left.bar_chart(daily.pivot(index="day", columns="turbine", values="energy_kwh").tail(14), stack=False)
    right.subheader("Production efficiency (kW per m/s)")
    right.bar_chart(efficiency.set_index("turbine")["efficiency"])


st.title("Wind farm KPIs")
kpis()
