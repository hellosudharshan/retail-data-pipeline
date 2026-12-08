"""Retail sales dashboard (Streamlit). Reads the marts in DuckDB, read-only.

    streamlit run dashboard/app.py
"""

import os

import altair as alt
import duckdb
import streamlit as st

WAREHOUSE = os.path.join(os.getenv("DATA_DIR", "data"), "warehouse.duckdb")

st.set_page_config(page_title="Retail sales", layout="wide")


@st.cache_data(ttl=60)
def query(sql: str):
    # Open and close the connection for every query: DuckDB allows only one writer,
    # so we must not hold a connection while the pipeline is loading.
    with duckdb.connect(WAREHOUSE, read_only=True) as con:
        return con.sql(sql).df()


# Days before the first loaded day only contain a few late-arriving lines, so the
# charts start at the first day that was actually loaded.
FIRST_DAY = "(SELECT min(_ingested_date) FROM marts.fct_sales)"

try:
    daily = query(f"""
        SELECT strftime(date_key, '%Y-%m-%d') AS day, sum(revenue) AS revenue,
               count(DISTINCT order_id) AS orders
        FROM marts.fct_sales WHERE date_key >= {FIRST_DAY} GROUP BY 1 ORDER BY 1""")
    loaded_days = query("SELECT count(DISTINCT _ingested_date) AS n FROM marts.fct_sales").n[0]
except duckdb.Error as error:
    st.error(f"No data yet - run the pipeline first (make run-day DATE=...).\n\n{error}")
    st.stop()

st.title("Retail sales")
c1, c2, c3 = st.columns(3)
c1.metric("Revenue (₹)", f"{daily.revenue.sum():,.0f}")
c2.metric("Orders", f"{daily.orders.sum():,}")
c3.metric("Days loaded", int(loaded_days))

st.subheader("Daily revenue (₹, by order date)")
st.bar_chart(daily, x="day", y="revenue", x_label="", y_label="Revenue (₹)")

left, right = st.columns(2)
with left:
    st.subheader("Top 10 products")
    top = query("""
        SELECT p.product_name AS product, sum(f.revenue) AS revenue
        FROM marts.fct_sales f JOIN marts.dim_product p USING (product_id)
        GROUP BY 1 ORDER BY 2 DESC LIMIT 10""")
    st.altair_chart(alt.Chart(top).mark_bar().encode(
        x=alt.X("revenue:Q", title="Revenue (₹)"), y=alt.Y("product:N", sort="-x", title=None)),
        use_container_width=True)
with right:
    st.subheader("Sales by city")
    city = query("""
        SELECT s.city, sum(f.revenue) AS revenue
        FROM marts.fct_sales f JOIN marts.dim_store s USING (store_id)
        GROUP BY 1 ORDER BY 2 DESC""")
    st.altair_chart(alt.Chart(city).mark_bar().encode(
        x=alt.X("city:N", sort="-y", title=None), y=alt.Y("revenue:Q", title="Revenue (₹)")),
        use_container_width=True)

st.subheader("Weather vs sales")
weather = query(f"""
    SELECT date_key AS day, city, revenue, temperature_max_c, precipitation_mm, weather_source
    FROM marts.agg_city_daily_sales_weather
    WHERE temperature_max_c IS NOT NULL AND date_key >= {FIRST_DAY}""")
st.altair_chart(alt.Chart(weather).mark_circle(size=90).encode(
    x=alt.X("temperature_max_c:Q", title="Max temperature (°C)", scale=alt.Scale(zero=False)),
    y=alt.Y("revenue:Q", title="Daily revenue (₹)"),
    color="city:N",
    tooltip=["day:T", "city", "revenue", "temperature_max_c", "precipitation_mm"],
), use_container_width=True)
sources = ", ".join(sorted(weather.weather_source.unique()))
st.caption(f"Weather source: {sources}. The sales generator does not use the weather, "
           "so no real correlation is expected - the chart shows the join works.")
