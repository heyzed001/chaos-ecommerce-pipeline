"""Run from the repository root: python -m streamlit run dashboard/app.py"""

import sys
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import altair as alt
import pandas as pd
import streamlit as st

# Streamlit also supports launches from outside the repository directory.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dashboard import data
from dashboard.metrics import region_totals, summarize

st.set_page_config(page_title="Chaos Commerce | Sales dashboard", layout="wide")


@st.cache_data(ttl=300, show_spinner=False)
def cached_catalog(identity):
    return data.load_catalog(identity)


@st.cache_data(ttl=300, show_spinner=False)
def cached_reports(identity, start, end, currency):
    return data.load_reports(identity, start, end, currency)


@st.fragment(run_every="60s")
def watch_published_reports(displayed_identity):
    """Only poll the small published-version pointer; never open DuckDB."""
    try:
        latest = data.warehouse_identity()
    except (OSError, ValueError):
        st.caption("Automatic update temporarily unavailable. Use Refresh data to retry.")
        return
    if latest != displayed_identity:
        st.rerun()


def amount(value, currency):
    return "Unavailable" if value is None or pd.isna(value) else f"{currency} {value:,.2f}"


def safe_error(exc):
    # Account/credential-bearing exception strings stay out of the dashboard.
    code = getattr(exc, "errno", None)
    st.error("Could not read the reporting tables. Check your configuration, "
             "network, role permissions, and that the dbt marts have been built.")
    st.caption(f"Error type: {type(exc).__name__}" + (f" · Code: {code}" if code is not None else ""))
    st.info("Run the local pipeline to publish reports first." if data.backend_name() == "DuckDB" else data.error_hint(exc))
    st.stop()


def chart_frame(frame, fields):
    frame = frame.copy()
    for field in fields:
        frame[field] = pd.to_numeric(frame[field], errors="raise").astype(float)
    return frame


def main():
    st.markdown("**CHAOS / COMMERCE**")
    st.title("Sales, with the full picture")
    st.caption("Revenue trends, historical customer regions, and the records behind the numbers.")
    with st.sidebar:
        st.header("Explore sales")
        if st.button("Refresh data", width="stretch"):
            cached_catalog.clear()
            cached_reports.clear()
        auto_sync = st.checkbox("Auto-sync published reports", value=True, key="auto_sync_reports")
        st.caption("Local reports are checked every minute while this page is active. Refresh data checks immediately.")
    try:
        identity = data.warehouse_identity()
        with st.spinner("Connecting to your reporting marts…"):
            catalog = cached_catalog(identity)
    except Exception as exc:  # noqa: BLE001 — redact provider errors at the UI boundary
        safe_error(exc)
    if auto_sync and identity[0] == 'duckdb':
        watch_published_reports(identity)
    if catalog.empty:
        st.info("The daily revenue mart has no rows yet. Complete a successful pipeline run, then refresh.")
        return
    with st.sidebar:
        currencies = catalog["order_currency"].dropna().tolist()
        if not currencies:
            st.warning("The mart has no valid currency values. Check the source data tests.")
            return
        currency = st.selectbox("Currency", currencies)
        bounds = catalog.loc[catalog["order_currency"] == currency].iloc[0]
        first, last = pd.Timestamp(bounds["first_date"]).date(), pd.Timestamp(bounds["last_date"]).date()
        follow_latest = st.checkbox("Follow latest 30 days", value=True, key="follow_latest_dates")
        selected = st.date_input("Order dates", value=(max(first, last - timedelta(days=29)), last),
                                 min_value=first, max_value=last, disabled=follow_latest,
                                 key=f"dates_latest_{currency}_{last}" if follow_latest else f"dates_{currency}")
        if follow_latest:
            selected = (max(first, last - timedelta(days=29)), last)
        st.caption("Turn off Follow latest 30 days to choose a custom range.")
        st.caption(f"Available order dates: {first:%d %b %Y} – {last:%d %b %Y}")
        st.divider()
        st.caption(f"MARTS / {data.backend_name()}\n\nA daily pipeline updates these reports. This page does not start Airflow or modify data.")
    if len(selected) != 2:
        st.info("Choose both a start and end date.")
        return
    start, end = selected
    try:
        with st.spinner("Reading sales and regional summaries…"):
            reports = cached_reports(identity, start, end, currency)
        daily, regional = reports["daily"], reports["regional"]
        totals = summarize(daily)
    except Exception as exc:  # noqa: BLE001 — redact provider errors at the UI boundary
        safe_error(exc)
    if not totals:
        st.info("No reported sales groups match this date range and currency. Try a different range.")
        return
    st.subheader(f"{start:%d %b %Y} – {end:%d %b %Y}")
    columns = st.columns(4)
    for column, label, value in zip(columns, ["Net line revenue", "Eligible orders", "Units sold", "Average order value"],
                                     [amount(totals["revenue"], currency), f"{totals['orders']:,}",
                                      f"{totals['units']:,}", amount(totals["aov"], currency)]):
        column.metric(label, value)
    st.caption("Eligible order-line sales after discounts. Shipping, cancelled/returned orders, and invalid lines are excluded.")
    fresh = reports["freshness"].iloc[0]
    fetched = reports["fetched_at"].astimezone(ZoneInfo("Africa/Lagos"))
    batch = fresh["latest_fact_batch"]
    st.caption(f"Latest fact arrival batch: {batch} · Read from warehouse: {fetched:%d %b %Y, %H:%M} Lagos")
    if pd.notna(batch) and (datetime.now(ZoneInfo("Africa/Lagos")).date() - pd.Timestamp(batch).date()).days > 2:
        st.warning("The latest fact batch is more than two days old. Check Airflow before interpreting recent trends.")
    overview, regions, quality = st.tabs(["Revenue", "Regions", "Data quality"])
    with overview:
        series = chart_frame(daily, ["revenue_amount", "order_count"])
        series["order_date"] = pd.to_datetime(series["order_date"])
        left, right = st.columns([2, 1])
        with left:
            st.subheader("Daily revenue")
            chart = alt.Chart(series).mark_line(point=True, color="#0f766e").encode(
                x=alt.X("order_date:T", title="Order date"),
                y=alt.Y("revenue_amount:Q", title=f"Revenue ({currency})", scale=alt.Scale(zero=True)),
                tooltip=[alt.Tooltip("order_date:T", title="Order date"), alt.Tooltip("revenue_amount:Q", format=",.2f")],
            ).properties(height=320)
            st.altair_chart(chart, width="stretch")
        with right:
            st.subheader("Daily eligible orders")
            st.altair_chart(alt.Chart(series).mark_bar(color="#334155").encode(
                x=alt.X("order_date:T", title="Order date"), y=alt.Y("order_count:Q", title="Orders"),
                tooltip=["order_date:T", "order_count:Q"],
            ).properties(height=320), width="stretch")
        st.caption("Dates without summary rows are not converted to zero. Late arrivals can revise earlier order dates.")
        a, b = st.columns(2)
        a.metric("Known cost total", amount(totals["cost"], currency))
        b.metric("Line margin", amount(totals["margin"], currency))
        if totals["cost"] is None or totals["margin"] is None:
            st.info("Cost or margin is unavailable because an included sales group has incomplete costs. Revenue is retained.")
        with st.expander("Daily figures and export"):
            st.dataframe(daily, hide_index=True, width="stretch")
            st.download_button("Download daily CSV", daily.to_csv(index=False),
                               f"daily_revenue_{currency}_{start}_{end}.csv", "text/csv")
    with regions:
        st.subheader("Where sales happened")
        st.caption("Regions come from the customer version valid at order time. Country filters affect this tab only.")
        if regional.empty:
            st.info("No regional summary rows match this selection.")
        else:
            countries = sorted(regional["customer_country"].fillna("Unknown").unique().tolist())
            chosen = st.multiselect("Countries · leave empty for all", countries)
            grouped = region_totals(regional, chosen)
            if grouped.empty:
                st.info("No regions match these countries.")
            else:
                top = chart_frame(grouped.head(15), ["revenue_amount"])
                st.altair_chart(alt.Chart(top).mark_bar(color="#0f766e").encode(
                    x=alt.X("revenue_amount:Q", title=f"Revenue ({currency})"),
                    y=alt.Y("location:N", sort="-x", title=None),
                    tooltip=["location:N", alt.Tooltip("revenue_amount:Q", format=",.2f")],
                ).properties(height=max(220, len(top) * 30)), width="stretch")
                st.caption("Top 15 locations by revenue; the table includes all matching locations. Unknown geography is retained.")
                st.dataframe(grouped, hide_index=True, width="stretch")
                st.download_button("Download regional CSV", grouped.to_csv(index=False),
                                   f"regional_revenue_{currency}_{start}_{end}.csv", "text/csv")
    with quality:
        st.subheader("What the totals include")
        a, b, c = st.columns(3)
        a.metric("Observed item records", f"{totals['observed']:,}")
        b.metric("Reportable item records", f"{totals['eligible']:,}")
        c.metric("Outside reporting eligibility", f"{totals['observed'] - totals['eligible']:,}")
        labels = {
            "excluded_status_item_count": "Cancelled / returned / ineligible status",
            "invalid_item_count": "Invalid line quantity or arithmetic",
            "missing_customer_history_item_count": "Missing historical customer match",
            "missing_or_invalid_cost_item_count": "Reportable lines with incomplete cost",
        }
        checks = pd.DataFrame([{"Indicator": label, "Item records": int(daily[field].sum())}
                               for field, label in labels.items()])
        st.dataframe(checks, hide_index=True, width="stretch")
        st.caption("Indicators overlap and must not be added together. Missing cost does not automatically exclude sales revenue.")
        with st.expander("Definitions and freshness"):
            st.write("Average order value = selected net line revenue ÷ eligible order count. "
                     "Cost and margin stay unknown if any included daily group has unknown cost. "
                     "Currencies are never combined. This dashboard reports existing mart results; "
                     "it does not certify every business rule or rerun dbt tests.")
            st.write(f"Latest source-load timestamp represented in the fact: {fresh['latest_fact_source_load']}")
            st.caption("Arrival batches and source-load timestamps describe fact inputs, not a guaranteed mart-build completion time.")


if __name__ == "__main__":
    main()
