"""Reporting aggregation that keeps currencies and incomplete costs explicit."""

from __future__ import annotations

from decimal import Decimal

import pandas as pd


def money_total(values: pd.Series) -> Decimal | None:
    if values.empty or values.isna().any():
        return None
    return sum((Decimal(str(value)) for value in values), Decimal(0))


def summarize(daily: pd.DataFrame) -> dict:
    if daily.empty:
        return {}
    if daily["order_currency"].nunique(dropna=False) != 1:
        raise ValueError("Select one currency before calculating totals.")
    revenue = money_total(daily["revenue_amount"])
    orders = int(daily["order_count"].sum())
    return {
        "revenue": revenue, "orders": orders,
        "units": int(daily["units_sold"].sum()),
        "aov": revenue / orders if revenue is not None and orders else None,
        "cost": money_total(daily["cost_amount"]),
        "margin": money_total(daily["margin_amount"]),
        "observed": int(daily["observed_item_count"].sum()),
        "eligible": int(daily["eligible_item_count"].sum()),
    }


def region_totals(regional: pd.DataFrame, countries: list[str] | None = None) -> pd.DataFrame:
    frame = regional.copy()
    if frame.empty:
        return frame
    if frame["order_currency"].nunique(dropna=False) != 1:
        raise ValueError("Regional charts must use one currency.")
    # Group first so SQL NULL geography remains distinct from actual text values.
    if countries:
        mask = frame["customer_country"].fillna("Unknown").isin(countries)
        frame = frame.loc[mask]
    if frame.empty:
        return frame
    grouped = frame.groupby(["customer_country", "customer_region"], dropna=False).agg(
        revenue_amount=("revenue_amount", "sum"), units_sold=("units_sold", "sum"),
        cost_amount=("cost_amount", money_total), margin_amount=("margin_amount", money_total),
    ).reset_index()
    grouped["location"] = (grouped["customer_region"].fillna("Unknown region")
                           + " · " + grouped["customer_country"].fillna("Unknown country"))
    return grouped.sort_values("revenue_amount", ascending=False).reset_index(drop=True)
