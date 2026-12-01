from decimal import Decimal

import pandas as pd
import pytest

from dashboard.metrics import money_total, region_totals, summarize


def daily_frame():
    return pd.DataFrame({
        "order_currency": ["NGN", "NGN"], "revenue_amount": [Decimal("10.10"), Decimal("20.20")],
        "order_count": [1, 2], "units_sold": [2, 3], "cost_amount": [Decimal(5), None],
        "margin_amount": [Decimal("5.10"), None], "observed_item_count": [3, 4], "eligible_item_count": [2, 2],
    })


def test_totals_preserve_decimal_precision_and_unknown_cost():
    result = summarize(daily_frame())
    assert result["revenue"] == Decimal("30.30")
    assert result["aov"] == Decimal("10.10")
    assert result["orders"] == 3
    assert result["cost"] is None and result["margin"] is None
    assert result["observed"] - result["eligible"] == 3


def test_zero_orders_has_no_invented_aov():
    frame = daily_frame()
    frame["order_count"] = 0
    assert summarize(frame)["aov"] is None


def test_currencies_cannot_be_summed():
    frame = daily_frame()
    frame.loc[1, "order_currency"] = "USD"
    with pytest.raises(ValueError, match="currency"):
        summarize(frame)


def test_empty_and_null_amounts_remain_unavailable():
    assert summarize(pd.DataFrame()) == {}
    assert money_total(pd.Series([], dtype=object)) is None
    assert money_total(pd.Series([Decimal("2.50"), None])) is None
    assert money_total(pd.Series([Decimal(0), Decimal(0)])) == 0


def test_regions_retain_unknown_geography_and_incomplete_cost():
    frame = daily_frame().assign(customer_country=[None, None], customer_region=[None, None])
    result = region_totals(frame)
    assert len(result) == 1
    assert result.iloc[0]["revenue_amount"] == Decimal("30.30")
    assert pd.isna(result.iloc[0]["cost_amount"])
    assert result.iloc[0]["location"] == "Unknown region · Unknown country"


def test_country_filter_does_not_mutate_inputs_or_combine_same_region_names():
    frame = daily_frame().assign(customer_country=["Nigeria", "Ghana"], customer_region=["Central", "Central"])
    assert len(region_totals(frame)) == 2
    result = region_totals(frame, ["Ghana"])
    assert result.iloc[0]["revenue_amount"] == Decimal("20.20")
    assert len(frame) == 2
    assert region_totals(frame, ["Missing country"]).empty
