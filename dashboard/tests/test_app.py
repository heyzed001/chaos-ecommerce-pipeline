from datetime import UTC, date, datetime
from pathlib import Path

import pandas as pd
import pytest

st = pytest.importorskip("streamlit", reason="Install dashboard/requirements.txt to run UI tests")
from streamlit.testing.v1 import AppTest

from dashboard import data

APP = Path(__file__).resolve().parents[1] / "app.py"


@pytest.fixture(autouse=True)
def isolated_app_cache():
    st.cache_data.clear()
    yield
    st.cache_data.clear()


@pytest.fixture
def fake_warehouse(monkeypatch):
    monkeypatch.setattr(data, "warehouse_identity", lambda: ("test", "user", "role", "wh", "DB", "MARTS"))
    catalog = pd.DataFrame([{"order_currency": "NGN", "first_date": date(2026, 11, 1), "last_date": date(2026, 11, 2)},
                            {"order_currency": "USD", "first_date": date(2026, 11, 1), "last_date": date(2026, 11, 2)}])
    monkeypatch.setattr(data, "load_catalog", lambda identity: catalog)
    def reports(identity, start, end, currency):
        daily = pd.DataFrame([{**dict.fromkeys(data.MEASURES, 0), "order_date": date(2026, 11, 1),
                               "order_currency": currency, "order_count": 2, "units_sold": 3,
                               "revenue_amount": 100 if currency == "NGN" else 5,
                               "cost_amount": None, "margin_amount": None,
                               "observed_item_count": 4, "eligible_item_count": 2}])
        daily = daily.loc[daily.order_date.between(start, end)].copy()
        regional = daily.assign(customer_country=None, customer_region=None)
        return {"daily": daily, "regional": regional,
                "freshness": pd.DataFrame([{"latest_fact_batch": date(2026, 11, 29), "latest_fact_source_load": None}]),
                "fetched_at": datetime.now(UTC)}
    monkeypatch.setattr(data, "load_reports", reports)


def test_live_layout_and_currency_filter_with_mocked_reads(fake_warehouse):
    app = AppTest.from_file(str(APP)).run(timeout=20)
    assert not app.exception
    assert app.metric[0].value == "NGN 100.00"
    assert any(metric.value == "Unavailable" for metric in app.metric)
    app.selectbox[0].select("USD").run()
    assert not app.exception
    assert app.metric[0].value == "USD 5.00"


def test_refresh_and_empty_range(fake_warehouse):
    app = AppTest.from_file(str(APP)).run(timeout=20)
    app.button[0].click().run()
    assert not app.exception
    app.checkbox(key="follow_latest_dates").uncheck().run()
    app.date_input[0].set_value((date(2026, 11, 2), date(2026, 11, 2))).run()
    assert not app.exception
    assert any("No reported sales" in item.value for item in app.info)


def test_published_update_advances_following_dates_but_keeps_custom_range(fake_warehouse, monkeypatch):
    version = [1]
    monkeypatch.setattr(data, "warehouse_identity", lambda: ("test", str(version[0]), "role", "wh", "DB", "MARTS"))
    def catalog(identity):
        return pd.DataFrame([{"order_currency": "NGN", "first_date": date(2026, 11, 1),
                              "last_date": date(2026, 11, int(identity[1]) + 1)}])
    monkeypatch.setattr(data, "load_catalog", catalog)
    app = AppTest.from_file(str(APP)).run(timeout=20)
    assert app.date_input[0].value[-1] == date(2026, 11, 2)
    version[0] = 2
    app.run()
    assert not app.exception
    assert app.date_input[0].value[-1] == date(2026, 11, 3)
    app.checkbox(key="follow_latest_dates").uncheck().run()
    selected = (date(2026, 11, 1), date(2026, 11, 2))
    app.date_input[0].set_value(selected).run()
    version[0] = 3
    app.run()
    assert not app.exception
    assert tuple(app.date_input[0].value) == selected


def test_report_watcher_reruns_with_new_publication(fake_warehouse, monkeypatch):
    identities = iter([("duckdb", "old", "role", "wh", "DB", "MARTS")])
    current = ("duckdb", "new", "role", "wh", "DB", "MARTS")
    monkeypatch.setattr(data, "warehouse_identity", lambda: next(identities, current))
    reads = []
    original_reports = data.load_reports

    def reports(identity, start, end, currency):
        reads.append(identity)
        return original_reports(identity, start, end, currency)

    monkeypatch.setattr(data, "load_reports", reports)
    app = AppTest.from_file(str(APP)).run(timeout=20)
    assert not app.exception
    assert reads == [current]
    assert app.metric[0].value == "NGN 100.00"


def test_connection_error_does_not_expose_secrets(monkeypatch):
    monkeypatch.setattr(data, "warehouse_identity", MockFailure())
    app = AppTest.from_file(str(APP)).run(timeout=20)
    assert not app.exception
    assert len(app.error) == 1
    assert "super-secret-password" not in str(app)


class MockFailure:
    def __call__(self):
        raise RuntimeError("super-secret-password")
