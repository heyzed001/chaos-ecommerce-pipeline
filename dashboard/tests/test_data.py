from datetime import date
from unittest.mock import Mock

import pandas as pd
import pytest

from dashboard import data

IDENTITY = ("account", "user", "role", "warehouse", "ECOMMERCE", "MARTS")


def test_reports_only_select_and_bind_currency_and_dates(monkeypatch):
    connection = Mock()
    monkeypatch.setattr(data, "open_connection", lambda: connection)
    reader = Mock(side_effect=[pd.DataFrame(), pd.DataFrame(), pd.DataFrame()])
    monkeypatch.setattr(data, "read_frame", reader)
    currency = "NGN' OR 1=1 --"
    start, end = date(2026, 11, 1), date(2026, 11, 2)
    reports = data.load_reports(IDENTITY, start, end, currency)
    assert set(reports) == {"daily", "regional", "freshness", "fetched_at"}
    for call in reader.call_args_list:
        sql = call.args[1]
        assert sql.strip().lower().startswith("select")
        assert currency not in sql
    assert reader.call_args_list[0].args[2] == (start, end, currency)
    assert reader.call_args_list[1].args[2] == (start, end, currency)
    connection.close.assert_called_once()


def test_query_failure_closes_connection(monkeypatch):
    connection = Mock()
    monkeypatch.setattr(data, "open_connection", lambda: connection)
    monkeypatch.setattr(data, "read_frame", Mock(side_effect=RuntimeError("query failed")))
    with pytest.raises(RuntimeError):
        data.load_reports(IDENTITY, date(2026, 11, 1), date(2026, 11, 2), "NGN")
    connection.close.assert_called_once()


@pytest.mark.parametrize("name", ["ECOMMERCE; DROP TABLE X", '"Quoted"', "DB.MARTS", ""])
def test_invalid_identifier_rejected(name):
    with pytest.raises(ValueError):
        data.identifier(name)


def test_reversed_dates_fail_before_connection(monkeypatch):
    opener = Mock()
    monkeypatch.setattr(data, "open_connection", opener)
    with pytest.raises(ValueError):
        data.load_reports(IDENTITY, date(2026, 11, 2), date(2026, 11, 1), "NGN")
    opener.assert_not_called()


def test_cursor_is_closed_and_column_names_normalized():
    connection, cursor = Mock(), Mock()
    connection.cursor.return_value = cursor
    cursor.description = [("REVENUE_AMOUNT",)]
    cursor.fetchall.return_value = [(25,)]
    frame = data.read_frame(connection, "select 25 as revenue_amount")
    assert frame.to_dict("records") == [{"revenue_amount": 25}]
    cursor.close.assert_called_once()


def test_error_hint_does_not_echo_provider_secrets():
    assert "secret-password" not in data.error_hint(RuntimeError("secret-password"))
    assert "authentication" in data.error_hint(RuntimeError("Incorrect username or password secret-password"))
