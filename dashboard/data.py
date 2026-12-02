"""SELECT-only warehouse access; no database work happens at import."""

from __future__ import annotations

import os
import re
from contextlib import closing
from datetime import UTC, date, datetime
from pathlib import Path

import pandas as pd

from ingestion.connection import _private_key_der, load_settings

MEASURES = (
    "observed_item_count", "order_count", "eligible_item_count",
    "excluded_status_item_count", "invalid_item_count",
    "missing_customer_history_item_count", "missing_or_invalid_cost_item_count",
    "units_sold", "gross_sales_amount", "discount_amount", "revenue_amount",
    "cost_amount", "margin_amount",
)


def backend_name():
    from dotenv import load_dotenv
    load_dotenv(Path(__file__).resolve().parents[1] / '.env')
    return 'DuckDB' if os.getenv('DASHBOARD_BACKEND', 'snowflake') == 'duckdb' else 'Snowflake'


def published_folder():
    root = Path(__file__).resolve().parents[1] / 'local_warehouse' / 'reports'
    version = (root/'CURRENT').read_text(encoding='utf-8').strip()
    if not re.fullmatch(r'[0-9]{8}T[0-9]{6}_[a-f0-9]{8}',version):
        raise ValueError('Invalid reporting snapshot pointer')
    return root/version


def identifier(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError("Dashboard database/schema names must be plain SQL identifiers.")
    return value


def warehouse_identity() -> tuple[str, ...]:
    """Nonsecret cache namespace prevents mixing different accounts or roles."""
    if backend_name() == 'DuckDB':
        return ('duckdb','local','readonly',str(published_folder()),'ecommerce','marts')
    settings = load_settings()
    return (settings.account, settings.user, settings.role, settings.warehouse,
            identifier(settings.database), identifier(os.getenv("SNOWFLAKE_MARTS_SCHEMA", "MARTS")))


def open_connection():
    import snowflake.connector

    settings = load_settings()
    options = {
        "account": settings.account, "user": settings.user, "role": settings.role,
        "warehouse": settings.warehouse, "database": identifier(settings.database),
        "schema": identifier(os.getenv("SNOWFLAKE_MARTS_SCHEMA", "MARTS")),
        "autocommit": True, "client_session_keep_alive": False,
        "login_timeout": 15, "network_timeout": 30, "socket_timeout": 30,
        "application": "chaos_ecommerce_dashboard",
        "session_parameters": {"QUERY_TAG": "chaos_ecommerce_dashboard", "STATEMENT_TIMEOUT_IN_SECONDS": 45},
    }
    if settings.uses_key_pair:
        options["private_key"] = _private_key_der(settings.private_key_path)
    else:
        options["password"] = settings.password
    return snowflake.connector.connect(**options)


def error_hint(exc: Exception) -> str:
    """Return fixed diagnostic text, never the original provider message."""
    message = str(exc).lower()
    if "incorrect username or password" in message or "authentication failed" in message:
        return "Snowflake rejected authentication. Verify the configured user and authentication method."
    if "expired" in message and "password" in message:
        return "Snowflake reports an expired password. Update it locally after resetting it in Snowflake."
    if "multi-factor" in message or "mfa" in message:
        return "The Snowflake login requires MFA or an approved noninteractive authentication method."
    if "ip" in message and ("not allowed" in message or "blocked" in message):
        return "Snowflake rejected the outgoing IP under its network policy."
    if "suspended" in message or "disabled" in message:
        return "Snowflake reports that the account, user or warehouse is unavailable or disabled."
    if "could not connect" in message or "timed out" in message or "timeout" in message:
        return "The connector could not establish a Snowflake session. Check network access and the account identifier."
    return "Check local Snowflake settings, network access, role grants and existing MARTS tables."


def read_frame(connection, sql: str, params=None) -> pd.DataFrame:
    with closing(connection.cursor()) as cursor:
        cursor.execute(sql, params, timeout=45)
        return pd.DataFrame.from_records(cursor.fetchall(), columns=[col[0].lower() for col in cursor.description])


def load_catalog(identity: tuple[str, ...]) -> pd.DataFrame:
    if identity[0] == 'duckdb':
        daily = pd.read_parquet(Path(identity[3])/'daily.parquet')
        return daily.groupby('order_currency')['order_date'].agg(first_date='min',last_date='max').reset_index()
    database, schema = map(identifier, identity[-2:])
    with closing(open_connection()) as connection:
        return read_frame(connection, f"""
            select order_currency, min(order_date) as first_date, max(order_date) as last_date
            from {database}.{schema}.MART_DAILY_REVENUE
            group by order_currency order by order_currency
        """)


def load_reports(identity: tuple[str, ...], start: date, end: date, currency: str) -> dict:
    if start > end:
        raise ValueError("Start date must not be after end date.")
    if identity[0] == 'duckdb':
        folder = Path(identity[3])
        frames = {}
        for name in ('daily','regional'):
            frame = pd.read_parquet(folder/f'{name}.parquet')
            dates = pd.to_datetime(frame.order_date).dt.date
            frames[name] = frame.loc[dates.between(start,end) & frame.order_currency.eq(currency)].copy()
        return dict(frames, freshness=pd.read_parquet(folder/'freshness.parquet'), fetched_at=datetime.now(UTC))
    database, schema = map(identifier, identity[-2:])
    measures = ", ".join(MEASURES)
    # Values are bound parameters. Only validated configuration supplies identifiers.
    predicate = "where order_date between %s and %s and order_currency = %s"
    params = (start, end, currency)
    with closing(open_connection()) as connection:
        daily = read_frame(connection, f"""
            select order_date, order_currency, {measures}
            from {database}.{schema}.MART_DAILY_REVENUE {predicate}
            order by order_date
        """, params)
        regional = read_frame(connection, f"""
            select order_date, order_currency, customer_country, customer_region, {measures}
            from {database}.{schema}.MART_DAILY_REGION_REVENUE {predicate}
            order by order_date, customer_country, customer_region
        """, params)
        freshness = read_frame(connection, f"""
            select max(_batch_date) as latest_fact_batch,
                   max(_source_loaded_at) as latest_fact_source_load
            from {database}.{schema}.FCT_ORDER_ITEMS
        """)
    return {"daily": daily, "regional": regional, "freshness": freshness,
            "fetched_at": datetime.now(UTC)}
