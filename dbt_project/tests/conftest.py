"""Adapter shims for standalone Jinja fixtures (dbt supplies these in real runs)."""
from types import SimpleNamespace

import pytest
from jinja2 import Environment


@pytest.fixture(autouse=True)
def snowflake_adapter_context(monkeypatch):
    original = Environment.__init__
    def initialize(self, *args, **kwargs):
        original(self, *args, **kwargs)
        self.globals.update(
            target=SimpleNamespace(type='snowflake'),
            dbt=SimpleNamespace(type_timestamp=lambda:'timestamp_ntz',
                dateadd=lambda part,amount,expr:f'dateadd({part}, {amount}, {expr})',
                datediff=lambda start,end,part:f'datediff({part}, {start}, {end})'),
            record_value=lambda field:f'_record:{field}',
            customer_key_timestamp=lambda:"to_char(valid_from, 'YYYY-MM-DD HH24:MI:SS.FF9')",
        )
    monkeypatch.setattr(Environment,'__init__',initialize)
