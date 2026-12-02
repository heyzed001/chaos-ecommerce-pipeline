"""Read-only smoke check: python -m dashboard.check_connection."""

from datetime import timedelta

import pandas as pd

from dashboard.data import error_hint, load_catalog, load_reports, warehouse_identity
from dashboard.metrics import summarize


def main() -> int:
    try:
        identity = warehouse_identity()
        catalog = load_catalog(identity)
        print(f"Reporting source available. Currency groups available: {len(catalog)}")
        if catalog.empty:
            print("The daily mart is empty. Complete a pipeline run before displaying sales.")
            return 0
        row = catalog.iloc[0]
        end = pd.Timestamp(row["last_date"]).date()
        start = max(pd.Timestamp(row["first_date"]).date(), end - timedelta(days=29))
        reports = load_reports(identity, start, end, row["order_currency"])
        print(f"Daily rows read: {len(reports['daily'])}; regional rows read: {len(reports['regional'])}")
        print(f"Metric calculation valid: {bool(summarize(reports['daily']))}")
        print("Read-only reporting check completed; no warehouse tables were changed.")
        return 0
    except Exception as exc:  # noqa: BLE001 — keep secrets out of terminal diagnostics
        print(f"Check failed: {type(exc).__name__}; code: {getattr(exc, 'errno', None)}")
        print(error_hint(exc))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
