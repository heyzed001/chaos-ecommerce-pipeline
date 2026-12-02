import os
from datetime import date, datetime
from zoneinfo import ZoneInfo

value = os.environ['PIPELINE_BATCH_DATE']
day = date.fromisoformat(value)
if value != day.isoformat() or day >= datetime.now(ZoneInfo('Africa/Lagos')).date():
    raise ValueError('Choose a completed day in YYYY-MM-DD format.')
print('Local batch date validated:',day)
