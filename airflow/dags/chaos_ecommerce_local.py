"""Sequential local execution: DuckDB has a single writer process."""

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param
from airflow.timetables.interval import CronDataIntervalTimetable
from pipeline_alerts import notify_dag_success, notify_task_failure

with DAG(
    'chaos_ecommerce_local',
    start_date=pendulum.datetime(2026,12,2,10,20,tz='Africa/Lagos'),
    schedule=CronDataIntervalTimetable('20 10 * * *',timezone='Africa/Lagos'),
    catchup=True, max_active_runs=1,max_active_tasks=1,is_paused_upon_creation=True,
    params={'batch_date':Param(None,type=['null','string'],format='date'),
            'check_idempotency':Param(False,type='boolean')},
    default_args={'owner':'aziz','retries':2,'retry_delay':timedelta(minutes=2),
                  'execution_timeout':timedelta(minutes=60),'on_failure_callback':notify_task_failure},
    on_success_callback=notify_dag_success,
    tags=['ecommerce','duckdb','local'],
) as dag:
    batch = "{{ params.batch_date or data_interval_start.in_timezone('Africa/Lagos').to_date_string() }}"
    process = BashOperator(
        task_id='process_local_batch', cwd='/opt/pipeline',
        bash_command='''set -euo pipefail
python -m local_pipeline.validate_date
python -m simulator.generate --date "$PIPELINE_BATCH_DATE" --out-dir /opt/pipeline/data
if [ "$CHECK_COUNTS" = "true" ]; then
 python -m local_pipeline.run --date "$PIPELINE_BATCH_DATE" --check-idempotency
else
 python -m local_pipeline.run --date "$PIPELINE_BATCH_DATE"
fi
''',
        append_env=True,
        env={'PATH':'/opt/pipeline-venv/bin:/usr/local/bin:/usr/bin:/bin','PYTHONPATH':'/opt/pipeline',
             'DUCKDB_PATH':'/opt/pipeline/local_warehouse/ecommerce.duckdb',
             'PIPELINE_BATCH_DATE':batch,'CHECK_COUNTS':"{{ 'true' if params.check_idempotency else 'false' }}"},
        do_xcom_push=False,
    )
