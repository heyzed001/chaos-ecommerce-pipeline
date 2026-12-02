"""Load/replay/build locally, then publish immutable dashboard reports."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from datetime import UTC, date, datetime
from pathlib import Path
from uuid import uuid4

import duckdb
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
ENTITIES = ('customers', 'products', 'orders', 'order_items')


def database_path():
    load_dotenv(ROOT / '.env')
    value = os.environ.get('DUCKDB_PATH')
    if not value:
        raise ValueError('Set DUCKDB_PATH to your local database file.')
    path = Path(value).expanduser()
    return path if path.is_absolute() else ROOT / path


def dbt(*args):
    env = dict(os.environ, DUCKDB_PATH=str(database_path()), DBT_SEND_ANONYMOUS_USAGE_STATS='false')
    executable = Path(sys.executable).with_name('dbt.exe' if os.name == 'nt' else 'dbt')
    subprocess.run([str(executable), *args,
                    '--project-dir', str(ROOT/'dbt_project'), '--profiles-dir', str(ROOT/'local_pipeline'),
                    '--target', 'local'], check=True, cwd=ROOT, env=env)


def load_batch(path, day):
    files = {e: ROOT/'data'/e/f'{day}.parquet' for e in ENTITIES}
    missing = [e for e,p in files.items() if not p.is_file()]
    if missing:
        raise ValueError(f'Missing batch files: {missing}')
    with duckdb.connect(str(path)) as con:
        con.execute('create schema if not exists raw')
        con.execute('begin')
        try:
            for entity, file in files.items():
                con.execute(f'''create table if not exists raw.{entity} (
                    _record JSON not null, _event_id varchar not null, _batch_date date not null,
                    _source_file varchar not null, _loaded_at timestamp not null)''')
                con.execute(f'delete from raw.{entity} where _batch_date = ?', [day])
                con.execute(f'''insert into raw.{entity}
                    select to_json(t), _event_id, ?::date, ?, current_timestamp
                    from read_parquet(?) t''', [day, str(file), str(file)])
            con.execute('commit')
        except Exception:
            con.execute('rollback')
            raise
    print(f'Loaded {day}: all four entities replaced transactionally.')


def counts(path):
    with duckdb.connect(str(path), read_only=True) as con:
        result = {f'raw.{e}': con.execute(f'select count(*) from raw.{e}').fetchone()[0] for e in ENTITIES}
        for table in ('snapshots.snap_customers','marts.dim_customer','marts.dim_product','marts.fct_order_items'):
            result[table] = con.execute(f'select count(*) from {table}').fetchone()[0]
        result['invalid_fact_keys'] = con.execute('''select count(*)-count(distinct order_item_id)
                                                    from marts.fct_order_items''').fetchone()[0]
        return result


def publish(path):
    destination = ROOT/'local_warehouse'/'reports'
    version = datetime.now(UTC).strftime('%Y%m%dT%H%M%S')+'_'+uuid4().hex[:8]
    folder = destination/version
    folder.mkdir(parents=True)
    with duckdb.connect(str(path), read_only=True) as con:
        queries = {'daily': 'select * from marts.mart_daily_revenue',
                   'regional': 'select * from marts.mart_daily_region_revenue',
                   'freshness': 'select max(_batch_date) latest_fact_batch, max(_source_loaded_at) latest_fact_source_load from marts.fct_order_items'}
        for name, query in queries.items():
            con.execute(f"copy ({query}) to ? (format parquet)", [str(folder/f'{name}.parquet')])
    pointer = destination/f'.CURRENT-{uuid4().hex}'
    pointer.write_text(version, encoding='utf-8')
    pointer.replace(destination/'CURRENT')
    print('Published completed reporting snapshot:', version)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--date', type=date.fromisoformat)
    parser.add_argument('--bootstrap', action='store_true', help='Load existing customer batches oldest first; resume captured days safely.')
    parser.add_argument('--check-idempotency', action='store_true')
    args = parser.parse_args()
    if args.bootstrap == bool(args.date):
        parser.error('Choose --bootstrap or --date YYYY-MM-DD')
    if args.bootstrap and args.check_idempotency:
        parser.error('Count comparison requires a previously processed single --date')
    path = database_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    days = ([date.fromisoformat(p.stem) for p in sorted((ROOT/'data'/'customers').glob('*.parquet'))]
            if args.bootstrap else [args.date])
    if not days:
        raise ValueError('No local customer batches found.')
    if not (ROOT/'dbt_project'/'dbt_packages'/'dbt_utils'/'dbt_project.yml').is_file():
        dbt('deps')
    # A dedicated checkpoint supports safe resume without resetting snapshot history.
    with duckdb.connect(str(path)) as con:
        con.execute('create schema if not exists pipeline')
        con.execute('create table if not exists pipeline.completed_snapshots(batch_date date primary key)')
        completed = {r[0] for r in con.execute('select batch_date from pipeline.completed_snapshots').fetchall()}
    before = counts(path) if args.check_idempotency else None
    for day in days:
        if args.bootstrap and day in completed:
            continue
        if completed and day < max(completed):
            raise ValueError('Do not replay older dates into newer customer history.')
        load_batch(path, day)
        dbt('snapshot','--select','snap_customers','--vars',json.dumps({'customer_snapshot_date': str(day)}))
        with duckdb.connect(str(path)) as con:
            con.execute('insert into pipeline.completed_snapshots values (?) on conflict do nothing',[day])
    latest = max(set(days) | completed)
    dbt('source','freshness')
    dbt('build','--select','staging','intermediate','marts','--vars',json.dumps({'customer_snapshot_date': str(latest)}))
    dbt('test','--select','snap_customers')
    if before is not None:
        after = counts(path)
        print(json.dumps({'before':before,'after':after},indent=2))
        if before != after or after['invalid_fact_keys']:
            raise RuntimeError('Idempotency comparison failed; reports were not published.')
        print('PASS: rerun counts unchanged; fact keys unique and not null.')
    publish(path)


if __name__ == '__main__':
    main()
