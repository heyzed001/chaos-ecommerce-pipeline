from datetime import date

import duckdb
import pandas as pd
import pytest

from local_pipeline import run


def test_raw_replacement_and_new_field_preserved(tmp_path, monkeypatch):
    monkeypatch.setattr(run,'ROOT',tmp_path)
    day = date(2026,11,1)
    for entity in run.ENTITIES:
        folder=tmp_path/'data'/entity
        folder.mkdir(parents=True)
        pd.DataFrame([{'_event_id':entity+'-1','new_field':'retained'}]).to_parquet(folder/f'{day}.parquet')
    path=tmp_path/'test.duckdb'
    run.load_batch(path,day)
    run.load_batch(path,day)
    with duckdb.connect(str(path)) as con:
        assert con.execute('select count(*) from raw.orders').fetchone()[0]==1
        assert con.execute("select json_extract_string(_record,'$.new_field') from raw.orders").fetchone()[0]=='retained'
    (tmp_path/'data'/'orders'/f'{day}.parquet').unlink()
    with pytest.raises(ValueError,match='Missing'):
        run.load_batch(path,day)


def test_publish_complete_snapshot_without_live_database_access(tmp_path,monkeypatch):
    monkeypatch.setattr(run,'ROOT',tmp_path)
    path=tmp_path/'test.duckdb'
    with duckdb.connect(str(path)) as con:
        con.execute('create schema marts')
        for table in ('mart_daily_revenue','mart_daily_region_revenue'):
            con.execute(f'create table marts.{table} as select 10 revenue_amount')
        con.execute('create table marts.fct_order_items as select current_date _batch_date,current_timestamp _source_loaded_at')
    run.publish(path)
    root=tmp_path/'local_warehouse'/'reports'
    folder=root/(root/'CURRENT').read_text()
    assert {p.name for p in folder.iterdir()}=={'daily.parquet','regional.parquet','freshness.parquet'}
    # Readers use an immutable published version even while the database writer is open.
    with duckdb.connect(str(path)):
        assert pd.read_parquet(folder/'daily.parquet').revenue_amount.iloc[0]==10
