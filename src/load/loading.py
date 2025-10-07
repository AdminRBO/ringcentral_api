# pip install google-cloud-bigquery pandas pyarrow
import os
import time
import datetime, pytz, random
import io

import polars as pl
from dateutil.relativedelta import relativedelta
from google.cloud import bigquery
from datetime import datetime, timezone, timedelta
from src.config.settings import TARGET, client, ROOT_PATH, \
    project, dataset_cleaned, table_ringcentral, LANDING, dataset_raw, LANDING_sql, TARGET_sql
from src.load.bigquery_functions import get_temp_table
from src.transformation.variables import schema

KEY_COLS = ("id",)
date_col  = "startDate"

def from_polars_to_temp(df: pl.DataFrame | pl.LazyFrame,dataset: str, table_name: str, project: str,
                        client: bigquery.Client):
    if isinstance(df, pl.LazyFrame):
        df = df.collect()
    if df.height == 0:
        print("DF is empty — nothing to upsert.")
        return None
    buf = io.BytesIO()
    df.write_parquet(buf)
    buf.seek(0)
    tmp_table_def,tmp_table_name = get_temp_table(dataset=dataset, table_name=table_name, project=project)
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        autodetect=True,
        write_disposition="WRITE_TRUNCATE",
    )
    job = client.load_table_from_file(buf, tmp_table_name, job_config=job_config)
    job.result()
    return tmp_table_def,tmp_table_name


def upsert_from_temp_to_target(target:str,df:pl.DataFrame,tmp_table:str,flag_of_first_day_of_month:bool):
    target_obj=client.get_table(target)
    target_cols = [f.name for f in target_obj.schema]
    source_cols=df.columns
    non_key_cols=[col for col in source_cols if col not in KEY_COLS]
    set_clause = ",\n        ".join([f"{col} = S.{col}" for col in non_key_cols])
    insert_cols=", ".join(source_cols)
    insert_vals=", ".join([f"S.{c}" for c in source_cols])
    today=datetime.now(timezone.utc).date()

    if flag_of_first_day_of_month:
        date_difference=today.replace(day=1)-relativedelta(months=1)
    else:
        date_difference = today - timedelta(days=1)

    on_pred = " AND ".join([f"T.{k} = S.{k}" for k in KEY_COLS])
    sql = f"""
        MERGE {target} AS T
        USING {tmp_table} AS S
        ON {on_pred} AND T.{date_col} >= @date_difference
        WHEN MATCHED THEN
          UPDATE SET
            {set_clause}
        WHEN NOT MATCHED THEN
          INSERT ({insert_cols})
          VALUES ({insert_vals});
        """

    job = client.query(
        sql,
        job_config=bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("date_difference", "DATE", str(date_difference))]
        ),
    )
    job.result()

def insert_from_temp_to_target(client:bigquery.Client,target,tmp_table,flag_of_first_day_of_month:bool):
    tgt = client.get_table(target)
    cols = [f"`{f.name}`" for f in tgt.schema]
    col_list = ", ".join(cols)

    today=datetime.now(timezone.utc).date()
    sql = f"""
    DELETE FROM {target} ({col_list})
    SELECT {col_list}
    FROM {tmp_table}
    """

    if flag_of_first_day_of_month:
        date_difference=today.replace(day=1)-relativedelta(months=1)
    else:
        date_difference = today - timedelta(days=1)
    sql = f"""
    INSERT INTO {target} ({col_list})
    SELECT {col_list}
    FROM {tmp_table}
    """
    client.query(sql).result()

    query_job = client.query(sql)
    query_job.result()


def loading(df:pl.DataFrame, flag_of_first_day_of_month:bool):
    temp_id, temp_name = from_polars_to_temp(df, dataset_cleaned, table_ringcentral, project, client)
    upsert_from_temp_to_target(target=TARGET_sql,df=df,tmp_table=temp_name,flag_of_first_day_of_month=flag_of_first_day_of_month)

def loading_raw(df:pl.DataFrame, flag_of_first_day_of_month:bool):
    temp_id, temp_name = from_polars_to_temp(df, dataset_raw, table_ringcentral, project, client)
    insert_from_temp_to_target(target=LANDING_sql,tmp_table=temp_name,flag_of_first_day_of_month=flag_of_first_day_of_month)
