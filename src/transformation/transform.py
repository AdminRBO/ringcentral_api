import os
from datetime import datetime, date
from pathlib import Path
from typing import List
import polars as pl
from src.transformation.variables import schema
from datetime import datetime, timezone
from src.transformation.variables import record_of_from_columns_name,record_of_to_columns_name,column_to_use,record_of_extension_columns_name,record_from_device_column_name

def lf_from_records(records) -> pl.LazyFrame:
    df = pl.DataFrame(records).cast(schema, strict=False)
    return df.lazy()


def ingest_in_polars_and_remove_duplicates(records) -> pl.LazyFrame:
    df = lf_from_records(records)
    df=df.unique(subset=["id","telephonySessionId"],keep="last")
    return df

def unnest_columns(df: pl.LazyFrame, original_column: str, desired_fields: List[str]) -> pl.LazyFrame:
    schema = df.collect_schema()
    if original_column not in schema:
        return df.with_columns([pl.lit(None).alias(f"{original_column}_{f}") for f in desired_fields])
    dtype = schema[original_column]
    if not isinstance(dtype, pl.Struct):
        return df.with_columns([pl.lit(None).alias(f"{original_column}_{f}") for f in desired_fields])
    existing_fields_name = {f.name for f in dtype.fields}
    expr = [
        pl.col(original_column).struct.field(field).alias(f"{original_column}_{field}")
        if field in existing_fields_name
        else pl.lit(None).alias(f"{original_column}_{field}")
        for field in desired_fields
    ]
    return df.with_columns(expr)

def attach_sync_time(df: pl.LazyFrame) -> pl.LazyFrame:
    return df.with_columns(pl.lit(datetime.now(timezone.utc)).alias("syncstartdatetime"))


def rest_of_transformations(df: pl.LazyFrame) -> pl.LazyFrame:
    df = df.with_columns([
        pl.col("startTime").str.strptime(pl.Datetime, "%Y-%m-%dT%H:%M:%S%.3fZ").alias("startTime"),
        pl.col("startTime").cast(pl.Utf8).str.slice(0, 10).cast(date).alias("startDate"),
        pl.col("lastModifiedTime").str.strptime(pl.Datetime, "%Y-%m-%dT%H:%M:%S%.3fZ").alias("lastModifiedTime"),
        pl.col("duration").cast(int).alias("duration_sec"),
        pl.lit(datetime.now(timezone.utc)).alias("syncstartdatetime"),
    ])
    return df

def transformation(records) -> pl.DataFrame:
    df = ingest_in_polars_and_remove_duplicates(records)
    df = unnest_columns(df, "from", record_of_from_columns_name)
    df = unnest_columns(df, "to", record_of_to_columns_name)
    df = unnest_columns(df, "extension", record_of_extension_columns_name)
    df = unnest_columns(df, "from_device", record_of_extension_columns_name)
    df=attach_sync_time(df)
    df = rest_of_transformations(df)
    final_df = df.select(pl.col(column_to_use)).collect()
    return final_df

def transformation_raw(records) -> pl.DataFrame:
    df = ingest_in_polars_and_remove_duplicates(records)
    df = attach_sync_time(df)
    return df.collect()
