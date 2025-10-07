import calendar
from datetime import datetime, timedelta, time, date, timezone
from google.cloud import bigquery
from src.config.settings import TARGET, client


def get_tomorrows_date():
    today=datetime.now(timezone.utc)
    tomorrow=today+timedelta(days=1)
    end_of_day=datetime.combine(tomorrow.date(),time.max,tzinfo=timezone.utc) \
        .isoformat(timespec='milliseconds').replace("+00:00","Z")
    return end_of_day

def flag_of_first_day_of_month()->bool:
    now = datetime.now(timezone.utc)
    return now.day == 1 and now.hour == 4

def get_first_of_month():
    now=datetime.now(timezone.utc)
    month=now.month-1
    start_of_month = now.replace(month=month,day=1,hour=0,minute=0,second=0,microsecond=0) \
        .isoformat(timespec='milliseconds')\
        .replace('+00:00','Z')
    return start_of_month

from datetime import datetime, timezone, timedelta

def get_last_of_prev_month():
    now = datetime.now(timezone.utc)
    first_of_this_month = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    last_of_prev_month = first_of_this_month - timedelta(milliseconds=1)
    return last_of_prev_month.isoformat(timespec='milliseconds').replace('+00:00', 'Z')


def get_last_startdate(client):
    now=datetime.now(timezone.utc).date()
    yesterday=now-timedelta(days=1)
    query = f"""
    SELECT MAX(startTime) AS max_time 
    FROM {TARGET}
    WHERE startDate >= @yesterday
    """
    job_cfg = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("yesterday", "DATE", yesterday)]
    )
    rows = client.query(query, job_config=job_cfg).result()
    row = next(rows, None)
    last_startdatetime=row.max_time if row else None
    if last_startdatetime is not None:
        last_startdatetime=last_startdatetime.isoformat(timespec='milliseconds')\
        .replace('+00:00','Z')
        return last_startdatetime

