import json
from Demos.mmapfile_demo import offset
import pickle

from .api_client import RingCentralClient
from datetime import datetime, timedelta, time, timezone, date
import time as time_module

from .date_functions import get_tomorrows_date, flag_of_first_day_of_month, get_first_of_month, get_last_startdate, \
    get_last_of_prev_month
from ..config.settings import client

perPage= 1000

def fetch_call_logs(first_datetime, last_datetime):
    endpoint = "/restapi/v1.0/account/~/call-log"
    queryParams = {
        'dateFrom': first_datetime,
        'dateTo': last_datetime,
        'type': 'Voice',
        'view': "Detailed",
        'perPage': '1000',
    }
    all_records = []
    rc = RingCentralClient()
    rc.login()
    while endpoint:
        logs_json=rc.get(endpoint=endpoint,queryParams=queryParams)
        jsonObj = logs_json.json_dict()
        records = jsonObj.get('records', [])
        all_records.extend(records)
        navigation = jsonObj.get('navigation', {})
        endpoint = navigation.get('nextPage', {}).get('uri', None)
    return all_records

def ingestion():
    first_datetime=get_first_of_month()
    last_datetime=get_last_of_prev_month()
    month_data = fetch_call_logs(first_datetime=first_datetime, last_datetime=last_datetime)
    dt=datetime.now(timezone.utc)
    file_name = f"ringcentral_{dt:%Y_%m_%d_%H_%M_%S}.json"
    with open(file_name, "w", encoding="utf-8") as f:
        json.dump(month_data, f, ensure_ascii=False, indent=2)
    return month_data,flag_of_first_day_of_month