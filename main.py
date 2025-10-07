import os

from src.ingestion.fetch_data import ingestion
from src.load.loading import loading
from src.transformation.transform import transformation, transformation_raw


def main():
    records,flag_of_first_day_of_month = ingestion()
    df = transformation(records)
    df_raw=transformation_raw(records)

    df.write_parquet('ringcentral.parquet')
    df_raw.write_parquet('ringcentral_raw.parquet')

if __name__ == '__main__':
    main()
