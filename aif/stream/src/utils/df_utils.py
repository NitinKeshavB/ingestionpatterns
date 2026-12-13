#!/bin/python
import logging
from datetime import datetime

from pyspark.sql.functions import col, current_date, current_timestamp, date_format, trim

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def str_to_date(str_dt, dt_frmt):
    return datetime.strptime(str_dt, dt_frmt)

def get_year_month(str_dt, in_dt_frmt, out_dt_frmt):
    dt = str_to_date(str_dt, in_dt_frmt)
    if out_dt_frmt == '%Y%m':
        return str(dt.year) + str(dt.month)
    elif out_dt_frmt == '%Y-%m':
        return str(dt.year) + '-' + str(dt.month)


def trim_all_fields(df):
    columns_list = df.columns
    return df.select([trim(col(i)) for i in columns_list])


def date_time_now():
    return datetime.now().strftime('%Y-%m-%d %H:%M:%S')


def lower_dict(d):
    new_dict = {k.lower(): v for k, v in d.items()}
    return new_dict


def date_columns(df, partition, columns):
    df = df.withColumn("load_timestamp", current_timestamp()) \
           .withColumn("load_date", current_date()) \
           .withColumn("active_ym", date_format(current_date(), 'yyyy-MM'))
    columns = [col(column.strip()) for column in list(columns) + [partition]]
    logger.info(f"adding partition column to read dataframe {[str(c) for c in columns]}")
    df = df.select(*columns)
    return df

# def partitioning(df, partition=None):
#     if partition is not None:
#         return df.withColumn("load_date", date_format(current_date(), "yyyy-MM-dd"))
#     else:
#         return df.withColumn("load_date", to_date(df[partition], "yyyy-MM-dd"))
