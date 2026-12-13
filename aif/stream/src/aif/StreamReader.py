#!/bin/python
import logging
import traceback

from pyspark.sql.functions import col, explode, from_json
from pyspark.sql.types import ArrayType, MapType, StringType

from src.utils.aif_utils import redact_config

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class StreamReader:
    def __init__(self, spark, stream_config, props):
        self.spark = spark
        self.stream_config = stream_config
        self.props = props

    def kafka_stream_read(self):
        try:
            schema = MapType(StringType(), ArrayType(MapType(StringType(), StringType())))
            if self.props["mode"] == "kafka":
                logger.info(f"kafka_stream_read {self.props['mode']} {redact_config(self.stream_config)} ")
                df = self.spark.readStream.format(self.props["mode"]).options(**self.stream_config).load()
                df = df.selectExpr("CAST(value AS STRING) as json_string")
                input_df = df.select(from_json(col("json_string"), schema).alias("data"))
                return input_df
            else:
                raise ValueError("Please provide a valid mode")
        except Exception as e:
            logger.error(f"Unable to read the provided mode - {self.props['mode']} - {e}")
            traceback.print_exc()
            raise

    def data_extraction(self, df, schema_dic):
        explode_df = df.select(explode(col("data")).alias("table_name", "records"))
        final_df = explode_df.select(col("table_name"), explode(col("records")).alias('record'))
        return final_df
