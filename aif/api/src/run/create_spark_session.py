#!/bin/python
from pyspark.sql import SparkSession

# Spark 2.4 SQL semantics carried onto Spark 3: applied only for keys not already set via --conf, so submit-time overrides win.
SPARK_24_SEMANTICS = {
    "spark.sql.storeAssignmentPolicy": "LEGACY",
    "spark.sql.legacy.timeParserPolicy": "LEGACY",
    "spark.sql.parquet.datetimeRebaseModeInRead": "LEGACY",
    "spark.sql.parquet.datetimeRebaseModeInWrite": "LEGACY",
    "spark.sql.parquet.int96RebaseModeInRead": "LEGACY",
    "spark.sql.parquet.int96RebaseModeInWrite": "LEGACY",
    "spark.sql.legacy.allowNegativeScaleOfDecimal": "true",
    "spark.sql.legacy.exponentLiteralAsDecimal.enabled": "true",
    "spark.sql.legacy.createHiveTableByDefault": "true",
    "spark.sql.ansi.enabled": "false",
}


def apply_24_semantics(spark):
    """Set the 2.4-semantics keys the submit environment did not already decide.

    Returns the list of keys left alone, so the caller can log what was overridden rather than
    leaving a reader to guess which semantics a run actually used.
    """
    submitted = dict(spark.sparkContext.getConf().getAll())
    overridden = []
    for key, value in SPARK_24_SEMANTICS.items():
        if key in submitted:
            overridden.append(f"{key}={submitted[key]}")
        else:
            spark.conf.set(key, value)
    return overridden


class create_spark_session:
    def __init__(self, app_name, mode):
        self.app_name = app_name
        self.mode = "local[4]" if mode is None else mode
        print("application name: " + self.app_name)
        print("application run mode: " + self.mode)

    def get_sc_hc(self):
        spark = SparkSession \
            .builder \
            .appName(self.app_name) \
            .master(self.mode) \
            .enableHiveSupport() \
            .getOrCreate()
        sc = spark.sparkContext
        hc = spark
        overridden = apply_24_semantics(hc)
        print(f"SQL semantics: 2.4 baseline applied; overridden at submit time: "
              f"{', '.join(overridden) if overridden else 'none'}")
        # NOTE: `partitionining` is misspelled so this SET is a no-op; left as-is to avoid a behaviour change in the migration.
        hc.sql("set optimize.sort.dynamic.partitionining=true")
        hc.sql("set hive.exec.dynamic.partition.mode=nonstrict")
        hc.sql("set hive.exec.dynamic.partition=true")
        hc.sql("set hive.enforce.bucketing=false")
        hc.sql("set hive.vectorized.execution.enabled=true")
        hc.sql("set hive.enforce.sorting=false")
        hc.sql("set mapreduce.map.memory.mb=9000")
        hc.sql("set mapreduce.map.java.opts=-Xmx7200m")
        hc.sql("set mapreduce.reduce.memory.mb=10000")
        hc.sql("set mapreduce.reduce.java.opts=-Xmx10240m")
        hc.sql("set hive.exec.max.dynamic.partitions.pernode=1000")
        # Mask UDFs need Hive >= 2.1 classes (bundled with Spark 3); registered on every session, so they must resolve at startup.
        hc.sql(
            "create temporary function mask_first as 'org.apache.hadoop.hive.ql.udf.generic.GenericUDFMaskShowFirstN'")
        hc.sql(
            "create temporary function mask_hash as 'org.apache.hadoop.hive.ql.udf.generic.GenericUDFMaskHash'")
        hc.sql(
            "create temporary function custom_hash as 'org.apache.hadoop.hive.ql.udf.generic.GenericUDFHash'")

        print("******************************************************************************************")
        print("Application ID : " + sc.applicationId)
        print("******************************************************************************************")
        return (sc, hc)

    def get_spark(self):
        # Unused here (aif_run.py uses get_sc_hc); kept in step with it. Does not register the Hive mask UDFs.
        spark = SparkSession \
            .builder \
            .appName(self.app_name) \
            .master(self.mode) \
            .enableHiveSupport() \
            .getOrCreate()
        overridden = apply_24_semantics(spark)
        print(f"SQL semantics: 2.4 baseline applied; overridden at submit time: "
              f"{', '.join(overridden) if overridden else 'none'}")
        spark.sql("set optimize.sort.dynamic.partitionining=true")  # misspelled -- see get_sc_hc
        spark.sql("set hive.exec.dynamic.partition.mode=nonstrict")
        spark.sql("set hive.exec.dynamic.partition=true")
        spark.sql("set hive.enforce.bucketing=false")
        spark.sql("set hive.vectorized.execution.enabled=true")
        spark.sql("set hive.enforce.sorting=false")
        spark.sql("set mapreduce.map.memory.mb=9000")
        spark.sql("set mapreduce.map.java.opts=-Xmx7200m")
        spark.sql("set mapreduce.reduce.memory.mb=10000")
        spark.sql("set mapreduce.reduce.java.opts=-Xmx10240m")
        spark.sql("set hive.exec.max.dynamic.partitions.pernode=1000")
        return spark
