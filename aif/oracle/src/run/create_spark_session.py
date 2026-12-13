#!/bin/python
from pyspark.sql import SparkSession

# Spark 2.4 SQL semantics carried onto Spark 3: applied only for keys not already set via --conf, so submit-time overrides win.
SPARK_24_SEMANTICS = {
    # Spark 3 defaults store assignment to ANSI; keep 2.4's implicit cast so the lake insert does not fail (ORA_INTRA_INCSCD_DLVRY).
    "spark.sql.storeAssignmentPolicy": "LEGACY",
}


def apply_24_semantics(spark):
    """Set the 2.4-semantics keys the submit environment did not already decide.

    SPARK_24_SEMANTICS carries exactly one key, spark.sql.storeAssignmentPolicy, added on 2026-09-10
    against the A/B check named on its own line. It is a SQLConf entry rather than a StaticSQLConf
    one, which is the first constraint below and is why it can live here rather than on the builder.
    What has actually been measured so far is that 3.4.1 KNOWS the key and 2.4.8 does not (cycle
    20260910T020034Z gate: exists=yes against exists=no). That oracle is a union of SET -v membership
    and isModifiable, so it does not by itself discriminate a static entry from a dynamic one; if the
    key were static this call would RAISE at session build, which is a loud failure and not a silent
    no-op. The confirmation completes when the next cycle's gate prints pinned=1 for it.

    Applied AFTER getOrCreate() and only when the key is unset. Two constraints make that the right
    placement, and both must hold for any key added later:
      * every key here must be a runtime-modifiable SQLConf entry. A StaticSQLConf key cannot be set
        on a live session -- spark.conf.set raises -- and a core (non-SQL) key set this way is
        silently ignored. Such a key belongs on the builder instead, and adding one here without
        checking isModifiable produces a no-op that reads as a working fix;
      * SparkContext.getConf().getAll() returns only keys set EXPLICITLY (--conf, spark-defaults.conf
        or programmatically), never SQLConf's own defaults. So absence means "nobody asked" and the
        2.4 value is supplied, while presence means somebody chose and the choice is left alone. That
        is what keeps this block from outranking a deliberate override.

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
        print(f"application name: {self.app_name}")
        print(f"application run mode: {self.mode}")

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
        print(
            f"SQL semantics: {len(SPARK_24_SEMANTICS) - len(overridden)} of {len(SPARK_24_SEMANTICS)} 2.4 key(s) applied; "
            f"overridden at submit time: {', '.join(overridden) or 'none'}"
        )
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
        hc.sql(
            "create temporary function mask_first as 'org.apache.hadoop.hive.ql.udf.generic.GenericUDFMaskShowFirstN'")
        hc.sql(
            "create temporary function mask_hash as 'org.apache.hadoop.hive.ql.udf.generic.GenericUDFMaskHash'")
        hc.sql(
            "create temporary function custom_hash as 'org.apache.hadoop.hive.ql.udf.generic.GenericUDFHash'")

        print("******************************************************************************************")
        print(f"Application ID : {sc.applicationId}")
        print("******************************************************************************************")
        return (sc, hc)

    def get_spark(self):
        spark = SparkSession \
            .builder \
            .appName(self.app_name) \
            .master(self.mode) \
            .enableHiveSupport() \
            .getOrCreate()
        overridden = apply_24_semantics(spark)
        print(
            f"SQL semantics: {len(SPARK_24_SEMANTICS) - len(overridden)} of {len(SPARK_24_SEMANTICS)} 2.4 key(s) applied; "
            f"overridden at submit time: {', '.join(overridden) or 'none'}"
        )
        spark.sql("set optimize.sort.dynamic.partitionining=true")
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
