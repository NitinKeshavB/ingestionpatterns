#!/bin/python
from pyspark.sql import SparkSession


# Each key is here because a named A/B check failed without it; SPARK_24_SEMANTICS_REGISTER names that check.
# Keep both dicts plain literals: the ab-report renderer reads them with ast.literal_eval.
SPARK_24_SEMANTICS = {
    "spark.sql.legacy.timeParserPolicy": "LEGACY",
    "spark.sql.legacy.nullValueWrittenAsQuotedEmptyStringCsv": "true",
}

SPARK_24_SEMANTICS_REGISTER = {
    "spark.sql.legacy.timeParserPolicy": {
        "failing_check": "t0.candidate_completed",
        "fixture": "ab_csv_todate_noncanonical_filter",
        "evidence": "runs/20260907T214537Z/3.4.1/ab_csv_todate_noncanonical_filter/"
                    "submit.log:68-69",
        "engine_message": "[INCONSISTENT_BEHAVIOR_CROSS_VERSION.PARSE_DATETIME_BY_NEW_PARSER] Fail "
                          "to parse '2026-9-1' in the new parser. You can set "
                          "spark.sql.legacy.timeParserPolicy to LEGACY to restore the behavior "
                          "before Spark 3.0.",
    },
    "spark.sql.legacy.nullValueWrittenAsQuotedEmptyStringCsv": {
        "failing_check": "bytes.identity",
        "fixture": "ab_csv_emptyvalue_quoted_null",
        "evidence": "runs/20260908T032545Z/cycle/compare-result.json: bytes.identity"
                    " byte_identity=multiset_differs, and local.bytes_identity on the same fixture",
        "engine_message": "None. SPARK-37575 changed write-side rendering silently -- the job stays"
                          " green on both engines and only the bytes move, which is why this key is"
                          " justified by a byte comparison and not by a stack trace.",
        "difference_closed": "aif_hive_csv.py:168-172 sets emptyValue to the two characters '\"\"'"
                             " because is_blank_to_none='N'. On 2.4.8 a SQL NULL renders through"
                             " that token; from Spark 3.3 it renders as nothing. Measured on the 5"
                             " NULL-bearing data lines of this fixture: cust_id 002, 004, 005, 006,"
                             " 008, matching closure.json target.differing_lines_no_flag exactly.",
        "modifiability_gate": "Probed in-container, never with spark.conf.get: isModifiable is True"
                              " on 3.4.1 and False on 2.4.8. SET -v advertises the key on NEITHER"
                              " engine (86 rows on 2.4.8, 199 on 3.4.1), so the SET -v arm alone"
                              " would have wrongly concluded the key does not exist on 3.4.1. The"
                              " isModifiable arm is the load-bearing one.",
        "measured_scope": "An isolated write probe replicating this call site's options shows the"
                          " key restoring the NULL cell and NOTHING else: empty string, one space,"
                          " padded, one quote character and a plain value are byte-identical with"
                          " and without it (60 bytes on 2.4.8, 56 stock on 3.4.1, 58 with the"
                          " key -- it closes exactly 2 of the 4-byte gap).",
        "inert_on_2_4_8_measured": "closure.json passes_compared asks for a 2.4.8 re-run WITH the"
                                   " key, to prove the fix rollback-safe rather than only unused."
                                   " Run: both 2.4.8 passes are byte-identical, 60 bytes each,"
                                   " sha256 78232e4b0bcc142ee368f295656edc070eb6e27c46af4925c68602"
                                   "23d211caca. So one src.zip carries this key to both engines"
                                   " safely, and removing it again cannot move a 2.4.8 byte.",
        "what_it_does_NOT_close": "The residual 2 bytes are a whitespace-only value, which this key"
                                  " does not touch. 2.4.8 writes it as 4 quote characters that"
                                  " parse back to a literal '\"'; 3.4.1 writes 2 that parse to"
                                  " empty. That is the only difference tiers 3 and 4 can see,"
                                  " because a NULL written as '\"\"' round-trips to the same empty"
                                  " cell as a bare empty field -- so t4.multiset,"
                                  " t3.profile[middle_name], t3.profile[pad_txt] and"
                                  " order.row_order_identical are NOT expected to go green on this"
                                  " key alone. See REPORT-ITEMS item 77;"
                                  " routing it is a decision, not a fix, because 2.4.8 is the"
                                  " corrupting side.",
    },
}


class create_spark_session:
    def __init__(self, app_name, mode):
        self.app_name = app_name
        self.mode = "local[4]" if mode is None else mode
        print("application name: " + self.app_name)
        print("application run mode: " + self.mode)

    def get_sc_hc(self):
        # Applied on the builder before getOrCreate(); unknown keys are inert on 2.4.8, so one src.zip runs on both engines.
        builder = SparkSession \
            .builder \
            .appName(self.app_name) \
            .master(self.mode) \
            .enableHiveSupport()
        for k, v in SPARK_24_SEMANTICS.items():
            builder = builder.config(k, v)
        spark = builder.getOrCreate()
        sc = spark.sparkContext
        hc = spark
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
        print("Application ID : " + sc.applicationId)
        print("******************************************************************************************")
        return (sc, hc)

    def get_spark(self):
        # Same as get_sc_hc.
        builder = SparkSession \
            .builder \
            .appName(self.app_name) \
            .master(self.mode) \
            .enableHiveSupport()
        for k, v in SPARK_24_SEMANTICS.items():
            builder = builder.config(k, v)
        spark = builder.getOrCreate()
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
