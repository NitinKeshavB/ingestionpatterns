#!/bin/python
#####################################################
# File Name: postgres_ivr_table_adhoc.py
# Type: Pyspark
# Purpose: One-time table recreation and historical reload using new DDL.
# Created: 21/07/2026
# Author: IDP Team
#####################################################

import argparse
import re
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit


def log(message):
    print("[{0}] {1}".format(datetime.now().strftime("%Y-%m-%d %H:%M:%S"), message))


def quoted_table_sql(db_name, table_name):
    return "`{0}`.`{1}`".format(db_name.replace("`", "``"), table_name.replace("`", "``"))


def plain_table_name(db_name, table_name):
    return "{0}.{1}".format(db_name, table_name)


def get_table_location(spark, table_sql):
    desc_df = spark.sql("DESCRIBE FORMATTED {0}".format(table_sql))
    for row in desc_df.collect():
        if row[0] and row[0].strip().lower() == "location":
            return row[1].strip()
    raise Exception("Unable to find location for table {0}".format(table_sql))


def get_partition_columns(spark, db_name, table_name):
    partition_columns = []
    for meta in spark.catalog.listColumns(table_name, db_name):
        if meta.isPartition:
            partition_columns.append(meta.name)
    return partition_columns


def cleanup_hdfs_path(spark, path):
    jvm = spark.sparkContext._jvm
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    jpath = jvm.org.apache.hadoop.fs.Path(path)
    # Resolve the FS from the path itself (abfs://, hdfs://, s3a:// etc.)
    fs = jpath.getFileSystem(hadoop_conf)
    if fs.exists(jpath):
        fs.delete(jpath, True)


def build_backup_table_name(table_name):
    return "{0}_temp_{1}".format(table_name, datetime.now().strftime("%Y%m%d"))


def compare_schema(schema_left, schema_right):
    left_pairs = [(f.name.lower(), f.dataType.simpleString().lower()) for f in schema_left.fields]
    right_pairs = [(f.name.lower(), f.dataType.simpleString().lower()) for f in schema_right.fields]
    return left_pairs == right_pairs, left_pairs, right_pairs


def read_text_content(spark, file_path):
    # Try local FS first; if not found, fallback to Hadoop-compatible paths.
    try:
        with open(file_path, "r") as f:
            return f.read().strip()
    except IOError:
        lines = spark.sparkContext.textFile(file_path).collect()
        return "\n".join(lines).strip()


def read_and_prepare_ddl(spark, ddl_file, db_name, table_name):
    ddl_sql = read_text_content(spark, ddl_file)

    ddl_sql = re.sub(r";+\s*$", "", ddl_sql)

    if "{db}" in ddl_sql or "{table}" in ddl_sql:
        return ddl_sql.format(db=db_name, table=table_name)

    create_regex = re.compile(
        r"(?is)^\s*(create\s+(external\s+)?table\s+(if\s+not\s+exists\s+)?)(`[^`]+`|\w+)(\s*\.\s*(`[^`]+`|\w+))?"
    )
    match = create_regex.search(ddl_sql)
    if not match:
        raise Exception(
            "DDL must either include {db}/{table} placeholders or be a CREATE TABLE statement."
        )

    prefix = match.group(1)
    replacement = "{0}{1}".format(prefix, quoted_table_sql(db_name, table_name))
    return ddl_sql[:match.start()] + replacement + ddl_sql[match.end():]


def align_to_target_schema(source_df, target_df):
    source_types = {f.name.lower(): f.dataType for f in source_df.schema.fields}
    source_case_name = {f.name.lower(): f.name for f in source_df.schema.fields}

    aligned_columns = []
    for field in target_df.schema.fields:
        key = field.name.lower()
        if key in source_types:
            src_col_name = source_case_name[key]
            aligned_columns.append(col(src_col_name).cast(field.dataType).alias(field.name))
        else:
            aligned_columns.append(lit(None).cast(field.dataType).alias(field.name))

    return source_df.select(*aligned_columns)


def write_table(df, full_table_name, path, partition_cols, mode):
    writer = df.write.format("parquet").mode(mode).option("path", path)
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.saveAsTable(full_table_name)


def insert_overwrite_hive_table(spark, df, db_name, table_name, partition_cols):
    temp_view = "tmp_reload_{0}".format(datetime.now().strftime("%Y%m%d%H%M%S"))
    df.createOrReplaceTempView(temp_view)

    target_df = spark.table(plain_table_name(db_name, table_name))
    target_cols = target_df.columns
    part_set = set([p.lower() for p in partition_cols])

    non_part_cols = [c for c in target_cols if c.lower() not in part_set]
    part_cols_ordered = [c for c in target_cols if c.lower() in part_set]

    if partition_cols:
        insert_sql = """INSERT OVERWRITE TABLE {tbl} PARTITION ({part_cols})
                        SELECT {select_cols} FROM {tmp}""".format(
            tbl=quoted_table_sql(db_name, table_name),
            part_cols=", ".join(part_cols_ordered),
            select_cols=", ".join(non_part_cols + part_cols_ordered),
            tmp=temp_view,
        )
    else:
        insert_sql = """INSERT OVERWRITE TABLE {tbl}
                        SELECT {select_cols} FROM {tmp}""".format(
            tbl=quoted_table_sql(db_name, table_name),
            select_cols=", ".join(target_cols),
            tmp=temp_view,
        )

    log("Executing reload statement via Hive INSERT OVERWRITE")
    spark.sql(insert_sql)
    spark.catalog.dropTempView(temp_view)


def validate_counts(expected_count, actual_count, label):
    if expected_count != actual_count:
        raise Exception("{0} count validation failed. expected={1}, actual={2}".format(label, expected_count, actual_count))


def parse_args():
    parser = argparse.ArgumentParser(description="Backup, recreate table from DDL, and reload historical data")
    parser.add_argument("--db", required=True, help="Database name. Example: p_gi_lak_ivr")
    parser.add_argument("--table", required=True, help="Table name. Example: vpapplog")
    parser.add_argument(
        "--ddl_file",
        required=True,
        help=(
            "Path to DDL file for recreated target table. Supported: local path on driver, "
            "hdfs://..., abfs://..., s3a://..., or cluster-visible absolute path."
        ),
    )
    parser.add_argument(
        "--drop_backup",
        action="store_true",
        help="Drop backup temp table and backup location after successful validation",
    )
    return parser.parse_args()


def main():
    args = parse_args()

    spark = SparkSession.builder \
        .appName("Postgres table DDL reload adhoc") \
        .config("hive.exec.dynamic.partition.mode", "nonstrict") \
        .enableHiveSupport() \
        .getOrCreate()

    db_name = args.db
    table_name = args.table

    original_table_sql = quoted_table_sql(db_name, table_name)
    original_table = plain_table_name(db_name, table_name)

    backup_table_name = build_backup_table_name(table_name)
    backup_table_sql = quoted_table_sql(db_name, backup_table_name)
    backup_table = plain_table_name(db_name, backup_table_name)

    log("Starting one-time migration for {0}".format(original_table_sql))

    source_df = spark.table(original_table)
    source_count = source_df.count()
    source_schema = source_df.schema
    log("Source count: {0}".format(source_count))

    original_location = get_table_location(spark, original_table_sql)
    # Derive parent path so backup sits as a sibling folder: <parent>/<table_name>_temp_<YYYYMMDD>
    parent_location = original_location.rstrip("/").rsplit("/", 1)[0]
    backup_location = "{0}/{1}".format(parent_location, backup_table_name)
    source_partitions = get_partition_columns(spark, db_name, table_name)

    log("Creating backup temp table {0}".format(backup_table_sql))
    spark.sql("DROP TABLE IF EXISTS {0}".format(backup_table_sql))
    cleanup_hdfs_path(spark, backup_location)
    write_table(source_df, backup_table, backup_location, source_partitions, "overwrite")

    backup_df = spark.table(backup_table)
    backup_count = backup_df.count()
    backup_schema = backup_df.schema

    validate_counts(source_count, backup_count, "Backup")
    schema_ok, source_schema_pairs, backup_schema_pairs = compare_schema(source_schema, backup_schema)
    if not schema_ok:
        raise Exception(
            "Backup schema validation failed. source={0}, backup={1}".format(source_schema_pairs, backup_schema_pairs)
        )
    log("Backup validation passed (count + schema)")

    new_ddl = read_and_prepare_ddl(spark, args.ddl_file, db_name, table_name)

    log("Dropping original target table {0}".format(original_table_sql))
    spark.sql("DROP TABLE {0}".format(original_table_sql))
    cleanup_hdfs_path(spark, original_location)

    log("Creating target table using provided DDL")
    spark.sql(new_ddl)

    target_empty_df = spark.table(original_table)
    target_schema = target_empty_df.schema
    target_partitions = get_partition_columns(spark, db_name, table_name)

    reload_df = align_to_target_schema(backup_df, target_empty_df)
    log("Reloading historical data into recreated target table")
    insert_overwrite_hive_table(spark, reload_df, db_name, table_name, target_partitions)

    spark.sql("MSCK REPAIR TABLE {0}".format(original_table_sql))
    spark.catalog.refreshTable(original_table)

    final_df = spark.table(original_table)
    final_count = final_df.count()
    validate_counts(backup_count, final_count, "Final")

    final_schema = final_df.schema
    final_schema_ok, target_schema_pairs, final_schema_pairs = compare_schema(target_schema, final_schema)
    if not final_schema_ok:
        raise Exception(
            "Final schema validation failed. target={0}, final={1}".format(target_schema_pairs, final_schema_pairs)
        )

    log("Final validation passed (count + schema)")
    log("Migration completed successfully for {0}".format(original_table_sql))

    if args.drop_backup:
        log("Dropping backup temp table and deleting backup location")
        spark.sql("DROP TABLE IF EXISTS {0}".format(backup_table_sql))
        cleanup_hdfs_path(spark, backup_location)

    spark.stop()


if __name__ == "__main__":
    main()

