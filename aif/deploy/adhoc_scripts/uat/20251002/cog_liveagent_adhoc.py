import json
import os
import argparse
from pyspark.sql.functions import lit, col, date_format, to_timestamp, current_timestamp
from pyspark.sql.types import StringType, TimestampType, IntegerType, BooleanType, LongType
from pyspark.sql import SparkSession

if __name__ == '__main__':

    # Initialize Spark Session
    spark = SparkSession.builder \
        .appName("Hub Column Addition") \
        .enableHiveSupport() \
        .getOrCreate()

    parser = argparse.ArgumentParser(description='Process tables based on schema dictionary')
    parser.add_argument('--schema_path', type=str, required=True, help='Path to the schema dictionary file')
    parser.add_argument('--db', type=str, required=True, help='Database name to process tables in')
    parser.add_argument('--path', type=str, required=True, help='Path to save the modified tables')

    args = parser.parse_args()
    print(args)
    print(args.schema_path)

    with open(args.schema_path, 'r') as file:
        content = file.read()
        print("File Content:", content)
        schema_dict = json.loads(content)

        db = args.db
        path = args.path

        for table_name in schema_dict.keys():
            print(f"Processing table: {table_name}")
            original_data_tableDF = spark.table(f"{db}.{table_name}")
            print(original_data_tableDF)
            Original_Tbl_count = original_data_tableDF.count()
            print(f"Count of records in {db}.{table_name}: {Original_Tbl_count}")
            original_table_path = f"{path}/{table_name}"
            print(original_table_path)
            original_tbl_name = f"{db}.{table_name}"
            print(original_tbl_name)
            original_bkup_wop_tbl_name = f"{db}.{table_name}_wop_bkup"
            print(original_bkup_wop_tbl_name)
            original_bkup_wop_table_path = f"{path}/{original_bkup_wop_tbl_name}"
            print(original_bkup_wop_table_path)
            original_bkup_tmp = f"{db}.{table_name}_bkup"
            print(original_bkup_tmp)
            temp_folder = "/tmp/cognigy/"
            # Use schema for DDL generation
            original_table_columns = original_data_tableDF.schema
            print(original_table_columns)
            original_table_columns_ddl = ", ".join([f"{field.name} {field.dataType.simpleString().upper()}" for field in original_table_columns])
            create_bkup_wop_stmt = f"""
                CREATE TABLE {original_bkup_wop_tbl_name} (
                    {original_table_columns_ddl}
                )
                USING PARQUET
                LOCATION '{original_bkup_wop_table_path}'
            """
            print("backup table created")
            spark.sql(f"DROP TABLE IF EXISTS {original_bkup_wop_tbl_name}")
            print(original_bkup_wop_tbl_name)
            os.system("hadoop fs -rm -r " + original_bkup_wop_table_path + "/*")
            spark.sql(create_bkup_wop_stmt)
            os.system("hadoop fs -cp " + original_table_path + "/* " + original_bkup_wop_table_path + "/")
            spark.catalog.refreshTable(original_bkup_wop_tbl_name)
    

            target_table_name = f"{db}.{table_name}_partitioned"
            print(target_table_name)
            target_table_path = f"{path}/{target_table_name}"
            print(target_table_path)

            if table_name in schema_dict:
                partition_cols = schema_dict[table_name].get("partition_columns", None)
                if partition_cols:
                    partition_cols_list = [col.strip() for col in partition_cols.split(",") if col.strip()]
                else:
                    partition_cols_list = []
                partition_source_col = schema_dict[table_name].get("partition_source_column", None)
                timestamp_format = schema_dict[table_name].get("timestamp_format", "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
                partitioned = bool(partition_cols_list)
                Target_tblDF = original_data_tableDF
                for part_col in partition_cols_list:
                    if part_col not in Target_tblDF.columns:
                        if partition_source_col and partition_source_col in Target_tblDF.columns:
                            Target_tblDF = Target_tblDF.withColumn(
                                part_col,
                                date_format(to_timestamp(partition_source_col, timestamp_format), "yyyy-MM")
                            )
                        else:
                            Target_tblDF = Target_tblDF.withColumn(part_col, date_format(current_timestamp(), "yyyy-MM"))
                print(Target_tblDF.show(5))
                columns = Target_tblDF.columns
                print(columns)
                print(partition_cols)
                columns_ddl = ", ".join([f"{col} TIMESTAMP" if col == "load_dt" else f"{col} STRING" for col in columns])
                print(columns_ddl)
                spark.sql(f"DROP TABLE IF EXISTS {target_table_name}")
                os.system("hadoop fs -rm -r " + target_table_path + "/*")
                create_stmt = f"""
                    CREATE TABLE {target_table_name} (
                        {columns_ddl}
                    )
                    USING PARQUET
                    LOCATION '{target_table_path}'
                    PARTITIONED BY ({partition_cols})
                """
                spark.sql(create_stmt)
                print("table created")
                Target_tblDF.write \
                    .format("parquet") \
                    .partitionBy(*partition_cols_list) \
                    .mode("append") \
                    .option("path", target_table_path) \
                    .saveAsTable(target_table_name)
                spark.catalog.refreshTable(target_table_name)

                Reading_target_Partitioned_TblDF = spark.table(f"{target_table_name}")
                Reading_target_Partitioned_Tbl_count = Reading_target_Partitioned_TblDF.count()
                print(f"Count of records in {target_table_name}: {Reading_target_Partitioned_Tbl_count}")
                columns = Reading_target_Partitioned_TblDF.columns
                for part_col in partition_cols_list:
                    if part_col not in columns:
                        Reading_target_Partitioned_TblDF = Reading_target_Partitioned_TblDF.withColumn(part_col, lit(None).cast(StringType()))
                columns = Reading_target_Partitioned_TblDF.columns
                print(columns)
                columns_ddl = ", ".join([f"{col} TIMESTAMP" if col == "load_dt" else f"{col} STRING" for col in columns])
                print(columns_ddl)

                if Reading_target_Partitioned_Tbl_count == Original_Tbl_count:
                    print(f"Record count matches for {target_table_name}")
                    spark.sql(f"DROP TABLE IF EXISTS {db}.{table_name}")
                    os.system("hadoop fs -rm -r " + original_table_path + "/*")
                    #os.system("hadoop fs -mv " + original_table_path + "/* " + temp_folder)

                    create_stmt = f"""
                        CREATE TABLE {original_tbl_name} (
                            {columns_ddl}
                        )
                        USING PARQUET
                        LOCATION '{original_table_path}'
                        PARTITIONED BY ({partition_cols})
                    """
                    spark.sql(create_stmt)
                    print("original Table created")
                    spark.sql(f"MSCK REPAIR TABLE {original_tbl_name}")
                    spark.catalog.refreshTable(original_tbl_name)
                    Reading_target_Partitioned_TblDF.write \
                        .format("parquet") \
                        .partitionBy(*partition_cols_list) \
                        .mode("append") \
                        .option("path", original_table_path) \
                        .saveAsTable(original_tbl_name)
                    spark.catalog.refreshTable(original_tbl_name)
                    spark.sql(f"MSCK REPAIR TABLE {original_tbl_name}")
                    print("Original Table Refreshed")
                else:
                    print(f"Record count does not match for {target_table_name}")