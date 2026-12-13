#!/bin/python
import logging
import os
import traceback

from pyspark.sql.functions import col

from src.utils.df_utils import date_columns

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class StreamWriter:
    def __init__(self, spark, props, schema_dic):
        self.spark = spark
        self.props = props
        self.schema_dic = schema_dic

    def create_table(self, database_name, table_name, columns, location, partition):

        columns = columns.split(',')
        columns.append(partition)
        columns = [f"{column} string" for column in columns]
        logger.info(f"schema for {database_name}.{table_name}:\n {columns}")
        logger.info(f"schema for {database_name}.{table_name}:\n {location}")
        ddl = (
            f"CREATE TABLE IF NOT EXISTS {database_name}.{table_name} ({', '.join(columns)}) \n"
            f"                USING parquet LOCATION '{location}'\n"
            f"                PARTITIONED BY ({partition})"
        )
        try:
            logger.info(ddl + "-" * 100)
            self.spark.sql(ddl)
            self.spark.catalog.refreshTable(f"{database_name}.{table_name}")
            logger.info(f"Table {database_name}.{table_name} created or exists")
        except Exception as e:
            logger.error(f"Unable to create table {database_name}.{table_name} {e}")
            traceback.print_exc()
            raise

    def schema_validation(self, df, schema_dic, table, partition):
        try:
            primary_cols = (schema_dic[table]['sel_fields']).split(',')
            columns = [col('record.' + column.strip()) for column in primary_cols]
            df = df.select(*columns)
            logger.info(f"{df.columns} are the columns from the current dataframe for the table "
                        f"{schema_dic[table]['table_name']}")
            df = date_columns(df, partition, primary_cols)
            df = df.fillna('NULL')
            return df
        except Exception as e:
            logger.error(f"Schema validation failed: {e}")
            traceback.print_exc()
            raise

    def write_stream(self, df):
        stream_write = None
        try:
            stream_write = df.writeStream\
                            .foreachBatch(self.apply_pivot)\
                            .option("checkpointLocation",
                                    f"{self.props['write_path']}/{self.props['target_db']}/checkpoints")\
                            .outputMode('append')\
                            .start()
            logger.info("Stream write data write started")
            stream_write.awaitTermination()
        except Exception as e:
            traceback.print_exc()
            logger.error(f"Failed to stream the topic {e}")
            raise
        finally:
            if stream_write is not None:
                stream_write.stop()

    def apply_pivot(self, batch_df, batch_id):
        try:
            logger.info(f"Batch_ID: {batch_id}")
            logger.info(f"active listners {self.spark.streams.active}")
            self.save_hive(batch_df)

        except Exception as e:
            traceback.print_exc()
            logger.error(f"An error occurred while saving the DataFrame: {e}")
            raise

    def save_hive(self, df):
        try:
            logger.info(f"props : {self.props}")
            input_tables = self.props['source_tables'].split(',')
            target_db = self.props['target_db']
            location = self.props['write_path']
            logger.info(f'schema_dic : {self.schema_dic}')
            for table in input_tables:
                tgt_table = self.schema_dic[table]['table_name']
                columns = self.schema_dic[table]['sel_fields']
                mode = self.schema_dic[table]['mode']
                partition = self.schema_dic[table]['partitions']
                tbl_path = os.path.join(location, target_db, tgt_table)
                self.create_table(target_db, tgt_table, columns, tbl_path, partition)
                logger.info(f"table : {table}")
                table_df = df.filter(col('table_name') == table)
                table_df = self.schema_validation(table_df, self.schema_dic, table, partition)
                table_df.write.mode(mode).partitionBy(partition).format(self.props['format']).\
                    option('path', tbl_path).saveAsTable(f'{target_db}.{tgt_table}')
        except Exception as e:
            traceback.print_exc()
            logger.error(f"failure to write tables {e}")
            raise
