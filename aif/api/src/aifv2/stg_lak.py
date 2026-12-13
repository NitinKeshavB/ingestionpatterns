# !/bin/python
import sys
import traceback
from pyspark.sql.functions import current_date, current_timestamp, date_format, col, lit, max as spark_max, to_timestamp
from src.aifv2.api_ingestion import ApiIngestion
from src.utils.df_utils import (get_table_location, drop_table, cast_cols,
                                default_columns, log_info, log_error, save_hive)
from pyspark.sql.utils import AnalysisException


class StageLak(ApiIngestion):
    """
    Ingests and saves data into a Lake table using API-defined logic.
    """
    def __call__(self):
        hive_db_name = self.input_feed['lake_db']
        hive_table_name = self.input_feed['lake_table']
        log_info(f"Starting StageLak job for table: {hive_db_name}.{hive_table_name}")
        try:
            df = self.process_data()
            if df is None:
                log_info(f"No data retrieved from staging for table {hive_db_name}.{hive_table_name}")
                return 0
            ret = self.save_data(hive_db_name, hive_table_name, df)
            if ret == 1:
                return 1
            self.refresh_table(hive_db_name, hive_table_name)
            return 0
        except Exception as e:
            log_error(f"Error in StageLak.__call__: for table {hive_db_name}.{hive_table_name} {str(e)}")
            log_error(traceback.format_exc())
            return 1

    def process_data(self):
        """
        Processes and returns a DataFrame from Hive source.
        """
        try:
            df = self.get_process('hive_from_hive')
        except Exception as e:
            log_error(f"Error in process_data: {str(e)}")
            raise
        if df is None:
            # Guard against a handler in ProcessImplementation._method_map returning None without raising; otherwise save_data fails on None and the error is swallowed, returning 0.
            raise RuntimeError(
                f"process_data: get_process('hive_from_hive') returned no DataFrame for "
                f"{self.input_feed['target_db']}.{self.input_feed['target_table']}")
        return df

    def save_data(self, hive_db, hive_table, df):
        """
        Saves the DataFrame to the specified Hive table, handling full or incremental load.
        For incremental: filters staging data using max(lake_max_column) from lake table
        to only load records that changed since the last run.
        """
        try:
            log_info(f"Starting save_data for {hive_db}.{hive_table}")
            abfs_path = get_table_location(hive_db, hive_table, self.properties)

            if self.column_obj.get('default_columns', None):
                df = default_columns(df, self.column_obj['default_columns'])
                log_info("Default columns applied.")

            load_dt_value = self.properties.get('load_dt')
            df = cast_cols(df, df.columns, 'string')

            if load_dt_value:
                df = df.withColumn("load_dt", to_timestamp(lit(load_dt_value), "yyyy-MM-dd HH:mm:ss"))
            else:
                df = df.withColumn("load_dt", current_timestamp())

            df = df.withColumn("src_ts", date_format("load_dt", "yyyy-MM"))

            if self.input_feed['load_type'].lower() == 'full':
                drop_table(hive_db, hive_table, self.spark, self.properties, True)
                self.input_feed['write_mode'] = "overwrite_partition"
            elif self.input_feed['load_type'].lower() == 'incremental':
                self.input_feed['write_mode'] = "append_partition"

            # Determine columns to use for writing
            hive_lake_table_df = None
            table_exists = False
            try:
                hive_lake_table_df = self.spark.table(f"{hive_db}.{hive_table}")
                hive_columns = [field.name for field in hive_lake_table_df.schema]
                table_exists = True
            except AnalysisException:
                pass

            if not table_exists:
                # Handle sel_fields as a string or list
                sel_fields = self.column_obj['sel_fields']
                if isinstance(sel_fields, str):
                    sel_fields = [c.strip() for c in sel_fields.split(',')]
                else:
                    sel_fields = list(sel_fields)
                hive_columns = sel_fields

            # Ensure 'load_dt' and 'src_ts' are present
            hive_columns = hive_columns + [c for c in ['load_dt', 'src_ts'] if c not in hive_columns]
            df = df.select(*hive_columns)

            # --- Incremental filter: only load records newer than max in lake ---
            # Uses 'lake_max_column' from input_feed CSV (e.g., 'updatedtime', 'modified_date')
            lake_max_column = self.input_feed.get('lake_max_column', '').strip()
            if self.input_feed['load_type'].lower() == 'incremental' and table_exists and lake_max_column:
                try:
                    max_row = hive_lake_table_df.select(spark_max(col(lake_max_column))).first()
                    max_value = max_row[0] if max_row else None

                    if max_value is not None:
                        df = df.filter(col(lake_max_column) > lit(max_value))
                    else:
                        log_info(f"Lake table is empty (max({lake_max_column}) is NULL). "
                                 f"Loading all staging records.")
                except Exception as e:
                    log_error(f"Error applying incremental filter on '{lake_max_column}': {e}. "
                              f"Proceeding without filter.")

            target_cols = ','.join(hive_columns)

            log_info(f"Target columns: {target_cols}")
            log_info(f"Writing DataFrame to Hive: {hive_db}.{hive_table} in {self.input_feed['write_mode']} mode")

            save_hive(self.spark, df, hive_db, hive_table, abfs_path, target=target_cols, mode=self.input_feed['write_mode'],
                           partition_column='src_ts', input_feed=self.input_feed)
            return 0
        except Exception as e:
            log_error(f"Error in save_data: {str(e)}")
            # Do not swallow: last link in the chain described in process_data above.
            raise
