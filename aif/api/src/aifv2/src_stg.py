# !/bin/python
import sys
import traceback
from src.aifv2.api_ingestion import ApiIngestion
from src.utils.df_utils import get_table_location, drop_table, log_info, log_error



class SrcStage(ApiIngestion):
    """
    Stage class for handling API data ingestion into a Hive table.
    """
    def __call__(self):
        hive_db_name = self.input_feed['target_db']
        hive_table_name = self.input_feed['target_table']
        log_info(f"Starting data ingestion for table: {hive_db_name}.{hive_table_name}")
        try:
            status_code, content_bundle = self.process_data()
            if status_code not in (200, 201):
                log_error(f"Data retrieval failed with status code {status_code} for table {hive_db_name}.{hive_table_name}")
                return 1
            ret = self.save_data(content_bundle, hive_db_name, hive_table_name)
            if ret == 1:
                return 1
            log_info(f"Data saved to {hive_db_name}.{hive_table_name}")
            self.refresh_table(hive_db_name, hive_table_name)
            log_info(f"Table {hive_db_name}.{hive_table_name} metadata refreshed")
            return 0
        except Exception as e:
            log_error(f"Error in SrcStage.__call__: for table {hive_db_name}.{hive_table_name} {str(e)}")
            log_error(traceback.format_exc())
            return 1

    def process_data(self):
        """
        Processes API data by calling the superclass implementation.
        Adds error handling and logs relevant information.
        """
        try:
            log_info(f"Processing data for table: {self.input_feed['target_table']}")
            return super().process_data()
        except Exception as e:
            # log `e` so the real cause is named
            log_error(f"Error processing data for table {self.input_feed['target_table']}: {str(e)}")
            # Do not swallow: returning None made __call__'s tuple unpack fail with the wrong cause; re-raising keeps exit code 1 and shows the fetch error (AP-F6).
            raise

    def save_data(self, content_bundle, hive_db_name, hive_table_name):
        """
        Drops the existing Hive table (if exists) and saves new data to it.

        Args:
            content_bundle: Data to be written.
            hive_db_name (str): Name of the Hive database.
            hive_table_name (str): Name of the Hive table.

        Raises:
            SystemExit: If saving fails.
        """
        try:
            log_info(f"Dropping Hive table {hive_db_name}.{hive_table_name} if it exists.")
            drop_table(hive_db_name, hive_table_name, self.spark, self.properties, True)
            log_info(f"Saving data to {hive_db_name}.{hive_table_name} using mode: {self.input_feed['write_mode']}")
            return super().save_data(content_bundle, hive_db_name, hive_table_name, self.input_feed['write_mode'])
        except Exception as e:
            log_error(f"Error saving data to {hive_db_name}.{hive_table_name}: {e}")
            # Do not swallow: __call__ ignores this return value, so a swallowed write failure would still log success and could exit 0 (AP-F5).
            raise
