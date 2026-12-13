# !/bin/python
import traceback
from abc import ABC, abstractmethod
from pyspark import RDD
from src.aifv2.save_implementation import SaveImplementation
from src.utils.df_utils import get_table_location, create_table, save_hive, log_info, log_error


class ApiIngestion(ABC, SaveImplementation):
    def __init__(self, spark, properties, column_obj, input_feed, hadoop_conf):
        """
        Initialize the API ingestion component.

        Args:
            spark: SparkSession object
            properties: Configuration properties dictionary
            column_obj: Column definitions for the data
            input_feed: Feed configuration parameters
            hadoop_conf: Hadoop configuration object
        """
        super().__init__(spark, properties, column_obj, input_feed, hadoop_conf)

    @abstractmethod
    def process_data(self):
        """
        Abstract method to process data from the API source.

        Returns:
            tuple: (status_code, content_bundle) where status_code indicates success/failure
                  and content_bundle contains the retrieved data
        """
        process_type = self.input_feed['process_type']
        status_code, content_bundle = self.get_process(process_type)
        return status_code, content_bundle

    @abstractmethod
    def save_data(self, content_bundle, hive_db_name, hive_table_name, write_mode):
        """
        Save data to Hive tables based on the content bundle type.

        Args:
            content_bundle: The data to be saved (RDD, list, or other format)
            hive_db_name: Target Hive database name
            hive_table_name: Target Hive table name
            write_mode: Write mode (append, overwrite, etc.)
        """
        try:
            abfs_path = get_table_location(hive_db_name, hive_table_name, self.properties)
            if isinstance(content_bundle, RDD):
                self.rdd_to_hive(content_bundle, abfs_path)
                df = self.spark.read.parquet(abfs_path)
                create_table(self.spark, self.input_feed, abfs_path, df)
            elif isinstance(content_bundle, list):
                df = self.list_to_hive(content_bundle, abfs_path)
                create_table(self.spark, self.input_feed, abfs_path, df)
            else:
                df = None
                for ind_content in content_bundle:
                    filename, content_type, content = ind_content
                    new_df = self.get_content_type(content_type, content)
                    if df is not None:
                        df = df.unionByName(new_df)
                    else:
                        df = new_df
            if df is not None:
                #self.save_hive(df, hive_db_name, hive_table_name, abfs_path, mode=write_mode)
                save_hive(self.spark, df, hive_db_name, hive_table_name, abfs_path=abfs_path, mode=write_mode,
                          input_feed=self.input_feed)

                log_info(f"Successfully saved data to {hive_db_name}.{hive_table_name}")
                return 0
            else:
                log_error(f"No data to save for {hive_db_name}.{hive_table_name}")
                return 0
        except Exception as e:
            log_error(f"Error saving data to {hive_db_name}.{hive_table_name}: {str(e)}")
            traceback.print_exc()
            # Do not swallow: returning normally here let StageLak.__call__ return 0 for a run that read and wrote nothing.
            raise

    def refresh_table(self, hive_db_name, hive_table_name):
        """
        Refreshes the Hive table metadata in the Spark catalog.

        This is important after table modifications to ensure Spark uses the latest metadata
        and can see recent changes (like new partitions or schema updates).

        Args:
            hive_db_name: The Hive database name
            hive_table_name: The Hive table name
        """
        try:
            self.spark.catalog.refreshTable(hive_db_name + "." + hive_table_name)
            log_info(f"Table successfully refreshed {hive_db_name}.{hive_table_name}")
        except Exception as e:
            log_error(f"Error refreshing table {hive_db_name}.{hive_table_name}: {str(e)}")
            # Safe to propagate: save_hive's `finally` already refreshed this table, so a failure here is a real catalog problem.
            raise
        try:
            self.spark.sql(f"MSCK REPAIR TABLE {hive_db_name}.{hive_table_name}")
            log_info(f"MSCK REPAIR TABLE executed successfully for {hive_db_name}.{hive_table_name}")
        except Exception as e:
            log_info(f"Table {hive_db_name}.{hive_table_name} is not partitioned, skipping MSCK REPAIR TABLE: {str(e)}")

    def aif_meta_updates(self):
        pass
