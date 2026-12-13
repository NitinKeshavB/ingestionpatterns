# !/bin/python
import traceback
import pyspark
from pyspark.sql.functions import col
from src.aifv2.process_implementation import ProcessImplementation
from src.utils.df_utils import (drop_table, create_table, schema_definition, get_nested, union_missing_columns,
                                abfs_write, log_info, log_error, table_overwrite)


_method_map = {}

def save_register(content_type):
    """
    Decorator factory that registers a function into _method_map
    under the given content_type key.

    Usage:
        @save_register("json")
        def save_json(data): ...
    """
    def decorator(func):
        _method_map[content_type] = func
        return func
    return decorator


class SaveImplementation(ProcessImplementation):
    """
    Implementation class for handling save/load operations in various formats.
    Uses decorator-based dispatch to handle different content types like JSON.
    """
    def __init__(self, spark, properties, column_obj, input_feed, hadoop_conf):
        """
        Initializes SaveImplementation with Spark context and configuration.

        :param spark: SparkSession object
        :param properties: Dictionary of global properties
        :param column_obj: Configuration for current processing column
        :param input_feed: Metadata for current input dataset
        :param hadoop_conf: Hadoop configuration if needed
        """
        super().__init__(spark, properties, column_obj, input_feed, hadoop_conf)

    def get_content_type(self, content_type, text, *args, **kwargs):
        """
        Dispatches processing to the registered method for the given content type.

        :param content_type: MIME type string like 'application/json'
        :param text: Content to be processed
        :return: DataFrame or other result from handler method
        """
        if content_type not in _method_map:
            raise ValueError(f"Unsupported content type: {content_type}")
        method = _method_map[content_type].__get__(self, self.__class__)
        return method(text, *args, **kwargs)

    @staticmethod
    def filepath_creation(abfs_path, file_name):
        """
        Utility to join ABFS path and file name.

        :param abfs_path: Azure Blob path prefix
        :param file_name: File name to append
        :return: Combined file path string
        """
        abfs_file = '/'.join((abfs_path, file_name))
        return abfs_file

    @save_register('application/json')
    def json_to_df(self, text):
        """
        Parses JSON content into a Spark DataFrame using a defined schema.
        Supports nested extraction via json_schema and delta-based filtering.

        :param text: JSON content string or list of JSON objects
        :return: Spark DataFrame
        :raises: ValueError if resulting DataFrame is empty
        """
        schema = schema_definition(self.column_obj)
        flattened_files = []
        json_schema = self.column_obj.get('json_schema', None)
        page_data = text if json_schema is None else get_nested(text, json_schema)
        flattened_files.extend(page_data)
        rdd = self.spark.sparkContext.parallelize(flattened_files)
        try:
            df = self.spark.read.option("multiline", "true").json(rdd, schema)
        except Exception as e:
            log_info(f"The provided json is of NDJSON type {e}")
            df = self.spark.read.option("multiline", "false").json(rdd, schema)
            log_error(traceback.format_exc())

        if self.column_obj.get('delta_capture', None):
            lower_bound, upper_bound = self.delta_capture()
            df = df.filter((col(self.input_feed['lake_max_column']) > lower_bound) &
                           (col(self.input_feed['lake_max_column']) <= upper_bound))
            df.show(truncate=False)
        if df.rdd.isEmpty():
            raise ValueError("Empty DataFrame with multiline=true")
        return df

    @save_register('application/octet-stream')
    def parquet_to_df(self, text, abfs_path, file_name):
        """
        Handles binary (octet-stream) content by writing it as a Parquet file
        to the specified ABFS (Azure Blob File System) path.

        This method is registered for 'application/octet-stream' content type.

        :param text: The content or data to be written (usually a DataFrame)
        :param abfs_path: Destination directory path in ABFS
        :param file_name: File name to write the content as
        :return: Result of the write operation (e.g., path or success flag)
        """
        abfs_file = SaveImplementation.filepath_creation(abfs_path, file_name)
        result_set = abfs_write(self.spark, text, abfs_file, self.hadoop_conf)

        return result_set

    def rdd_to_hive(self, api_results_rdd, abfs_path):
        """
        Processes RDD of API results by writing parquet files directly to ABFS from worker nodes.
        Designed for high-volume sources (up to ~4000 small parquet files/day).

        Memory control strategy:
        - NO persist/repartition — requests.Response objects are not serializable.
        - The RDD already has max_concurrent_requests partitions (from url_from_hive).
        - Each partition task: makes API calls → validates → writes to ABFS (single pass).
        - Only 1 file in memory at a time per task (iterator-based).
        - Spark scheduler limits concurrent tasks to available executor cores.

        :param api_results_rdd: RDD containing requests.Response objects from API calls.
        :param abfs_path: Azure Blob File System path to write parquet files.
        """
        drop_table(self.input_feed['target_db'], self.input_feed['target_table'], self.spark, self.properties, True)
        data_format = self.input_feed['data_format']

        # Determine file extension based on data_format (mirrors fetch_implementation.py decorators)
        extension_map = {
            'parquet': '.snappy.parquet',
            'text': '.csv',
            'json': '.json'
        }
        file_extension = extension_map.get(data_format, '.dat')

        num_partitions = api_results_rdd.getNumPartitions()
        log_info(f"rdd_to_hive: {num_partitions} partitions. Writing from executors (single pass, no persist).")

        # Broadcast immutable values needed by workers
        abfs_path_bc = self.spark.sparkContext.broadcast(abfs_path)
        file_extension_bc = self.spark.sparkContext.broadcast(file_extension)

        # Parquet magic number: every valid parquet file starts and ends with b'PAR1'
        PARQUET_MAGIC = b'PAR1'

        def _write_partition(partition_idx, iterator):
            """
            Worker-side: processes API responses and writes directly to ABFS.
            No temp files. Uses a thread pool to pipeline hdfs writes so the
            next API call starts while the current file is being uploaded.

            Without threading (sequential):
              API₁(0.5s) → put₁(4s) → API₂(0.5s) → put₂(4s) → ...
              800 files × 4.5s = 3600s per partition

            With 8 write threads (pipelined):
              API calls: 800 × 0.5s = 400s (sequential, from upstream map)
              Writes:    800 / 8 threads × 4s = 400s (concurrent, overlapping with API)
              Total ≈ max(400s, 400s) = ~400s per partition ≈ 7 min
            """
            import os
            import re as re_module
            import subprocess
            from concurrent.futures import ThreadPoolExecutor, as_completed
            from datetime import datetime as dt_module

            target_base = abfs_path_bc.value
            ext = file_extension_bc.value
            worker_pid = os.getpid()
            files_written = 0

            # Number of concurrent hdfs dfs -put subprocesses per partition.
            # 8 threads × 5 partitions = 40 concurrent writes across the cluster.
            max_write_threads = 8

            def _hdfs_put(content_bytes, filename, target_path):
                """Write a single file to ABFS via hdfs CLI. Runs in a thread."""
                proc = subprocess.Popen(
                    ['hdfs', 'dfs', '-put', '-f', '-', target_path],
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    close_fds=True
                )
                _, stderr_bytes = proc.communicate(input=content_bytes)
                if proc.returncode != 0:
                    error_msg = stderr_bytes.decode('utf-8', errors='replace')
                    raise IOError(
                        f"Unable to write file {filename} to {target_base}: {error_msg}"
                    )
                return filename

            with ThreadPoolExecutor(max_workers=max_write_threads) as pool:
                futures = []

                for item_idx, response in enumerate(iterator):
                    if response is None:
                        continue

                    # --- Validate HTTP status ---
                    if response.status_code not in (200, 201):
                        url_requested = getattr(response, 'url', 'unknown')
                        body_preview = response.content[:200].decode('utf-8', errors='replace')
                        raise IOError(
                            f"API returned HTTP {response.status_code} for URL {url_requested}. "
                            f"Response body: {body_preview}"
                        )

                    content = response.content

                    # --- Validate parquet magic bytes ---
                    if ext == '.snappy.parquet':
                        if len(content) < 8 or content[:4] != PARQUET_MAGIC or content[-4:] != PARQUET_MAGIC:
                            url_requested = getattr(response, 'url', 'unknown')
                            body_preview = content[:200].decode('utf-8', errors='replace')
                            raise IOError(
                                f"API returned HTTP {response.status_code} for URL {url_requested} "
                                f"but content is not valid Parquet "
                                f"(size={len(content)} bytes, tail={list(content[-4:])}). "
                                f"Preview: {body_preview}"
                            )

                    # --- Extract filename from Content-Disposition header ---
                    content_disp_header = response.headers.get('Content-Disposition', None)
                    now = dt_module.now()
                    fallback_name = (f"{now.strftime('%Y%m%d%H%M%S')}"
                                     f"_{worker_pid}_{partition_idx}_{item_idx}{ext}")

                    if content_disp_header:
                        pattern = rf'filename=["\']?([^"\']+{re_module.escape(ext)})'
                        match = re_module.search(pattern, content_disp_header, re_module.IGNORECASE)
                        filename = match.group(1) if match else fallback_name
                    else:
                        filename = fallback_name

                    target_file = f"{target_base}/{filename}"

                    # Submit write to thread pool — returns immediately so next API call can start.
                    # content bytes are passed by reference (no copy), thread owns the reference.
                    future = pool.submit(_hdfs_put, content, filename, target_file)
                    futures.append(future)

                    # Release response reference (content bytes still held by the future/thread)
                    del response

                    # Check for any completed writes that failed (fail fast)
                    done = [f for f in futures if f.done()]
                    for f in done:
                        if f.exception() is not None:
                            raise f.exception()
                        futures.remove(f)
                        files_written += 1

                # Wait for all remaining writes to complete
                for future in as_completed(futures):
                    exc = future.exception()
                    if exc is not None:
                        raise exc
                    files_written += 1

            return iter([files_written])

        try:
            # Single pass: API call → validate → write to ABFS (per partition, no shuffle).
            # No persist/repartition needed — Response objects stay in the same task that created them.
            # Using collect() instead of reduce() — only N integers (N = num_partitions, typically 5).
            # This avoids the reduce shuffle stage that can fail with "Connection reset by peer".
            results_rdd = api_results_rdd.mapPartitionsWithIndex(_write_partition)
            partition_counts = results_rdd.collect()
            total_written = sum(partition_counts)
            log_info(f"rdd_to_hive complete: {total_written} files written to {abfs_path}")

        except Exception as e:
            log_error(traceback.format_exc())
            log_error(f"Unable to write to hive for table "
                      f"{self.input_feed['target_db']}.{self.input_feed['target_table']} {e}")
            raise
        finally:
            abfs_path_bc.unpersist()
            file_extension_bc.unpersist()


    def list_to_hive(self, api_results_list, abfs_path):
        """
        Processes a list of API results by writing each content as a parquet file to ABFS,
        then unions all DataFrames into a single final DataFrame.

        Steps:
        1. Drops the target Hive table before processing (with overwrite=True).
        2. Iterates over each status and content bundle from the API results list.
        3. If status is 200 (success), writes content to parquet via parquet_to_df.
        4. Unions all DataFrames, adding missing columns as needed.
        5. Returns the combined DataFrame.

        :param api_results_list: List of tuples (status_code, content_bundle)
        :param abfs_path: Path in ABFS to write parquet files.
        :return: Spark DataFrame combining all written parquet data.
        """
        try:
            drop_table(self.input_feed['target_db'], self.input_feed['target_table'],
                       self.spark, self.properties, True)
            final_df = None
            for status, content_bundle in api_results_list:
                filename, content_type, content = content_bundle
                if status == 200:
                    combine_df = self.parquet_to_df(content, abfs_path, filename)
                    if final_df is None:
                        final_df = combine_df
                    else:
                        final_df = union_missing_columns(final_df, combine_df)
            return final_df
        except Exception as e:
            log_error(f"Error while writing list to hive: {e}")
            log_error(traceback.format_exc())
            raise
