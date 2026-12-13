# !/bin/python
import json
import traceback
from src.aifv2.fetch_implementation import FetchImplementation
from src.utils.df_utils import custom_to_iso8601, url_req, create_session, log_error, log_warn, log_info


_method_map = {}


def process_register(process_type):
    """
    Decorator to register a function for handling a specific process type.

    Parameters:
        process_type (str): A unique identifier representing the type of process (e.g., 'transform', 'load').

    Returns:
        function: A decorator that registers the function in the global _method_map dictionary.
    """
    def decorator(func):
        _method_map[process_type] = func
        return func
    return decorator


class ProcessImplementation(FetchImplementation):
    """
    Extends FetchImplementation to handle various processing workflows.
    Uses a registry to map process types to handler methods.
    """
    def __init__(self, spark, properties, column_obj, input_feed, hadoop_conf):
        """
        Initializes ProcessImplementation with Spark and configuration context.

        :param spark: SparkSession object
        :param properties: Dictionary of runtime or environment properties
        :param column_obj: Configuration related to the processing column or feed
        :param input_feed: Feed-specific metadata or transformation configs
        :param hadoop_conf: Hadoop configuration, if needed for I/O
        """
        super().__init__(spark, properties, column_obj, input_feed, hadoop_conf)

    def get_process(self, process_type, *args, **kwargs):
        """
        Route to the registered process handler based on process_type.

        Raises:
            ValueError if the process_type is not registered.
        """
        if process_type not in _method_map:
            raise ValueError(f"Unsupported process type: {process_type}")
        method = _method_map[process_type].__get__(self, self.__class__)
        return method(*args, **kwargs)

    @process_register('url_from_hive')
    def url_from_hive(self):
        """
        Fetch URLs from Hive within a delta capture window,
        prepare HTTP request parameters, trigger requests in parallel,
        and return status with an RDD of responses.
        """
        min_value, max_value = self.delta_capture()
        hive_query = self.column_obj['delta_capture']['hive_query']
        df = self.spark.sql(hive_query.format(min_value=min_value, max_value=max_value))
        url = self.fetch_from_config()
        payload = self.payload_creation()
        http_method = self.input_feed['http_method']
        request_delay = self.input_feed.get('request_delay', 0)
        max_concurrent = int(self.properties.get('max_concurrent_requests', 5))
        session = self.session

        def process_row(row):
            return url_req(session, http_method, url + row[0], payload, request_delay)
        req_rdd = df.repartition(max_concurrent).rdd.map(process_row)

        return 200, req_rdd

    @process_register('url_from_get')
    def url_from_get(self):
        """
        Fetch data using repeated GET requests, handling pagination until no further pages are available.
        Returns:
            Tuple: The last HTTP status code and a tuple of all accumulated content bundles.
        """
        url = self.fetch_from_config()
        payload = self.payload_creation()
        request_delay = self.input_feed.get('request_delay', 0)
        full_content = []

        while True:
            req = url_req(self.session, self.input_feed['http_method'], url, payload, request_delay)
            status_code, content_bundle = self.get_response(req, self.input_feed['data_format'])
            if status_code not in (200, 201):
                break
            full_content.append(content_bundle)
            has_next, url = self.url_pagination(status_code, content_bundle, self.properties['base_url'])
            if not has_next:
                break

        return status_code, tuple(full_content)

    @process_register('url_from_post')
    def url_from_post(self):
        """
        Send a POST request with a payload to a configured URL and process the response.
        Returns:
            Tuple: HTTP status code and the processed response content.
        """
        payload = self.payload_creation()
        url = self.fetch_from_config()
        req = url_req(self.input_feed['http_method'], url, payload, self.input_feed['request_delay'])
        status_code, content_bundle = self.get_response(req, self.input_feed['data_format'])
        return status_code, content_bundle

    @process_register('hive_from_hive')
    def hive_from_hive(self):
        """
        Reads a Hive table specified in the input feed and returns it as a Spark DataFrame.

        Returns:
            pyspark.sql.DataFrame: DataFrame containing data from the specified Hive table.

        Raises:
            Whatever spark.read.table raises if the table is missing or unreadable.
        """
        hive_db = self.input_feed['target_db']
        hive_table = self.input_feed['target_table']
        try:
            df = self.spark.read.table(f'{hive_db}.{hive_table}')
            return df
        except Exception as e:
            log_error(f"{hive_db}.{hive_table} does not exist {e}")
            # Re-raise: logging and returning None here was the origin of the chain that let StageLak.__call__ return 0 for a run that read and wrote nothing.
            raise

    def fetch_from_config(self):
        """
        Constructs the final URL using base and subset URLs, interpolating
        any placeholders with values from the config and delta capture.
        """
        try:
            base_url = self.properties['base_url']
            subset_url = self.input_feed['subset_url']
            string_interpolate = self.column_obj.get('string_interpolate', None)
            min_value, max_value = self.delta_capture()
            if string_interpolate:
                for key, value in json.loads(string_interpolate):
                    subset_url = subset_url.replace(f"{{{{{key}}}}}", value)
                subset_url = subset_url.format(min_value=min_value, max_value=max_value)
            return f"{base_url}{subset_url}"
        except KeyError as e:
            log_error(f"Missing expected key: {e}")
        except ValueError as e:
            log_error(f"Value error in string interpolation or formatting: {e}")
        except Exception as e:
            log_error(f"Unexpected error in fetch_from_config: {e}")

        return None

    def payload_creation(self):
        """
        Creates the payload by formatting a base query with the max value
        from delta capture, if a 'post_query' template is provided.
        """
        try:
            max_value = self.delta_capture()
            payload = self.column_obj.get('post_query', None)
            if payload:
                payload = payload.format(max_value=max_value)
            return payload
        except KeyError as e:
            log_error(f"Missing expected key: {e}")
        except ValueError as e:
            log_error(f"Error while formatting payload: {e}")
        except Exception as e:
            log_error(f"Unexpected error in payload_creation: {e}")

        return None

    def delta_capture(self):
        """
        Determines the lower and upper bound for incremental data capture
        using a configured max_query from the column object.
        """
        lower_bound = None
        upper_bound = None
        max_value = None
        if self.input_feed['load_type'] == 'incremental':
            delta_config = self.column_obj.get('delta_capture')
            if delta_config:
                max_filter = delta_config.get('max_query')
                if not max_filter:
                    log_info("Delta capture is configured but 'max_query' is missing. Defaulting to using active_dt for delta capture.")
                    max_value = None
                else:
                    try:
                        max_value_row = self.spark.sql(max_filter).first()
                        if max_value_row:
                            max_value = max_value_row[0]
                        else:
                            log_warn(f"No rows returned by max_query: {max_filter}")
                    except Exception as e:
                        log_error(f"query {max_filter} is not executable {e}")

                dt_format = self.input_feed.get('datetime_format')

                try:
                    lower_bound = custom_to_iso8601(self.properties['active_dt']) if max_value is None else (
                        custom_to_iso8601(max_value, datetime_format=dt_format))

                    upper_bound = custom_to_iso8601(self.properties['active_dt'],
                                                    self.properties['upper_bound']) if max_value is None else (
                        custom_to_iso8601(max_value, self.properties['upper_bound'], datetime_format=dt_format))
                except Exception as e:
                    log_error(f"Error parsing delta timestamps: {e}")

        return lower_bound, upper_bound

    def url_pagination(self, status_code, content_bundle, base_url):
        """
        Handles URL-based pagination logic.
        If a pagination parameter is configured and the status is successful,
        extracts the next page token from the last record in the content bundle.
        """
        try:
            if self.column_obj.get('pagination_param', None) and status_code in (200, 201):
                pagination_param = self.column_obj['pagination_param']
                next_page_token = content_bundle[-1].get(pagination_param)
                if next_page_token:
                    if next_page_token.startswith('/'):
                        next_page_token = str(next_page_token[1:])
                    url = base_url + next_page_token
                    log_info(f"Pagination detected. Next page URL: {url}")

                    return True, url
        except Exception as e:
            log_error(f"Error during pagination handling: {e}")

        return False, None
