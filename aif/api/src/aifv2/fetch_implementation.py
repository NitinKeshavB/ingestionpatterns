# !/bin/python
import re
import traceback
from datetime import datetime
from functools import wraps
import requests
from src.utils.aif_utils import get_header
from src.utils.df_utils import create_session, log_error, log_info


# --- Global registry for response handlers ---
_method_map = {}

# --- Decorator for registering response types ---
def fetch_register(response_type):
    """
    Decorator to register a function for handling a specific response type.

    Parameters:
        response_type (str): A unique identifier (e.g., 'json', 'xml', etc.) for the response type.

    Returns:
        decorator (function): A decorator that registers the given function in the global _method_map.
    """
    def decorator(func):
        _method_map[response_type] = func
        return func
    return decorator

# --- Decorator for extracting filename from content-disposition header ---
def content_disposition(extension):
    """
    Decorator that extracts a filename from the 'Content-Disposition' response header,
    falling back to a timestamp-based filename if not present.

    Parameters:
        extension (str): File extension to expect or append to the default filename.

    Returns:
        function: A decorator that passes the resolved filename to the wrapped function.
    """
    def decorator(func):
        @wraps(func)
        def wrapper(self, response, *args, **kwargs):
            content_disposition = response.headers.get('Content-Disposition', None)
            dt_now = datetime.now()
            static_file_name = str(dt_now.timestamp()) + extension
            if content_disposition:
                match = re.search(rf'filename=["\']?([^"\']+{re.escape(extension)})', content_disposition,
                                  re.IGNORECASE)
                filename = match.group(1) if match else static_file_name
            else:
                filename = static_file_name
            return func(self, response, filename, *args, **kwargs)
        return wrapper
    return decorator

# --- Decorator for extracting content-type header ---
def content_type(func):
    """
    Decorator that extracts the 'Content-Type' header from an HTTP response
    and passes it as an argument to the decorated function.

    Parameters:
        func (function): The function to wrap, which must accept 'content_type' as a positional argument.

    Returns:
        function: The wrapped function with content_type injected.
    """
    @wraps(func)
    def wrapper(self, response, *args, **kwargs):
        content_type = response.headers.get('Content-Type', None)
        return func(self, response, content_type, *args, **kwargs)
    return wrapper


class FetchImplementation:
    """
    A class to handle HTTP responses based on their content type and format.
    Uses decorators and a response-type-to-method registry for dynamic dispatch.
    """

    def __init__(self, spark, properties, column_obj, input_feed, hadoop_conf):
        """
        Constructor to initialize Spark context, configuration, and HTTP session.
        """
        self.spark = spark
        self.properties = properties
        self.hadoop_conf = hadoop_conf
        self.column_obj = column_obj
        self.input_feed = input_feed
        self.session = create_session(headers=get_header(self.properties))

    def get_response(self, response, response_type, *args, **kwargs):
        """
        Routes the HTTP response to the appropriate handler based on the response type.

        Parameters:
            response (requests.Response): The HTTP response object.
            response_type (str): The type of response (e.g., 'json', 'text', 'parquet').

        Returns:
            Tuple: Status code and formatted response content.
        """
        if response_type not in _method_map:
            raise ValueError(f"Unsupported response type: {response_type}")
        method = _method_map[response_type].__get__(self, self.__class__)
        return method(response, *args, **kwargs)

    @fetch_register('json')
    @content_disposition('.json')
    @content_type
    def response_json(self, response, content_type, filename):
        """
        Handles a JSON response. Extracts the content type and file name via decorators.

        Returns:
            Tuple: HTTP status code and tuple of (filename, content_type, JSON data).
        """
        try:
            log_info(f"Processing JSON response: filename={filename}, content_type={content_type}, "
                     f"status={response.status_code}")
            return response.status_code, (filename, content_type, response.json())
        except Exception as e:
            log_error(f"Error parsing JSON response: {e}")
            log_error(traceback.format_exc())
            return response.status_code, (filename, content_type, None)

    @fetch_register('text')
    @content_disposition('.txt')
    @content_type
    def response_text(self, response, content_type, filename):
        """
        Handles a plain text response.

        Returns:
            Tuple: HTTP status code and tuple of (filename, content_type, text content).
        """
        try:
            log_info(f"Processing text response: filename={filename}, content_type={content_type}, "
                     f"status={response.status_code}")
            return response.status_code, (filename, content_type, response.content)
        except Exception as e:
            log_error(f"Error processing text response: {e}")
            log_error(traceback.format_exc())
            return response.status_code, (filename, content_type, None)

    @fetch_register('parquet')
    @content_disposition('.snappy.parquet')
    @content_type
    def response_parquet(self, response, content_type, filename):
        """
        Handles a Parquet binary file response.

        Returns:
            Tuple: HTTP status code and tuple of (filename, content_type, binary content).
        """
        try:
            log_info(f"Processing Parquet response: filename={filename}, content_type={content_type}, "
                     f"status={response.status_code}")
            return response.status_code, (filename, content_type, response.content)
        except Exception as e:
            log_error(f"Error processing parquet response: {e}")
            log_error(traceback.format_exc())
            return response.status_code, (filename, content_type, None)
