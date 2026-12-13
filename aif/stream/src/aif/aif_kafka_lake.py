#!/bin/python

import logging
import sys
import traceback

from src.aif.StreamReader import StreamReader
from src.aif.StreamWriter import StreamWriter

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def bundle_process(spark, props, stream_config, schema_dic):
    reader = StreamReader(spark, stream_config, props)
    writer = StreamWriter(spark, props, schema_dic)

    input_df = None
    try:
        input_df = reader.kafka_stream_read()
        if input_df is not None:
            input_df = reader.data_extraction(input_df, schema_dic)
        else:
            raise ValueError("The provided dataframe is empty")

        writer.write_stream(input_df)
    except ValueError as e:
        logger.error(f"Unable to read to a dataframe - {e}")
        traceback.print_exc()
        sys.exit(1)
    except Exception as e:
        logger.error(f"Unable to read/write to the target path - {e}")
        traceback.print_exc()
        sys.exit(1)
    finally:
        if input_df is not None:
            input_df.unpersist(blocking=True)
