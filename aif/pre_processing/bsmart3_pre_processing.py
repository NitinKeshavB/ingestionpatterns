import os
import sys
import zipfile
import logging
import argparse
from datetime import datetime
import yaml
from pyspark.sql import SparkSession
import chardet

sys.path.append("src")
from src.utils.Storage import *

logging.basicConfig(level=logging.INFO, format="%(asctime)s: [%(levelname)s]: %(name)s: %(message)s")
logger = logging.getLogger(__name__)


def create_spark_session(application_name):
    """
    Create and return a SparkSession for the given application name.
    """
    try:
        return SparkSession.builder.appName(application_name).master("yarn").enableHiveSupport().getOrCreate()
    except Exception as e:
        logger.error(f"Error creating Spark session: {e}")
        sys.exit(1)


def detect_encoding(file_content):
    """
    Detect the encoding of file content using chardet library.
    """
    try:
        result = chardet.detect(file_content)
        return result.get('encoding', 'utf-8')
    except Exception as e:
        logger.warning(f"Could not detect encoding, defaulting to utf-8: {e}")
        return 'utf-8'


def safe_decode(content, fallback_encodings=['utf-8', 'latin-1', 'cp1252', 'iso-8859-1']):
    """
    Safely decode content by trying multiple encodings.
    """
    if isinstance(content, str):
        return content

    # First try to detect encoding
    detected_encoding = detect_encoding(content)
    if detected_encoding:
        fallback_encodings.insert(0, detected_encoding)

    for encoding in fallback_encodings:
        try:
            return content.decode(encoding)
        except (UnicodeDecodeError, LookupError):
            continue

    # If all else fails, decode with errors='replace'
    logger.warning("Using utf-8 with error replacement due to encoding issues")
    return content.decode('utf-8', errors='replace')


def get_zip_filename_custom(nfs_path, zip_patterns, active_dt, date_formats):
    """
    Find and return the first matching filename in nfs_path for the given patterns and date formats.
    """
    for zip_pattern in zip_patterns:
        for fmt in date_formats:
            if fmt is None:
                zip_filename = zip_pattern
            else:
                date_str = active_dt.strftime(fmt)
                zip_filename = zip_pattern.format(date=date_str)
            zip_path = os.path.join(nfs_path, zip_filename)
            if os.path.exists(zip_path):
                logger.info(f"Found file: {zip_path}")
                return zip_filename
    logger.error(f"No file found in {nfs_path} matching patterns {zip_patterns} for date {active_dt}")
    return None


def clear_base_path(storage, base_path):
    """
    Remove previous files in the base_path directory in HDFS/ABFS.
    """
    try:
        hadoop = storage.hadoopjvm
        fs = storage.hadoopfs
        hdfs_dir = hadoop.fs.Path(base_path)
        if fs.exists(hdfs_dir):
            fs.delete(hdfs_dir, True)
            logger.info(f"Cleared HDFS/ABFS directory: {hdfs_dir}")
    except Exception as e:
        logger.error(f"Failed to clear previous files in {base_path}: {e}")
        sys.exit(1)


def process_hr_file(nfs_path, filename, active_dt, storage, base_path):
    """
    Process the HR file: remove header and trailer, add row numbers at end of each row.
    """
    logger.info("Processing HR file")
    clear_base_path(storage, base_path)
    hr_file_path = os.path.join(nfs_path, filename)
    hdfs_target_path = os.path.join(base_path, filename)

    try:
        # Read file with encoding detection
        with open(hr_file_path, "rb") as infile:
            raw_content = infile.read()

        content = safe_decode(raw_content)
        lines = content.splitlines()

        if len(lines) < 3:
            logger.error("HR file does not have enough lines to remove header and trailer.")
            sys.exit(1)

        # Remove header and trailer
        data_lines = lines[1:-1]

        # Add row numbers at the end of each line with pipe separator
        numbered_lines = []
        for i, line in enumerate(data_lines, 1):
            numbered_lines.append(f"{line}|{i}")

        # Join with newlines and encode
        cleaned_content = '\n'.join(numbered_lines).encode('utf-8')

        hadoop = storage.hadoopjvm
        fs = storage.hadoopfs
        dst = hadoop.fs.Path(hdfs_target_path)
        output_stream = fs.create(dst, True)
        output_stream.write(cleaned_content)
        output_stream.close()
        logger.info(f"Processed HR file with row numbers copied to ABFS: {hdfs_target_path}")

    except Exception as e:
        logger.error(f"Failed to process HR file: {e}")
        sys.exit(1)


def write_to_abfs(storage, base_path, member_name, active_dt, content, logger):
    """
    Write content to ABFS/HDFS with a dated filename, handling errors.
    """
    safe_name = member_name.replace(' ', '_')
    base, ext = os.path.splitext(os.path.basename(safe_name))
    dated_name = f"{base}_{active_dt.strftime('%Y-%m-%d')}{ext}"
    abfs_path = os.path.join(base_path, dated_name)
    try:
        hadoop = storage.hadoopjvm
        fs = storage.hadoopfs
        dst = hadoop.fs.Path(abfs_path)
        output_stream = fs.create(dst, True)
        output_stream.write(content)
        output_stream.close()
        logger.info(f"Processed and copied {member_name} as {dated_name} to {abfs_path}")
    except Exception as e:
        logger.error(f"Failed to write {member_name} to ABFS: {e}")
        sys.exit(1)


def process_and_write_csv_from_zip(zip_path, base_path, storage, active_dt):
    """
    Extract CSV files from a QLD zip, clean header, clear previous files, and write to ABFS/HDFS with date in filename.
    """
    logger.info("Processing QLD ZIP")
    clear_base_path(storage, base_path)
    try:
        with zipfile.ZipFile(zip_path, 'r') as zip_ref:
            for member_name in zip_ref.namelist():
                if member_name.endswith('.csv'):
                    with zip_ref.open(member_name) as member_file:
                        raw_content = member_file.read()
                        content = safe_decode(raw_content)
                        lines = content.splitlines()

                        if not lines:
                            logger.warning(f"{member_name} is empty.")
                            continue

                        header = lines[0].replace(' ', '_')
                        cleaned_lines = [header] + lines[1:]
                        cleaned_content = '\n'.join(cleaned_lines).encode('utf-8')

                        write_to_abfs(storage, base_path, member_name, active_dt, cleaned_content, logger)
    except Exception as e:
        logger.error(f"Error processing QLD ZIP: {e}")
        sys.exit(1)


def process_filters_zip_and_write_to_abfs(zip_path, base_path, storage, active_dt):
    """
    Extract all files from an AALEC zip, rename with date, clear previous files, and write to ABFS/HDFS.
    """
    logger.info("Processing AALEC ZIP")
    clear_base_path(storage, base_path)
    try:
        with zipfile.ZipFile(zip_path, 'r') as zip_ref:
            for member_name in zip_ref.namelist():
                with zip_ref.open(member_name) as member_file:
                    raw_content = member_file.read()
                    write_to_abfs(storage, base_path, member_name, active_dt, raw_content, logger)
    except Exception as e:
        logger.error(f"Error processing AALEC ZIP: {e}")
        sys.exit(1)


def extract_and_copy_to_hdfs(spark, nfs_path, base_path, active_dt, filename):
    """
    Extract all files from a VWA zip (monthly or weekly), rename with date, clear previous files, and write to HDFS.
    """
    logger.info("Processing VWA/other ZIP")
    try:
        zip_path = os.path.join(nfs_path, filename)
        storage = AzureStorage.get_storage_instance()
        clear_base_path(storage, base_path)
        with zipfile.ZipFile(zip_path, 'r') as zip_ref:
            for member_name in zip_ref.namelist():
                with zip_ref.open(member_name) as member_file:
                    raw_content = member_file.read()
                    write_to_abfs(storage, base_path, member_name, active_dt, raw_content, logger)
    except Exception as e:
        logger.error(f"An error occurred during extract_and_copy_to_hdfs: {e}")
        sys.exit(1)


def main():
    """
    Main entry point. Parse arguments, set up Spark and storage, dispatch to the correct processing function.
    """
    parser = argparse.ArgumentParser(description='Extract and Copy to HDFS')
    parser.add_argument('--env', required=True, help='Environment (e.g., dev, qa, prod)')
    parser.add_argument('--nfs_path', required=True, help='Path to the NFS directory containing the file')
    parser.add_argument('--active_dt', required=True, help='Active date in YYYY-MM-DD format')
    parser.add_argument('--storage_conf', required=True, help='configuration yaml file [/user/xyz/abc.yml]')
    parser.add_argument('--base_url', required=True, help='base_url')
    parser.add_argument('--source', required=True, help='VWA folder name or HR or QLD or AALEC')
    args = parser.parse_args()

    logger.info(f"Environment: {args.env}")
    logger.info(f"NFS Path: {args.nfs_path}")
    logger.info(f"Active Date: {args.active_dt}")
    logger.info(f"base_url: {args.base_url}")
    logger.info(f"source: {args.source}")

    spark = create_spark_session(f"{args.source}_pre_processing")
    logger.info("Spark session created")

    try:
        # Load storage configuration
        with open(args.storage_conf, 'r') as con:
            storage_env_prop = yaml.safe_load(con)
        cloud_storage = next(iter(storage_env_prop))
        storage_prop = storage_env_prop.get(cloud_storage)
        if storage_prop and storage_env_prop.get(cloud_storage).get(args.env.upper()):
            storage_prop.update(storage_env_prop.get(cloud_storage).get(args.env.upper()))
        else:
            logger.error("Error: storage properties configuration is missing required keys")
            sys.exit(1)
        storage_prop.update({"sc": spark, "hc": spark})
        storage_function = cloud_storage.capitalize() + "Storage"
        storage = globals().get(storage_function)(cloud_storage, storage_prop)

        # Parse active date
        active_dt = datetime.strptime(args.active_dt, '%Y-%m-%d')

        env_char = args.env[0].lower()
        base_path = f"{args.base_url}/data/{args.env}/wc/staging/retention/land/{env_char}_wc_land_mqfte/{args.source}"

        # Set zip_patterns and date_formats per source
        if args.source.upper() == "AALEC":
            zip_patterns = ["Filters {date}.zip"]
            date_formats = ['%Y%m%d']
        elif args.source.upper() == "HR":
            zip_patterns = ["PIDWHRExtract_{date}.csv"]
            date_formats = ['%Y-%m-%d']
        elif args.source.upper() == "QLD":
            zip_patterns = ["QLDWCDataExtractFile{date}.zip"]
            date_formats = ['%Y%m%d']
        elif args.source.upper() == "VWA":
            zip_patterns = ["VWA_Extract_M_{date}.zip", "VWA_Extract_W_{date}.zip"]
            date_formats = ['%Y-%m-%d']
        else:
            zip_patterns = ["{source}_{date}.zip"]
            date_formats = ['%Y-%m-%d', '%Y%m%d']

        # Process based on source type
        if args.source.upper() == "HR":
            filename = get_zip_filename_custom(args.nfs_path, zip_patterns, active_dt, date_formats)
            if not filename:
                sys.exit(1)
            process_hr_file(args.nfs_path, filename, active_dt, storage, base_path)
        elif args.source.upper() == "QLD":
            filename = get_zip_filename_custom(args.nfs_path, zip_patterns, active_dt, date_formats)
            if not filename:
                sys.exit(1)
            zip_path = os.path.join(args.nfs_path, filename)
            process_and_write_csv_from_zip(zip_path, base_path, storage, active_dt)
        elif args.source.upper() == "AALEC":
            filename = get_zip_filename_custom(args.nfs_path, zip_patterns, active_dt, date_formats)
            if not filename:
                sys.exit(1)
            zip_path = os.path.join(args.nfs_path, filename)
            process_filters_zip_and_write_to_abfs(zip_path, base_path, storage, active_dt)
        else:  # VWA or other
            filename = get_zip_filename_custom(args.nfs_path, zip_patterns, active_dt, date_formats)
            if not filename:
                sys.exit(1)
            logger.info(f"hdfs_base_path: {base_path}")
            extract_and_copy_to_hdfs(spark, args.nfs_path, base_path, active_dt, filename)

    except Exception as e:
        logger.error(f"Fatal error in main processing: {e}")
        sys.exit(1)
    finally:
        spark.stop()
        logger.info("Spark session stopped.")


if __name__ == "__main__":
    main()