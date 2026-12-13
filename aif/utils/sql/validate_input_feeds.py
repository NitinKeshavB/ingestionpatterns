# This script validates CSV input feed files in `conf\{env}` folder. It performs these checks:
# 1. Duplicate Detection: Identifies if any source_db and source_table combinations appear 
#    in multiple input files.
# 2. Table Name Validation: Verifies that source and target table names match according to 
#    naming conventions. Exceptions are allowed for certain prefixes or specific mappings.
# 3. Database Name Validation: Checks if db names start with environment prefix.
# Input files must be CSV files that match the pattern: conf/{env}/*_inc*.csv

# Usage:
# cd sql
# python unit_test/validate_input_feeds.py --env uat


import argparse
import csv
import glob
import logging
import os
from collections import defaultdict
from typing import Dict, List, Optional, Tuple

# Configure logger
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[logging.StreamHandler()],
)
logger = logging.getLogger(__name__)


def read_csv_files(directory: str, pattern: str) -> List[Dict]:
    # Construct the full pattern to match files
    search_pattern = os.path.join(directory, pattern)

    # Get a list of all matching files
    csv_files = glob.glob(search_pattern)

    # Read each CSV file into a list of dictionaries
    all_data = []
    for file in csv_files:
        logger.debug(f"Reading file: {file}")
        filename = os.path.basename(file)
        with open(file, "r") as f:
            reader = csv.DictReader(f)
            # Create a new reader with filename field
            for row in reader:
                row["filename"] = filename
                all_data.append(row)

    logger.info(
        f"Found {len(csv_files)} CSV files, (a total of {len(all_data)}) rows matching pattern '{pattern}' in '{directory}'"
    )

    return all_data


def check_duplicates(data: List[Dict]) -> List[Tuple[str, str, List[str]]]:
    # Group by 'source_db' and 'source_table' and track count, filenames
    grouped_data = defaultdict(lambda: {"count": 0, "filenames": set()})

    for row in data:
        key = (row["source_db"], row["source_table"])
        grouped_data[key]["count"] += 1 # type: ignore
        grouped_data[key]["filenames"].add(row["filename"]) # type: ignore

    # Find duplicates where count is greater than 1
    duplicates = [
        (db, table, list(info["filenames"])) # type: ignore
        for (db, table), info in grouped_data.items()
        if info["count"] > 1 # type: ignore
    ]

    return duplicates


def strip_allowed_prefix(table_name: str, allowed_prefixes: List[str]) -> str:
    """Strip allowed prefix from table name if present.

    Args:
        table_name: The table name to process
        allowed_prefixes: List of allowed prefixes

    Returns:
        Table name with prefix removed if it had an allowed prefix, otherwise original name
    """
    table_name_lower = table_name

    for prefix in allowed_prefixes:
        prefix_with_underscore = f"{prefix}_"
        if table_name_lower.startswith(prefix_with_underscore):
            return table_name_lower[len(prefix_with_underscore) :]

    return table_name_lower


def check_target_match(data: List[Dict], allowed_prefixes: Optional[List[str]] = None, allowed_mappings: Optional[List[Tuple[str, str]]] = None) -> List[Dict]:
    """Check if source table name and target table name matches

    Args:
        data (List[Dict]): List of dictionaries containing 'source_table' and 'target_table' keys
        allowed_prefixes (Optional[List[str]]): List of prefixes to strip from target table names
        allowed_mappings (Optional[List[tuple]]): List of allowed mappings as tuples (source_table, target_table)
        
    Returns:
        List[Dict]: List of dictionaries representing mismatched records
    """
    logger.info("Checking if source table names match target table names")

    # Check required columns exist
    if not all(data) or "source_table" not in data[0] or "target_table" not in data[0]:
        logger.error("Data must contain 'source_table' and 'target_table' columns")
        raise ValueError("Data must contain 'source_table' and 'target_table' columns")

    # Find mismatches
    mismatches = []
    for row in data:
        source_table = row["source_table"].lower()
        target_table = row["target_table"].lower()

        # Skip if source and target tables are the same
        if source_table == target_table:
            continue

        # If allowed prefixes are provided, strip them from target table to match source table
        if allowed_prefixes:
            processed_target = strip_allowed_prefix(target_table, allowed_prefixes)
            if source_table == processed_target:
                continue

        # Compare after removing underscores from both
        source_no_underscore = source_table.replace("_", "")
        target_no_underscore = target_table.replace("_", "")
        if source_no_underscore == target_no_underscore:
            continue

        if allowed_mappings:
            if (source_table, target_table) in allowed_mappings:
                continue

        # If no matches found, add to mismatches
        mismatches.append(row)

    return mismatches


def check_db_names(data: List[Dict], db_env: str) -> List[Dict]:
    """Check if database names start with the expected environment prefix

    Args:
        data (List[Dict]): List of dictionaries containing database name columns
        db_env (str): Expected environment prefix for database names
        
    Returns:
        List[Dict]: List of dictionaries representing mismatched database names
    """
    logger.info(f"Checking if db names start with `{db_env}`")

    # Find mismatches
    mismatches = []
    for row in data:
        lake_db = row["lake_db"].lower()
        target_db = row["target_db"].lower()
        work_db = row["work_db"].lower()

        if "lake_db" in row and lake_db != "" and not lake_db.startswith(db_env):
            # If lake_db starts with db_env, it should match target_db
            mismatches.append(
                {
                    "db_name": row["lake_db"],
                    "filename": row["filename"],
                }
            )
            continue

        if "target_db" in row and target_db != "" and not target_db.startswith(db_env):
            # If target_db starts with db_env, it should match target_db
            mismatches.append(
                {
                    "db_name": row["target_db"],
                    "filename": row["filename"],
                }
            )
            continue

        if "work_db" in row and work_db != "" and not work_db.startswith(db_env):
            # If work_db starts with db_env, it should match work_db
            mismatches.append(
                {
                    "db_name": row["work_db"],
                    "filename": row["filename"],
                }
            )
            continue

    return mismatches


def main(args: argparse.Namespace):
    env = args.env
    db_env = env[0]

    logger.info(f"Validating input feeds for environment: {env}")    # Directory containing the CSV files
    directory = f"conf/{env}/*"
    # Pattern to match files starting with "wc_inc_"
    pattern = "*_inc*.csv"
    allowed_prefixes = ["adel", "bris", "dim", "fact", "verint"]
    allowed_mappings: List[Tuple[str, str]] = [("emp_grp_ass", "adel_emp_grp_assigned"), ("emp_grp_ass", "bris_emp_grp_assigned")]

    # Read the CSV files
    combined_data = read_csv_files(directory, pattern)

    logger.info("=======================Checking for duplicates=======================")
    # Check for duplicates
    duplicates = check_duplicates(combined_data)

    # Print the duplicates in the format source_db.source_table
    if duplicates:
        for db, table, filenames in duplicates:
            logger.warning(f"{db}.{table} in files: {', '.join(filenames)}")
    else:
        logger.info("No duplicates found")

    logger.info(
        "=======================Checking target mismatches======================="
    )
    mismatches = check_target_match(combined_data, allowed_prefixes, allowed_mappings)
    # If no mismatches, print success message
    if not mismatches:
        logger.info("All source and target table names match successfully")
    else:
        for row in mismatches:
            logger.warning(
                f"Source: {row['source_table'].lower()}, Target: {row['target_table'].lower()}, File: {row['filename']}"
            )

    logger.info(
        "=======================Checking database prefix======================="
    )
    mismatches = check_db_names(combined_data, db_env=db_env)
    # If no mismatches, print success message
    if not mismatches:
        logger.info("All db names start with the expected prefix")
    else:
        for row in mismatches:
            logger.warning(f"Database name: {row['db_name']}, File: {row['filename']}")


if __name__ == "__main__":
    # Set up argument Parser
    parser = argparse.ArgumentParser(
        description="Validate input feeds for duplicates, naming conventions, and database prefixes",
        epilog="""
Examples:
  python validate_input_feeds.py --env prod
  python validate_input_feeds.py --env dev --debug
  python validate_input_feeds.py --help
        """
    )
    parser.add_argument(
        "--env", type=str, default="prod", help="Environment (e.g., dev, qa, uat, prod)"
    )
    parser.add_argument("--debug", action="store_true", help="Enable debug logging")    

    # Parse arguments
    args = parser.parse_args()

    # Set debug level if requested
    if args.debug:
        logger.setLevel(logging.DEBUG)

    logger.debug(f"Arguments: {args}")
    main(args)
