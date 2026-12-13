import subprocess
import re
from pyspark.sql import SparkSession
import argparse

spark = SparkSession.builder.appName("commands_executor").getOrCreate()

parser = argparse.ArgumentParser()
parser.add_argument('--commands', nargs='+', help='List of commands to execute')
args = parser.parse_args()

commands = args.commands if args.commands else []


def execute_spark_sql(command):
    """Extract and execute SQL from spark.sql(\"\"\"...\"\"\") or spark.sql('...')"""
    # Match spark.sql("""...""") or spark.sql('...') or spark.sql("...")
    match = re.match(r'spark\.sql\s*\(\s*(?:"""(.*?)"""|\'\'\'(.*?)\'\'\'|"(.*?)"|\'(.*?)\')\s*\)\s*$',
                     command, re.DOTALL)
    if not match:
        raise ValueError(f"Could not parse spark.sql command: {command}")
    sql = next(g for g in match.groups() if g is not None).strip()
    print(f"Executing Spark SQL:\n{sql}")
    spark.sql(sql)
    print("Spark SQL executed successfully.")


def execute_shell_command(command):
    """Execute a shell/HDFS command and raise on failure."""
    print(f"Executing shell command: {command}")
    process = subprocess.Popen(command, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    stdout, stderr = process.communicate()
    stdout = stdout.decode('utf-8')
    stderr = stderr.decode('utf-8')
    if stdout:
        print("Output:", stdout)
    if process.returncode != 0:
        raise RuntimeError(
            f"Command failed with exit code {process.returncode}.\nCommand: {command}\nError: {stderr}"
        )
    print(f"Command executed successfully.")


try:
    for command in commands:
        command = command.strip()
        if not command:
            continue

        if command.startswith("spark.sql("):
            execute_spark_sql(command)
        else:
            # Handles both: hdfs dfs ... and any other shell commands
            execute_shell_command(command)

except Exception as e:
    print(f"FATAL: Execution failed — {e}")
    spark.stop()
    raise  # Re-raise so Oozie marks the workflow as FAILED

spark.stop()