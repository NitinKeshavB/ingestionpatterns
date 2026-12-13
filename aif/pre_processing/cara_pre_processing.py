import os
import glob
import shutil
import zipfile
import argparse
import logging
from subprocess import Popen, PIPE, STDOUT
from pyspark.sql import SparkSession


logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s: [%(levelname)s]: %(name)s: %(message)s")


def unzip_file(source_dir, active_dt, temp_dir):
    """
    This method copy zip file from source location to secure temp director(accessible only by this program)
     and unzips the file in temp directory location
    :param temp_dir:
    :param source_dir: Directory path for source file
    :param active_dt: Active date for pattern matching to pick the required file
    """
    try:
        active_dt_r = active_dt.replace('-', '')
        f_d_name = ""
        f_name_format = 'CARA_DW_DAILY_Zip_{}_*[0-9].*'.format(active_dt_r)
        file_name = source_dir + '/' + f_name_format
        for name in glob.glob(file_name):
            f_d_name = f_d_name + name

        f_name = f_d_name.split("/")
        t_d_name = temp_dir + '/' + f_name[-1]
        logger.info("Copying file to temp dir")
        shutil.copy(f_d_name, temp_dir)
        # Unzipping file to temp dir
        logger.info("Unzipping the file")
        zf = zipfile.ZipFile(t_d_name, 'r')
        zf.extractall(temp_dir)
        zf.close()
    except Exception as ex:
        raise Exception("Unzip_file failed :: " + str(ex))


def read_file_name(temp_dir):
    file_name = ""
    for f_name in os.listdir(temp_dir):
        if f_name.endswith('.csv'):
            file_name = file_name + f_name

    return file_name


def count_lines(org_file):
    count = sum(1 for line in open(org_file))
    logger.info("File record count with all records:: {}".format(count))
    return count


def delete_lines(org_file, line_numbers):
    """
    This method deletes specified line numbers from org_file
    :param org_file: file
    :param line_numbers: line numbers
    """
    dummy_file = org_file + '.bak'
    counter = 0
    with open(org_file, 'r') as read_obj, open(dummy_file, 'w') as write_obj:
        for line in read_obj:
            if counter not in line_numbers:
                write_obj.write(line)
            counter += 1

    os.remove(org_file)
    os.rename(dummy_file, org_file)


def run_cmd(cmd, method='communicate', shell=True, stdin=PIPE, stdout=PIPE, stderr=STDOUT, close_fds=True):
    process = Popen(cmd, shell=shell, stdin=stdin, stdout=stdout, stderr=stderr, close_fds=close_fds,
                    universal_newlines=True, bufsize=-1, env=dict(os.environ))
    if method is None:
        return process
    stdout, stderr = getattr(process, method)()
    logger.info("Executing the command " + str(cmd))
    if process.returncode != 0:
        logger.info("DEBUG_INFO: Error running cmd " + str(cmd))
        logger.info("DEBUG_INFO: Return Code " + str(process.returncode))
        logger.info("DEBUG_INFO: stderr is " + str(stderr))
        logger.info("DEBUG_INFO: stdout is " + str(stdout))

    else:
        logger.info("DEBUG_INFO: Successful running cmd " + str(cmd))
        logger.info("DEBUG_INFO: Return Code " + str(process.returncode))
        logger.info("DEBUG_INFO: stderr is " + str(stderr))
        logger.info("DEBUG_INFO: stdout is " + str(stdout))
    return stdout


def copy_file_hdfs(source, target):
    logger.info("Copying file to target directory")
    hdfs_copy = "hdfs dfs -put {source} {target}".format(source=source, target=target)
    run_cmd(hdfs_copy)


def remove_previous_file(target):
    logger.info("Removing previous run file from target directory")
    target_file = target + '/CONWflActivity_*'
    logger.info("Target file name ::{}".format(target_file))
    hdfs_remove = "hdfs dfs -rm {target_file}".format(target_file=target_file)
    run_cmd(hdfs_remove)


def remove_contents_temp_folder(temp_dir):
    if not os.listdir(temp_dir):
        logger.info("Directory is empty")
    else:
        for filename in os.listdir(temp_dir):
            file_path = os.path.join(temp_dir, filename)
            try:
                if os.path.isfile(file_path) or os.path.islink(file_path):
                    logger.info("file path to unlink ::{}".format(file_path))
                    os.unlink(file_path)
                elif os.path.isdir(file_path):
                    logger.info("Directory path {}".format(file_path))
                    shutil.rmtree(file_path)
            except Exception as e:
                logger.info('Failed to delete %s. Reason: %s' % (file_path, e))


def create_spark_session(application_name):
    spark = SparkSession.builder\
                        .appName(application_name)\
                        .enableHiveSupport()\
                        .getOrCreate()

    return spark


def parse_cmd_args():
    cmd_parser = argparse.ArgumentParser(description="CARA Conwflactivity file pre processing")
    cmd_parser.add_argument("source_dir", help="Source directory for CARA Conwflactivity file")
    cmd_parser.add_argument("target_dir", help="hdfs location")
    cmd_parser.add_argument("active_dt", help="Active date for specific file processing")
    cmd_args = cmd_parser.parse_args()

    return cmd_args


def pre_processing_main():

    # Read command line arguments
    args = parse_cmd_args()
    source_dir = args.source_dir
    target_dir = args.target_dir
    active_dt = args.active_dt

    spark = create_spark_session("Cara_file_preprocessing")
    logger.info("Spark session created")

    temp_dir = '/tmp/run/idp'
    remove_contents_temp_folder(temp_dir)
    logger.info("Temp directory loacton {}".format(temp_dir))
    unzip_file(source_dir, active_dt, temp_dir)

    file_name = read_file_name(temp_dir)
    org_file = temp_dir + '/' + file_name

    count = count_lines(org_file)
    # Deleting 2nd 3rd 4th and last line from the original file
    # below are index counts - starts at 0
    delete_lines(org_file, [1, 2, 3, count-1])

    # Removing previous run file
    remove_previous_file(target_dir)

    copy_file_hdfs(source=org_file, target=target_dir)

    # Deleting contents of temp directory
    logger.info("Deleting contents in temporary directory")
    remove_contents_temp_folder(temp_dir)


if __name__ == '__main__':
    pre_processing_main()