import yaml
import argparse
import os
import sys
import re
import tempfile
import glob
import csv
import ast
import datetime
from dateutil.relativedelta import relativedelta
from collections import Counter, namedtuple, deque
import zipfile
import socket
import getpass
from contextlib import contextmanager
from subprocess import Popen, PIPE, STDOUT
import inspect
import platform
import abc
import shutil
import dateutil.parser as dp
from pyspark.sql import SparkSession, DataFrame

sys.path.append("src.zip")
from src.utils.Storage import *

# Compatible with Python 2.x and 3.x
AMFMeta = abc.ABCMeta('ABC', (object,), {'__slots__': ()})


class AMFSparkSession(object):

    def __init__(self, app_name):
        """
        Init method to populate the application name
        :param app_name:
        :type app_name:
        """
        if app_name is None:
            self.app_name = "AMF Services"
        else:
            self.app_name = app_name
        print("application name: " + self.app_name)

    def get_sc_spark(self):
        """
        Populates Spark and SparkContext Object on which the entire app runs
        :return:
        :rtype:
        """
        spark = SparkSession \
            .builder \
            .appName(self.app_name) \
            .enableHiveSupport() \
            .getOrCreate()
        sc = spark.sparkContext
        spark.sql("set optimize.sort.dynamic.partitionining=true")
        spark.sql("set hive.exec.dynamic.partition.mode=nonstrict")
        spark.sql("set hive.exec.dynamic.partition=true")
        spark.sql("set hive.enforce.bucketing=false")
        spark.sql("set hive.vectorized.execution.enabled=true")
        spark.sql("set hive.enforce.sorting=false")
        spark.sql("set mapreduce.map.memory.mb=9000")
        spark.sql("set mapreduce.map.java.opts=-Xmx7200m")
        spark.sql("set mapreduce.reduce.memory.mb=10000")
        spark.sql("set mapreduce.reduce.java.opts=-Xmx10240m")
        spark.sql("set hive.exec.max.dynamic.partitions.pernode=1000")

        spark.sql("set hive.exec.compress.output=true")
        spark.sql("set hive.exec.parallel = true")
        spark.sql("set parquet.compression=snappy")
        spark.sql("set hive.merge.mapredfiles=true")
        spark.sql("set hive.merge.smallfiles.avgsize = 134217728")
        spark.sql("set hive.merge.size.per.task = 268435456")
        spark.sql("set parquet.blocksize = 268435456")
        spark.sql("set dfs.block.size=268435456")
        spark.sql("set spark.sql.crossJoin.enabled=true")

        print("******************************************************************************************")
        print("Application ID : " + sc.applicationId)
        print("******************************************************************************************")
        return sc, spark


class Log4j(object):
    """Wrapper class for Log4j JVM object.
    :param spark: SparkSession object.
    """

    def __init__(self, spark):
        # get spark app details with which to prefix all messages
        conf = spark.sparkContext.getConf()
        app_id = conf.get('spark.app.id')
        app_name = conf.get('spark.app.name')
        log4j = spark._jvm.org.apache.log4j
        message_prefix = '<' + app_name + ' ' + app_id + '>'
        self.logger = log4j.LogManager.getLogger(message_prefix)
        self.level = 0

    def error(self, message, level=None):
        """Log an error.
        :param: Error message to write to log
        :return: None
        """
        self.logger.error(self.log_message(message=message))

    def warn(self, message, level=None):
        """Log an warning.
        :param: Error message to write to log
        :return: None
        """
        level = self.log_level if level is None else level
        if self.log_level >= level:
            self.logger.warn(self.log_message(message=message))

    def info(self, message, level=None):
        """Log information.
        :param: Information message to write to log
        :return: None
        """
        level = self.log_level if level is None else level
        if self.log_level >= level:
            self.logger.info(self.log_message(message=message))

    @property
    def log_level(self):
        return self.level

    @log_level.setter
    def log_level(self, level):
        self.level = level

    @staticmethod
    def caller():
        return inspect.stack()[3][3]

    def log_message(self, message):
        log_msg = " DEBUG_INFO: " + message
        log_msg = Log4j.caller() + log_msg if self.log_level > 0 else log_msg
        return log_msg


class Utils(object):

    @staticmethod
    @contextmanager
    def temporary_text_file(prefix, suffix, logger=None):
        file_name = ''
        try:
            file_handle = tempfile.NamedTemporaryFile(mode='w+t', prefix=prefix, suffix=suffix, delete=False)
            file_name = file_handle.name
            file_handle.close()
            yield file_name
        finally:
            os.unlink(file_name)

    @staticmethod
    @contextmanager
    def temporary_directory(prefix, suffix, directory=None, logger=None):
        dir_name = ''
        try:
            dir_name = tempfile.mkdtemp(prefix=prefix, suffix=suffix, dir=directory)
            yield dir_name
        finally:
            shutil.rmtree(dir_name, ignore_errors=True)

    @staticmethod
    def run_cmd(cmd, method='communicate', shell=True, stdin=PIPE, stdout=PIPE, stderr=STDOUT, close_fds=True,
                logger=None, debug=None):
        process = Popen(cmd, shell=shell, stdin=stdin, stdout=stdout, stderr=stderr, close_fds=close_fds,
                        universal_newlines=True, bufsize=-1, env=dict(os.environ))
        if method is None:
            return process
        stdout, stderr = getattr(process, method)()
        logger.info("Executing the command " + str(cmd))
        if process.returncode != 0:
            logger.info("Error running cmd " + str(cmd), level=1)
            logger.info("Return Code " + str(process.returncode), level=1)
            logger.info("stderr is " + str(stderr), level=1)
            logger.info("stdout is " + str(stdout), level=1)
        else:
            logger.info("Successful running cmd " + str(cmd))
            logger.info("Return Code " + str(process.returncode))
            logger.info("stderr is " + str(stderr))
            logger.info("stdout is " + str(stdout))
        return stdout


class File(AMFMeta):
    BEGINNING_OF_TIME = datetime.datetime(1970, 1, 1)
    TODAY = datetime.datetime.today().date()
    YESTERDAY = TODAY + relativedelta(days=-1)
    EOD = TODAY - relativedelta(seconds=1)
    COB = TODAY - relativedelta(hours=6)
    YYYY_MM_DD = TODAY.strftime('%Y-%m-%d')
    YYYYMMDD = TODAY.strftime('%Y%m%d')
    CURRENT_TIME_STRING = datetime.datetime.now().strftime('%Y%m%d_%H%M%S')
    NO_PERMISSIONS = object()
    NO_TYPE_DETAILS = object()
    FILE_SIZE = 0
    DOES_NOT_EXIST = object()
    FILE_NAME_DELIMITER = '_'
    NO_DATE_SUFFIX = object()
    SuffixMeta = namedtuple('SuffixMeta', ['date_start', 'date_end', 'suffix_end'])
    DATE_FORMATS = {'yyyymmdd': 8,
                    'yyyy-mm-dd': 10,
                    'YYYYMMDD': 8,
                    'YYYY-MM-DD': 10}
    TIME_FORMATS = {'hhmmss': 6,
                    'HHMMSS': 6}
    TIMESTAMP_FORMATS = {'YYYYMMDDHHMMSS': 8,
                         'YYYYMMDD_HHMMSS': 8,
                         'YYYYMMDD.HHMMSS': 8,
                         'YYYY-MM-DD HHMMSS': 10,
                         'YYYY-MM-DD_HHMMSS': 10,
                         'YYYY-MM-DD.HHMMSS': 10,
                         'YYYY-MM-DDHHMMSS': 10,
                         'yyyymmddhhmmss': 8,
                         'yyyymmdd_hhmmss': 8,
                         'yyyymmdd.hhmmss': 8,
                         }

    def __init__(self, name, spark, logger, debug, trigger=None, file_name_delimiter=None):
        self.logger = logger
        self.debug = debug
        self.spark = spark
        self._file_name_delimiter = File.FILE_NAME_DELIMITER if file_name_delimiter is None else file_name_delimiter
        assert isinstance(name, str)
        self.name_from_config = name
        self._suffix_meta = self.get_suffix_meta(string=self.name_from_config)
        name = self.timestamp_pattern_replacer(string=name)
        name = self.time_pattern_replacer(string=name)
        name = self.date_pattern_replacer(string=name)
        self.name = name
        self.files = sorted(glob.glob(name))
        if self.files:
            self.name = self.files[0]
        self.no_of_source_files = len(self.files)
        trigger = trigger if trigger is not None else name
        self.trigger_from_config = trigger
        trigger = self.timestamp_pattern_replacer(string=trigger)
        trigger = self.time_pattern_replacer(string=trigger)
        trigger = self.date_pattern_replacer(string=trigger)
        self.trigger = trigger
        self.triggers = sorted(glob.glob(self.trigger))
        if self.triggers:
            self.trigger = self.triggers[0]
        self.no_of_trigger_files = len(self.triggers)
        self._create_time = File.BEGINNING_OF_TIME
        self._access_time = File.BEGINNING_OF_TIME
        self._modified_time = File.BEGINNING_OF_TIME
        self._permissions = File.NO_PERMISSIONS
        self._is_directory = File.NO_TYPE_DETAILS
        self._is_file = File.NO_TYPE_DETAILS
        self._size = File.FILE_SIZE
        self._exist = File.DOES_NOT_EXIST
        self._fos = platform.system()
        self._trigger_create_time = File.BEGINNING_OF_TIME
        self._trigger_access_time = File.BEGINNING_OF_TIME
        self._trigger_modified_time = File.BEGINNING_OF_TIME
        self._trigger_permissions = File.NO_PERMISSIONS
        self._trigger_is_directory = File.NO_TYPE_DETAILS
        self._trigger_is_file = File.NO_TYPE_DETAILS
        self._trigger_size = File.FILE_SIZE
        self._trigger_exist = File.DOES_NOT_EXIST
        self._tos = platform.system()
        jvm = self.spark.sparkContext._jvm
        jsc = self.spark.sparkContext._jsc
        storage = AzureStorage.get_storage_instance()
        self.hdfs = storage.hadoopfs
        self.hdfs_path = storage.hadoopjvm.fs.Path
        self.file_util = storage.hadoopjvm.fs.FileUtil
        self.logger.info("File is initialised")

    @classmethod
    def now(cls):
        return datetime.datetime.now()

    @classmethod
    def unix_time(cls):
        return cls.now().strftime('%s')

    @classmethod
    def uts(cls):
        return 'UT' + str(cls.unix_time())

    @property
    def source_file_count(self):
        return self.no_of_source_files

    @property
    def trigger_file_count(self):
        return self.no_of_trigger_files

    @property
    def suffix_meta(self):
        return self._suffix_meta

    @property
    def file_name_delimiter(self):
        return self._file_name_delimiter

    @file_name_delimiter.setter
    def file_name_delimiter(self, value):
        self._file_name_delimiter = value

    @property
    def file_create_time(self):
        return self._create_time

    @file_create_time.setter
    def file_create_time(self, value):
        if isinstance(value, str):
            value = dp.parse(value)
        assert isinstance(value, datetime.datetime)
        self._create_time = value

    @property
    def file_access_time(self):
        return self._access_time

    @file_access_time.setter
    def file_access_time(self, value):
        if isinstance(value, str):
            value = dp.parse(value)
        assert isinstance(value, datetime.datetime)
        self._access_time = value

    @property
    def file_modified_time(self):
        return self._modified_time

    @file_modified_time.setter
    def file_modified_time(self, value):
        if isinstance(value, str):
            value = dp.parse(value)
        assert isinstance(value, datetime.datetime)
        self._modified_time = value

    @property
    def trigger_create_time(self):
        return self._trigger_create_time

    @trigger_create_time.setter
    def trigger_create_time(self, value):
        if isinstance(value, str):
            value = dp.parse(value)
        assert isinstance(value, datetime.datetime)
        self._trigger_create_time = value

    @property
    def trigger_access_time(self):
        return self._trigger_access_time

    @trigger_access_time.setter
    def trigger_access_time(self, value):
        if isinstance(value, str):
            value = dp.parse(value)
        assert isinstance(value, datetime.datetime)
        self._trigger_access_time = value

    @property
    def trigger_modified_time(self):
        return self._trigger_modified_time

    @trigger_modified_time.setter
    def trigger_modified_time(self, value):
        if isinstance(value, str):
            value = dp.parse(value)
        assert isinstance(value, datetime.datetime)
        self._trigger_modified_time = value

    @property
    def permissions(self):
        return self._permissions

    @permissions.setter
    def permissions(self, value):
        self._permissions = value

    @property
    def trigger_permissions(self):
        return self._trigger_permissions

    @trigger_permissions.setter
    def trigger_permissions(self, value):
        self._trigger_permissions = value

    @property
    def file_name(self):
        return self.name

    @file_name.setter
    def file_name(self, name):
        self.name = name

    @property
    def trigger_name(self):
        return self.trigger

    @trigger_name.setter
    def trigger_name(self, trigger):
        self.trigger = trigger

    @property
    def file_create_date(self):
        return self.file_create_time.date()

    @property
    def trigger_create_date(self):
        return self.trigger_create_time.date()

    @property
    def file_access_date(self):
        return self.file_access_time.date()

    @property
    def trigger_access_date(self):
        return self.trigger_access_time.date()

    @property
    def file_modified_date(self):
        return self.file_modified_time.date()

    @property
    def trigger_modified_date(self):
        return self.trigger_modified_time.date()

    @property
    def is_directory(self):
        return self._is_directory

    @is_directory.setter
    def is_directory(self, value):
        self._is_directory = value

    @property
    def trigger_is_directory(self):
        return self._trigger_is_directory

    @trigger_is_directory.setter
    def trigger_is_directory(self, value):
        self._trigger_is_directory = value

    @property
    def is_file(self):
        return self._is_file

    @is_file.setter
    def is_file(self, value):
        self._is_file = value

    @property
    def trigger_is_file(self):
        return self._trigger_is_file

    @trigger_is_file.setter
    def trigger_is_file(self, value):
        self._trigger_is_file = value

    @property
    def is_zipfile(self):
        return zipfile.is_zipfile(self.file_name)

    @property
    def trigger_is_zipfile(self):
        return zipfile.is_zipfile(self.trigger_name)

    @property
    def exists(self):
        return self._exist

    @exists.setter
    def exists(self, value):
        self._exist = value

    @property
    def file_size(self):
        return self._size

    @file_size.setter
    def file_size(self, value):
        self._size = value

    @property
    def trigger_exists(self):
        return self._trigger_exist

    @trigger_exists.setter
    def trigger_exists(self, value):
        self._trigger_exist = value

    @property
    def file_os(self):
        return self._fos

    @file_os.setter
    def file_os(self, value):
        self._fos = value

    @property
    def trigger_os(self):
        return self._tos

    @trigger_os.setter
    def trigger_os(self, value):
        self._tos = value

    @property
    def is_created_today(self):
        return self.file_create_date == File.TODAY

    @property
    def is_accessed_today(self):
        return self.file_access_date == File.TODAY

    @property
    def is_modified_today(self):
        return self.file_modified_date == File.TODAY

    @property
    def trigger_is_created_today(self):
        return self.trigger_create_date == File.TODAY

    @property
    def trigger_is_accessed_today(self):
        return self.trigger_access_date == File.TODAY

    @property
    def trigger_is_modified_today(self):
        return self.trigger_modified_date == File.TODAY

    @property
    def was_created_yesterday(self):
        return self.file_create_date == File.YESTERDAY

    @property
    def was_accessed_yesterday(self):
        return self.file_access_date == File.YESTERDAY

    @property
    def was_modified_yesterday(self):
        return self.file_modified_date == File.YESTERDAY

    @property
    def trigger_was_created_yesterday(self):
        return self.trigger_create_date == File.YESTERDAY

    @property
    def trigger_was_accessed_yesterday(self):
        return self.trigger_access_date == File.YESTERDAY

    @property
    def trigger_was_modified_yesterday(self):
        return self.trigger_modified_date == File.YESTERDAY

    @property
    def days_since_created(self):
        delta = File.TODAY - self.file_create_date
        return delta.days

    @property
    def days_since_accessed(self):
        delta = File.TODAY - self.file_access_date
        return delta.days

    @property
    def days_since_modified(self):
        delta = File.TODAY - self.file_modified_date
        return delta.days

    @property
    def days_since_created_trigger(self):
        delta = File.TODAY - self.trigger_create_date
        return delta.days

    @property
    def days_since_accessed_trigger(self):
        delta = File.TODAY - self.trigger_access_date
        return delta.days

    @property
    def days_since_modified_trigger(self):
        delta = File.TODAY - self.trigger_modified_date
        return delta.days

    @property
    def abs_path(self):
        return os.path.abspath(self.file_name)

    @property
    def dir_name(self):
        return os.path.dirname(self.file_name)

    @property
    def base_name(self):
        return os.path.basename(self.file_name)

    @property
    def extension(self):
        return os.path.splitext(self.file_name)[-1]

    @property
    def file_stem(self):
        return os.path.splitext(self.file_name)[0]

    @property
    def base_stem(self):
        b_stem = os.path.splitext(self.base_name)[0]
        self.logger.info("Base Stem -> {bs}".format(bs=b_stem), level=1)
        return b_stem

    @property
    def base_stem_without_date_suffix(self):
        suffix = self.base_stem
        if isinstance(self.suffix_meta, File.SuffixMeta):
            suffix = suffix[:self.suffix_meta.date_start]
        self.logger.info("Base Stem Without Date Suffix -> {wds}".format(wds=suffix), level=1)
        return suffix

    @property
    def files_and_triggers(self):
        file_trigger_deque = deque()
        if self.source_file_count != self.trigger_file_count:
            self.logger.info("Source File Count {sc} and Trigger File Count {tc} do not match. Stopping process."
                             .format(sc=str(self.source_file_count), tc=str(self.trigger_file_count)))
            return file_trigger_deque
        FileTrigger = namedtuple('FileTrigger', ['source_name', 'trigger_name'])
        for file in zip(self.files, self.triggers):
            file_name, trigger_name = file
            file_trigger = FileTrigger(source_name=file_name, trigger_name=trigger_name)
            file_trigger_deque.append(file_trigger)
        return file_trigger_deque

    def date_suffix_from_filename_string(self, string):
        date_suffix = File.base_stem_from_string(string)
        date_suffix = date_suffix[self.suffix_meta.date_start:self.suffix_meta.date_end]
        self.logger.info("Next Date to process -> {s1}".format(s1=date_suffix))
        return date_suffix

    @property
    def date_suffix(self):
        suffix = self.base_stem
        if isinstance(self.suffix_meta, File.SuffixMeta):
            suffix = suffix[self.suffix_meta.date_start:self.suffix_meta.date_end]
        self.logger.info("File Date Suffix -> {s1}".format(s1=suffix), level=1)
        return suffix

    @property
    def file_suffix_meta(self):
        NOT_A_DATE = object()
        FileSuffixMeta = namedtuple('FileSuffixMeta', ['is_a_date',
                                                       'suffix_date',
                                                       'base_stem_without_date'])
        suffix_meta = FileSuffixMeta(is_a_date=False,
                                     suffix_date=NOT_A_DATE,
                                     base_stem_without_date=self.base_stem)
        try:
            suffix_date = dp.parse(self.date_suffix)
            suffix_meta = FileSuffixMeta(is_a_date=True,
                                         suffix_date=suffix_date,
                                         base_stem_without_date=self.base_stem_without_date_suffix)
            self.logger.info("File Suffix Meta -> {fsm}".format(fsm=str(suffix_meta)), level=1)
        except ValueError as exc:
            pass
        self.logger.info("File Suffix Meta Final -> {fsm}".format(fsm=str(suffix_meta)))
        return suffix_meta

    def file_suffix_date(self, suffix_date=None):
        if suffix_date is None:
            suffix_date = File.TODAY
        elif isinstance(suffix_date, str):
            suffix_date = dp.parse(suffix_date)
        if self.file_suffix_meta.is_a_date:
            suffix_date = self.file_suffix_meta.suffix_date
        assert isinstance(suffix_date, datetime.datetime)
        return suffix_date

    def file_suffix_yyyymmdd(self, suffix_date=None):
        return self.file_suffix_date(suffix_date).strftime('%Y%m%d')

    def file_suffix_yyyy_mm_dd(self, suffix_date=None):
        return self.file_suffix_date(suffix_date).strftime('%Y-%m-%d')

    def file_name_yyyymmdd(self, suffix_date=None):
        file_name = self.file_name_delimiter.join([self.file_suffix_meta.base_stem_without_date,
                                                   self.file_suffix_yyyymmdd(suffix_date)])
        file_name += self.extension
        self.logger.info("File Name YYYYMMDD -> {fn}".format(fn=file_name), level=1)
        return file_name

    def file_name_yyyy_mm_dd(self, suffix_date=None):
        file_name = self.file_name_delimiter.join([self.file_suffix_meta.base_stem_without_date,
                                                   self.file_suffix_yyyy_mm_dd(suffix_date)])
        file_name += self.extension
        self.logger.info("File Name YYYY-MM-DD -> {fn}".format(fn=file_name), level=1)
        return file_name

    @property
    def file_name_with_suffix(self):
        file_name = self.base_name
        self.logger.info("File Name With Suffix as is -> {fn}".format(fn=file_name), level=1)
        return file_name

    @property
    def trigger_abs_path(self):
        return os.path.abspath(self.trigger_name)

    @property
    def trigger_dir_name(self):
        return os.path.dirname(self.trigger_name)

    @property
    def trigger_base_name(self):
        return os.path.basename(self.trigger_name)

    @property
    def trigger_extension(self):
        return os.path.splitext(self.trigger_name)[-1]

    @property
    def trigger_stem(self):
        return os.path.splitext(self.trigger_name)[0]

    @staticmethod
    def base_stem_from_string(string):
        b_name = os.path.basename(string)
        return os.path.splitext(b_name)[0]

    def get_suffix_meta(self, string):
        string = File.base_stem_from_string(string=string)
        self.logger.info("Date Pattern Position String -> {ostr}".format(ostr=str(string)), level=1)
        for ts_fmt, dte_len in File.TIMESTAMP_FORMATS.items():
            if ts_fmt in string:
                start = string.index(ts_fmt)
                end = start + dte_len
                suffix_end = start + len(ts_fmt)
                self.logger.info("Date Pattern Start-End-SuffixEnd -> {start}-{end}-{se}".
                                 format(start=str(start), end=str(end), se=str(suffix_end)), level=1)
                return File.SuffixMeta(date_start=start, date_end=end, suffix_end=suffix_end)
        for dte_fmt, dte_len in File.DATE_FORMATS.items():
            if dte_fmt in string:
                start = string.index(dte_fmt)
                end = start + dte_len
                suffix_end = start + len(dte_fmt)
                self.logger.info("Date Pattern Start-End-SuffixEnd -> {start}-{end}-{se}".
                                 format(start=str(start), end=str(end), se=str(suffix_end)), level=1)
                return File.SuffixMeta(date_start=start, date_end=end, suffix_end=suffix_end)
        return File.NO_DATE_SUFFIX

    def date_pattern_replacer(self, string):
        self.logger.info("Date Pattern Replacer Original String -> {ostr}".format(ostr=string), level=1)
        for dte_fmt in File.DATE_FORMATS.keys():
            if dte_fmt in string:
                string = string.replace(dte_fmt, '*')
        self.logger.info("Date Pattern Replacer New String -> {nstr}".format(nstr=string), level=1)
        return string

    def timestamp_pattern_replacer(self, string):
        self.logger.info("Time Stamp Pattern Replacer Original String -> {ostr}".format(ostr=string), level=1)
        for ts_fmt in File.TIMESTAMP_FORMATS.keys():
            if ts_fmt in string:
                string = string.replace(ts_fmt, '*')
        self.logger.info("Time Stamp Pattern Replacer New String -> {nstr}".format(nstr=string), level=1)
        return string

    def time_pattern_replacer(self, string):
        self.logger.info("Time Pattern Replacer Original String -> {ostr}".format(ostr=string), level=1)
        for time_fmt in File.TIME_FORMATS.keys():
            if time_fmt in string:
                string = string.replace(self.file_name_delimiter + time_fmt, '')
        self.logger.info("Time Pattern Replacer New String -> {nstr}".format(nstr=string), level=1)
        return string

    def create_posix_trigger(self, trigger_name):
        with open(trigger_name, 'w'):
            pass
        self.logger.info("Posix Trigger {tr} Created Successfully.".format(tr=str(trigger_name)))

    def create_hdfs_trigger(self, trigger_name):
        cmd = 'hdfs dfs -touch {trigger}'.format(trigger=trigger_name)
        result = Utils.run_cmd(cmd, logger=self.logger)
        self.logger.info("HDFS Trigger {tr} Creation Result {res}".format(tr=str(trigger_name), res=str(result)))

    @abc.abstractmethod
    def copy(self, target):
        raise NotImplementedError

    @abc.abstractmethod
    def move(self, target):
        raise NotImplementedError

    @abc.abstractmethod
    def remove(self):
        raise NotImplementedError

    @abc.abstractmethod
    def rename(self, new_name):
        raise NotImplementedError

    def __iter__(self):
        files_and_triggers = self.files_and_triggers
        while files_and_triggers:
            yield files_and_triggers.popleft()

    def __str__(self):
        return "File - {fn}, Trigger - {tn}".format(fn=self.file_name, tn=self.trigger_name)

    def __repr__(self):
        return "File - {fn}, Trigger - {tn}".format(fn=self.file_name, tn=self.trigger_name)


class PosixFile(File):
    def __init__(self, name, spark, logger, debug, trigger=None, file_name_delimiter=None):
        super(PosixFile, self).__init__(name=name,
                                        spark=spark,
                                        logger=logger,
                                        debug=debug,
                                        trigger=trigger,
                                        file_name_delimiter=file_name_delimiter)
        self._posix_file_properties()
        self._posix_trigger_properties()
        self.logger.info("PosixFile is initialised")

    def _posix_file_properties(self):
        file_state = os.stat(self.file_name)
        self.file_create_time = datetime.datetime.utcfromtimestamp(file_state.st_mtime)
        self.file_modified_time = datetime.datetime.utcfromtimestamp(file_state.st_mtime)
        self.file_access_time = datetime.datetime.utcfromtimestamp(file_state.st_atime)
        self.file_permissions = file_state.st_mode
        self.file_size = file_state.st_size
        self.is_file = os.path.isfile(self.file_name)
        self.is_directory = os.path.isdir(self.file_name)
        self.exists = os.path.exists(self.file_name)
        self.file_type = 'posix'

    def _posix_trigger_properties(self):
        trigger_state = os.stat(self.trigger_name)
        self.trigger_create_time = datetime.datetime.utcfromtimestamp(trigger_state.st_mtime)
        self.trigger_modified_time = datetime.datetime.utcfromtimestamp(trigger_state.st_mtime)
        self.trigger_access_time = datetime.datetime.utcfromtimestamp(trigger_state.st_atime)
        self.trigger_permissions = trigger_state.st_mode
        self.trigger_size = trigger_state.st_size
        self.trigger_is_file = os.path.isfile(self.trigger_name)
        self.trigger_is_directory = os.path.isdir(self.trigger_name)
        self.trigger_exists = os.path.exists(self.trigger_name)
        self.trigger_type = 'posix'

    def copy(self, target):
        try:
            shutil.copy(self.file_name, target)
            self.logger.info("Successful copying file from {src} to {dst}".format(src=self.file_name, dst=target))
            return os.path.join(target, self.base_name)
        except Exception as exc:
            self.logger.info("IOError while copying file {src} to {dst}".format(src=self.file_name, dst=target))

    def move(self, target):
        try:
            shutil.move(self.file_name, target)
            self.logger.info("Successful moving file from {src} to {dst}".format(src=self.file_name, dst=target))
        except Exception as exc:
            self.logger.info("IOError while moving file {src} to {dst}".format(src=self.file_name, dst=target))

    def remove(self):
        try:
            if self.is_file:
                os.unlink(self.file_name)
                self.logger.info("Successful removing file {src}".format(src=self.file_name))
            elif self.is_directory:
                shutil.rmtree(self.file_name)
                self.logger.info("Successful removing the directory {dir}".format(dir=self.file_name))
        except Exception as exc:
            self.logger.info("IOError while removing file {src}".format(src=self.file_name))

    def rename(self, new_name):
        try:
            os.rename(self.file_name, new_name)
            self.logger.info("File {src} renamed successfully to {nn}".format(src=self.file_name, nn=new_name))
        except Exception as exc:
            self.logger.info("File rename from {src} to {nn} failed".format(src=self.file_name, nn=new_name))

    def copy_trigger(self, target):
        try:
            shutil.copy(self.trigger_name, target)
            self.logger.info("Successful copying trigger from {src} to {dst}".format(src=self.trigger_name, dst=target))
            return os.path.join(target, self.trigger_name)
        except Exception as exc:
            self.logger.info("IOError while copying trigger {src} to {dst}".format(src=self.trigger_name, dst=target))

    def move_trigger(self, target):
        try:
            shutil.move(self.trigger_name, target)
            self.logger.info("Successful moving trigger from {src} to {dst}".format(src=self.trigger_name, dst=target))
        except Exception as exc:
            self.logger.info("IOError while moving trigger {src} to {dst}".format(src=self.trigger_name, dst=target))

    def remove_trigger(self):
        try:
            if self.trigger_is_file:
                os.unlink(self.trigger_name)
                self.logger.info("Successful removing trigger {src}".format(src=self.trigger_name))
        except Exception as exc:
            self.logger.info("IOError while removing trigger {src}".format(src=self.trigger_name))

    def rename_trigger(self, new_name):
        try:
            os.rename(self.trigger_name, new_name)
            self.logger.info("Trigger {src} renamed successfully to {nn}".format(src=self.trigger_name, nn=new_name))
        except Exception as exc:
            self.logger.info("Trigger rename from {src} to {nn} failed".format(src=self.trigger_name, nn=new_name))

    def copy_to_hdfs(self, source=None, target=None):
        source = self.name if source is None else source
        hdfs_copy = "hdfs dfs -put -f {source} {target}".format(source=source, target=target)
        try:
            res = Utils.run_cmd(hdfs_copy, logger=self.logger)
            self.logger.info("HDFS Copy Result {res}".format(res=str(res)))
        except Exception as exc:
            self.logger.info("HDFS Copy Failed Result {exc}".format(exc=str(exc)))


class PosixZipFile(PosixFile):
    NOT_A_MEMBER = object()
    ZipSuffixMeta = namedtuple('ZipSuffixMeta', ['is_a_date',
                                                 'suffix_date',
                                                 'suffix',
                                                 'base_stem_without_date'])

    def __init__(self, name, member, spark, logger, debug, trigger=None, file_name_delimiter=None):
        super(PosixZipFile, self).__init__(name=name,
                                           spark=spark,
                                           logger=logger,
                                           debug=debug,
                                           trigger=trigger,
                                           file_name_delimiter=file_name_delimiter)
        assert self.is_zipfile is True
        self.member = member
        self._zip_posix_file_properties()
        self.logger.info("PosixZipFile is initialised")

    def _zip_posix_file_properties(self):
        self.file_type = 'posix_zip'

    def is_a_member(self, member):
        member_info = self.members_info.get(member, PosixZipFile.NOT_A_MEMBER)
        return True if isinstance(member_info, zipfile.ZipInfo) else False

    @property
    def members_info(self):
        return self.zipfile_information

    @property
    def zipfile_information(self):
        with zipfile.ZipFile(self.file_name, mode='r') as archive:
            return dict(zip(archive.namelist(), archive.infolist()))

    def member_info(self, member, attribute):
        if self.is_a_member(member):
            return getattr(self.members_info.get(member), attribute)
        else:
            self.logger.info("{m} is not a member of Zip File {f}".format(m=member, f=self.name))
            return PosixZipFile.NOT_A_MEMBER

    @property
    def member_name(self):
        return self.member

    @property
    def modified_time(self):
        return dp.parse(str(self.member_info(member=self.member, attribute='date_time')))

    @property
    def modified_date(self):
        return self.modified_time.date()

    @property
    def access_time(self):
        return self.modified_time

    @property
    def access_date(self):
        return self.modified_date

    @property
    def create_time(self):
        return self.modified_time

    @property
    def create_date(self):
        return self.modified_date

    @property
    def base_name(self):
        return self.member_name

    @property
    def extension(self):
        return os.path.splitext(self.member_name)[-1]

    @property
    def file_stem(self):
        return os.path.splitext(self.member_name)[0]

    @property
    def zip_base_stem(self):
        base_name = os.path.basename(self.file_name)
        zb_stem = os.path.splitext(base_name)[0]
        self.logger.info("Zip Base Stem -> {zbt}".format(zbt=zb_stem), level=1)
        return zb_stem

    @property
    def zip_date_suffix(self):
        suffix = self.zip_base_stem
        if isinstance(self.suffix_meta, File.SuffixMeta):
            suffix = suffix[self.suffix_meta.date_start:self.suffix_meta.date_end]
        self.logger.info("Zip File Date Suffix -> {s1}".format(s1=suffix), level=1)
        return suffix

    @property
    def zip_file_suffix(self):
        suffix = self.zip_base_stem
        if isinstance(self.suffix_meta, File.SuffixMeta):
            suffix = suffix[self.suffix_meta.date_start:self.suffix_meta.suffix_end]
        self.logger.info("Zip File Suffix As is -> {s1}".format(s1=suffix), level=1)
        return suffix

    @property
    def member_base_stem(self):
        member_stem = self.base_stem
        self.logger.info("Member Base Stem As is -> {mbs}".format(mbs=member_stem), level=1)
        return member_stem

    @property
    def zip_suffix_meta(self):
        NOT_A_DATE = object()
        suffix_meta = PosixZipFile.ZipSuffixMeta(is_a_date=False,
                                                 suffix_date=NOT_A_DATE,
                                                 suffix=self.zip_file_suffix,
                                                 base_stem_without_date=self.member_base_stem)
        try:
            suffix_date = dp.parse(self.zip_date_suffix)
            suffix_meta = PosixZipFile.ZipSuffixMeta(is_a_date=True,
                                                     suffix_date=suffix_date,
                                                     suffix=self.zip_file_suffix,
                                                     base_stem_without_date=self.member_base_stem)
            self.logger.info("Zip Suffix Meta -> {sm}".format(sm=str(suffix_meta)), level=2)
        except ValueError as exc:
            pass
        self.logger.info("Zip Suffix Meta Final -> {sm}".format(sm=str(suffix_meta)))
        return suffix_meta

    def zip_suffix_date(self, suffix_date=None):
        if suffix_date is None:
            suffix_date = File.TODAY
        elif isinstance(suffix_date, str):
            suffix_date = dp.parse(suffix_date)
        if self.zip_suffix_meta.is_a_date:
            suffix_date = self.zip_suffix_meta.suffix_date
        assert isinstance(suffix_date, datetime.datetime)
        return suffix_date

    def zip_suffix_yyyymmdd(self, suffix_date=None):
        return self.zip_suffix_date(suffix_date).strftime('%Y%m%d')

    def zip_suffix_yyyy_mm_dd(self, suffix_date=None):
        return self.zip_suffix_date(suffix_date).strftime('%Y-%m-%d')

    def file_name_yyyymmdd(self, suffix_date=None):
        file_name = self.file_name_delimiter.join([self.zip_suffix_meta.base_stem_without_date,
                                                   self.zip_suffix_yyyymmdd(suffix_date)])
        file_name += self.extension
        self.logger.info("File Name YYYYMMDD -> {fn}".format(fn=file_name), level=1)
        return file_name

    def file_name_yyyy_mm_dd(self, suffix_date=None):
        file_name = self.file_name_delimiter.join([self.zip_suffix_meta.base_stem_without_date,
                                                   self.zip_suffix_yyyy_mm_dd(suffix_date)])
        file_name += self.extension
        self.logger.info("File Name YYYY-MM-DD -> {fn}".format(fn=file_name), level=1)
        return file_name

    @property
    def file_name_with_suffix(self):
        file_name = self.file_name_delimiter.join([self.zip_suffix_meta.base_stem_without_date,
                                                   self.zip_suffix_meta.suffix])
        file_name += self.extension
        self.logger.info("File Name with Zip Suffix -> {fn}".format(fn=file_name), level=1)
        return file_name

    @property
    def member_normal_size(self):
        return self.member_info(member=self.member, attribute='file_size')

    @property
    def member_compressed_size(self):
        return self.member_info(member=self.member, attribute='compress_size')

    @property
    def member_compress_type(self):
        return self.member_info(member=self.member, attribute='compress_type')

    def copy(self, target):
        with zipfile.ZipFile(self.file_name, mode='r') as archive:
            assert self.is_a_member(self.member) is True
            try:
                archive.extract(member=self.member, path=target)
                self.logger.info("Successful copying file {src} to {dst}".format(src=self.member, dst=target))
                return os.path.join(target, self.member)
            except Exception as exc:
                self.logger.info("IOError while copying file {src} to {dst}".format(src=self.member, dst=target))


class HDFSFile(File):
    NO_FILE_STATUS = object()

    def __init__(self, name, spark, logger, debug, trigger=None, file_name_delimiter=None):
        super(HDFSFile, self).__init__(name=name, spark=spark, logger=logger, debug=debug, trigger=trigger,
                                       file_name_delimiter=file_name_delimiter)
        self.file_status = HDFSFile.NO_FILE_STATUS
        self.file_type = 'hdfs'
        self._hdfs_file_properties()

    def _hdfs_file_properties(self):
        try:
            self.file_status = self.hdfs.getFileStatus(self.hdfs_path(self.file_name))
        except Exception as exc:
            self._exists = False
            exc_message = "HDFS Target File {fn} is not existing. Exc --> {e}".format(fn=self.file_name, e=str(exc))
            message = "HDFS Target File {fn} does not exist.".format(fn=self.file_name)
            self.logger.info(exc_message, level=1)
            self.logger.info(message)
            pass
        if self.file_status is not HDFSFile.NO_FILE_STATUS:
            self._exists = True
            self.is_file = self.file_status.isFile()
            self.is_directory = self.file_status.isDirectory()

    @property
    def existing_hdfs_file(self):
        if self.hdfs_file_status is HDFSFile.NO_FILE_STATUS:
            return False
        return self.hdfs_file_status.isFile()

    @property
    def existing_hdfs_directory(self):
        if self.hdfs_file_status is HDFSFile.NO_FILE_STATUS:
            return False
        return self.hdfs_file_status.isDirectory()

    @property
    def exists(self):
        if self.hdfs_file_status is HDFSFile.NO_FILE_STATUS:
            return False
        return True

    @property
    def hdfs_file_status(self):
        self.file_status = HDFSFile.NO_FILE_STATUS
        try:
            self.file_status = self.hdfs.getFileStatus(self.hdfs_path(self.file_name))
        except Exception as exc:
            message = "HDFS File {fn} IO Exception. Exc --> {e}".format(fn=self.file_name, e=str(exc))
            self.logger.info(message, level=1)
            pass
        return self.file_status

    def copy(self, target):
        pass

    def move(self, target):
        pass

    def remove(self):
        pass

    def rename(self, new_name):
        pass

    def touch(self, file_name):
        pass


class CommonProcessor(AMFMeta):
    NO_ARCHIVE_LOCATION = object()
    NO_MEMBER = object()
    NO_TRIGGER = object()
    NO_HEADER_INFO = object()
    REPORT_DELIMITER = ','
    PIPE = '|'

    def __init__(self, props, app_logger):
        self.props = props
        self.logger = app_logger
        self.spark = props.get('spark')
        self.debug = props.get('debug')
        self.processor = props.get('processor')
        self.archive = props.get('archive', False)
        self.overwrite = props.get('overwrite', False)
        self.start_date = props.get('start_date')
        self.end_date = props.get('end_date')
        self._process_config()

    def _process_config(self):
        self.config = self.props.get('aif_preprocess_config')
        self.file_details = self.config.get('file_details')
        assert isinstance(self.file_details, dict)
        source_name = self.file_details.get('source_file')
        trigger_name = self.file_details.get('source_trigger')
        source_member = self.file_details.get('source_member', CommonProcessor.NO_MEMBER)
        self.delimiter = self.file_details.get('file_delimiter', '|')
        self.file_name_delimiter = self.file_details.get('file_name_delimiter', File.FILE_NAME_DELIMITER)
        self.header_info = self.file_details.get('header', CommonProcessor.NO_HEADER_INFO)
        self.target_location = self.file_details.get('target_location')
        self.archive_location = self.file_details.get('archive_location', CommonProcessor.NO_ARCHIVE_LOCATION)
        self.report_location = self.file_details.get('report_location', self.archive_location)
        self.target_file = HDFSFile(name=self.target_location, spark=self.spark, logger=self.logger, debug=self.debug)
        self.skipped_files = dict()
        self.skipped_reasons = dict()
        self.report_record = self.initial_process_report
        if source_name.endswith('zip'):
            self.source_files = PosixZipFile(name=source_name,
                                             member=source_member,
                                             spark=self.spark,
                                             logger=self.logger,
                                             debug=self.debug,
                                             trigger=trigger_name,
                                             file_name_delimiter=self.file_name_delimiter)
        else:
            self.source_files = PosixFile(name=source_name,
                                          spark=self.spark,
                                          logger=self.logger,
                                          debug=self.debug,
                                          trigger=trigger_name,
                                          file_name_delimiter=self.file_name_delimiter)
        self.file_counter = Counter(records_read=0,
                                    trailer_read=0,
                                    headers_read=0,
                                    excluded=-1,
                                    headers_written=0,
                                    trailer_written=0,
                                    records_written=0
                                    )
        self.process_counter = Counter(source_files=0,
                                       trigger_files=0,
                                       source_files_processed=0,
                                       trigger_files_processed=0,
                                       source_files_skipped=0,
                                       trigger_files_skipped=0
                                       )
        self.logger.info("Common Processor is initialised. File Details -> {fd}".format(fd=str(self.file_details)))

    @abc.abstractmethod
    def meta_data_for_source(self, source, trigger):
        raise NotImplementedError

    @abc.abstractmethod
    def record_with_new_columns(self, record, meta):
        raise NotImplementedError

    @abc.abstractmethod
    def record_to_be_excluded(self, record):
        raise NotImplementedError

    def formatted_record(self, record):
        record = record.decode(errors='ignore')
        formatted_record = str(record).replace('\r\n', '').replace('\n', '')
        self.logger.info("Formatted Record -> {fr}".format(fr=formatted_record), level=2)
        return formatted_record

    @property
    def class_name(self):
        return self.__class__.__name__

    @property
    def source_to_be_archived(self):
        return self.archive

    @property
    def target_hdfs_file_exists(self):
        if self.overwrite:
            return False
        if self.target_file.existing_hdfs_file:
            self.target_file_already_exists_message()
            self.process_report_record = {'skipped_reason': 'Target HDFS File Exists already'}
            return True
        return False

    def header_mismatch(self, source):
        if self.header_info is CommonProcessor.NO_HEADER_INFO:
            return False
        expected_header = self.header_info.lower().replace(self.delimiter, CommonProcessor.PIPE)
        source_file = open(source, 'rb')
        actual_header = self.formatted_record(next(source_file)).lower().replace(self.delimiter, CommonProcessor.PIPE)
        source_file.close()
        if actual_header == expected_header:
            self.logger.info("Header Validation is successful for file {fn}".format(fn=self.source_files.file_name))
            return False
        skipped_reason = 'Header Mismatch. Expected -> {eh} <- Actual -> {ah} <-'.format(eh=expected_header,
                                                                                         ah=actual_header)
        self.logger.info(skipped_reason)
        self.header_mismatch_message()
        self.process_counter['source_files_skipped'] += 1
        self.process_counter['trigger_files_skipped'] += 1
        self.skipped_files[self.source_files.file_name] = self.source_files.trigger_name
        self.process_report_record = {'skipped_reason': skipped_reason}
        return True

    @property
    def member_file_is_missing(self):
        if self.source_files.file_type == 'posix_zip':
            if not self.source_files.is_a_member(self.source_files.member):
                self.file_process_missing_member_message()
                self.process_report_record = {'skipped_reason': 'Member file is missing in Zip File'}
                return True
        return False

    @property
    def source_and_trigger_are_same(self):
        if self.source_files.file_name == self.source_files.trigger_name:
            return True
        return False

    @property
    def source_and_trigger_are_different(self):
        if self.source_files.file_name != self.source_files.trigger_name:
            return True
        return False

    @property
    def outside_process_date_range(self):
        self.process_date_range_check_message()
        file_date = self.source_files.date_suffix_from_filename_string(string=self.source_files.file_name)
        file_date = file_date.replace('-', '').replace('_', '')
        if isinstance(file_date, str):
            file_date = dp.parse(file_date)
        assert isinstance(file_date, datetime.datetime)
        if file_date < self.start_date or file_date > self.end_date:
            self.process_date_range_skip_message()
            self.process_report_record = {'skipped_reason': 'File Date Outside Process Date Range'}
            return True
        return False

    @property
    def file_date_not_matching_trigger_date(self):
        if self.source_and_trigger_are_same:
            return False
        file_date_suffix = self.source_files.date_suffix_from_filename_string(string=self.source_files.file_name)
        self.date_matching_files_message()
        if file_date_suffix not in self.source_files.trigger_name:
            self.file_process_skip_message()
            self.process_report_record = {'skipped_reason': 'File Date not matching Trigger Date'}
            return True
        return False

    @property
    def file_to_be_skipped(self):
        if self.outside_process_date_range or self.target_hdfs_file_exists or self.member_file_is_missing or \
                self.file_date_not_matching_trigger_date:
            self.process_counter['source_files_skipped'] += 1
            self.process_counter['trigger_files_skipped'] += 1
            self.skipped_files[self.source_files.file_name] = self.source_files.trigger_name
            return True
        return False

    @property
    def trigger_file_date(self):
        trigger_date = File.YYYYMMDD
        if self.source_files.file_type == 'posix':
            trigger_date = self.source_files.file_suffix_yyyymmdd()
        elif self.source_files.file_type == 'posix_zip':
            trigger_date = self.source_files.zip_suffix_yyyymmdd()
        self.logger.info("Trigger File Date from Source -> {tfd}".format(tfd=trigger_date))
        return trigger_date

    def old_new_record_logger(self, record, meta, new_record, level):
        self.logger.info("Old Record -> {old}".format(old=str(record)), level=level)
        self.logger.info("Meta Data to add -> {md}".format(md=str(meta)), level=level)
        self.logger.info("New Record -> {new}".format(new=str(new_record)), level=level)

    def final_record_writer_logger(self, record, new_record, final_record, level):
        self.logger.info("Old Record -> {old}".format(old=str(record)), level=level)
        self.logger.info("New Record -> {new}".format(new=str(new_record)), level=level)
        self.logger.info("Final Record Dict -> {frd}".format(frd=str(final_record)), level=level)

    def date_matching_files_message(self):
        self.logger.info(self.processor + " Checking if source and trigger file are for same date. "
                                          "File -> {fn} Trigger -> {tn} "
                         .format(fn=self.source_files.file_name, tn=self.source_files.trigger_name))

    def process_date_range_check_message(self):
        self.logger.info(self.processor + " Checking if source file date is within process date range. "
                                          "File -> {fn} Process Range -> {sdt}-{edt} "
                         .format(fn=self.source_files.file_name, sdt=self.start_date, edt=self.end_date))

    def file_process_start_message(self):
        self.logger.info(self.processor + " File Processing Started. File -> {fn} Trigger -> {tn} "
                         .format(fn=self.source_files.file_name, tn=self.source_files.trigger_name))

    def file_process_skip_message(self):
        message = " File Processing Skipped due to date mismatch. File -> {fn} Trigger -> {tn} " \
            .format(fn=self.source_files.file_name, tn=self.source_files.trigger_name)
        self.skipped_reasons[self.source_files.file_name] = message
        self.logger.info(self.processor + message)

    def process_date_range_skip_message(self):
        message = " Source File Date outside Process Date Range. Skipping the process. Source File -> {fn}. " \
                  "Process Date Range -> {sdt}-{edt} ".format(fn=self.source_files.file_name, sdt=self.start_date,
                                                              edt=self.end_date)
        self.skipped_reasons[self.source_files.file_name] = message
        self.logger.info(self.processor + message)

    def target_file_already_exists_message(self):
        message = " Target HDFS File exists already. Skipping the process. Source File -> {fn}. Target File -> {tfn} " \
            .format(tfn=self.target_file.file_name, fn=self.source_files.file_name)
        self.skipped_reasons[self.source_files.file_name] = message
        self.logger.info(self.processor + message)

    def header_mismatch_message(self):
        message = " Header Mismatch. Skipping the process. Source File -> {fn}. Trigger -> {tn} " \
            .format(tn=self.source_files.trigger_name, fn=self.source_files.file_name)
        self.skipped_reasons[self.source_files.file_name] = message
        self.logger.info(self.processor + message)

    def file_process_missing_member_message(self):
        message = " File Processing Skipped due to missing member file. File -> {fn} Member -> {mn} " \
            .format(fn=self.source_files.file_name, mn=self.source_files.member)
        self.skipped_reasons[self.source_files.file_name] = message
        self.logger.info(self.processor + message)

    def file_summary(self):
        self.logger.info(self.processor + " File Processing Complete. File -> {fn} Trigger -> {tn}\n "
                                          "File Process Summary -> {summary}.\n Overall Summary -> {osu}."
                         .format(fn=self.source_files.file_name,
                                 tn=self.source_files.trigger_name,
                                 summary=str(self.file_counter),
                                 osu=str(self.process_counter)))

    def process_summary(self):
        self.logger.info(self.processor + " Final Processing Complete. Final Process Summary -> {summary}.\n "
                                          "Skipped Files -> {sf},\n Skipped Reasons -> {sr}"
                         .format(summary=str(self.process_counter),
                                 sf=str(self.skipped_files),
                                 sr=str(self.skipped_reasons)))

    @property
    def process_report_record(self):
        return self.report_record

    @process_report_record.setter
    def process_report_record(self, value):
        assert isinstance(value, dict)
        self.report_record.update(value)

    @property
    def process_report_header(self):
        return ['source_file',
                'trigger_file',
                'records_read',
                'headers_read',
                'trailer_read',
                'headers_written',
                'trailer_written',
                'records_written',
                'excluded',
                'file_processed',
                'file_skipped',
                'skipped_reason']

    @property
    def initial_process_report(self):
        return {column: '' for column in self.process_report_header}

    @property
    def target_report_on_hdfs(self):
        target_report = '_'.join([self.source_files.base_stem_without_date_suffix,
                                  'Process_Summary',
                                  File.CURRENT_TIME_STRING])
        target_report += '.csv'
        target_report = os.path.join(self.report_location, target_report)
        return target_report

    def run(self, source_work, trigger_work, work_dir):
        self.file_process_start_message()
        meta_data = self.meta_data_for_source(source=source_work, trigger=trigger_work)
        final_file = os.path.join(work_dir, 'final_' + self.source_files.base_name)
        target_file = os.path.join(self.target_location,
                                   self.source_files.file_name_with_suffix)
        with open(source_work, 'rb') as source_csv, open(final_file, 'wt') as final_csv:
            final_writer = csv.DictWriter(final_csv, delimiter=self.delimiter, fieldnames=meta_data.header)
            final_writer.writeheader()
            self.file_counter['headers_written'] += 1
            self.file_counter['records_written'] += 1
            for record in source_csv:
                record = self.formatted_record(record=record)
                if self.record_to_be_excluded(record=record):
                    self.file_counter['excluded'] += 1
                    continue
                new_record = self.record_with_new_columns(record=record, meta=meta_data)
                new_record = new_record.split(self.delimiter)
                final_record = dict(zip(meta_data.header, new_record))
                self.final_record_writer_logger(record=record,
                                                new_record=new_record,
                                                final_record=final_record,
                                                level=2)
                final_writer.writerow(final_record)
                self.file_counter['records_written'] += 1
        self.source_files.copy_to_hdfs(source=final_file, target=target_file)
        if self.source_to_be_archived:
            self.source_files.copy_to_hdfs(target=self.archive_location)
        self.file_summary()
        self.process_report_record = self.file_counter
        self.file_counter.clear()

    def process(self):
        self.logger.info("{prc} Processor started".format(prc=self.processor))
        self.process_counter['source_files'] += self.source_files.source_file_count
        self.process_counter['trigger_files'] += self.source_files.trigger_file_count
        with Utils.temporary_text_file(prefix='aif_preprocess_', suffix='.csv', logger=self.logger) as summary_rpt:
            self.logger.info('AIF Pre Process Report Temporary File -> {tf}'.format(tf=str(summary_rpt)), level=1)
            with open(summary_rpt, 'wt') as summary_csv:
                summary_writer = csv.DictWriter(summary_csv, delimiter=CommonProcessor.REPORT_DELIMITER,
                                                fieldnames=self.process_report_header)
                summary_writer.writeheader()
                for file_trigger in self.source_files:
                    self.process_report_record = self.initial_process_report
                    self.source_files.file_name = file_trigger.source_name
                    self.source_files.trigger_name = file_trigger.trigger_name
                    target_file = os.path.join(self.target_location,
                                               self.source_files.file_name_with_suffix)
                    self.target_file.file_name = target_file
                    self.process_report_record = {'source_file': self.source_files.file_name,
                                                  'trigger_file': self.source_files.trigger_name}
                    if self.file_to_be_skipped:
                        self.process_report_record = {'file_skipped': 'Yes',
                                                      'file_processed': 'No'}
                        summary_writer.writerow(self.process_report_record)
                    else:
                        with Utils.temporary_directory(prefix=self.processor, suffix='_work',
                                                       logger=self.logger) as work_dir:
                            source_work = self.source_files.copy(target=work_dir)
                            if self.header_mismatch(source_work):
                                self.process_report_record = {'file_skipped': 'Yes',
                                                              'file_processed': 'No'}
                                summary_writer.writerow(self.process_report_record)
                            else:
                                trigger_work = CommonProcessor.NO_TRIGGER
                                if self.source_and_trigger_are_different:
                                    trigger_work = self.source_files.copy_trigger(target=work_dir)
                                self.run(source_work, trigger_work, work_dir)
                                self.process_counter['source_files_processed'] += 1
                                self.process_counter['trigger_files_processed'] += 1
                                self.process_report_record = {'file_skipped': 'No',
                                                              'file_processed': 'Yes'}
                                summary_writer.writerow(self.process_report_record)
            self.source_files.copy_to_hdfs(source=summary_rpt, target=self.target_report_on_hdfs)
            self.process_summary()


class BSmartProcessor(CommonProcessor):

    def __init__(self, props, app_logger):
        super(BSmartProcessor, self).__init__(props=props, app_logger=app_logger)
        self.logger.info("{prc} Processor is initialised. File Details -> {fd}"
                         .format(prc=self.processor, fd=str(self.file_details)))

    def meta_data_for_source(self, source, trigger):
        trigger_file_date = self.trigger_file_date
        trailer_start_time = self.source_files.YYYYMMDD
        trailer_end_time = self.source_files.YYYYMMDD
        data_period_days = 1
        header = ''
        MetaData = namedtuple('MetaData', ['trigger_date', 'trailer_start', 'trailer_end', 'days', 'header'])
        additional_columns = ['triggerFileDate', 'trailerStartTime', 'trailerEndTime', 'dataPeriodDays']

        if self.source_and_trigger_are_different and isinstance(trigger, str):
            with open(trigger, 'rb') as trigger_wk:
                for trigger_record in trigger_wk:
                    trigger_record = self.formatted_record(record=trigger_record)
                    self.logger.info("Trigger Record -> {tr}".format(tr=str(trigger_record)), level=2)
                    if trigger_record.lower().startswith('data update date'):
                        trigger_file_date = dp.parse(trigger_record.split(',')[-1]).strftime('%Y%m%d')
                        self.logger.info("Trigger File Date from Trigger -> {td}".format(td=str(trigger_file_date)))

        with open(source, 'rb') as src_wk:
            for src_record in src_wk:
                src_record = self.formatted_record(record=src_record)
                self.logger.info("Source Record -> {tr}".format(tr=src_record), level=2)
                self.file_counter['records_read'] += 1
                if src_record.startswith('H'):
                    self.file_counter['headers_read'] += 1
                if src_record.startswith('H1'):
                    header = str(src_record).split(self.delimiter)
                    for column in additional_columns:
                        header.append(column)
                if src_record.startswith('99'):
                    self.file_counter['trailer_read'] += 1
                    start_time = dp.parse(src_record.split(self.delimiter)[1].replace('_', ' '))
                    end_time = dp.parse(src_record.split(self.delimiter)[3].replace('_', ' '))
                    delta_days = end_time.date() - start_time.date() + datetime.timedelta(days=1)
                    data_period_days = str(delta_days.days)
                    trailer_start_time = start_time.strftime('%Y-%m-%d %H:%M:%S')
                    trailer_end_time = end_time.strftime('%Y-%m-%d %H:%M:%S')
            meta_data = MetaData(trigger_date=trigger_file_date,
                                 trailer_start=trailer_start_time,
                                 trailer_end=trailer_end_time,
                                 days=data_period_days,
                                 header=header)
            self.logger.info("{prc} Meta Data -> {md}".format(prc=self.processor, md=str(meta_data)))
            return meta_data

    def record_with_new_columns(self, record, meta):
        new_record = self.delimiter.join([str(record),
                                          meta.trigger_date,
                                          meta.trailer_start,
                                          meta.trailer_end,
                                          str(meta.days)])
        self.old_new_record_logger(record=record, meta=meta, new_record=new_record, level=2)
        return new_record

    def record_to_be_excluded(self, record):
        if record.startswith('H') or record.startswith('99'):
            return True
        return False


class BSmartSingleHeader(CommonProcessor):

    def __init__(self, props, app_logger):
        super(BSmartSingleHeader, self).__init__(props=props, app_logger=app_logger)
        self.logger.info("{prc} Processor is initialised. File Details -> {fd}".
                         format(prc=self.processor, fd=str(self.file_details)))

    def meta_data_for_source(self, source, trigger):
        trigger_file_date = self.trigger_file_date
        header = ''
        MetaData = namedtuple('MetaData', ['trigger_date', 'header'])
        additional_columns = ['triggerFileDate']
        if self.source_and_trigger_are_different and isinstance(trigger, str):
            with open(trigger, 'rb') as trigger_wk:
                for trigger_record in trigger_wk:
                    trigger_record = self.formatted_record(record=trigger_record)
                    self.logger.info("Trigger Record -> {tr}".format(tr=str(trigger_record)), level=2)
                    if trigger_record.lower().startswith('data update date'):
                        trigger_file_date = dp.parse(trigger_record.split(',')[-1]).strftime('%Y%m%d')
                        self.logger.info("Trigger File Date from Trigger -> {td}".format(td=str(trigger_file_date)))

        with open(source, 'rb') as src_wk:
            for src_record in src_wk:
                src_record = self.formatted_record(record=src_record)
                self.logger.info("Source Record -> {tr}".format(tr=src_record), level=2)
                self.file_counter['records_read'] += 1
                if src_record.startswith('H'):
                    self.file_counter['headers_read'] += 1
                    header = str(src_record).split(self.delimiter)
                    header = [element.replace(" ", "_") for element in header]
                    header = [element.replace(".", "") for element in header]
                    header = [element.replace("(", "").replace(")", "") for element in header]
                    for column in additional_columns:
                        header.append(column)
                if src_record.startswith('T'):
                    self.file_counter['trailer_read'] += 1
            meta_data = MetaData(trigger_date=trigger_file_date,
                                 header=header)
            self.logger.info("{prc} Meta Data -> {md}".format(prc=self.processor, md=str(meta_data)))
            return meta_data

    def record_with_new_columns(self, record, meta):
        new_record = self.delimiter.join([str(record),
                                          meta.trigger_date])
        self.old_new_record_logger(record=record, meta=meta, new_record=new_record, level=2)
        return new_record

    def record_to_be_excluded(self, record):
        if record.startswith('H') or record.startswith('T'):
            return True
        return False


class ZircoProcessor(CommonProcessor):

    def __init__(self, props, app_logger):
        super(ZircoProcessor, self).__init__(props=props, app_logger=app_logger)
        self.logger.info("{prc} Processor is initialised. File Details -> {fd}"
                         .format(prc=self.processor, fd=str(self.file_details)))

    def meta_data_for_source(self, source, trigger):
        header = 'company_name~rts_folder_id~rts_policy_no~issue_dt~occup_type~no_of_pages~document_name~customer_name~mailpack_id~postal_address~postal_barcode'
        MetaData = namedtuple('MetaData', ['header'])

        with open(source, 'rb') as src_wk:
            for src_record in src_wk:
                src_record = self.formatted_record(record=src_record)
                self.logger.info("Source Record -> {tr}".format(tr=src_record), level=2)
                self.file_counter['records_read'] += 1

                if src_record.upper().startswith('ALLIANZ_RTS') or src_record.upper().startswith(
                        'ALLIANZ_CTP_RTS') or src_record.upper().startswith('ALLIANZ_UPC_RTS'):
                    self.file_counter['headers_read'] += 1
                    header = header.split(self.delimiter)
                elif self.delimiter not in src_record:
                    if len(src_record) == 0 or src_record.isdigit():
                        self.file_counter['trailer_read'] += 1

            meta_data = MetaData(header=header)
            self.logger.info("{prc} Meta Data -> {md}".format(prc=self.processor, md=str(meta_data)))
            return meta_data

    def record_with_new_columns(self, record, meta):
        new_record = str(record)
        self.old_new_record_logger(record=record, meta=meta, new_record=new_record, level=2)
        return new_record

    def record_to_be_excluded(self, record):
        if self.delimiter not in record:
            return True
        return False


class AMFParser(object):

    def __init__(self, props, app_logger):
        self.props = props
        self.logger = app_logger

    @property
    def amf_props(self):
        return self.props

    @amf_props.setter
    def amf_props(self, props):
        self.props = props

    @property
    def amf_logger(self):
        return self.logger

    @amf_logger.setter
    def amf_logger(self, logger):
        self.logger = logger

    def amf_common_properties(self, spark, sc, args):
        self.logger.info("Setting Common Properties needed for AIF Preprocessing")
        os.environ['PYTHON_EGG_CACHE'] = '/tmp/.python-eggs'
        self.props['spark'] = spark
        self.props['sc'] = sc
        self.props['hostname'] = socket.gethostname()
        self.props['APP_ID'] = sc.applicationId
        self.props['job_user_id'] = getpass.getuser()
        self.props['job_tracker'] = dict()
        self.props['debug'] = args.debug
        self.props['archive'] = args.archive
        self.props['overwrite'] = args.overwrite_output
        self.props['start_date'] = dp.parse(args.start_date)
        self.props['end_date'] = dp.parse(args.end_date)
        self.props['file_process_config'] = args.file_process_config
        self.props['storage_conf'] = args.storage_conf
        self.props['processor'] = args.processor
        self.props['encoding'] = args.encoding
        process_config = self._input_from_args(args.file_process_config, 'aif_preprocess_config', args, spark, sc)
        assert isinstance(process_config, dict)
        fr_dict = self._find_replace_strings_as_dict(fr_strings=args.find_replace)
        process_config = self.__string_replacer(fr_dict=fr_dict, string=process_config)
        self.props['aif_preprocess_config'] = process_config
        self.props['file_details'] = process_config.get('file_details')
        self.logger.log_level = args.debug
        self.logger.info("AMF Common Properties set for AIF Preprocessing")

    def _get_yaml_config(self, args, spark, sc, config_file, print_contents=False):
        azure_storage, storage_env_prop, cloud_storage = self._get_azure_storage_conf(args, spark, sc)
        assert isinstance(config_file, str)
        with open(config_file, 'r') as handle:
            try:
                config_data = yaml.safe_load(handle)
            except Exception as e:
                self.logger.error("YAML Load ERROR:", str(e))
                sys.exit(1)

        if azure_storage.storage_name:
            print("Storage name:", azure_storage.storage_name)
            print("Datahub url:", azure_storage.driver_url_datahub)
            config_data = azure_storage.append_storage_driver(config_data,
                                                              find=storage_env_prop.get(cloud_storage).get(
                                                                  "path_pattern"),
                                                              file_type="yaml",
                                                              url_type=azure_storage.driver_url_datahub)
        if print_contents:
            print(config_data)
        return config_data

    def _input_from_args(self, input_args, input_type, args, spark, sc):
        FILE_EXTENSION = '.yaml'
        final_args = ''
        if isinstance(input_args, str):
            if input_args.endswith(FILE_EXTENSION):
                config = self._get_yaml_config(args, spark, sc, config_file=input_args)
                final_args = config.get(input_type)
        self.logger.info("AIF Preprocessing - Given Input {typ} -> {args}".format(typ=input_type, args=final_args))
        return final_args

    def _get_azure_storage_conf(self, args, spark, sc):
        storage_env_prop = {}
        with open(args.storage_conf, 'r') as con:
            try:
                storage_env_prop = yaml.safe_load(con)
            except yaml.YAMLError as exc:
                sys.exit("Error: loading YAML failed" + args.storage_conf)

        cloud_storage = next(iter(storage_env_prop))
        storage_prop = storage_env_prop.get(cloud_storage)

        if storage_prop and storage_env_prop.get(cloud_storage).get(args.env.upper()):
            storage_prop.update(storage_env_prop.get(cloud_storage).get(args.env.upper()))
        else:
            sys.exit("Error: storage properties configuration is missing required keys")
        storage_prop.update({"sc": sc, "hc": spark})
        storage_function = cloud_storage.capitalize() + "Storage"

        try:
            storage = globals().get(storage_function)(cloud_storage, storage_prop)
        except TypeError as e:
            sys.exit("Error: Root key of storage property is incorrect: " + str(e))
        return storage, storage_env_prop, cloud_storage

    def _find_replace_strings_as_dict(self, fr_strings):
        self.logger.info("Find Replace Strings Passed ->" + str(fr_strings))
        self.logger.info("Find Replace Strings Type ->" + str(type(fr_strings)))
        fr_strings_details = dict()
        if isinstance(fr_strings, list):
            for fr_string in fr_strings:
                fr_strings_details.update({k[0]: k[1] for k in [fr_str.split('=') for fr_str in fr_string]})
        elif isinstance(fr_strings, dict):
            fr_strings_details.update(fr_strings)
        self.logger.info("Find Replace Strings Processed ->" + str(fr_strings_details))
        self.logger.info("Find Replace Strings Processed Type ->" + str(type(fr_strings_details)))
        return fr_strings_details

    def __string_replacer(self, fr_dict, string):
        old_string = str(string)
        new_string = old_string
        self.logger.info("String Replacer Old Value ->" + old_string)
        for pattern, replacement in fr_dict.items():
            new_string = re.sub(pattern=pattern, repl=replacement, string=new_string, flags=re.IGNORECASE)
        self.logger.info("String Replacer New Value ->" + new_string)
        return ast.literal_eval(new_string)


class Processors(object):
    def __init__(self, props, app_logger):
        self.props = props
        self.logger = app_logger
        self.logger.info("Processors Dispatch Initialised")

    def dispatch(self, processor):
        getattr(self, processor)()

    def bsmart(self):
        self.logger.info("BSmart Preprocessing Started")
        processor = BSmartProcessor(props=self.props, app_logger=self.logger)
        processor.process()

    def bsmart_single_header(self):
        self.logger.info("BSmart Single Header Preprocessing Started")
        processor = BSmartSingleHeader(props=self.props, app_logger=self.logger)
        processor.process()

    def zirco(self):
        self.logger.info("Zirco Preprocessing Started")
        processor = ZircoProcessor(props=self.props, app_logger=self.logger)
        processor.process()


def argument_parser(spark, sc, props, app_logger):
    parser = argparse.ArgumentParser(description='AIF Pre Processor')
    parser.add_argument('--file_process_config', action="store", required=True,
                        help="provide fullpath of FileList config file on HDFS.")
    parser.add_argument('--storage_conf', action="store", required=True,
                        help="provide Storage conf file name.")
    parser.add_argument('--find_replace', action='append', nargs='*', required=True,
                        help="Provide find and replace strings for AIF Preprocess Config file.")
    parser.add_argument('--archive', action='store_true', help="Whether to archive source file or not")
    parser.add_argument('--overwrite_output', action='store_true', help="Whether to overwrite existing output or not")
    parser.add_argument('--start_date', action="store", default='1970-01-01',
                        help="Process files from this date onwards")
    parser.add_argument('--end_date', action="store", default='9999-12-31', help="Process files until this date")
    parser.add_argument('--debug', default=0, type=int,
                        help="Turn on debug mode for additional logs. Valid values [1-3]")
    parser.add_argument('--processor', action="store", required=True,
                        help="Process Module to call")
    parser.add_argument('--encoding', action="store", default='utf-8', type=str, help="Encoding to use during I/O")
    parser.add_argument('--env', help='Provide environment [DEV, QA, PRD, UAT]', required=True)
    args = parser.parse_args()
    amf_parser = AMFParser(props=props, app_logger=app_logger)
    amf_parser.amf_common_properties(spark=spark, sc=sc, args=args)
    processor = Processors(props=amf_parser.props, app_logger=amf_parser.logger)
    processor.dispatch(args.processor)


def main():
    app_name = 'AIF_Pre_Processor'
    amf_session = AMFSparkSession(app_name)
    sc, spark = amf_session.get_sc_spark()
    app_logger = Log4j(spark)
    app_logger.info("****** {svc} Logging Initiated*******".format(svc=app_name))
    app_logger.info("{svc} Name: {name}".format(svc=app_name, name=app_name))
    props = dict()
    argument_parser(spark=spark, sc=sc, props=props, app_logger=app_logger)
    spark.stop()


if __name__ == "__main__":
    main()