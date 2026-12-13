import re
import sys
from abc import ABC, abstractmethod

import yaml


class CloudStorage(ABC):
    def __init__(self, storage_name):
        self._storage_name = storage_name

    @property
    def storage_name(self):
        return self._storage_name

    @storage_name.setter
    def storage_name(self, value):
        self._storage_name = value

    @property
    @abstractmethod
    def driver_url_datahub(self):
        pass

    @driver_url_datahub.setter
    @abstractmethod
    def driver_url_datahub(self, value):
        pass

    @property
    @abstractmethod
    def driver_url_outbound(self):
        pass

    @driver_url_outbound.setter
    @abstractmethod
    def driver_url_outbound(self, value):
        pass

    @abstractmethod
    def append_storage_driver(self, source, find, file_type, url_type):
        pass

    def connect_vault_store(self):
        pass

    @abstractmethod
    def get_hadoop_config_datahub(self):
        pass



class S3Storage(CloudStorage):
    def __init__(self, storage, prop):
        super().__init__(storage)
        # Initialize S3 client or use boto3 here


class AzureStorage(CloudStorage):
    def __init__(self, storage, prop):
        super().__init__(storage)
        self._driver_url_inbound = prop.get('url')
        self._driver_url_datahub = prop.get('url')
        self._driver_url_outbound = prop.get('url')
        self.prop = prop
        self.sc = prop.get('sc')
        self._hadoopjvm = self.sc._jvm.org.apache.hadoop
        self._hadoop_conf = self._hadoopjvm.conf.Configuration()
        self._hadoopfs = self._hadoopjvm.fs.FileSystem.get(self._hadoop_conf)

    _instances = {}

    def __new__(cls, *args, **kwargs):
        if cls not in cls._instances:
            cls._instances[cls] = super(AzureStorage, cls).__new__(cls)
        return cls._instances[cls]

    @property
    def driver_url_inbound(self):
        self._driver_url_inbound = self._driver_url_inbound.replace("{container}", self.prop.get("inbound.container")) \
            .replace("{storage_account}", self.prop.get("inbound.storage"))
        return self._driver_url_inbound

    @driver_url_inbound.setter
    def driver_url_inbound(self, value):
        if self._driver_url_inbound:
            print("url assigned from the property file")
        else:
            sys.exit("Error: URL is not defined in yaml configuration")

    @property
    def driver_url_datahub(self):
        self._driver_url_datahub = self._driver_url_datahub.replace("{container}", self.prop.get("datahub.container"))\
            .replace("{storage_account}", self.prop.get("datahub.storage"))
        return self._driver_url_datahub

    @driver_url_datahub.setter
    def driver_url_datahub(self, value):
        if self._driver_url_datahub:
            print("url assigned from the property file")
        else:
            sys.exit("Error: URL is not defined in yaml configuration")

    @property
    def driver_url_outbound(self):
        self._driver_url_outbound = self._driver_url_outbound.replace("{container}", self.prop.get("outbound.container"))\
            .replace("{storage_account}", self.prop.get("outbound.storage"))
        return self._driver_url_outbound

    @driver_url_outbound.setter
    def driver_url_outbound(self, value):
        if self._driver_url_outbound:
            print("url assigned from the property file")
        else:
            sys.exit("Error: URL is not defined in yaml configuration")

    @property
    def hadoopjvm(self):
        return self.sc._jvm.org.apache.hadoop

    @hadoopjvm.setter
    def hadoopjvm(self, value):
        if not self.sc:
            sys.exit("Error: spark context is not initiated")

    @property
    def hadoop_conf(self):
        self._hadoop_conf.set('fs.defaultFS', self.driver_url_datahub)
        return self._hadoop_conf

    @hadoop_conf.setter
    def hadoop_conf(self, value):
        if not self.hadoopjvm:
            sys.exit("Error: hadoop jvm is not initiated")

    @property
    def hadoopfs(self):
        return self._hadoopjvm.fs.FileSystem.get(self.hadoop_conf)

    @hadoopfs.setter
    def hadoopfs(self, value):
        if not self.hadoop_conf:
            sys.exit("Error: hadoop_conf is not initiated")

    def _process_replace(self, source, find, file_type, url_type):
        self.native_driver = self.prop.get("native_driver", "hdfs")
        try:
            for pattern in find:
                if pattern.__contains__(self.native_driver):
                    pattern = re.search(r"({}://)(\w+)".format(self.native_driver), pattern).group(0)
                    source = AzureStorage._string_replace(str(source), pattern, "")
                else:
                    replace_pattern = url_type + pattern
                    source = AzureStorage._string_replace(str(source), pattern, replace_pattern)
            source = yaml.safe_load(source)
        except yaml.YAMLError as exc:
            sys.exit("Error: The {file} load failed after storage path replacement".format(file=file_type))
        return source

    @classmethod
    def _string_replace(cls, source, find, replace, replace_type="str"):
        if replace_type == "str":
            return source.replace(find, replace)
        elif replace_type == "regex":
            return re.sub(find, replace, source)

    def append_storage_driver(self, source, find, file_type, url_type):
        find = "".join(find.strip().split()).split(",")
        # print([re.search("(hdfs://)(\w+)", x).group(0) for x in find if x.__contains__("hdfs")])
        if file_type.lower() == 'yaml' and any([str(source).__contains__(pattern) for pattern in find]):
            if isinstance(source, dict):
                source = self._process_replace(source, find, file_type, url_type)
                if str(source).__contains__(self.prop.get("password_store", "jceks")):
                    source = yaml.safe_load(AzureStorage._string_replace(str(source), self.native_driver + url_type,
                                                          url_type.split(":")[0]))
        elif file_type.lower() == 'csv':
            if isinstance(source, list) and any(["".join(source).__contains__(pattern) for pattern in find]):
                source = ">><<".join(source)
                source = self._process_replace(source, find, file_type, url_type)
                source = source.split(">><<")
        return source


    def get_hadoop_config_datahub(self):
        self.hadoop_conf.set('fs.defaultFS', self.driver_url_datahub)
        return self.hadoop_conf

    def get_hadoopfs_datahub(self):
        return self._hadoopfs.fs.FileSystem.get(self.get_hadoop_config_datahub())

    @classmethod
    def get_storage_instance(cls):
        # .get rather than [cls]: the subscript raised a bare KeyError before the intended sys.exit diagnostic could run.
        instance = cls._instances.get(cls)
        if instance:
            return instance
        else:
            sys.exit("No available instance for " + cls.__name__)


class HdfsStorage(CloudStorage):
    def __init__(self, container_name):
        super().__init__(container_name)
        # Initialize hdfs service
