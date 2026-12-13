#!/bin/python
from pyspark.sql import SparkSession


class create_spark_session:
    def __init__(self, app_name):
        """
        Init method to populate the application name
        :param app_name:
        :type app_name:
        """
        self.app_name = app_name
        print("application name: " + self.app_name)

    def get_sc_hc(self):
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
        hc = spark
        hc.sql("set optimize.sort.dynamic.partitionining=true")
        hc.sql("set hive.exec.dynamic.partition.mode=nonstrict")
        hc.sql("set hive.exec.dynamic.partition=true")
        hc.sql("set hive.enforce.bucketing=false")
        hc.sql("set hive.vectorized.execution.enabled=true")
        hc.sql("set hive.enforce.sorting=false")
        hc.sql("set mapreduce.map.memory.mb=9000")
        hc.sql("set mapreduce.map.java.opts=-Xmx7200m")
        hc.sql("set mapreduce.reduce.memory.mb=10000")
        hc.sql("set mapreduce.reduce.java.opts=-Xmx10240m")
        hc.sql("set hive.exec.max.dynamic.partitions.pernode=1000")

        hc.sql("set hive.exec.compress.output=true")
        hc.sql("set hive.exec.parallel = true")
        hc.sql("set parquet.compression=snappy")
        hc.sql("set hive.merge.mapredfiles=true")
        hc.sql("set hive.merge.smallfiles.avgsize = 134217728")
        hc.sql("set hive.merge.size.per.task = 268435456")
        hc.sql("set parquet.blocksize = 268435456")
        hc.sql("set dfs.block.size=268435456")

        print("******************************************************************************************")
        print("Application ID : " + sc.applicationId)
        print("******************************************************************************************")
        return (sc, hc)
