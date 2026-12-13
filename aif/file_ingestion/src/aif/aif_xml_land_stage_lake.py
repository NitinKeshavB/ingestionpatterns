from pyspark.sql.functions import *
from src.utils.df_utils import *
from src.utils.aif_utils import *
from pyspark.sql.types import *
from pyspark.sql import Row
from pyspark.sql.functions import *
import xml.etree.ElementTree as ET
from pyspark.sql.functions import array, explode, udf, col
from pyspark.sql.types import ArrayType, StringType

def xml_loc_land(input_feed, hc, sc, properties, env, aif_meta, file_nm_ptrn):

    return_code = 1
    if input_feed['load_type'] == 'full' or input_feed['load_type'] == 'incremental':
        loc_dir = input_feed['local_dir'] if input_feed['local_dir'][-1] == "/" else input_feed['local_dir'] + "/"
        land_dir = input_feed['source_loc'] if input_feed['source_loc'][-1] == "/" else input_feed['source_loc'] + "/"
        arch_dir = input_feed['arch_dir'] if input_feed['arch_dir'][-1] == "/" else input_feed['arch_dir'] + "/"
        run_cmd('hdfs dfs -rm -r -f -safely ' + land_dir + '*')
        format = input_feed['file_format']
        loc_files = get_local_files(loc_dir, file_nm_ptrn, format)
        land_files = land_dir + file_nm_ptrn
        print(loc_files)
        print('before if')
        if len(loc_files):
            print("before put")
            put_hdfs_files(loc_dir+file_nm_ptrn, land_dir)
        aif_meta.status = "Successfully coped to landing zone "
        return_code = 0
        if get_hdfs_files_cnt(land_dir, file_nm_ptrn) != 0 :
            run_cmd("""hdfs dfs -cp "{land_files}" "{arch_dir}" """.format(land_files=land_files, arch_dir=arch_dir))
        aif_meta.status = 'Landing data load Success'
    return return_code


def xml_land_stage(input_feed, hc, sc, properties, env, aif_meta, file_nm_ptrn):
    return_code = 1
    if input_feed['target_db'] != '':
        if (input_feed['load_type'] == 'full' or input_feed['load_type'] == 'incremental'):
            land_dir = input_feed['source_loc'] if input_feed['source_loc'][-1] == "/" else input_feed['source_loc'] + "/"
            stg_db = input_feed['target_db']
            stg_tbl = input_feed['source_table']
            drop_table(stg_db, stg_tbl, hc, properties[env], True)
            land_files = land_dir + file_nm_ptrn

            if get_hdfs_files_cnt(land_dir, file_nm_ptrn) != 0:
                # load_dt format pinned to 3 fractional digits on both engines (MD-5); see aif_db_stage.db_stage_full.
                df = hc.read.text(land_files)\
                    .withColumnRenamed("value","xml_value")\
                    .withColumn('file_name', split(input_file_name(), "/")[size(split(input_file_name(), "/")) - 1]) \
                    .withColumn('access_time', lit(None))\
                     .withColumn('modified_time', lit(None)) \
                     .withColumn('load_dt', date_format(current_timestamp(), "yyyy-MM-dd HH:mm:ss.SSS"))
                print("read xml  : "+str(df.printSchema()))
                df.show(100)

                schema = get_df_schema(hc, df)
                stg_tbl_loc = get_table_location(input_feed['target_db'], input_feed['target_table'], properties[env])
                log_info('''create external table {db}.{tbl}({schema}) stored as parquet location '{loc}' '''
                       .format(db=stg_db, tbl=stg_tbl, schema=schema,
                               loc=stg_tbl_loc))
                hc.sql('''create external table {db}.{tbl}({schema}) stored as parquet location '{loc}' '''
                       .format(db=stg_db, tbl=stg_tbl, schema=schema,
                               loc=stg_tbl_loc))

                stg_columns = hc.read.table(stg_db+'.'+stg_tbl).columns

                df.select(*stg_columns).createOrReplaceTempView("df")

                hc.sql('''insert overwrite table {db}.{tbl} select * from df'''.format(db=input_feed['target_db'],
                                                                                       tbl=input_feed['target_table']))
                hc.sql('refresh table {db}.{tbl}'.format(db=input_feed['target_db'], tbl=input_feed['target_table']))
                hive_count = hc.read.table(
                    '{db}.{tbl}'.format(db=input_feed['target_db'], tbl=input_feed['target_table'])).count()
                ret_size = run_cmd('hadoop fs -du -h -s {loc}'.format(loc=stg_tbl_loc))
                bytes_written = ret_size.stdout.split("  ")[0]
                aif_meta.target_count = hive_count
                aif_meta.data_size_mb = bytes_written
                return_code = 0
                aif_meta.status = 'Stage Success'
            else:
                return_code = 0
                log_info('Zero stage files to load')
                aif_meta.status = 'Stage Success'
        else:
            log_error('Incorrect load type, please check the input feed')
    else:
        return_code = 0
        aif_meta.status = 'Skipped Stage Load'
    return return_code


def ascii_ignore(x):
    if x:
        return x.encode('ascii', 'ignore').decode('ascii')
    else:
        return None


def parse_xml(xml_parent_xpath, xml_child_tag=None, xml_parent_tag_alias=None):
    def parse(data):
        columns_list=[]
        try:
            root = ET.fromstring(data)
            for element in root.findall(xml_parent_xpath): #row
                element_tag = element.tag
                child_columns_list = []
                # If child tags are extracted inside the parent tag
                if xml_child_tag is not None:
                    child_tags = xml_child_tag.split(",")
                    for child_tag in child_tags:
                        element_value = element.find(child_tag.strip()).text
                        child_columns_list.append(element_value)
                    if xml_parent_tag_alias is not None:
                        child_columns_list.append(element_tag)
                # If value of parent tag is extracted
                else:
                    element_value = element.text
                    child_columns_list.append(element_value)
                    if xml_parent_tag_alias is not None:
                        child_columns_list.append(element_tag)
                columns_list.append(child_columns_list)
        except Exception as err:
            log_error("xml parser failed with error" + str(err))
        return columns_list
    parse_xml_udf = udf(parse, ArrayType(ArrayType(StringType())))
    return parse_xml_udf

def process_xml(df, xml_config):
    child_tag = xml_config['xml_child_tag']
    parent_tag = xml_config['xml_parent_xpath']
    source_column = xml_config['source_column']
    ascii_udf = udf(ascii_ignore)
    df = df.withColumn(source_column, ascii_udf(col(source_column)))
    target_column = [column.strip() for column in child_tag.lower().split(",")]
    # Two projections: Spark 3.4+ cannot define and read the explode alias in the same select (INTERNAL_ERROR), so materialise the alias first.
    exploded = df.select(*(df.columns + [
        explode(parse_xml(parent_tag, child_tag)(source_column)).alias("target_column_alias")]))
    # load_dt format pinned to 3 fractional digits on both engines (MD-5). The comment is here because the chain below uses backslash continuation.
    df_select = exploded.select(*(exploded.columns + [
        col("target_column_alias")[index].alias(column)
        for index, column in enumerate(target_column)])) \
        .withColumn("load_dt", date_format(current_timestamp(), "yyyy-MM-dd HH:mm:ss.SSS"))
    df_select.printSchema()
    df_select.drop(source_column).show(50, False)
    target_column = target_column + ("file_name,access_time,modified_time,load_dt".split(","))
    df = df_select.select(*target_column)
    return df

def xml_stage_lake(input_feed, hc, sc, properties, env, aif_meta, col_list, xml_config):
    stg_db = input_feed['target_db']
    stg_tbl = input_feed['source_table']
    lak_db = input_feed['lake_db']
    lak_tbl = input_feed['target_table']
    lak_tbl_loc = get_table_location(lak_db, lak_tbl, properties[env])
    return_code = 1
    if input_feed['lake_db'] != '' and hc._jsparkSession.catalog().tableExists(stg_db,stg_tbl):
        if input_feed['load_type'] == 'full':
            drop_table(lak_db, lak_tbl, hc, properties[env], True)
            df = hc.read.table(stg_db+'.'+stg_tbl)

            schema = get_df_schema(hc, df) if col_list == '' else col_list + ", file_name string,  access_time string, modified_time string, load_dt string"
            hc.sql('''create external table {db}.{tbl}({schema}) stored as parquet location '{loc}' '''
                   .format(db=lak_db, tbl=lak_tbl, schema=schema,
                           loc=lak_tbl_loc))
            lake_columns = hc.read.table(lak_db+'.'+lak_tbl).columns
            df = process_xml(df, xml_config)
            df.select(*lake_columns).createOrReplaceTempView("df")
            hc.sql('''insert overwrite table {db}.{tbl} select * from df'''.format(db=lak_db,
                                                                                   tbl=lak_tbl))
            hc.sql('refresh table {db}.{tbl}'.format(db=lak_db, tbl=lak_tbl))
            hive_count = hc.read.table(
                '{db}.{tbl}'.format(db=lak_db, tbl=lak_tbl)).count()
            ret_size = run_cmd('hadoop fs -du -h -s {loc}'.format(loc=lak_tbl_loc))
            bytes_written = ret_size.stdout.split("  ")[0]
            aif_meta.target_count = hive_count
            aif_meta.data_size_mb = bytes_written
            return_code = 0
            aif_meta.status = 'Lake Success'
        elif input_feed['load_type'] == 'incremental':
            df = hc.read.table(stg_db + '.' + stg_tbl)
            schema = get_df_schema(hc, df) if col_list == '' else col_list + ", file_name string, access_time string, modified_time string, load_dt string"
            lak_df = hc.sql("select * from {db}.{tbl} where 1=0".format(db = lak_db, tbl = lak_tbl))
            lake_schema = get_df_schema(hc, lak_df)
            log_info(f"lake_schema:{lake_schema}")
            log_info(f"schema: ")
            df_lake_files = hc.sql("select distinct file_name from {db}.{tbl}".format(db=lak_db, tbl=lak_tbl))
            df_result= df.alias('stg').join(df_lake_files.alias('lak'), (col('stg.file_name') == col('lak.file_name')),
                                 "left_outer").filter(col('lak.file_name').isNull()).drop(col('lak.file_name'))
            df_result = process_xml(df_result, xml_config)
            s_schema = df.columns.sort()
            l_schema = lak_df.columns.sort()
            if s_schema == l_schema:
                df_result.createOrReplaceTempView("df")
                hc.sql('''insert into table {db}.{tbl} select * from df'''.format(db=lak_db,
                                                                                       tbl=lak_tbl))
                hc.sql('refresh table {db}.{tbl}'.format(db=lak_db, tbl=lak_tbl))
                hive_count = hc.read.table(
                    '{db}.{tbl}'.format(db=lak_db, tbl=lak_tbl)).count()
                ret_size = run_cmd('hadoop fs -du -h -s {loc}'.format(loc=lak_tbl_loc))
                bytes_written = ret_size.stdout.split("  ")[0]
                aif_meta.target_count = hive_count
                aif_meta.data_size_mb = bytes_written
                return_code = 0
                aif_meta.status = 'Lake Success'
            else:
                log_error("Stage schema is different than the Lake schema, incremental data can't "
                          "be loaded to the existing lake table")
    else:
        return_code = 0
        aif_meta.status = 'Skipped Lake Load'
    return return_code