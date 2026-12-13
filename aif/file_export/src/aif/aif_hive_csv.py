#!/bin/python

from pyspark.sql.functions import *
import os, heapq
from datetime import datetime,date
from pyspark.sql.window import Window
from src.utils.df_utils import log_error, log_info, delete_hdfs_directory, create_hdfs_dir, \
    chk_hdfs_file, move_hdfs_file, write_to_hdfs, get_hdfs_file_count, get_hdfs_file_size, get_hdfs_file, put_hdfs_file

def csv_exporter(input_feed, properties, hc, aif_meta, filter_dict):
    """
        Method: csv_extractor
        Purpose: To extract data as csv from the source table
        Arguments: Command line arguments
                :param input feed: the nth row of input feed list
                :param properties: project specific configuration files from conf/wc_connection.yaml
                :param hc: hive context
                :param aif_meta: Audit details that needs to be logged
    """
    try:
        create_hdfs_dir(properties['hdfs_source_path'] + "/" + input_feed['target_file'])
        #if currentts_as_filets passed in feed as 'Y' then extract file name will be appended with the current timestamp else extract file name will be appended with the active_dt passed in the argument
        today = date.today()
        dateTimeObj = datetime.now()
        if input_feed.get('currentts_as_filets', 'N') != 'N' and input_feed.get('hdfs_timestamp_format', 'N') != 'N':
            file_dt = dateTimeObj.strftime(input_feed['timestamp_format'])
            hdfs_file_dt = datetime.strptime(filter_dict['active_dt'], '%Y-%m-%d').strftime(input_feed['hdfs_timestamp_format'])
        elif input_feed.get('currentts_as_filets', 'N') != 'N':
            file_dt = dateTimeObj.strftime(input_feed['timestamp_format'])
            hdfs_file_dt = file_dt
        else:
            file_dt = datetime.strptime(filter_dict['active_dt'], '%Y-%m-%d').strftime(input_feed['timestamp_format'])
            hdfs_file_dt = file_dt
        #if target_folder passed as 'N' in the feed then final extract files will be placed under the target file folder in the target path
        if properties.get('local_target_path', 'N') != 'N':

            if input_feed.get('target_folder', 'N') != 'N':
                target_local_file = properties['local_target_path'] + "/" + input_feed['target_folder'] + "/" + input_feed['target_file'] + "_" + file_dt + ".csv"
            else:
                target_local_file = properties['local_target_path'] + "/" + input_feed[
                'target_file'] + "/" + input_feed['target_file'] + "_" + file_dt + ".csv"
        #if trigger file in feed passed as 'Y' then a trigger file will be craeted along with the extractfile with .trg extension
        if properties.get('local_target_path', 'N') != 'N':

            if input_feed.get('trig_file', 'N') != 'N':
                if input_feed.get('target_folder', 'N') != 'N':
                    trig_file= properties['local_target_path'] + "/" + input_feed['target_folder'] + "/"+ input_feed['target_file'] + "_" + file_dt + ".trg"
                else:
                    trig_file= properties['local_target_path'] + "/" + input_feed['target_file'] + "/"+ input_feed['target_file'] + "_" + file_dt + ".trg"
                
        output_hdfs_file = properties['hdfs_source_path'] + "/" + input_feed['target_file'] + "/" + \
                           input_feed['target_file'] + "_" + hdfs_file_dt + ".csv"
        ex_code = chk_hdfs_file(output_hdfs_file)
        if int(ex_code) == 0:
            if properties.get('local_target_path', 'N') != 'N':
                is_exist = os.system("ls " + target_local_file)
                if int(is_exist) != 0:
                    if input_feed.get('target_folder', 'N') == 'N':
                        os.system("rm -rf " + properties['local_target_path'] + "/" + input_feed[
                        'target_file'] + "/" + input_feed['target_file'] + "_" + file_dt + ".csv")
                    exit_code = get_hdfs_file(output_hdfs_file,
                                              target_local_file)
                    if exit_code == 0:
                        if input_feed.get('trig_file', 'N') != 'N':
                            trig_creation = os.system("> " +trig_file)
                            if trig_creation == 1 or trig_creation == 0:
                                trig_creation_success = os.system("chmod 775 " +trig_file)
                                if trig_creation_success == 0: 
                                    aif_meta.status = 'Extraction Success'
                                    return 0
                                else:
                                    aif_meta.status = 'Extraction Fail'
                                    log_error("Issue while providing access to trigger file")
                                    return 1
                            else:
                                aif_meta.status = 'Extraction Fail'
                                log_error("Issue while creating trigger file")
                                return 1
                        else:
                            aif_meta.status = 'Extraction Success'
                            return 0 
                    else:
                        log_error("Extraction Fail while copying file to target location")
                        aif_meta.status = 'Extraction Fail'
                        return 1
                else:
                    aif_meta.status = 'Skipped Extraction - Target CSV exists'
                    return 0
            else:
                    aif_meta.status = 'Skipped Extraction - CSV exists in HDFS'
                    return 0
        filter_condition = input_feed['where_condition']
        if input_feed.get('filter_list', 'N') != 'N':
            replace_values = input_feed['filter_list']
            for val in replace_values.split(','):
                filter_condition = filter_condition.replace("<" + val + ">", "'" + filter_dict[val] + "'")
        log_info("Current filter applied is " + str(filter_condition))
        df = hc.read.table(input_feed['source_db'] + "." + input_feed['source_table'])
        if input_feed.get('part_fields'):
            part_fields = input_feed['part_fields'].split(',')
            rnk_fields = input_feed['rnk_fields'].split(',')
            # order_fields = map(
            #     lambda x: df[x.split(" ")[0]].asc() if x.__contains__("asc") else df[x.split(" ")[0]].desc(),
            #     rnk_fields)
            order_fields = [df[x.split(" ")[0]].asc() if "asc" in x else df[x.split(" ")[0]].desc() for x in rnk_fields]

            w = Window.partitionBy(*part_fields).orderBy(
                order_fields)
            # Check for 'filter_before_rnk' and apply logic accordingly
            if input_feed.get('filter_aftr_rnk', 'N') == 'Y':
                df = df.withColumn("rnk", row_number().over(w)).filter("rnk=1").filter(filter_condition).drop("rnk")
            else:
                df = df.filter(filter_condition).withColumn("rnk", row_number().over(w)).filter("rnk=1").drop("rnk")
        else:
            df = df.filter(filter_condition)
        core_columns = input_feed.get('select_cols') or input_feed.get("select_expr_cols")
        if input_feed.get('is_header_upper','N')== "Y":
            core_columns = [str(x).upper() for x in input_feed['select_cols'].split(",")]
        else:
            core_columns = [str(x) for x in core_columns.split(",")]
        
        if input_feed.get('sort_cols'):
            sort_columns = input_feed['sort_cols'].split(",")
            sort_fields = list(map(lambda y: df[y.split(" ")[0]].asc() if y.__contains__("asc") else df[y.split(" ")[0]].desc(),sort_columns))
            df = df.orderBy(sort_fields)            
        
        source_count = df.count()
        if int(source_count) == 0:
            aif_meta.status = 'Skipped Extraction - No data found for filter: ' + str(filter_condition)
            hdfs_wb = write_to_hdfs(output_hdfs_file)
            if input_feed.get('is_header','Y') != "N":
                #hdfs_wb.stdin.write(input_feed['delimiter'].join('"{0}"'.format(x) for x in core_columns) + '\n')
                hdfs_wb.stdin.write((input_feed['delimiter'].join('"{0}"'.format(x) for x in core_columns) + '\n').encode('utf-8'))
            hdfs_wb.stdin.close()
            hdfs_wb.wait()
            if properties.get('local_target_path', 'N') != 'N':
                exit_code = get_hdfs_file(output_hdfs_file,
                                          target_local_file)
                if exit_code == 0:
                        if input_feed.get('trig_file', 'N') != 'N':
                            trig_creation = os.system("> " +trig_file)
                            if trig_creation == 1 or trig_creation == 0:
                                trig_creation_success = os.system("chmod 775 " +trig_file)
                                if trig_creation_success == 0: 
                                    aif_meta.status = 'Extraction Success'
                                    return 0
                                else:
                                    aif_meta.status = 'Extraction Fail'
                                    log_error("Issue while providing access to trigger file")
                                    return 1
                            else:
                                aif_meta.status = 'Extraction Fail'
                                log_error("Issue while creating trigger file")
                                return 1
                        else:
                            aif_meta.status = 'Extraction Success'
                            return 0
                else:
                     log_error("Extraction Fail while copying file to target location")
                     aif_meta.status = 'Extraction Fail'
                     return 1
            else:
                aif_meta.status = 'Skipped moving file to SFTP share'
                return 0
        else:
            header = 'false' if input_feed.get('is_header','Y') == "N" else 'true'
            empty_value = None if input_feed.get('is_blank_to_none','N') == "Y" else '""'
            trim_white_space = 'true' if input_feed.get('trim', 'N') == "Y" else 'false'
            df.selectExpr(*core_columns).coalesce(int(input_feed['no_of_files'])).write.mode(
                input_feed['storage_type']).option('emptyValue', empty_value).option('header', header).option(
                'delimiter', input_feed['delimiter']).option('quoteAll', input_feed['is_quote_enclosed']).option(
                'ignoreLeadingWhiteSpace', trim_white_space).option(
                'ignoreTrailingWhiteSpace', trim_white_space).option(
                'timestampFormat', 'yyyy-MM-dd HH:mm:ss.SSS').option('escape', input_feed['escape_char']).csv(
                properties['hdfs_source_path'] + "/" + input_feed['source_table'] + "_temp")
            if int(input_feed['no_of_files']) == 1:
                ex_code = move_hdfs_file(
                    properties['hdfs_source_path'] + "/" + input_feed['source_table'] + "_temp/part* ",
                    output_hdfs_file)
                if ex_code == 0:
                    target_count = get_hdfs_file_count(output_hdfs_file)
                    data_size_mb = get_hdfs_file_size(output_hdfs_file)
                    aif_meta.target_name = output_hdfs_file
                    aif_meta.source_count = source_count
                    aif_meta.data_size_mb = data_size_mb
                    aif_meta.target_count = int(target_count) - 1
                    delete_hdfs_directory(
                        properties['hdfs_source_path'] + "/" + input_feed['source_table'] + "_temp",
                        skipTrash=True)
                    if properties.get('local_target_path', 'N') != 'N':
                        exit_code = get_hdfs_file(output_hdfs_file,
                                                  target_local_file) 
                        aif_meta.target_name = target_local_file                                                  
                        if exit_code == 0:
                            if input_feed.get('trig_file', 'N') != 'N':
                                trig_creation = os.system("> " +trig_file)
                                if trig_creation == 1 or trig_creation == 0:
                                    trig_creation_success = os.system("chmod 775 " +trig_file)
                                    if trig_creation_success == 0: 
                                        aif_meta.status = 'Extraction Success'
                                        return 0
                                    else:
                                        aif_meta.status = 'Extraction Fail'
                                        log_error("Issue while providing access to trigger file")
                                        return 1
                                else:
                                    aif_meta.status = 'Extraction Fail'
                                    log_error("Issue while creating trigger file")
                                    return 1
                            else:
                                aif_meta.status = 'Extraction Success'   
                                return 0
                        else:
                             log_error("Extraction Fail while copying file to target location")
                             aif_meta.status = 'Extraction Fail'
                             return 1
                    else:
                        aif_meta.status = 'Skipped moving file to SFTP share'
                        return 0
                else:
                    log_error("CSV extraction failed for the table " + str(input_feed['source_table']))
                    return 1
            else:
                log_error("Entered into part files approach for table " + str(input_feed['source_table']))
                return 1
    except Exception as e:
        log_error(e)
        aif_meta.status = 'Extraction Fail'
        return 1