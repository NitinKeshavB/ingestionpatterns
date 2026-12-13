#!/bin/python

# Auther:   Sina Aminmansour
# Email:    sina.aminmansour@allianz.com.au
# Date:     23/04/2021

# Implementation for Jira ticket : https://jira.corp.aal.au/browse/GICOP-5061

import glob
import sys
import os
import io
import shutil
import argparse
from pyspark.sql import SparkSession
from datetime import datetime


def main():
    spark = SparkSession.builder.appName("qualtrix_pre_processing").getOrCreate()
    parser = argparse.ArgumentParser()
    requiredNamed = parser.add_argument_group('required named arguments')

    requiredNamed.add_argument('--source_path',
                               help='Please provide the source directory',
                               required=True)

    requiredNamed.add_argument('--destination_path',
                               help='Please provide the destination directory',
                               required=True)

    args = parser.parse_args()

    # Get the list of the files in the folder that start with numeric values
    files = glob.glob(args.source_path + '[0-9]*')

    #print("Files to process:" + str(files))

    # Extract first line from the file and add the line to filename as prefix.
    for file_path in files:
        try:
            #print('Processing file: ' + file_path)

            opend_file = io.open(file_path, 'r', encoding="utf8")

            #print('file opened successfully')

            #Read the firts line
            first_line = opend_file.readline().rstrip()

            #print('First Line: ' + first_line)

            #Move the file to the destination_path
            #File name rule: <first_line>_<date>_<file_name>.csv
            processed_file_name = args.destination_path + first_line+'_' + datetime.now().strftime('%d-%m-%Y') + '_' + os.path.basename(opend_file.name)
            #print('Processed file name: ' + processed_file_name)

            opend_file.close()

            #Moving the file
            shutil.move(file_path,processed_file_name)
            spark.stop()  
        except Exception as e:
            #print('Error occurred while processing the file: ' + file_path)
            print(e)

            sys.exit(1)

if __name__ == '__main__':
    main()
