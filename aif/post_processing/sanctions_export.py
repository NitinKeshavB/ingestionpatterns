#!/bin/python2
import sys,argparse,logging,os,yaml,shutil,hashlib,tarfile,pwd
sys.path.append("src.zip")
from pyspark.sql import SparkSession
from datetime import datetime
from zipfile import ZipFile
from src.utils.Storage import *

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s: [%(levelname)s]: %(name)s: %(message)s")

def createSparkSession(application_name):
    """Create Spark session
    Args:
        application_name (str): name of the spark application
    Returns:
        Config: Spark session
    """
    spark = SparkSession \
        .builder \
        .appName(application_name) \
        .master("yarn") \
        .enableHiveSupport() \
        .getOrCreate()
    return spark
    
def readConfig(conf_file,env):
    """Read pre processing Config
    Args:
        conf_file (str): Config file path
        env (str): environment
    Returns:
        Config: config object
    """
    props = {}
    with open(conf_file, 'r') as con:
        try:
            props = yaml.safe_load(con)
        except yaml.YAMLError as exc:
            logger.exception("ERROR reading Yaml config")
    props['env_first']=env[:1]        
    props = {k: v.replace("{env}",env).replace("{env_first}",props['env_first']) for k, v in props.items()}
    return props
    

def parseArgs():
    """parse arguments
    Args:
        None
    Returns:
        Config: parsed arguments
    """
    cmd_parser = argparse.ArgumentParser(
        description="sanctions post processing")
    cmd_parser.add_argument(
        '--env', help='Provide environment [DEV, QA, UAT, PROD]', required=True)
    cmd_parser.add_argument(
        '--conf_file', help='Please provide configuration yaml file [/user/xyz/abc.yml]', required=True)
    cmd_parser.add_argument(
        '--storage_conf', help='Please provide storage configuration yaml file [/user/xyz/abc.yml]', required=True)
    cmd_parser.add_argument(
        '--active_dt', help='export date', required=True)
    cmd_parser.add_argument(
        '--prefix', help='prefix of file', required=True)
    cmd_parser.add_argument(
        '--sequence', help='sequence number of files', required=True)
    cmd_parser.add_argument(
        '--is_all', help='sequence number of files', required=True)
    cmd_args = cmd_parser.parse_args()   
    return cmd_args
    

def createDirectory(dirName):
    """create local directory
    Args:
        dirName (str) : Directory name
    Returns:
        None
    """
    if not os.path.exists(dirName):
        os.makedirs(dirName)
        logger.info("Directory " + dirName +  " Created ")
    else:    
        deleteDirectory(dirName)
        os.makedirs(dirName)
        logger.info("Directory " + dirName +  " is emptied")
        
def createHDFSDirectory(dirName,fs,hadoop):
    """create HDFS directory
    Args:
        dirName (str) : Directory name
    Returns:
        None
    """
    if not fs.exists(hadoop.fs.Path(dirName)): 
        fs.mkdirs(hadoop.fs.Path(dirName))
        
def deleteDirectory(dirName,exit_status="N"):
    """delete local directory and exit if error
    Args:
        dirName (str) : Directory name
        exit_status (str) : Exit status
    Returns:
        None
    """
    shutil.rmtree(dirName)
    logger.info("Deleted the directory "+ str(dirName))
    if exit_status == "Y":
        sys.exit(1)
    
def listFiles(dirName):
    """List local files
    Args:
        dirName (str): Directory name
    Returns:
        list[str]: List of files in the directory
    """
    files = sorted([f for f in os.listdir(dirName) if not f.startswith('.') and os.path.isfile(os.path.join(dirName, f))])
    return files
    
def getHDFSFiles(props,sc):
    """get HDFS files
    Args:
        props (dict): Properties
        Spark Context (sc) : Spark Context
    Returns:
        None
    """
    try:
        az_storage = AzureStorage.get_storage_instance() 
        fs = az_storage.hadoopfs
        hadoop = az_storage.hadoopjvm
        dynamic_folders = props['dynamic_folders'].split(",")
        if props['is_all'] == "Y":
            ref_folders = props['reference_folders'].split(",")
            list_of_folders = dynamic_folders + ref_folders
        else:
            list_of_folders = dynamic_folders
            
        for i in list_of_folders:
            i = i.strip()
            src_path=os.path.join(props['hdfs_base_folder'],i,i+"_"+props['date_val']+"."+props['input_format'])
            src = hadoop.fs.Path(src_path)
            trgt = hadoop.fs.Path(os.path.join(props['local_folder'],i+"."+props['input_format']))
            if fs.exists(src):
                fs.copyToLocalFile(False, src, trgt)
                logger.info("Copied file " + str(src_path) + " to " + props['local_folder'])
            else:
                logger.info("HDFS file " + str(src_path) + " is missing. So continuing...")
    except Exception as ex:
        logger.error(ex)
        logger.exception("ERROR retreiving files from HDFS")
        deleteDirectory(props['local_folder'],"Y")
        
def createTarAndZip(props):
    """Create tar and zip file
    Args:
        props (dict): Properties
    Returns:
        None
    """
    os.chdir(props['zip_folder'])
    tar_file = tarfile.open(props['zip_name'] + ".tar","w")
    for file in os.listdir('.'):
        tar_file.add(file)
    tar_file.close()
    zip_file = ZipFile(props['zip_name']+"."+props['output_format'],"w",allowZip64=True)
    zip_file.write(props['zip_name'] + ".tar")
    


def createSummary(props):
    """Create folder with files to be zipped and summary file
    Args:
        props (dict): Properties
    Returns:
        None
    """
    try:
        sorted_files = listFiles(props['local_folder'])
        with open(props['summary_file'], 'w') as f:
            for i in sorted_files:
                src_path = os.path.join(props['local_folder'],i)
                trgt_path = props['zip_folder']
                num_lines = sum(1 for line in open(src_path))
                if num_lines > 0:
                    shutil.copy(src_path,trgt_path)
                    f.write(i+","+str(num_lines)+"\n")
                else:
                    logger.info("File "+ i + " is empty. So skipping it....")
        f.close()
        logger.info("Summary file is created......")
        createTarAndZip(props)
        logger.info("Tar & Zip files have been generated.........")
        filehash = createMD5Hash(props)
        with open(props['summary_file'], 'r') as original:
            data = original.read()
        with open(props['summary_file'], 'w') as modified:
            modified.write("MD5;"+filehash+"\n"+ data)
        logger.info("Summary file updated with MD5 Hash key.........")
    except Exception as ex:
        logger.error(ex)
        logger.exception("ERROR creating Zip & Summary files")
        deleteDirectory(props['local_folder'],"Y")
  
def createMD5Hash(props):
    """Create Hash of a file
    Args:
        props (dict): Properties
    Returns:
        filehash (str) : hash key
    """
    filehash = hashlib.md5()
    with open(props['zip_folder']+"/"+props['zip_name']+"."+props['output_format'], "rb") as f:
        filehash.update(f.read())
    return filehash.hexdigest()
    logger.info("Hash for zip file has been generated.........")
    
def copyToMqfte(props,env):
    """Copy file to MQFTE Share
    Args:
        props (dict): Properties
    Returns:
        None
    """
    shutil.copy(props['zip_folder']+"/"+props['zip_name']+"."+props['output_format'],props['local_share'])
    shutil.copy(props['summary_file'],props['local_share'])
    logger.info("Zip and Summary files have been copied to MQFTE.........")
    sys_id = pwd.getpwnam('sys_hdp_gsss_'+ env).pw_uid
    nifi_id = pwd.getpwnam('nifi').pw_uid
    try:
        for root, dirs, files in os.walk(props['local_share']):
            for file in files:
                file_path = os.path.join(root, file)
                os.chown(file_path, sys_id, nifi_id)
                os.chmod(file_path, 0o775)
        logger.info("CHOWN & Permission Changes Completed for Zip and Summary files in MQFTE.........")
    except Exception as e:
        logger.info("CHOWN & Permission Changes Failed {}".format(str(e)))

def backupInHDFS(props,sc):
    """Copy file to HDFS files as backup
    Args:
        props (dict): Properties
        Spark Context (sc) : Spark Context
    Returns:
        None
    """
    az_storage = AzureStorage.get_storage_instance()
    fs = az_storage.hadoopfs
    hadoop = az_storage.hadoopjvm
    createHDFSDirectory(props['hdfs_backup_folder'],fs,hadoop)
    fs.copyFromLocalFile(False,False, hadoop.fs.Path(props['zip_folder']+"/"+props['zip_name']+"."+props['output_format']), hadoop.fs.Path(props['hdfs_backup_folder']))
    fs.copyFromLocalFile(False,False, hadoop.fs.Path(props['summary_file']), hadoop.fs.Path(props['hdfs_backup_folder']))
    logger.info("Backed up the Zip and Summary files at " + props['hdfs_backup_folder'])
   
def execute(props,sc,env):
    """Execute tasks in sequence
    Args:
        props (dict): Properties
        Spark Context (sc) : Spark Context
    Returns:
        None
    """
    createDirectory(props['local_folder'])
    createDirectory(props['zip_folder'])
    createDirectory(props['summary_folder'])
    getHDFSFiles(props,sc)
    createSummary(props)
    copyToMqfte(props,env)
    backupInHDFS(props,sc)
                    
if __name__ == '__main__':
    args = parseArgs()
    spark = createSparkSession("sanctions_post_processing")
    sc = spark.sparkContext
    env = args.env.lower()
    conf_file = args.conf_file
    active_dt = args.active_dt
    prefix = args.prefix
    sequence = args.sequence
    props = readConfig(conf_file,env)
    sequence = str(sequence).zfill(5)

    if args.storage_conf:
        storage_env_prop = {}
        with open(args.storage_conf, 'r') as con:
            try:
                storage_env_prop = yaml.safe_load(con)
            except yaml.YAMLError as exc:
                sys.exit("Error: loading YAML failed" + args.storage_conf)

        cloud_storage = next(iter(storage_env_prop))
        storage_prop = storage_env_prop.get(cloud_storage)

        if storage_prop and storage_env_prop.get(cloud_storage).get(env.upper()):
            storage_prop.update(storage_env_prop.get(cloud_storage).get(env.upper()))
        else:
            sys.exit("Error: storage properties configuration is missing required keys")
        storage_prop.update({"sc": sc, "hc": spark})
        storage_function = cloud_storage.capitalize() + "Storage"

        try:
            storage = locals().get(storage_function)(cloud_storage, storage_prop)
        except TypeError as e:
            sys.exit("Error: Root key of storage property is incorrect: "+str(e))

    if storage.storage_name:
        print("Storage name:", storage.storage_name)
        print("Datahub url:", storage.driver_url_datahub)
        props = storage.append_storage_driver(props,
                                                  find=storage_env_prop.get(cloud_storage).get("path_pattern"),
                                                  file_type="yaml", url_type=storage.driver_url_datahub)
    
    props['is_all'] = args.is_all
    props['date_val'] = datetime.strptime(active_dt, '%Y-%m-%d').strftime(props['date_format'])
    props['zip_name'] = prefix+"."+props['eccs_code']+props['date_val']+sequence
    props['local_folder'] = os.path.join(props['local_base_folder'] , props['lob'])
    props['zip_folder']=os.path.join(props['local_folder'],props['zip_name'])
    props['summary_folder']=os.path.join(props['local_folder'],"summary")
    props['summary_file']=os.path.join(props['summary_folder'],props['zip_name']+"."+props['summary_format'])
    props['hdfs_backup_folder'] = os.path.join(props['hdfs_base_folder'],props['hdfs_bkp_folder'])
        
    execute(props,sc,env.lower())
    spark.stop()
    
    deleteDirectory(props['local_folder'])
    
    
    