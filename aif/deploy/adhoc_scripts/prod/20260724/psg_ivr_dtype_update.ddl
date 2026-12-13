CREATE EXTERNAL TABLE {db}.{table} (
  insertid BIGINT,
  logtimestamp STRING,
  msgtimestamp STRING,
  activityduration INT,
  noinputcount INT,
  nomatchcount INT,
  recconf INT,
  sessionindex INT,
  vpid INT,
  zoneid INT,
  activityname STRING,
  applicationid STRING,
  appserveraddress STRING,
  loglevel STRING,
  logtype STRING,
  message STRING,
  moduleidnodeid STRING,
  sessionlabel STRING,
  sessionid STRING,
  varname STRING,
  varvalue STRING,
  load_dt STRING
)
PARTITIONED BY (src_ts STRING)
STORED AS PARQUET
LOCATION 'abfs://storagefs@idpdlprod1.dfs.core.windows.net/data/prod/gi/storage/retention/lake/p_gi_lak_ivr/vpapplog'