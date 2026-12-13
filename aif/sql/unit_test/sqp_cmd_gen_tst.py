import csv
import unittest
from collections import OrderedDict

import yaml

from src.utils.aif_utils import *


class TestStringMethods(unittest.TestCase):
    def test_sqp_clm_list(self):
        env = 'DEV'
        properties = {}
        with open('../src/conf/connection.yaml', 'r') as con:
            try:
                properties = yaml.load(con)
                log_info("Read wc_connections file !")
            except yaml.YAMLError as exc:
                log_error(exc)
                sys.exit(1)

        print(properties[env]['db'])

        input_feed_list = []
        with open('../src/conf/input_feed.csv', 'r') as f:
            records = csv.reader(f)
            headers = next(records)
            for row in records:
                if len(row) > 0 and isinstance(row, list):
                    input_feed_list.append(OrderedDict(zip(headers, row)))

        input_feed = input_feed_list[0]
        print(input_feed)

        query = get_sqoop_command(input_feed, properties[env], 'schema')
        query1 = get_sqoop_command(input_feed, properties[env], 'count')
        sch = '''_edition=int,_operation=String,_timestamp=String,_tranid=bigint,aArchived=String,aCode=String,aDescription=String,aExternalKey=String,aIsTransient=String,aLastModified=String,aNeedsChangeReason=String,aPriority=int,aShortDescription=String,myBaseCode_clsno=int,myBaseCode_instid=bigint,myCONModel_clsno=int,myCONModel_instid=bigint,myCfgRoot_clsno=int,myCfgRoot_instid=bigint,myCreatedBy_clsno=int,myCreatedBy_instid=bigint,myDocumentManager_clsno=int,myDocumentManager_instid=bigint,myLastModifiedBy_clsno=int,myLastModifiedBy_instid=bigint,mySubscriberForDataExtract_clsno=int,mySubscriberForDataExtract_instid=bigint,mySubscriber_clsno=int,mySubscriber_instid=bigint,mySubsetParent_clsno=int,mySubsetParent_instid=bigint,myTIMCfgRoot_clsno=int,myTIMCfgRoot_instid=bigint,myTIMSubscriber_clsno=int,myTIMSubscriber_instid=bigint,oid_clsno=int,oid_instid=bigint,AUDIT_ID=int,AUDIT_LOADTS=String'''
        query2 = get_sqoop_command(input_feed, properties[env], 'import_clob', schema=sch)
        schema_query = '''sqoop eval -Dhadoop.security.credential.provider.path=jceks://hdfs/data/dev/wc/wc_dl_db.password.jceks --connect "jdbc:jtds:sqlserver://AALSQPPDC030A:51001;useNTLMv2=true;domain=corp.aal.au;databaseName=sor_pics" --username svc_wclake --password-alias 'wc_dl_db.password.alias' --connection-manager org.apache.sqoop.manager.SQLServerManager --driver net.sourceforge.jtds.jdbc.Driver --query "select concat(TT.column_name,'=',TT.data_type,',') from ( SELECT C.name as column_name, case when p.name in ('money','date','datetime', 'text','nchar', 'ntext', 'binary', 'image', 'varbinary','char','bit','varchar', 'datetime2' ) then 'String' else p.name  end as data_type, column_id   FROM  sys.objects AS T JOIN sys.columns AS C ON T.object_id = C.object_id JOIN sys.types AS P ON C.system_type_id = P.system_type_id WHERE  T.type_desc = 'USER_TABLE' and T.name in('dl_timclaimstatus') ) TT order by TT.column_id for xml path('')"'''
        cnt_query = '''sqoop eval -Dhadoop.security.credential.provider.path=jceks://hdfs/data/dev/wc/wc_dl_db.password.jceks --connect "jdbc:jtds:sqlserver://AALSQPPDC030A:51001;useNTLMv2=true;domain=corp.aal.au;databaseName=sor_pics" --username svc_wclake --password-alias 'wc_dl_db.password.alias' --connection-manager org.apache.sqoop.manager.SQLServerManager --driver net.sourceforge.jtds.jdbc.Driver --query "select count(*) from dl_timclaimstatus"'''
        import_query = '''sqoop import -Dmapreduce.job.queuename=default -Dfs.permissions.umask-mode=000 -Dhadoop.security.credential.provider.path=jceks://hdfs/data/dev/wc/wc_dl_db.password.jceks --connect "jdbc:jtds:sqlserver://AALSQPPDC030A:51001;useNTLMv2=true;domain=corp.aal.au;databaseName=sor_pics" --username svc_wclake --password-alias 'wc_dl_db.password.alias' --connection-manager org.apache.sqoop.manager.SQLServerManager --driver net.sourceforge.jtds.jdbc.Driver --table dl_timclaimstatus --split-by oid_instid --target-dir hdfs://nameservice1/data/dev/wc/staging/stage/d_wc_stg_pic/z_nine -z --map-column-java  _edition=int,_operation=String,_timestamp=String,_tranid=bigint,aArchived=String,aCode=String,aDescription=String,aExternalKey=String,aIsTransient=String,aLastModified=String,aNeedsChangeReason=String,aPriority=int,aShortDescription=String,myBaseCode_clsno=int,myBaseCode_instid=bigint,myCONModel_clsno=int,myCONModel_instid=bigint,myCfgRoot_clsno=int,myCfgRoot_instid=bigint,myCreatedBy_clsno=int,myCreatedBy_instid=bigint,myDocumentManager_clsno=int,myDocumentManager_instid=bigint,myLastModifiedBy_clsno=int,myLastModifiedBy_instid=bigint,mySubscriberForDataExtract_clsno=int,mySubscriberForDataExtract_instid=bigint,mySubscriber_clsno=int,mySubscriber_instid=bigint,mySubsetParent_clsno=int,mySubsetParent_instid=bigint,myTIMCfgRoot_clsno=int,myTIMCfgRoot_instid=bigint,myTIMSubscriber_clsno=int,myTIMSubscriber_instid=bigint,oid_clsno=int,oid_instid=bigint,AUDIT_ID=int,AUDIT_LOADTS=String --as-parquetfile --delete-target-dir -m 8'''
        self.assertEqual(query2, import_query)
        self.assertEqual(query1, cnt_query)
        self.assertEqual(query, schema_query)


if __name__ == '__main__':
    unittest.main()
