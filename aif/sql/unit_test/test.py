import sys
import yaml

properties = {}
with open('C:\Users\irwi\PycharmProjects\AIF\src\conf\connection.yaml', 'r') as con:
    try:
        properties = yaml.load(con)
    except yaml.YAMLError as exc:
        sys.exit(1)

module_dic = properties['DEV']['hist_hub_tables_list']
print type(module_dic)
print module_dic
modules = module_dic.keys()
print modules
if "HUB_INJUREDWORKER" in modules:
    print module_dic['HUB_INJUREDWORKER']
    print "fsadfasd"

sys.exit(1)
from re import compile, search

line = '''Warning: /opt/cloudera/parcels/CDH-6.1.1-1.cdh6.1.1.p0.875250/bin/../lib/sqoop/../accumulo does not exist! Accumulo imports will fail.
Please set $ACCUMULO_HOME to the root of your Accumulo installation.
which: no hbase in ((null))
SLF4J: Class path contains multiple SLF4J bindings.
SLF4J: Found binding in [jar:file:/opt/cloudera/parcels/CDH-6.1.1-1.cdh6.1.1.p0.875250/jars/slf4j-log4j12-1.7.25.jar!/org/slf4j/impl/StaticLoggerBinder.class]
SLF4J: Found binding in [jar:file:/opt/cloudera/parcels/CDH-6.1.1-1.cdh6.1.1.p0.875250/jars/log4j-slf4j-impl-2.8.2.jar!/org/slf4j/impl/StaticLoggerBinder.class]
SLF4J: See http://www.slf4j.org/codes.html#multiple_bindings for an explanation.
SLF4J: Actual binding is of type [org.slf4j.impl.Log4jLoggerFactory]
------------------------
| XML_F52E2B61-18A1-11d1-B105-00805F49916B |
------------------------
| _edition=int,_operation=String,_timestamp=String,_tranid=bigint,aArchived=String,aCode=String,aDescription=String,aExternalKey=String,aIsTransient=String,aLastModified=String,aNeedsChangeReason=String,aPriority=int,aShortDescription=String,myBaseCode_clsno=int,myBaseCode_instid=bigint,myCONModel_clsno=int,myCONModel_instid=bigint,myCfgRoot_clsno=int,myCfgRoot_instid=bigint,myCreatedBy_clsno=int,myCreatedBy_instid=bigint,myDocumentManager_clsno=int,myDocumentManager_instid=bigint,myLastModifiedBy_clsno=int,myLastModifiedBy_instid=bigint,mySubscriberForDataExtract_clsno=int,mySubscriberForDataExtract_instid=bigint,mySubscriber_clsno=int,mySubscriber_instid=bigint,mySubsetParent_clsno=int,mySubsetParent_instid=bigint,myTIMCfgRoot_clsno=int,myTIMCfgRoot_instid=bigint,myTIMSubscriber_clsno=int,myTIMSubscriber_instid=bigint,oid_clsno=int,oid_instid=bigint,AUDIT_ID=int,AUDIT_LOADTS=String, |
------------------------
'''

schema_re = compile(r'.*[\-]+\s*\n\s*\|\s*(.*)\s*\|\s*\n\s*[\-]+\s*\n*$')

schema = search(schema_re, line)
print type(schema)
print   schema
