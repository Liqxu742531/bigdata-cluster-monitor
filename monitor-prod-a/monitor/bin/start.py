#!/usr/bin/python
#-*- coding: utf-8 -*-
from __future__ import division
from __future__ import print_function
# from __future__ import unicode_literals
import time
import sys
sys.path.append('/data1/bigdata/monitor')

from views import post_data
from views import zk_monitor
from views import wgoff_zk_host
from views import service_zk_host
from views import hdfs_monitor
from views import yarn_monitor
#from views import es_monitor
from views import dn_all
#from views import fulllinkes_host
#from views import offlinees_host
#from views import reales_host
from views import post_opentsdb
#from views import hbase_monitor
from views import status_url
#from yarn_api_client import ApplicationMaster, HistoryServer, NodeManager, ResourceManager
#from views import hive_monitor
from views import impala_monitor_mem
from views import presto_monitor
#jn
from views import jn_host
#jn监控指标
from views import jn_jvm_list
#jn jvm url
from views import jn_jvm_url

from views import presto_worker_list

if __name__ == '__main__':
    wgoff_rm_active = yarn_monitor.wgoff_rm_active
    li =wgoff_rm_active.split(':')
    #print('youqinbing',li)
    #rm = ResourceManager(li[0], li[1])
    #res = rm.cluster_applications(state='RUNNING').data['apps']['app']
    print(wgoff_rm_active)
    wgoff_nn_active = hdfs_monitor.wgoff_nn_active
    wgoff_dn_li = hdfs_monitor.wgoff_dn_li
    yarn_monitor_res = yarn_monitor.rm_mon(wgoff_rm_active)
    hdfs_monitor_res = hdfs_monitor.nn_mon(wgoff_nn_active)
    #es_cluster_res = es_monitor.es_cluster_status
    nn_active = wgoff_nn_active.strip('http://')
    rm_active = wgoff_rm_active.strip(':8088')

    wg_dn_list = hdfs_monitor.wg_dn_list
    dn_rw_res = hdfs_monitor.dn_rw_res
    dn_info_res = hdfs_monitor.dn_info_res
    dn_heap_res = hdfs_monitor.dn_heap_res
    presto_monitor_res = presto_monitor.presto_mon
    coodinator_host = presto_monitor.coodinator_host 
    print(dn_rw_res)
    print(dn_info_res)
    print(dn_heap_res)
    #hive_heap_res = hive_monitor.execute_res
    #print(hive_heap_res)
        #for dic in hdfs_monitor.dn_rw(wgoff_nn_active):
        #    post_data(dic, {'host': dic['hostname'], 'timestamp': dic['timestamp']})
    t1 = time.time()
    post_data(presto_monitor_res,{'host':coodinator_host,'timestamp': presto_monitor_res['timestamp']})
    #for host in presto_worker_list:
    #    presto_worker_res = presto_monitor.work_dic(host)
    #    post_data(presto_worker_res,{'host':presto_worker_res['internalAddress'],'timestamp':presto_worker_res['timestamp']})
        
    post_data(yarn_monitor_res, {'host': rm_active, 'timestamp': yarn_monitor_res['timestamp']})
    nm_monitor_res = yarn_monitor.nm_monitor
    print(nm_monitor_res)
    post_data(hdfs_monitor_res, {'host': nn_active, 'timestamp': hdfs_monitor_res['timestamp']})
    for i in jn_host:
        jn_jvm_res = hdfs_monitor.jn_mon(i,jn_jvm_url,jn_jvm_list)
        post_data(jn_jvm_res,{'host': i.strip(':8480'),'timestamp': jn_jvm_res['timestamp']})
    for host in wgoff_zk_host:
        post_data(hdfs_monitor_res, {'host': nn_active, 'timestamp': hdfs_monitor_res['timestamp']})
    post_opentsdb(wgoff_zk_host,zk_monitor.get_zkdata)
    #post_opentsdb(service_zk_host,zk_monitor.get_zkdata,2281)
        #for i in wgoff_dn_li:
        #    post_data(i, {'host': nn_active, 'timestamp': i['timestamp']})
        # dn_rw_res = hdfs_monitor.dn_rw(wgoff_nn_active)
        # for j in dn_rw_res:
        #     post_data(j, {'host': nn_active, 'timestamp': j['timestamp']})
        #post_opentsdb(fulllinkes_host, es_monitor.get_es)
        #post_opentsdb(reales_host, es_monitor.get_es)
        #post_opentsdb(offlinees_host, es_monitor.get_es)
    #activemaster = hbase_monitor.activemaster
    #print(activemaster)
    #rs_res = hbase_monitor.get_hbase_data(activemaster, status_url)
    #print(rs_res)  
    #hmaster_res=hbase_monitor.get_hmaster_data(activemaster)
    #hmaster_active = activemaster.strip('http://').strip(':16010')
    #post_data(hmaster_res, {'host': hmaster_active, 'timestamp': hmaster_res['timestamp']})
    
    impala_mem_res = impala_monitor_mem.execute_res
    #catalog_execute_res = impala_monitor.catalog_execute_res
    print(impala_mem_res)
    #print(catalog_execute_res)
    t2 = time.time()
    print('发一次监控数据的需要%s秒'%(t2-t1))
