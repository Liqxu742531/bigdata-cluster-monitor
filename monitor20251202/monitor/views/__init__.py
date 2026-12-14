#!/usr/bin/python
#-*- coding: utf-8 -*-
from __future__ import division
from __future__ import print_function
# from __future__ import unicode_literals
import potsdb
import requests
import ConfigParser
import time

config = ConfigParser.ConfigParser()
config.read('../config/host.ini')

host_dict = {'core-1-6.emr-demo.cn-north-1.emr.example.com': '10.0.3.11', 'core-1-9.emr-demo.cn-north-1.emr.example.com': '10.0.3.26', 'core-1-3.emr-demo.cn-north-1.emr.example.com': '10.0.3.12', 'core-1-8.emr-demo.cn-north-1.emr.example.com': '10.0.3.29', 'core-1-4.emr-demo.cn-north-1.emr.example.com': '10.0.3.14', 'core-1-5.emr-demo.cn-north-1.emr.example.com': '10.0.3.13', 'core-1-10.emr-demo.cn-north-1.emr.example.com': '10.0.3.28', 'core-1-2.emr-demo.cn-north-1.emr.example.com': '10.0.3.6', 'core-1-17.emr-demo.cn-north-1.emr.example.com': '10.0.3.37', 'master-1-2.emr-demo.cn-north-1.emr.example.com': '10.0.3.7', 'core-1-20.emr-demo.cn-north-1.emr.example.com': '10.0.3.36', 'core-1-16.emr-demo.cn-north-1.emr.example.com': '10.0.3.35', 'core-1-1.emr-demo.cn-north-1.emr.example.com': '10.0.3.2', 'core-1-13.emr-demo.cn-north-1.emr.example.com': '10.0.3.34', 'core-1-7.emr-demo.cn-north-1.emr.example.com': '10.0.3.19', 'core-1-12.emr-demo.cn-north-1.emr.example.com': '10.0.3.31', 'core-1-15.emr-demo.cn-north-1.emr.example.com': '10.0.3.32', 'master-1-3.emr-demo.cn-north-1.emr.example.com': '10.0.3.5', 'core-1-11.emr-demo.cn-north-1.emr.example.com': '10.0.3.27', 'core-1-19.emr-demo.cn-north-1.emr.example.com': '10.0.3.38', 'master-1-1.emr-demo.cn-north-1.emr.example.com': '10.0.3.3', 'core-1-14.emr-demo.cn-north-1.emr.example.com': '10.0.3.33', 'core-1-18.emr-demo.cn-north-1.emr.example.com': '10.0.3.39'}

presto_work_list = ['10.0.3.2:8084', '10.0.3.6:8084', '10.0.3.12:8084', '10.0.3.14:8084', '10.0.3.13:8084', '10.0.3.11:8084', '10.0.3.19:8084', '10.0.3.29:8084', '10.0.3.26:8084', '10.0.3.28:8084', '10.0.3.27:8084', '10.0.3.31:8084', '10.0.3.34:8084', '10.0.3.33:8084', '10.0.3.32:8084', '10.0.3.35:8084', '10.0.3.37:8084', '10.0.3.39:8084', '10.0.3.38:8084', '10.0.3.36:8084']

def get_list(get_file):
    getfile_list = []
    with open(get_file, mode='r') as f:
        for i in f.readlines():
            getfile_list.append(i.strip('\r\n'))
    return getfile_list
def get_config(area,option):
    res = config.get(area,option).split(',')
    return res

def post_data(monitor,dic):
    host_tag='10.0.3.3'
    metrics = potsdb.Client(host='10.0.3.5',port=4242,mps=90000,host_tag=host_tag)
    #dic['host']='10.0.3.3'
    for k,v in monitor.items():
        #print("20250226-999999",dic['host'])
        print(k,v)
        metrics.send(k,v,timestamp=dic['timestamp'])
        # metrics.send(k,v,timestamp=dic['timestamp'])
    metrics.wait()

def post_fulllink(hostname,service_type,source_lable,timestamp,dc,monitor):
    for k,v in monitor.items():
        dic = {
                "timestamp": timestamp*1000,
                "service_type": service_type,
                 "source_lable":  source_lable,
                 "data": {
                   "value": v,
                   "metric": k,
                   "tags": {
                       "host": hostname,
                       "dc": dc
                   }
                 }
        }
        url = "http://10.0.5.246:8080/api/common/put"
        res = requests.post(url, json=dic)
        print(res.content)
    return True

def post_data_host(host,monitor):
    metrics = potsdb.Client(host='10.0.3.5',port=4242,mps=10000,host_tag=True,check_host=True)
    timestamp=time.time()
    for k,v in monitor.items():
        #k = k+'.'+ipaddr
        metrics.send(k,v,timestamp=timestamp,host=host)
    metrics.wait()

def post_opentsdb(host_list,func):
    for host in host_list:
        res = func(host)
        post_data(res, {'host': host, 'timestamp': res['timestamp']})
 #defpost_opentsdb(host_list,func,port):
 #   for host in host_list:
 #       res = func(host,port)
 #       post_data(res, {'host': host, 'timestamp': res['timestamp']})

#监控指标展示
nn_fs_list = get_list('../config/hdfs/fs.txt')
nn_jvm_list = get_list('../config/hdfs/jvm')
nn_activity_list = get_list('../config/hdfs/activity')
yarn_list = get_list('../config/yarn/rm.txt')
apprank = get_list('../config/yarn/apprank')
fs_state_list = get_list('../config/hdfs/fs_state')
dn_all = get_list('../config/hdfs/dn_host')
yarn_root_list = get_list('../config/yarn/yarn_root')
rpc_list = get_list('../config/hdfs/rpc')
rpc_detail_list = get_list('../config/hdfs/rpc_detail')
rpc_detail8022_list = get_list('../config/hdfs/rpc_detail8022')
jn_jvm_list = get_list('../config/hdfs/jn_jvm')
nm_list = get_list('../config/yarn/nm')
nm_host_list = get_list('../config/yarn/nm_host')
nm_jvm_list = get_list('../config/yarn/nm_jvm')
#获取ConfigParser host.ini
#hdfs监控指标（namenode和datanode）
nn_fs = config.get('url', 'nn_fs')
nn_jvm = config.get('url', 'nn_jvm')
nn_activity = config.get('url', 'nn_activity')
nn_status = config.get('url', 'nn_status')
nn_state = config.get('url', 'nn_state')
dn_info = config.get('url','dn_info')

nm_metrics = config.get('url','nm_metrics')
nm_jvm_metrics = config.get('url','nm_jvm_metrics')

# print(dn_info)
#获取yarn队列
yarn_metrics = config.get('url', 'yarn_metrics')
#wgreal_subqueue = config.get('wgreal_queue','subqueue')
wgoff_sub_queue = get_config('wgoff_queue','subqueue')
wgoff_gd_queue = get_config('wgoff_queue','grandson_queue')
wgoff_nn = get_config('wg_offlinehadoop','nn')
wgoff_rm = get_config('wg_offlinehadoop','rm')
#wgreal_nn = get_config('wg_reallinehadoop','nn')
#wgreal_rm = get_config('wg_reallinehadoop','rm')
#wq_nn = get_config('wqcluster','nn')
#wq_rm = get_config('wqcluster','rm')
#hz_nn = get_config('hzcluster','nn')
#hz_rm = get_config('hzcluster','rm')
wgoff_zk_host = get_config('zookeeper','wgoff_zk_host')
service_zk_host = get_config('zookeeper','service_zk_host')

jn_host = get_config('wg_offlinehadoop','jn')
jn_jvm_url = config.get('url','jn_jvm')

#es
#reales_host = get_list('../config/es/reales_host')
#offlinees_host = get_list('../config/es/offlinees_host')
#fulllinkes_host = get_list('../config/es/fulllinkes_host')

#es_master
#realtime_es = config.get('es_master','realtime_es')
#fulllink_es = config.get('es_master','fulllink_es')
#offline_es = config.get('es_master','offline_es')

#hbase-regionserver
rs_url = config.get('hbase_rs', 'rs_url')
jvm_url = config.get('hbase_rs', 'jvm_url')
ipc_url = config.get('hbase_rs', 'ipc_url')
rpc_url = config.get('url','rpc_metrics')
rpc_detail = config.get('url','rpc_detail')
rpc_detail_8022 = config.get('url','rpc_detail_8022')
rs_server_item = get_config('hbase_rs','rs_server_item')
rs_ipc_item = get_config('hbase_rs','rs_ipc_item')
rs_jvm_item = get_config('hbase_rs','rs_jvm_item')

#hbase-hmaster
hmaster = get_config('hbase_hmaster', 'hmaster')
status_url = config.get('hbase_hmaster', 'status_url')
assign_url = config.get('hbase_hmaster', 'assign_url')
hm_jvm_url = config.get('hbase_hmaster','hm_jvm_url')
status_item = get_config('hbase_hmaster', 'status_item')
assign_item = get_config('hbase_hmaster', 'assign_item')
hm_jvm_item = get_config('hbase_hmaster', 'hm_jvm_item')
#hive
hs = get_config('hive','hs')
hs_jvm_url = config.get('hive','jvm_url')

#impala
impala_daemon_thread = get_config('impala','impala_daemon_thread')
impala_host = get_config('impala','impala_host')
impala_daemon_url = config.get('impala','impala_daemon_url')
impala_catalog_url = config.get('impala','impala_catalog_url')

#presto
presto_host=get_config('presto','presto_host')
v1_status_url=config.get('presto','v1_status_url')
#v1_status_url_v2=config.get('presto','v1_status_url_v2')
