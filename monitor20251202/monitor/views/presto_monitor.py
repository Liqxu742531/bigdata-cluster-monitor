#def!/usr/bin/python
#-*- coding: utf-8 -*-
from __future__ import division
from __future__ import print_function
import requests
import json
import time
#from views import post_data_host

cluster_url = 'http://10.0.3.3:8084/v1/cluster'
mem_url = 'http://10.0.3.3:8084/v1/cluster/memory'
query_url = 'http://10.0.3.3:8084/v1/query'
worker_status=':v1/status'

worker_li = ['10.0.4.27:8092','10.0.4.27:8093','10.0.4.27:8094','10.0.4.27:8095','10.0.4.27:8096','10.0.4.27:8097','10.0.4.122:8092','10.0.4.122:8093','10.0.4.122:8094','10.0.4.122:8095','10.0.4.122:8096','10.0.4.122:8097','10.0.4.101:8092','10.0.4.101:8094','10.0.4.101:8095','10.0.4.101:8096','10.0.4.101:8097','10.0.4.101:8098']

#worker_list = ['10.0.4.27:8092','10.0.4.101:8092','10.0.4.122:8092','10.0.4.10:8092','10.0.4.17:8092','10.0.4.33:8092','10.0.4.4:8092','10.0.4.32:8092','10.0.4.44:8092','10.0.4.39:8092','10.0.4.49:8092','10.0.4.56:8092','10.0.4.129:8092','10.0.4.34:8092','10.0.4.99:8092','10.0.4.136:8092']

presto_worker_list = ['10.0.3.2:8084', '10.0.3.6:8084', '10.0.3.12:8084', '10.0.3.14:8084', '10.0.3.13:8084', '10.0.3.11:8084', '10.0.3.19:8084', '10.0.3.29:8084', '10.0.3.26:8084', '10.0.3.28:8084', '10.0.3.27:8084', '10.0.3.31:8084', '10.0.3.34:8084', '10.0.3.33:8084', '10.0.3.32:8084', '10.0.3.35:8084', '10.0.3.37:8084', '10.0.3.39:8084', '10.0.3.38:8084', '10.0.3.36:8084']


def presto_monitor(url):
    result = json.loads(requests.get(url=url).content)
    return result

cluster_res = presto_monitor(cluster_url)
cluster_res['totalInputBytes'] = str(round(float(cluster_res['totalInputBytes'])/1024/1024/1024/1024,3))
cluster_res['totalInputTB'] = cluster_res.pop('totalInputBytes')
print(cluster_res)

memory_res = presto_monitor(mem_url)
memory_res_general = memory_res['general']
mem_general={}
mem_general['maxGB'] = str(round(float(memory_res_general['maxBytes'])/1024/1024/1024,3))

mem_general['reservedGB'] = str(round(float(memory_res_general['reservedBytes'])/1024/1024/1024,3))

mem_general['freeGB'] = str(round(float(memory_res_general['freeBytes'])/1024/1024/1024,3))

mon_dict=dict(cluster_res,**mem_general)
presto_mon_dict={}
times = time.time()
def presto_execute():
    for k,v in mon_dict.items():
        key = 'presto.'+k
        presto_mon_dict[key] = v    
    presto_mon_dict['timestamp'] = times
    return presto_mon_dict
presto_mon = presto_execute()
coodinator_host = '10.0.3.3'

def work_dic(host):
    worker_dic = {}
    worker_url = 'http://'+host+'/v1/status'
    worker_res = presto_monitor(worker_url)
    #print worker_res
    internalAddress = worker_res['internalAddress']
    #print internalAddress
    heapUsed = float(worker_res['heapUsed']/1024/1024/1024)
    heapAvailable = float(worker_res['heapAvailable']/1024/1024/1024)
    # print heapUsed,heapAvailable
    heaprate = round(heapUsed/heapAvailable,3)
    worker_dic['heapUsed'] = heapUsed
    worker_dic['heapAvailable'] = heapAvailable
    worker_dic['heaprate'] = heaprate
    worker_dic['internalAddress'] = internalAddress
    worker_dic['timestamp'] = times
    return worker_dic
