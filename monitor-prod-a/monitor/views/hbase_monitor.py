#def!/usr/bin/python
#-*- coding: utf-8 -*-
from __future__ import division
from __future__ import print_function
import requests
import json
from views import rs_url
from views import jvm_url
from views import ipc_url
from views import rs_server_item
from views import rs_ipc_item
from views import rs_jvm_item
from views import hmaster
from views import status_url
from views import assign_url
from views import status_item
from views import assign_item
from views import hm_jvm_url
from views import hm_jvm_item
import time
from views import post_data_host
from views import host_dict

def getActiveMaster(master1, master2, suffix):
    activemaster = ''
    status1 = unicode.encode((json.loads(requests.get(url=master1 + suffix).content))["beans"][0]["tag.isActiveMaster"])
    status2 = unicode.encode((json.loads(requests.get(url=master2 + suffix).content))["beans"][0]["tag.isActiveMaster"])
    if status1 == 'true':
        activemaster = master1
    elif status2 == 'true':
        activemaster = master2
    else:
        raise Exception("on active hbase in %s,%s " % (master1, master2))
    return activemaster
activemaster = getActiveMaster(hmaster[0], hmaster[1], status_url)

def common(host,prefix,item):
    url = "http://{0}:16030".format(host) + prefix
    print(url)
    res = json.loads(requests.get(url=url).content)['beans'][0]
    res_dict = {}
    for j in item:
        key = 'hbase.regionserver.' + j
        if res[j]:
            res_dict[key] = res[j]
    return res_dict

def get_hbase_data(activemaster,suffix):
    url = activemaster+suffix
    res = json.loads(requests.get(url).content)['beans'][0]['tag.liveRegionServers'].encode('utf-8')
    li = [i.split(',')[0] for i in res.split(';')]
    #print(li)
    rs_li = []
    for host in li:
        rs_res_dict = common(host, rs_url, rs_server_item)
        jvm_res_dict = common(host, jvm_url, rs_jvm_item)
        ipc_res_dict = common(host, ipc_url, rs_ipc_item)
        rs_dict = dict(dict(rs_res_dict,**jvm_res_dict),**ipc_res_dict)
        rs_dict['hbase.regionserver.heaprate'] = round(float(rs_dict['hbase.regionserver.MemHeapUsedM'])/float(rs_dict['hbase.regionserver.MemHeapMaxM']),3)
        rs_dict['hbase.regionserver.MemHeapUsedM'] = str(round(float(rs_dict['hbase.regionserver.MemHeapUsedM'])/1024,2))
        rs_dict['hbase.regionserver.MemHeapUsedGB'] = rs_dict.pop('hbase.regionserver.MemHeapUsedM')
        #print(host,rs_dict,'\n')
        if host != 'hadoop-22.example.internal' and host!= 'hadoop-05.example.internal' and host != 'hadoop-11.example.internal':
            ip = host_dict[host]
        post_data_host(ip,rs_dict)
    return True

def common_hmaster(host,prefix,item):
    url = "{0}".format(host) + prefix
    print(url)
    res = json.loads(requests.get(url=url).content)['beans'][0]
    timestamp=time.time()
    res_dict = {}
    for j in item:
        key = 'hbase.hmaster.' + j
        #if res[j]:
        res_dict[key] = res[j]
    res_dict['timestamp'] = timestamp
    return res_dict

def get_hmaster_data(activemaster):
    status_dict = common_hmaster(activemaster,status_url,status_item)
    assign_dict = common_hmaster(activemaster,assign_url,assign_item)
    jvm_dict = common_hmaster(activemaster,hm_jvm_url,hm_jvm_item)
    #print(activemaster,assign_url,assign_item)
    #print(assign_dict)
    hmaster_dict = dict(dict(status_dict,**assign_dict), **jvm_dict)
    hmaster_dict['hbase.hmaster.heaprate'] = round(float(hmaster_dict['hbase.hmaster.MemHeapUsedM'])/float(hmaster_dict['hbase.hmaster.MemHeapMaxM']),3)
    #print(hmaster_dict)
    return hmaster_dict
