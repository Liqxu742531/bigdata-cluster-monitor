#def!/usr/bin/python
#-*- coding: utf-8 -*-
from __future__ import division
from __future__ import print_function
import requests
import json
from views import impala_daemon_thread
from views import impala_daemon_url 
import time
from views import post_data_host
from views import impala_host
from views import impala_catalog_url
from views import host_dict
import subprocess

def common(host,prefix):
    url = "http://{0}".format(host) + prefix
    print('impala_host',host)
    li = json.loads(requests.get(url=url).content)['beans']
    res_dict = {}
    for res in li:
        for k,v in res.items():
            if k == 'name' and v == 'java.lang:type=Threading':
                for i in impala_daemon_thread:
                    if res[i]:
                        key = 'impala_daemon.thread.'+i
                        res_dict[key] = res[i]
                        timestamp=time.time()
                        res_dict['timestamp'] = timestamp
            elif k == 'modelerType' and v == 'sun.management.MemoryImpl':
                used = res['HeapMemoryUsage']['used']
                maxd = res['HeapMemoryUsage']['max']
                res_dict['impala_daemon.heap.rate'] = round(used/maxd,3)
    return res_dict

def daemon_mem(host):
    st = "curl http://{0}:25000/memz | grep 'Memory consumption \/ limit'".format(host)
    res = subprocess.Popen(st,shell=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    res_st = res.stdout.read()
    #print(res_st)
    res_li = res_st.split('strong')
    print(res_li)
    #res_li = ['Memory consumption / limit: <', '>11.46 GB</', '> / <', '>260.00 GB</', '>\n']
    dic = {}
    if len(res_li)>1:
        used = res_li[1].strip('\>').strip('\<\/')
        total = res_li[3].strip('\>').strip('\<\/')
    else:
        used = '0'
        total = '0'
        dic['impala_daemon.usedgb'] = 0
        dic['impala_daemon.totalgb'] = 0
        dic['impala_daemon.usedrate'] = 0
    
    if 'GB' in used:
        usedgb = float(used.strip(' GB'))
        totalgb = float(total.strip(' GB'))
        usedrate = round(usedgb/totalgb,3)
        dic['impala_daemon.usedgb'] = usedgb
        dic['impala_daemon.totalgb'] = totalgb
        dic['impala_daemon.usedrate'] = usedrate
    elif 'MB' in used:
        usedgb = float(used.strip(' MB'))/1024
        totalgb = float(total.strip(' GB'))
        usedrate = round(usedgb/totalgb,3)
        dic['impala_daemon.usedgb'] = usedgb
        dic['impala_daemon.totalgb'] = totalgb
        dic['impala_daemon.usedrate'] = usedrate
    return dic

def catalog_common(url):
    print(url)
    li = json.loads(requests.get(url=url).content)['beans']
    res_dict = {}
    for res in li:
        for k,v in res.items():
            if k == 'modelerType' and v == 'sun.management.MemoryImpl':
                used = res['HeapMemoryUsage']['used']
                maxd = res['HeapMemoryUsage']['max']
                res_dict['impala_catalog.heap.rate'] = round(used/maxd,3)
    return res_dict

def excute():
    for ip in impala_host:
        #res_dict = common(ip,impala_daemon_url)
        #if ip !='10.0.4.48':
        impala_mem_res = daemon_mem(ip)
        #post_data_host(ip,res_dict)
        post_data_host(ip,impala_mem_res)
    return True

def catalog_excute():
    res_dict = catalog_common(impala_catalog_url)
    ip = impala_catalog_url.lstrip('http://').rstrip(':25020/jmx')
    post_data_host(ip,res_dict)
    return True

execute_res = excute()
#catalog_execute_res = catalog_excute()
