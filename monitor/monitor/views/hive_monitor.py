#!/usr/bin/python
#-*- coding: utf-8 -*-
from __future__ import division
from __future__ import print_function
# from __future__ import unicode_literals
import json
import requests
import time
from views import post_data_host
from views import host_dict
from views import hs
from views import hs_jvm_url

def common(host,prefix):
    url = "http://{0}:10002".format(host) + prefix
    res = json.loads(requests.get(url=url).content)['beans'][0]
    res_dict = {}
    key = 'hive.hiveserver2.heap.usage'
    res_dict[key] = res['Value']
    timestamp=time.time()
    res_dict['timestamp'] = timestamp
    return res_dict

def excute():
    for host in hs:
        res_dict = common(host,hs_jvm_url)
        ip = host_dict[host]
        print(ip)
        post_data_host(ip,res_dict)
    return True
print(hs)
execute_res = excute()
