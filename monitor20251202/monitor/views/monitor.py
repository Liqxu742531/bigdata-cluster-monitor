#!/usr/bin/python
#-*- coding: utf-8 -*-
from __future__ import division
from __future__ import print_function
from __future__ import unicode_literals

import time
import urllib2
import ConfigParser
import requests
import json
import simplejson
import potsdb
from yarn_api_client import ApplicationMaster, HistoryServer, NodeManager, ResourceManager


#zookeeper
def get_zkdata(host):
    import socket
    from cStringIO import StringIO
    s = socket.socket()
    s.connect((host, 2181))
    s.send('mntr')
    data_mntr = s.recv(2048)
    s.close()
    # print data_mntr
    h = StringIO(data_mntr)
    result = {}
    for line in h.readlines():
        key, value = map(str.strip, line.split('\t'))
        k = 'zookeeper.'+host+'.'+key
        result[k] = value
        if key == 'zk_version':
            result.pop(k)
        if key == 'zk_server_state' and value == 'follower':
            result[k] = 0
        if key == 'zk_server_state' and value == 'leader':
            result[k] = 1
    result['timestamp'] = time.time()
    return result

def post_data(monitor,dic):
    metrics = potsdb.Client(host='10.0.5.174',port=4242,mps=90000,host_tag=dic['host'])
    timestamp = time.time()
    for k,v in monitor.items():
        # print(time.time())
        metrics.send(k,v,timestamp=timestamp)
        # metrics.send(k,v,timestamp=dic['timestamp'])
    metrics.wait()

def nn_mon(activemaster):
    nn = get_nnfs_data(activemaster)
    jvm = get_nnjvm_data(activemaster)
    activity = get_nnactivity_data(activemaster)
    state =get_fs_state(activemaster)
    data1 = dict(nn,**jvm)
    data2 = dict(activity,**state)
    data = dict(data1, **data2)
    return data
wgoff_nn_active = getActiveNN(wgoff_nn[0], wgoff_nn[1], nn_status)
wgoff_rm_active = getActiveRM(wgoff_rm[0], wgoff_rm[1])
wgoff_dn = DataNodeInfo(wgoff_nn_active)

# wgreal_nn_active = getActiveNN(wgreal_nn[0], wgreal_nn[1], nn_status)
# wq_nn_active = getActiveNN(wq_nn[0], wq_nn[1], nn_status)
# hz_nn_active = getActiveNN(hz_nn[0], hz_nn[1], nn_status)

def rm_mon(activemaster):
    cluster = clusteMetrics(activemaster)
    jvm = rmJvmMetrics(activemaster)
    queue = getQueueRate(activemaster)
    data = dict(dict(cluster,**jvm), **queue)
    return data

def sum_mon():

    # wgreal_dn = DataNodeInfo(wgreal_nn_active)
    # wq_dn = DataNodeInfo(wq_nn_active)
    # hz_dn = DataNodeInfo(hz_nn_active)
    # print(wgreal_dn)
    # print(hz_dn)
    # print(dn_rw('bjwg01-public-datacenter120030134.bjwg01.ksyun.com'))
    # 获取活跃resourcemanager

    wgreal_rm_active = getActiveRM(wgreal_rm[0], wgreal_rm[1])
    # wq_rm_active = getActiveRM(wq_rm[0], wq_rm[1])
    hz_rm_active = getActiveRM(hz_rm[0], hz_rm[1])
    # 获取resourcemanager监控信息
    # print(clusteMetrics(wgoff_rm_active))
    wgoff_rm_metrcis = dict(list(clusteMetrics(wgoff_rm_active).items()) + list(rmJvmMetrics(wgoff_rm_active).items()))
    wgreal_rm_metrcis = dict(list(clusteMetrics(wgreal_rm_active).items()) + list(rmJvmMetrics(wgreal_rm_active).items()))
    # wq_rm_metrcis = dict(list(clusteMetrics(wq_rm_active).items()) + list(rmJvmMetrics(wq_rm_active).items()))
    hz_rm_metrcis = dict(list(clusteMetrics(hz_rm_active).items()) + list(rmJvmMetrics(hz_rm_active).items()))

    # print(wgoff_rm_metrcis)
    # print(wgreal_rm_metrcis)
    # # print(wq_rm_metrcis)
    # print(hz_rm_metrcis)
    # print(getQueueRate(wgoff_rm_active))
    # print(nodemanager(wgoff_rm_active))
    # print(nodemanager(wgreal_rm_active))
    # print(nodemanager(hz_rm_active))

    WgffQueueRate = getQueueRate(wgoff_rm_active)
    wgoff_sub_list = WgffQueueRate['sub_list']
    wgoff_gd_list = WgffQueueRate['gd_list']
    wgoff_queue = wgoff_sub_list + wgoff_gd_list
    # print(wgoff_zk_host)

    wgoff_zk_dic = {}
    wgoff_zk_data = [dict(wgoff_zk_dic, **get_zkdata(host)) for host in wgoff_zk_host]
    for host in wgoff_zk_host:
        wgoff_zk_dict = dict(wgoff_zk_dic, **get_zkdata(host))
        wgoff_zk_dic = wgoff_zk_dict
    # for i in wgoff_queue:
    #     post_data(i,{'host': wgoff_rm_active.split(':')[0]})
    # for dn in wgoff_dn:
    #     post_data(dn)
    # post_data(wgoff_zk_dic)
    # for host in wgoff_zk_host:
    #     post_data(get_zkdata(host), {'host':host})


if __name__ == '__main__':
    while True:
        post_data(yarn_root(wgoff_rm_active),{'host': wgoff_rm_active.strip(':8088'),'timestamp':rm_mon(wgoff_rm_active)['timestamp']})
        rm_active = wgoff_rm_active.strip(':8088')
        post_data(nn_mon(wgoff_nn_active), {'host': wgoff_nn_active.strip('http://'),'timestamp':nn_mon(wgoff_nn_active)['timestamp']})
        post_data(rm_mon(wgoff_rm_active), {'host': wgoff_rm_active.strip(':8088'),'timestamp':rm_mon(wgoff_rm_active)['timestamp']})
        for host in wgoff_zk_host:
            post_data(get_zkdata(host),{'host': host, 'timestamp': get_zkdata(host)['timestamp']})
        for i in wgoff_dn:
            post_data(i, {'host': wgoff_nn_active.strip('http://'), 'timestamp': i['timestamp']})
        # for dn in dn_all:
        #     res = dn_rw(dn)
        #     post_data(res,{'host': dn, 'timestamp': res['timestamp']})

        time.sleep(10)
