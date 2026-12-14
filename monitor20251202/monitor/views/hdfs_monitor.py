#!/usr/bin/python
#-*- coding: utf-8 -*-
from __future__ import division
from __future__ import print_function
# from __future__ import unicode_literals
import json
import requests
import time
import simplejson
from views import nn_state
from views import fs_state_list
from views import nn_fs
from views import nn_fs_list
from views import nn_jvm
from views import nn_jvm_list
from views import nn_activity
from views import nn_activity_list
from views import dn_info
from views import wgoff_nn
#from views import hz_nn
from views import nn_status
from views import rpc_list
from views import rpc_detail_list
from views import rpc_detail8022_list
from views import rpc_url
from views import rpc_detail
from views import rpc_detail_8022
from views import post_data_host
#jn
from views import jn_host
#jn监控指标
from views import jn_jvm_list
#jn jvm url
from views import jn_jvm_url
from views import host_dict

s = requests.session()
s.keep_alive = False
# requests.adapters.DEFAULT_RETRIES = 5
def get_status(host,suffix):
    url = host+suffix
    host = unicode.encode((json.loads(requests.get(url=url).content))["beans"][0]["HostAndPort"]).split(':')[0]
    status = unicode.encode((json.loads(requests.get(url=url).content))["beans"][0]["State"])
    return [host,status]

def getActiveNN(master1,master2,suffix):
    activemaster = ''
    status1 = unicode.encode((json.loads(requests.get(url=master1+suffix).content))["beans"][0]["State"])
    status2 = unicode.encode((json.loads(requests.get(url=master2+suffix).content))["beans"][0]["State"])
    if status1 == 'active':
        activemaster = master1
    elif status2 == 'active':
        activemaster = master2
    else:
        raise Exception("on active NameNode in %s,%s " % (master1, master2))
    return activemaster

def bigdata_monitor(nn,url,file_list):
    nn_fs_url = nn.strip(' ') + url
    #print('20250210',nn_fs_url)
    nnfs=json.loads(requests.get(url=nn_fs_url).content)
    #print(nnfs)
    nn_fs_res = (json.loads(requests.get(url=nn_fs_url).content))["beans"][0]
    value_li = []
    for i in file_list:
        v = nn_fs_res[i]
        value_li.append(v)
    result = dict(zip(file_list,value_li))
    return result

def get_fs_state(activeNN):
    dic_fs_state = {}
    dic_nnfs = bigdata_monitor(activeNN, nn_state, fs_state_list)
    for k,v in dic_nnfs.items():
        key = 'hdfs.namenode.'+k
        dic_fs_state[key] = v
    return dic_fs_state
def get_nnfs_data(activeNN):
    '''
    ############################1. 监控nn filesystem
    :param host_list:
    :return:
    '''
    dic_new = {}
    dic = bigdata_monitor(activeNN, nn_fs, nn_fs_list)
    dic['CapacityUsedRate'] = round(float(dic['CapacityUsedGB'])/float(dic['CapacityTotalGB']),3)
    # print('HDFSCapacityUsedRate',dic['CapacityUsedRate'])
    dic['CapacityRemainingGB'] = str(round(float(dic['CapacityRemainingGB'])/1024/1024,2))
    dic['CapacityRemainingPB'] = dic.pop('CapacityRemainingGB')
    dic['CapacityTotalGB'] = str(round(float(dic['CapacityTotalGB']) / 1024 / 1024, 2))
    dic['CapacityTotalPB'] = dic.pop('CapacityTotalGB')
    dic['CapacityUsedGB'] = str(round(float(dic['CapacityUsedGB']) / 1024 / 1024, 2))
    dic['CapacityUsedPB'] = dic.pop('CapacityUsedGB')
    for k,v in dic.items():
        key = 'hdfs.namenode.'+k
        dic_new[key] = v
    dic_new['timestamp'] = time.time()
    # print(dic_new['timestamp'])
    return dic_new

def get_nnjvm_data(activeNN):
    '''
    ############################2. 监控nn jvm
    :param host_list:
    :return:
    '''
    dic_new = {}
    dic = bigdata_monitor(activeNN, nn_jvm, nn_jvm_list)
    dic['MemHeapRate'] = round(float(dic['MemHeapUsedM'])/float(dic['MemHeapMaxM']) ,3)
    # print('NameNodeMemHeapRate',dic['MemHeapRate'])
    dic['MemHeapMaxM'] = str(round(float(dic['MemHeapMaxM']) / 1024,2))
    dic['MemHeapMaxG'] = dic.pop('MemHeapMaxM')
    dic['MemHeapUsedM'] = str(round(float(dic['MemHeapUsedM']) / 1024, 2))
    dic['MemHeapUsedG'] = dic.pop('MemHeapUsedM')
    dic['MemHeapCommittedM'] = str(round(float(dic['MemHeapCommittedM']) / 1024, 2))
    dic['MemHeapCommittedG'] = dic.pop('MemHeapCommittedM')
    # dic['MemNonHeapUsedM'] = str(round(float(dic['MemNonHeapUsedM']) / 1024, 2))
    # dic['MemNonHeapUsedG'] = dic.pop('MemNonHeapUsedM')
    # dic['MemNonHeapCommittedM'] = str(round(float(dic['MemNonHeapCommittedM']) / 1024, 2))
    # dic['MemNonHeapCommittedG'] = dic.pop('MemNonHeapCommittedM')
    # dic['MemNonHeapMaxM'] = str(round(float(dic['MemNonHeapMaxM']) / 1024, 2))
    # dic['MemNonHeapMaxG'] = dic.pop('MemNonHeapMaxM')
    # dic['MemMaxM'] = str(round(float(dic['MemMaxM']) / 1024, 2))
    # dic['MemMaxG'] = dic.pop('MemMaxM')
    for k,v in dic.items():
        key = 'hdfs.namenode.'+k
        dic_new[key] = v
    return dic_new
        # else:
        #     return
            # return get_jvm(i)

def get_nnactivity_data(activeNN):
    '''
    ###########################3. 监控nn activity
    :param activeNN:
    :return:
    '''
    dic_new = {}
    dic = bigdata_monitor(activeNN, nn_activity, nn_activity_list)
    for k,v in dic.items():
        key = 'hdfs.namenode.'+k
        dic_new[key] = v
    return dic_new

def get_live_dn(activeNN):
    url = activeNN + dn_info
    # print(url)
    jsonarray = (json.loads(requests.get(url=url).content))['beans'][0]['LiveNodes']
    jsonarray = simplejson.loads(jsonarray)
    li = []
    for k, v in jsonarray.items():
        li.append(k.strip(':50010'))
    return li

def DataNodeInfo(activeNN):
    '''
    通过restapi获取datanode监控数据
    :return:
    '''
    url = activeNN + dn_info
    jsonarray = (json.loads(requests.get(url=url).content))['beans'][0]['LiveNodes']
    jsonarray = simplejson.loads(jsonarray)
    dn_li = []
    for k,v in jsonarray.items():
        dic = {}
        dic['lastContact'] = v['lastContact']
        # dic['adminState'] = v['adminState']
        # dic['usedCapacityRate'] = round(dic['used']/v['capacity'],2)
        #dic['capacity'] = round(v['capacity']/1024/1024/1024/1024,2)
        #dic['used'] = round(v(['used']/ 1024 / 1024 / 1024 / 1024, 2)
        dic['capacity'] = round(v['capacity']/1024/1024/1024/1024,2)
        dic['used'] = round(v['used'] / 1024 / 1024 / 1024 / 1024, 2)
        #print(dic['used'],dic['capacity'])
        dic['usedCapacityRate'] = round((dic['used']) / (dic['capacity']),3)
        # print('usedCapacityRate',dic['usedCapacityRate'])
        dic['nonDfsUsedSpace'] = round(float(v['nonDfsUsedSpace']),2)
        dic['remaining'] = round(float(v['remaining']) / 1024 / 1024 / 1024 / 1024, 2)
        dic['numBlocks'] = v['numBlocks']
        dic['blockPoolUsed'] = round(float(v['blockPoolUsed'])/1024/1024/1024/1024,2)
        dic['usedSpace'] = round(float(v['usedSpace']) / 1024 / 1024 / 1024 / 1024, 2)
        dic['volfails'] = v['volfails']
        dic['blockPoolUsedPercent'] = round(v['blockPoolUsedPercent'],2)
        # dic['version'] = v['version']

        dn_dic = {}
        host = k.strip(':50010')
        #print(host)
        for i, j in dic.items():
            #key = 'datanode.' + k  + '.'+i
            key = 'hdfs.datanode.'+i
            dn_dic[key] = j
        dn_dic['timestamp'] = time.time()
        if host != 'hadoop-48.example.internal' and host!= 'hadoop-22.example.internal' and host!= 'hadoop-05.example.internal' and host!= 'hadoop-11.example.internal' and host!= 'hadoop-44.example.internal' and host != 'hadoop-06.example.internal' and host != 'hadoop-24.example.internal' and host != 'hadoop-46.example.internal' and host != 'hadoop-49.example.internal':
            ip = host_dict[host]
            post_data_host(ip,dn_dic)
        #dn_li.append(dn_dic)
    return True

def dn_heap(activemaster):
    '''
    获取单台datanode的读写数据量
    :param hostname:
    :return:
    '''
    li = get_live_dn(activemaster)
    #print(li)
    dn_mon_li = []
    for hostname in li:
        hostname=hostname.strip(':50010')
        if hostname != 'hadoop-48.example.internal' and hostname != 'hadoop-22.example.internal' and hostname != 'hadoop-05.example.internal' and hostname != 'hadoop-11.example.internal' and hostname != 'hadoop-06.example.internal' and hostname != 'hadoop-44.example.internal':
            url = "http://" + hostname + ":50075/jmx?qry=Hadoop:service=DataNode,name=JvmMetrics"
            dic = {}
            res = json.loads(requests.get(url=url).content)
            res = res['beans'][0]
            dic['MemNonHeapUsedM'] = res['MemNonHeapUsedM']
            dic['MemNonHeapCommittedM'] = res['MemNonHeapCommittedM']
            dic['MemHeapUsedM'] = res['MemHeapUsedM']
            dic['MemHeapMaxM'] = res['MemHeapMaxM']
            dic['MemMaxM'] = res['MemMaxM']
            dic['MemHeapUsedRate'] = round(float(res['MemHeapUsedM']) / float(res['MemMaxM']), 3)
            dic['MemHeapUsedM'] = str(round(float(res['MemHeapUsedM']) / 1024, 2))
            dic['MemHeapUsedG'] = dic.pop('MemHeapUsedM')
            dic['MemMaxM'] = str(round(float(res['MemMaxM']) / 1024, 2))
            dic['MemMaxG'] = dic.pop('MemMaxM')
            dic['MemHeapCommittedM'] = res['MemHeapCommittedM']
        #dic['GcCountParNew'] = res['GcCountParNew']
            #dic['GcTimeMillisParNew'] = res['GcTimeMillisParNew']
            #dic['GcCountConcurrentMarkSweep'] = res['GcCountConcurrentMarkSweep']
            #dic['GcTimeMillisConcurrentMarkSweep'] = res['GcTimeMillisConcurrentMarkSweep']
            dic['GcCount'] = res['GcCount']
            dic['GcTimeMillis'] = res['GcTimeMillis']
            dic['GcNumWarnThresholdExceeded'] = res['GcNumWarnThresholdExceeded']
            dic['GcNumInfoThresholdExceeded'] = res['GcNumInfoThresholdExceeded']
            dic['GcTotalExtraSleepTime'] = res['GcTotalExtraSleepTime']
            dic['ThreadsNew'] = res['ThreadsNew']
            dic['ThreadsRunnable'] = res['ThreadsRunnable']
            dic['ThreadsBlocked'] = res['ThreadsBlocked']
            dic['ThreadsWaiting'] = res['ThreadsWaiting']
            dic['ThreadsTimedWaiting'] = res['ThreadsTimedWaiting']
            dic['ThreadsTerminated'] = res['ThreadsTerminated']
            dic['LogFatal'] = res['LogFatal']
            dic['LogError'] = res['LogError']
            dic['LogWarn'] = res['LogWarn']
            dic['LogInfo'] = res['LogInfo']
        dn_dict = {}
        timestamp = time.time()
        for k, v in dic.items():
            key = 'hdfs.datanode.' + k
            dn_dict[key] = v
        dn_dict['timestamp'] = timestamp
        if hostname != 'hadoop-48.example.internal' and hostname != 'hadoop-22.example.internal' and hostname!= 'hadoop-05.example.internal' and hostname != 'hadoop-11.example.internal' and hostname != 'hadoop-49.example.internal' and hostname != 'hadoop-06.example.internal' and hostname != 'hadoop-44.example.internal':
            ip = host_dict[hostname]
            post_data_host(ip, dn_dict) 
    return True    
def dn_rw(activemaster):
    '''
    获取单台datanode的读写数据量
    :param hostname:
    :return:
    '''
    li = get_live_dn(activemaster)
    #print(li)
    #li.remove('hadoop-24.example.internal:9866')
    dn_mon_li = []
    for hostname in li:
        hostname=hostname.strip(':50010')
        if hostname != 'hadoop-48.example.internal' and hostname != 'hadoop-22.example.internal' and hostname!= 'hadoop-05.example.internal' and hostname != 'hadoop-11.example.internal' and hostname != 'hadoop-06.example.internal' and hostname != 'hadoop-44.example.internal':
            url = "http://" + hostname + ":50075/jmx?qry=Hadoop:service=DataNode,name=DataNodeActivity-"+hostname+"-50010"
            #print(url)
            dic = {}
            res = json.loads(requests.get(url=url).content)
            res = res['beans'][0]
        # Bytes Read/Written
        #dic['BytesRead'] = res['BytesRead']
        #dic['BytesWritten'] = res['BytesWritten']
            dic['BytesRead'] = str(round(float(res['BytesRead']/1024/1024/1024/1024),3))
            dic['TBsRead'] = dic.pop('BytesRead')
            dic['BytesWritten'] = str(round(float(res['BytesWritten']/1024/1024/1024/1024), 3))
            dic['TBsWritten'] = dic.pop('BytesWritten')
        #Block Operation Count: DataNode 的 block 操作数统计
            dic['BlocksWritten'] = res['BlocksWritten']
            dic['BlocksRead'] = res['BlocksRead']
            dic['BlocksReplicated'] = res['BlocksReplicated']
            dic['BlocksRemoved'] = res['BlocksRemoved']
            dic['BlocksVerified'] = res['BlocksVerified']
            dic['BlockVerificationFailures'] = res['BlockVerificationFailures']
            dic['BlocksCached'] = res['BlocksCached']
            dic['BlocksUncached'] = res['BlocksUncached']
            dic['ReadsFromLocalClient'] = res['ReadsFromLocalClient']
            dic['ReadsFromRemoteClient'] = res['ReadsFromRemoteClient']
            dic['WritesFromLocalClient'] = res['WritesFromLocalClient']
            dic['WritesFromRemoteClient'] = res['WritesFromRemoteClient']
            dic['BlocksGetLocalPathInfo'] = res['BlocksGetLocalPathInfo']
        #Operation time： 操作时间统计
            dic['ReadBlockOpAvgTime'] = res['ReadBlockOpAvgTime']
            dic['WriteBlockOpAvgTime'] = res['WriteBlockOpAvgTime']
            dic['BlockChecksumOpAvgTime'] = res['BlockChecksumOpAvgTime']
            dic['CopyBlockOpAvgTime'] = res['CopyBlockOpAvgTime']
            dic['ReplaceBlockOpAvgTime'] = res['ReplaceBlockOpAvgTime']
            dic['HeartbeatsAvgTime'] = res['HeartbeatsAvgTime']
            dic['BlockReportsAvgTime'] = res['BlockReportsAvgTime']
            dic['IncrementalBlockReportsAvgTime'] = round(res['IncrementalBlockReportsAvgTime'],2)
            dic['CacheReportsAvgTime'] = res['CacheReportsAvgTime']
            dic['PacketAckRoundTripTimeNanosAvgTime'] = round(res['PacketAckRoundTripTimeNanosAvgTime'],2)
            dic['FlushNanosAvgTime'] = round(res['FlushNanosAvgTime'],2)
            dic['FsyncNanosAvgTime'] = res['FsyncNanosAvgTime']
            dic['SendDataPacketBlockedOnNetworkNanosAvgTime'] = round(res['SendDataPacketBlockedOnNetworkNanosAvgTime'],2)
            dic['SendDataPacketTransferNanosAvgTime'] = round(res['SendDataPacketTransferNanosAvgTime'],2)
        dn_dict = {}
        timestamp = time.time()
        for k,v in dic.items():
            key = 'hdfs.datanode.' + k
            dn_dict[key] = v
        dn_dict['timestamp'] = timestamp
        if hostname != 'hadoop-48.example.internal' and hostname != 'hadoop-22.example.internal' and hostname!= 'hadoop-05.example.internal' and hostname !='hadoop-11.example.internal' and hostname != 'hadoop-49.example.internal' and hostname != 'hadoop-06.example.internal' and hostname != 'hadoop-44.example.internal':
            ip = host_dict[hostname]
            post_data_host(ip,dn_dict)
        #dn_mon_li.append(dn_dict)
    return True

def get_nn_rpc(activemaster):
    dic_new = {}
    dic = bigdata_monitor(activemaster, rpc_url, rpc_list)
    print('namenode_monitor,20250311',dic)
    dic['RpcQueueTimeAvgTime'] = round(dic['RpcQueueTimeAvgTime'],3)
    dic['RpcProcessingTimeAvgTime'] = round(dic['RpcProcessingTimeAvgTime'],3)
    for k,v in dic.items():
        key = 'hdfs.namenode.'+k
        dic_new[key] = v
    return dic_new

def get_nn_rpc_detail(activemaster):
    dic_new = {}
    dic = bigdata_monitor(activemaster, rpc_detail, rpc_detail_list)
    #dic['AddBlockAvgTime'] = round(dic['AddBlockAvgTime'],3)
    #dic['BlockReportAvgTime'] = round(dic['BlockReportAvgTime'],3)
    for k,v in dic.items():
        key = 'hdfs.namenode.'+k
        dic_new[key] = v
    return dic_new

def get_nn_rpc_detail8022(activemaster):
    dic_new = {}
    dic = bigdata_monitor(activemaster, rpc_detail_8022, rpc_detail8022_list)
    #dic['AddBlockAvgTime'] = round(dic['AddBlockAvgTime'],3)
    dic['BlockReportAvgTime'] = round(dic['BlockReportAvgTime'],3)
    for k,v in dic.items():
        key = 'hdfs.namenode.'+k
        dic_new[key] = v
    return dic_new

def jn_mon(host,prefix,item):
    url = "http://{0}".format(host) + prefix
    res = json.loads(requests.get(url=url).content)['beans'][0]
    res_dict = {}
    res_dict['timestamp'] = time.time()
    for j in item:
        key = 'hdfs.jn.jvm.' + j
        if res[j]:
            res_dict[key] = res[j]
            res_dict['hdfs.jn.jvm.rate'] = round(float(res['MemHeapUsedM'])/float(res['MemMaxM']),3)
    return res_dict

def nn_mon(activemaster):
    nn = get_nnfs_data(activemaster)
    jvm = get_nnjvm_data(activemaster)
    activity = get_nnactivity_data(activemaster)
    rpc = get_nn_rpc(activemaster)
    rpc_deta = get_nn_rpc_detail(activemaster)
    rpc_deta8022 = get_nn_rpc_detail8022(activemaster)
    state =get_fs_state(activemaster)
    #dn_info = DataNodeInfo(activemaster)
    data1 = dict(nn,**jvm)
    data2 = dict(activity,**rpc)
    data3 = dict(rpc_deta,**state)
    data4 = dict(data1, **data2)
    data = dict(data3,**data4)
    data5 = dict(data3,**data4)
    data = dict(data5,**rpc_deta8022)
    return data

def dn_mon(activemaster):
    dn_info = DataNodeInfo(activemaster)
    return dn_info


wgoff_nn_active = getActiveNN(wgoff_nn[0], wgoff_nn[1], nn_status)
wgoff_dn_li = DataNodeInfo(wgoff_nn_active)
#print(wgoff_dn_li)
wg_dn_list = get_live_dn(wgoff_nn_active)
#for i in wg_dn_list:
#    print(i)
dn_rw_res = dn_rw(wgoff_nn_active)
dn_heap_res = dn_heap(wgoff_nn_active)
dn_info_res = DataNodeInfo(wgoff_nn_active)

#hz_nn_active = getActiveNN(hz_nn[0], hz_nn[1], nn_status)
#hz_dn = DataNodeInfo(hz_nn_active)

