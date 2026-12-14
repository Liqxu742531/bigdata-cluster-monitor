#!/usr/bin/python
#-*- coding: utf-8 -*-
from __future__ import division
from __future__ import print_function
# from __future__ import unicode_literals
import urllib2
import json
import time
import requests
#from yarn_api_client import ResourceManager
from views import yarn_root_list
from views import apprank
from views import wgoff_rm
from views import nm_metrics
from views import nm_jvm_metrics
from views import nm_list
from views import nm_jvm_list
from views import host_dict
from views import nm_host_list
from views import post_data_host
import simplejson

def getActiveRM(master1, master2):
    '''
    #############################4.获取active resourcemanager
    :param master1:
    :param master2:
    :return:
    '''
    activemaster = ""
    response = urllib2.urlopen("http://" + master1 + "/ws/v1/cluster/info")
    jsonstring = response.read()
    j1 = json.loads(jsonstring)
    response = urllib2.urlopen("http://" + master2 + "/ws/v1/cluster/info")
    jsonstring = response.read()
    j2 = json.loads(jsonstring)
    if j1['clusterInfo']['haState'] == 'ACTIVE':
        activemaster = master1
    elif j2['clusterInfo']['haState'] == 'ACTIVE':
        activemaster = master2
    else:
        raise Exception("on active resourcemanger in %s,%s " % (master1, master2))
    return activemaster

def getClusterScheduler(activeResourceManger):
    '''
    #获取YARN集群队列数据
    :param activeResourceManger:
    :return:
    '''
    response = urllib2.urlopen("http://" + activeResourceManger + "/ws/v1/cluster/scheduler")
    jsonarray = json.loads(response.read())
    return jsonarray

def clusteMetrics(activeResourceManger):
    '''
    #获取YARN集群基础监控数据
    :param activeResourceManger:
    :return:
    '''
    dic_new = {}
    response = urllib2.urlopen("http://" + activeResourceManger + "/ws/v1/cluster/metrics")
    jsonstring = response.read()
    jsonarray = json.loads(jsonstring)['clusterMetrics']
    jsonarray['VCoresRate'] = round(jsonarray['allocatedVirtualCores']/jsonarray['totalVirtualCores'],3)
    jsonarray['MemRate'] = round(jsonarray['allocatedMB']/jsonarray['totalMB'],3)
    jsonarray['allocatedMB'] = str(round(float(jsonarray['allocatedMB'])/1024,3))
    jsonarray['allocatedGB'] = jsonarray.pop('allocatedMB')
    jsonarray['availableMB'] = str(round(float(jsonarray['availableMB'])/1024,3))
    jsonarray['availableGB'] = jsonarray.pop('availableMB')
    jsonarray['totalMB'] = str(round(float(jsonarray['totalMB'])/1024,3))
    jsonarray['totalGB'] = jsonarray.pop('totalMB')

    for k,v in jsonarray.items():
        key = 'yarn.resourcemanager.'+k
        dic_new[key] = v
    dic_new['timestamp'] = int(time.time())
    return dic_new

def rmJvmMetrics(master):
    '''
    获取resourcemanager JVM监控数据
    :param master:
    :return:
    '''
    dic_new = {}
    url = "http://" + master + "/jmx?qry=Hadoop:service=ResourceManager,name=JvmMetrics"
    dic ={}
    jsonarray = (json.loads(requests.get(url=url).content))['beans'][0]
    #print(jsonarray)
    dic['MemNonHeapUsedM'] = jsonarray['MemNonHeapUsedM']
    dic['MemNonHeapCommittedM'] = jsonarray['MemNonHeapCommittedM']
    dic['MemNonHeapMaxM'] = jsonarray['MemNonHeapMaxM']
    dic['MemHeapUsedM'] = jsonarray['MemHeapUsedM']
    dic['MemHeapCommittedM'] = jsonarray['MemHeapCommittedM']
    dic['MemHeapMaxM'] = jsonarray['MemHeapMaxM']
    dic['MemHeapRate'] = round(float(jsonarray['MemHeapUsedM'])/float(jsonarray['MemHeapMaxM']),3)
    dic['MemMaxM'] = jsonarray['MemMaxM']
    dic['GcCount'] = jsonarray['GcCount']
    dic['GcTimeMillis'] = jsonarray['GcTimeMillis']
    dic['ThreadsNew'] = jsonarray['ThreadsNew']
    dic['ThreadsRunnable'] = jsonarray['ThreadsRunnable']
    dic['ThreadsBlocked'] = jsonarray['ThreadsBlocked']
    dic['ThreadsWaiting'] = jsonarray['ThreadsWaiting']
    dic['ThreadsTimedWaiting'] = jsonarray['ThreadsTimedWaiting']
    dic['ThreadsTerminated'] = jsonarray['ThreadsTerminated']
    dic['LogFatal'] = jsonarray['LogFatal']
    dic['LogError'] = jsonarray['LogError']
    dic['LogWarn'] = jsonarray['LogWarn']
    dic['LogInfo'] = jsonarray['LogInfo']

    for k,v in dic.items():
        key = 'yarn.resourcemanager.'+k
        dic_new[key] = v
    return dic_new


def nodemanager(master):
    '''
    #通过resourcemanager restapi获取nodemanager监控数据
    :param master:
    :return:
    '''
    response = urllib2.urlopen("http://" + master + "/ws/v1/cluster/nodes")
    jsonstring = response.read()
    jsonarray = json.loads(jsonstring)['nodes']['node']
    # jsonarray = json.loads(jsonstring)['beans'][0]['LiveNodeManagers']
    # jsonarray = simplejson.loads(jsonarray)
    # print(len(jsonarray))
    li = []
    for i in jsonarray:
        # print i
        dic = {}
        # if float(i['usedMemoryMB']) + float(i['availMemoryMB']) != 0.0:
        if i['state'] != 'DECOMMISSIONED':
            dic['MemoryRate'] = round(float(i['usedMemoryMB']) / (float(i['availMemoryMB']) + float(i['usedMemoryMB'])),3)
            dic['VCoresRate'] = round(float(i['usedVirtualCores']) / (float(i['availableVirtualCores']) + float(i['usedVirtualCores'])), 3)
        else:
            dic['MemoryRate'] = '0.0'
            dic['VCoresRate'] = 0
        # if float(i['usedVirtualCores']) + float(i['availableVirtualCores']) != 0:
        #     dic['VCoresRate'] = round(float(i['usedVirtualCores']) / (float(i['availableVirtualCores']) + float(i['usedVirtualCores'])),2)
        # else:
        #     dic['VCoresRate'] = 0

        dic['nodeHostName'] = i['nodeHostName']
        dic['state'] = i['state']
        dic['numContainers'] = i['numContainers']
        dic['usedVirtualCores'] = i['usedVirtualCores']
        dic['availableVirtualCores'] = i['availableVirtualCores']
        # dic['UsedMemoryMB'] = i['UsedMemoryMB']
        # dic['AvailableMemoryMB'] = i['AvailableMemoryMB']
        dic['usedMemoryMB'] = str(round(float(i['usedMemoryMB'])/1024, 2))
        dic['usedMemoryGB'] = dic.pop('usedMemoryMB')
        dic['availMemoryMB'] = str(round(float(i['availMemoryMB'])/1024, 2))
        dic['availMemoryGB'] = dic.pop('availMemoryMB')
        dic['timestamp'] = time.time()
        # print(dic)
        li.append(dic)
    return li

def yarn_root(activemaster):
    url = 'http://'+activemaster+'/jmx?qry=Hadoop:service=ResourceManager,name=QueueMetrics,q0=root'
    res = json.loads(requests.get(url=url).content)['beans'][0]
    dic = {}
    for i in yarn_root_list:
        key = 'yarn.resourcemanager.queue.root.'+i
        value = res[i]
        dic[key] = value
    dic['timestamp'] = time.time()
    return dic
def getQueueInfo(queuename, ClusterScheduler):
    jsonarray = ClusterScheduler['scheduler']['schedulerInfo']['queues']['queue']
    for i in range(0, len(jsonarray)):
        if (jsonarray[i]['queueName'] == queuename):
            return jsonarray[i]['usedCapacity']

def getQueueRate(rm_active):
    '''
    获取每个队列使用率及子队列使用率
    :param rm_active:
    :return:
    '''
    clusterScheduler = getClusterScheduler(rm_active)  # 获取resourcemanager的状态
    #print(clusterScheduler['scheduler']['schedulerInfo'])
    #jsonarray = clusterScheduler['scheduler']['schedulerInfo']['queues']['queue']
    #jsonarray = clusterScheduler['scheduler']['schedulerInfo']
    res = clusterScheduler['scheduler']['schedulerInfo']['rootQueue']
    # print(jsonarray)
    sub_dic= {}
    sub_dict = {}

    gd_dic = {}
    gd_dict = {}
    for k,v in res.items():
        if isinstance(v,dict):
            if k=='childQueues':
                for i in v['queue']:
                    # print i
                    queue_name = i['queueName']
            	    sub_quename = i['queueName']+'.'
                    used_vcore = i['usedResources']['vCores']
                    used_mem = float(i['usedResources']['memory']/1024)
                    total_vcore = i['steadyFairResources']['vCores']
                    total_mem = float(i['steadyFairResources']['memory']/1024)
                    #print('queue_name,used_vcore,used_mem,total_vcore,total_mem')
                    #print(queue_name,used_vcore,used_mem,total_vcore,total_mem)
                    vcore_rate = 0
                    mem_rate = 0
                    if total_vcore !=0:
                        vcore_rate = round(used_vcore/total_vcore,3)
                    else:
                        vcore_rate = 0
                    if mem_rate != 0:
                        mem_rate = round(used_mem/total_mem,3)
                    else:
                        mem_rate = 0
                    #sub_dic['queueName'] = queue_name
                    sub_dic['used_vcore'] = used_vcore
                    sub_dic['used_mem'] = used_mem
                    sub_dic['total_vcore'] = total_vcore
                    sub_dic['total_mem'] = total_mem
                    #sub_dic['vcore_rate'] = vcore_rate
                    #sub_dic['mem_rate'] = mem_rate
                    for k,v in sub_dic.items():
                        key = sub_quename + k
                        sub_dict[key] = v
                    # print queue_name,vcore_rate,mem_rate
                    if i.has_key('childQueues'):
                        for m in i['childQueues']['queue']:
                            queue_name = m['queueName']
                            gd_quename = m['queueName'].strip(';')+'.'
                            used_vcore = m['usedResources']['vCores']
                            used_mem = float(m['usedResources']['memory']/1024)
                            total_vcore = m['steadyFairResources']['vCores']
                            total_mem = float(m['steadyFairResources']['memory']/1024)
                           # print('queue_name,used_vcore,used_mem,total_vcore,total_mem') 
                           # print(queue_name,used_vcore,used_mem,total_vcore,total_mem)
                            vcore_rate = 0
                            mem_rate = 0
			    if total_vcore != 0:    
                                vcore_rate = round(float(used_vcore / total_vcore), 3)
                            else:
                                vcore_rate = 0
                            if total_mem != 0:
                                mem_rate = round(float(used_mem / total_mem), 3)
                            else:
                                mem_rate = 0
                            #gd_dic['queueName'] = queue_name
                            gd_dic['used_vcore'] = used_vcore
                            gd_dic['used_mem'] = used_mem
                            gd_dic['total_vcore'] = total_vcore
                            gd_dic['total_mem'] = total_mem
                            #gd_dic['vcore_rate'] = vcore_rate
                            #gd_dic['mem_rate'] = mem_rate
            		    for k, v in gd_dic.items():
                                key = gd_quename + k
                                gd_dict[key] = v
    #for i in jsonarray:
    #    print(i)
    #    print(i['queueName'])
    #    sub_quename = 'yarn.resourcemanager.'+'root.'+i['queueName']+'.'
    #    sub_dic['capacity'] = i['capacity']
    #    sub_dic['usedCapacity'] = float(i['usedCapacity'])
    #    # print(sub_dic['usedCapacity'])
    #    # if i['capacity']:
    #    #     sub_dic['usedCapacityRate'] = round(float(i['usedCapacity']) / float(i['capacity']), 2)
    #    #     print(sub_quename,i['usedCapacity'],i['capacity'],sub_dic['usedCapacityRate'])
    #    sub_dic['maxCapacity'] = i['maxCapacity']
    #    sub_dic['absoluteCapacity'] = i['absoluteCapacity']
    #    sub_dic['absoluteMaxCapacity'] = i['absoluteMaxCapacity']
    #    sub_dic['absoluteUsedCapacity'] = float(i['absoluteUsedCapacity'])
    #    sub_dic['numApplications'] = i['numApplications']
    #    # sub_dic['state'] = i['state']
    #    sub_dic['resourcesUsedMemory'] = i['resourcesUsed']['memory']
    #    sub_dic['resourcesUsedvCores'] = i['resourcesUsed']['vCores']
    #    for k,v in sub_dic.items():
    #        key =sub_quename + k
    #        sub_dict[key] = v
    #    if i.has_key("queues"):
    #        for j in i['queues']['queue']:
    #            if j:
    #                gd_quename = 'yarn.resourcemanager.'+'root.' + i['queueName'] + '.' + j['queueName']+'.'
    #                gd_dic['capacity'] = j['capacity']
    #                gd_dic['usedCapacity'] = float(j['usedCapacity'])
    #                # if j['capacity']:
    #                #     gd_dic['usedCapacityRate'] = round(float(j['usedCapacity']) / float(j['capacity']), 2)
    #                #     print(gd_quename, j['usedCapacity'], j['capacity'], gd_dic['usedCapacityRate'])
    #                gd_dic['maxCapacity'] = float(j['maxCapacity'])
    #                gd_dic['absoluteCapacity'] = float(j['absoluteCapacity'])
    #                gd_dic['absoluteMaxCapacity'] = float(j['absoluteMaxCapacity'])
    #                gd_dic['absoluteUsedCapacity'] = float(j['absoluteUsedCapacity'])
    #                gd_dic['numApplications'] = j['numApplications']
    #                gd_dic["maxApplications"] = j["maxApplications"]
    #                # gd_dic['state'] = j['state']
    #                gd_dic['resourcesUsedMemory'] = j['resourcesUsed']['memory']
    #                gd_dic['resourcesUsedvCores'] = j['resourcesUsed']['vCores']
    #                gd_dic['pendingContainers'] = j["pendingContainers"]
    #                gd_dic['maxApplicationsPerUser'] = j['maxApplicationsPerUser']
    #                gd_dic['AMResourceLimitvCores'] = j["AMResourceLimit"]["vCores"]
    #                gd_dic['AMResourceLimitMemory'] = j["AMResourceLimit"]["memory"]
    #                gd_dic['usedAMResourcevCores'] = j["usedAMResource"]["vCores"]
    #                gd_dic['usedAMResourceMemory'] = j["usedAMResource"]["memory"]
    #                gd_dic['numActiveApplications'] = j['numActiveApplications']
    #                for k, v in gd_dic.items():
    #                    key = gd_quename + k
    #                    gd_dict[key] = v
    data = dict(sub_dict,**gd_dict)
    print('queue',data)
    data['timestamp'] = time.time()
    return data
    # return None
def get_res(res):
    dic_li = []
    for app in res:
        v = [app[rank] for rank in apprank]
        dic = dict(zip(apprank, v))
        dic['timestamp'] = time.time()
        dic_li.append(dic)
    return dic_li

#def app_rank(activemaster,queue):
#    queue_name = queue.split('.')[-1]
#    li =activemaster.split(':')
#    rm = ResourceManager(li[0], li[1])
#    res = rm.cluster_applications(state='RUNNING').data['apps']['app']
#    queue_res = [dic_res for dic_res in res if dic_res['queue'] == queue_name]
#    # print queue_res
#    queue_rate = (rm.cluster_scheduler_queue(yarn_queue_name=queue_name))['usedCapacity']
#    dic_li = []
#    queue_res.sort(key=lambda k: (k.get('queueUsagePercentage', 0)), reverse=True)
#    # print(queue_rate)
#    if queue_rate:
#        if queue_rate > 20:
#            if len(queue_res) >= 20:
#                dic_li = get_res(queue_res[:20])
#            else:
#                dic_li = get_res(queue_res)
#        else:
#            dic_li = get_res(queue_res)
#    else:
#        v= [0,queue,0,0,0,0]
#        dic = dict(zip(apprank, v))
#        dic['timestamp'] = time.time()
#        dic_li.append(dic)
#    return dic_li
def NodeManagerInfo(host,nm_metrics):
    '''
    通过restapi获取datanode监控数据
    :return:
    '''
    url = 'http://'+host + nm_metrics
    print(url)
    jsonarray = json.loads(requests.get(url=url).content)
    jsonarray = jsonarray['beans'][0]
    #jsonarray = simplejson.loads(jsonarray)
    dic = {}
    for i in nm_list:
        if jsonarray[i]:
            key = 'yarn.nodemanager.'+i
            value = jsonarray[i]
            dic[key] = value
    dic['timestamp'] = time.time()
    return dic

def NodeManagerJvm(host,nm_jvm_metrics):
    '''
    通过restapi获取datanode监控数据
    :return:
    '''
    url = 'http://'+host + nm_jvm_metrics
    jsonarray = json.loads(requests.get(url=url).content)
    jsonarray = jsonarray['beans'][0]
    #jsonarray = simplejson.loads(jsonarray)
    dic = {}
    for i in nm_jvm_list:
        if jsonarray[i]:
            key = 'yarn.nodemanager.'+i
            value = jsonarray[i]
            dic['yarn.nodemanager.heaprate'] = round(float(jsonarray['MemHeapUsedM'])/float(jsonarray['MemHeapMaxM']),3)
            dic[key] = value
    dic['timestamp'] = time.time()
    return dic


def rm_mon(activemaster):
    cluster = clusteMetrics(activemaster)
    jvm = rmJvmMetrics(activemaster)
    queue = getQueueRate(activemaster)
    data1 = dict(cluster,**jvm)
    data = dict(data1,**queue)
    return data

wgoff_rm_active = getActiveRM(wgoff_rm[0], wgoff_rm[1])
#li =activemaster.split(':')
#print('youqinbing',li)
#rm = ResourceManager(li[0], li[1])
#res = rm.cluster_applications(state='RUNNING').data['apps']['app']

#hz_rm_active = getActiveRM(hz_rm[0], hz_rm[1])
def nm_monitor_res():
    for host in nm_host_list:
        if host!='hadoop-48.example.internal' and host != 'hadoop-22.example.internal' and host!= 'hadoop-05.example.internal' and host!= 'hadoop-11.example.internal' and host != 'hadoop-06.example.internal' and host != 'hadoop-44.example.internal':
            nm_res = NodeManagerInfo(host,nm_metrics)
            nm_jvm_res = NodeManagerJvm(host,nm_jvm_metrics)
            ip = host_dict[host]
            post_data_host(ip,nm_res)
            post_data_host(ip,nm_jvm_res)
    return True

nm_monitor = nm_monitor_res()
