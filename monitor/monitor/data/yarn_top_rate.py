#!/usr/bin/python
#-*- coding: utf-8 -*-

import time
from yarn_api_client import ApplicationMaster, HistoryServer, NodeManager, ResourceManager

def app_rank(hostname,queue):
    rm = ResourceManager(hostname, '8088')
    res = rm.cluster_applications(state='RUNNING').data['apps']['app']
    queue_res = [dic_res for dic_res in res if dic_res['queue'] == queue]
    # print queue_res
    queue_rate = (ResourceManager(hostname,'8088').cluster_scheduler_queue(yarn_queue_name=queue))['usedCapacity']
    # print(queue_rate)
    if queue_rate > 10:
        queue_res.sort(key=lambda k: (k.get('queueUsagePercentage', 0)),reverse=True)
        li = []
        dic = {}
        for app in queue_res[:15]:
            dic['name'] = app['name']
            dic['queue'] = app['queue']
            dic['queueUsagePercentage'] = app['queueUsagePercentage']
            dic['applicationType'] = app['applicationType']
            dic['runningContainers'] = app['runningContainers']
            dic['allocatedVCores'] = app['allocatedVCores']
            dic['allocatedMB'] = app['allocatedMB']
            dic['timestamp'] = time.time()
            print dic
            li.append(dic)
        return li

print app_rank('bjwg01-public-datacenter120006165.bjwg01.ksyun.com',queue='etl')
