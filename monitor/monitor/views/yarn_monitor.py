#!/usr/bin/python
#-*- coding: utf-8 -*-
from __future__ import division
from __future__ import print_function
# from __future__ import unicode_literals
import urllib2
import json
import time
import requests
#from api_client import ResourceManager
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
    li = []
    for i in jsonarray:
        dic = {}
        if i['state'] != 'DECOMMISSIONED':
            dic['MemoryRate'] = round(float(i['usedMemoryMB']) / (float(i['availMemoryMB']) + float(i['usedMemoryMB'])),3)
            dic['VCoresRate'] = round(float(i['usedVirtualCores']) / (float(i['availableVirtualCores']) + float(i['usedVirtualCores'])), 3)
        else:
            dic['MemoryRate'] = '0.0'
            dic['VCoresRate'] = 0

        dic['nodeHostName'] = i['nodeHostName']
        dic['state'] = i['state']
        dic['numContainers'] = i['numContainers']
        dic['usedVirtualCores'] = i['usedVirtualCores']
        dic['availableVirtualCores'] = i['availableVirtualCores']
        dic['usedMemoryMB'] = str(round(float(i['usedMemoryMB'])/1024, 2))
        dic['usedMemoryGB'] = dic.pop('usedMemoryMB')
        dic['availMemoryMB'] = str(round(float(i['availMemoryMB'])/1024, 2))
        dic['availMemoryGB'] = dic.pop('availMemoryMB')
        dic['timestamp'] = time.time()
        li.append(dic)
    return li

def root(activemaster):
    url = 'http://'+activemaster+'/jmx?qry=Hadoop:service=ResourceManager,name=QueueMetrics,q0=root'
    res = json.loads(requests.get(url=url).content)['beans'][0]
    dic = {}
    for i in root_list:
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


def _get_res(q, res_key, field):
    """Safely get resource value from queue dict"""
    try:
        return q[res_key][field]
    except (KeyError, TypeError):
        return 0


def _safe_float_div(a, b):
    """Safe division, returns 0 if denominator is 0"""
    try:
        if b and float(b) != 0:
            return round(float(a) / float(b), 3)
    except (ValueError, ZeroDivisionError, TypeError):
        pass
    return 0


def _extract_queue_metrics(q, cluster_total_mb=0, cluster_total_vcores=0):
    """从 scheduler API 的队列节点中提取全部指标
    cluster_total_mb: 集群总内存(MB)，用于计算队列内存占集群百分比
    cluster_total_vcores: 集群总vCores，用于计算队列vCore占集群百分比
    """
    used_vcore = _get_res(q, 'usedResources', 'vCores')
    used_mem_raw = float(_get_res(q, 'usedResources', 'memory'))
    used_mem = used_mem_raw / 1024
    steady_vcore = _get_res(q, 'steadyFairResources', 'vCores')
    steady_mem = float(_get_res(q, 'steadyFairResources', 'memory')) / 1024
    fair_vcore = _get_res(q, 'fairResources', 'vCores')
    fair_mem = float(_get_res(q, 'fairResources', 'memory')) / 1024
    max_vcore = _get_res(q, 'maxResources', 'vCores')
    max_mem = float(_get_res(q, 'maxResources', 'memory')) / 1024
    min_vcore = _get_res(q, 'minResources', 'vCores')
    min_mem = float(_get_res(q, 'minResources', 'memory')) / 1024
    demand_vcore = _get_res(q, 'demandResources', 'vCores')
    demand_mem = float(_get_res(q, 'demandResources', 'memory')) / 1024

    # vcore_rate: allocatedVCores / cluster_total_vcores * 100，四舍五入留三位小数
    if cluster_total_vcores and float(cluster_total_vcores) > 0:
        vcore_rate = round(float(used_vcore) / float(cluster_total_vcores) * 100, 3)
    else:
        vcore_rate = _safe_float_div(used_vcore, steady_vcore)
    # mem_rate: allocatedMB / cluster_total_MB * 100，四舍五入留三位小数
    if cluster_total_mb and float(cluster_total_mb) > 0:
        mem_rate = round(used_mem_raw / float(cluster_total_mb) * 100, 3)
    else:
        mem_rate = _safe_float_div(used_mem, steady_mem)
    fair_vcore_rate = _safe_float_div(used_vcore, fair_vcore)
    fair_mem_rate = _safe_float_div(used_mem, fair_mem)
    max_vcore_rate = _safe_float_div(used_vcore, max_vcore)
    max_mem_rate = _safe_float_div(used_mem, max_mem)

    am_limit = q.get('AMResourceLimit') or {}
    used_am = q.get('usedAMResource') or {}

    metrics = {
        'used_vcore': used_vcore,
        'used_mem': used_mem,
        'total_vcore': steady_vcore,
        'total_mem': steady_mem,
        'vcore_rate': vcore_rate,
        'mem_rate': mem_rate,
        'fair_vcore': fair_vcore,
        'fair_mem': fair_mem,
        'fair_vcore_rate': fair_vcore_rate,
        'fair_mem_rate': fair_mem_rate,
        'max_vcore': max_vcore,
        'max_mem': max_mem,
        'max_vcore_rate': max_vcore_rate,
        'max_mem_rate': max_mem_rate,
        'min_vcore': min_vcore,
        'min_mem': min_mem,
        'demand_vcore': demand_vcore,
        'demand_mem': demand_mem,
        'num_applications': q.get('numApplications', 0),
        'num_active_applications': q.get('numActiveApplications', 0),
        'max_running_apps': q.get('maxRunningApps', 0),
        'am_limit_vcore': am_limit.get('vCores', 0) if isinstance(am_limit, dict) else 0,
        'am_limit_mem': am_limit.get('memory', 0) if isinstance(am_limit, dict) else 0,
        'used_am_vcore': used_am.get('vCores', 0) if isinstance(used_am, dict) else 0,
        'used_am_mem': used_am.get('memory', 0) if isinstance(used_am, dict) else 0,
    }
    return metrics


def getQueueRate(rm_active):
    '''
    获取每个队列使用率及子队列使用率（增强版）
    指标: used_vcore, used_mem, total_vcore, total_mem, vcore_rate, mem_rate,
          fair_vcore, fair_mem, max_vcore, max_mem, min_vcore, min_mem,
          demand_vcore, demand_mem, num_applications, num_active_applications,
          max_running_apps, am_limit_vcore, am_limit_mem, used_am_vcore, used_am_mem,
          fair_vcore_rate, fair_mem_rate, max_vcore_rate, max_mem_rate
    mem_rate = allocatedMB / cluster_total_MB * 100（四舍五入留三位小数）
    vcore_rate = allocatedVCores / cluster_total_vcores * 100（四舍五入留三位小数）
    自动处理动态 3 级队列（root.users.* 等）
    '''
    clusterScheduler = getClusterScheduler(rm_active)
    scheduler_info = clusterScheduler.get('scheduler', {}).get('schedulerInfo', {})
    root_queue = scheduler_info.get('rootQueue', {})
    # 获取集群总内存（MB）和总vCores
    cluster_capacity = scheduler_info.get('clusterCapacity', {})
    if not cluster_capacity:
        # Fair Scheduler: cluster capacity is in rootQueue.clusterResources
        cluster_capacity = root_queue.get('clusterResources', {})
    cluster_total_mb = float(cluster_capacity.get('memory', 0)) if cluster_capacity else 0
    cluster_total_vcores = float(cluster_capacity.get('vCores', 0)) if cluster_capacity else 0
    sub_dict = {}
    gd_dict = {}

    for k, v in root_queue.items():
        if isinstance(v, dict):
            if k == 'childQueues':
                queues = v.get('queue', [])
                if not isinstance(queues, list):
                    queues = [queues]
                for i in queues:
                    sub_quename = i['queueName'] + '.'
                    metrics = _extract_queue_metrics(i, cluster_total_mb, cluster_total_vcores)
                    for mk, mv in metrics.items():
                        sub_dict[sub_quename + mk] = mv

                    # 3rd level queues (including dynamic root.users.*)
                    if 'childQueues' in i:
                        child_queues = i['childQueues'].get('queue', [])
                        if not isinstance(child_queues, list):
                            child_queues = [child_queues]
                        for m in child_queues:
                            gd_quename = m['queueName'].strip(';') + '.'
                            metrics = _extract_queue_metrics(m, cluster_total_mb, cluster_total_vcores)
                            for mk, mv in metrics.items():
                                gd_dict[gd_quename + mk] = mv

    data = dict(sub_dict, **gd_dict)
    data['timestamp'] = time.time()
    return data


def getQueueRunningApps(rm_active):
    '''
    通过 REST API /ws/v1/cluster/apps?state=RUNNING 获取每个队列的真实运行中应用数。
    返回 {queue_name: count} 字典，覆盖 JMX apps_running 计数器（JMX 计数器会因 RM 重启等原因漂移）。
    '''
    url = "http://" + rm_active + "/ws/v1/cluster/apps?state=RUNNING"
    try:
        resp = requests.get(url=url, timeout=30)
        data = json.loads(resp.content)
        apps = data.get('apps', {}).get('app', [])
    except Exception as e:
        print("获取 RUNNING 应用列表失败: %s" % e)
        return {}

    from collections import Counter
    queue_counts = Counter(app.get('queue', '') for app in apps)
    # 转换为 {queue_name: count} 字典
    return dict(queue_counts)


def getQueueJmxMetrics(rm_active):
    '''
    通过 JMX 获取队列级别的详细指标：
    - 应用数: apps_running, apps_pending, apps_completed, apps_killed, apps_failed, apps_submitted
    - 资源: allocated_mb, allocated_vcores, available_mb, available_vcores
    - FairShare: fair_share_mb, fair_share_vcores
    - MaxShare: max_share_mb, max_share_vcores, max_apps
    - MinShare: min_share_mb, min_share_vcores
    - SteadyFairShare: steady_fair_share_mb, steady_fair_share_vcores
    - Pending: pending_mb, pending_vcores, pending_containers
    - Reserved: reserved_mb, reserved_vcores, reserved_containers
    - AM 资源: am_resource_usage_mb/vcores, max_am_share_mb/vcores
    - 调度延迟: alloc_delay_avg, alloc_delay_num_ops
    - 主动应用数: active_applications, active_users
    - 聚合容器: aggregate_containers_allocated/preempted/released
    - 抢占资源: aggregate_memory_mb_preempted, aggregate_vcores_preempted
    - 应用时长分布: running_0(<60s), running_60(60-300s), running_300(300-1440s), running_1440(>1440s)
    - 数据本地性: agg_node_local/rack_local/off_switch_containers
    - jmx_mem_rate: allocatedMB / cluster_total_MB * 100（四舍五入留三位小数）
    - jmx_vcore_rate: allocatedVCores / cluster_total_vcores * 100（四舍五入留三位小数）
    自动发现所有队列（包括动态 root.users.* 队列）
    '''
    url = "http://" + rm_active + "/jmx"
    try:
        resp = requests.get(url=url, timeout=30)
        beans = json.loads(resp.content).get('beans', [])
    except Exception as e:
        print("获取JMX队列指标失败: %s" % e)
        return {'timestamp': time.time()}

    # 第一遍：获取集群总内存（MB）和总vCores
    cluster_total_mb = 0
    cluster_total_vcores = 0
    for bean in beans:
        name = bean.get('name', '')
        if name == 'Hadoop:service=ResourceManager,name=ClusterMetrics':
            cluster_total_mb = float(bean.get('CapabilityMB', 0))
            cluster_total_vcores = float(bean.get('CapabilityVirtualCores', 0))
            break

    data = {}
    for bean in beans:
        name = bean.get('name', '')
        # 只处理 QueueMetrics（非 PartitionQueueMetrics），且不含 user=
        if 'QueueMetrics' not in name:
            continue
        if 'PartitionQueueMetrics' in name:
            continue
        if 'user=' in name:
            continue

        queue = bean.get('tag.Queue', '')
        if not queue:
            continue

        prefix = queue + '.'
        # 应用数
        data[prefix + 'apps_running'] = bean.get('AppsRunning', 0)
        data[prefix + 'apps_pending'] = bean.get('AppsPending', 0)
        data[prefix + 'apps_completed'] = bean.get('AppsCompleted', 0)
        data[prefix + 'apps_killed'] = bean.get('AppsKilled', 0)
        data[prefix + 'apps_failed'] = bean.get('AppsFailed', 0)
        data[prefix + 'apps_submitted'] = bean.get('AppsSubmitted', 0)

        # 已分配资源
        data[prefix + 'allocated_mb'] = bean.get('AllocatedMB', 0)
        data[prefix + 'allocated_vcores'] = bean.get('AllocatedVCores', 0)
        data[prefix + 'allocated_containers'] = bean.get('AllocatedContainers', 0)

        # 可用资源
        data[prefix + 'available_mb'] = bean.get('AvailableMB', 0)
        data[prefix + 'available_vcores'] = bean.get('AvailableVCores', 0)

        # FairShare（瞬时公平份额）
        fair_mb = bean.get('FairShareMB', 0)
        fair_vcores = bean.get('FairShareVCores', 0)
        data[prefix + 'fair_share_mb'] = fair_mb
        data[prefix + 'fair_share_vcores'] = fair_vcores

        # SteadyFairShare（稳态公平份额）
        data[prefix + 'steady_fair_share_mb'] = bean.get('SteadyFairShareMB', 0)
        data[prefix + 'steady_fair_share_vcores'] = bean.get('SteadyFairShareVCores', 0)

        # MaxShare
        max_mb = bean.get('MaxShareMB', 0)
        max_vcores = bean.get('MaxShareVCores', 0)
        data[prefix + 'max_share_mb'] = max_mb
        data[prefix + 'max_share_vcores'] = max_vcores
        data[prefix + 'max_apps'] = bean.get('MaxApps', 0)

        # MinShare
        data[prefix + 'min_share_mb'] = bean.get('MinShareMB', 0)
        data[prefix + 'min_share_vcores'] = bean.get('MinShareVCores', 0)

        # Pending 资源
        data[prefix + 'pending_mb'] = bean.get('PendingMB', 0)
        data[prefix + 'pending_vcores'] = bean.get('PendingVCores', 0)
        data[prefix + 'pending_containers'] = bean.get('PendingContainers', 0)

        # Reserved 资源
        data[prefix + 'reserved_mb'] = bean.get('ReservedMB', 0)
        data[prefix + 'reserved_vcores'] = bean.get('ReservedVCores', 0)
        data[prefix + 'reserved_containers'] = bean.get('ReservedContainers', 0)

        # AM 资源使用
        data[prefix + 'am_resource_usage_mb'] = bean.get('AmResourceUsageMB', 0)
        data[prefix + 'am_resource_usage_vcores'] = bean.get('AmResourceUsageVCores', 0)
        data[prefix + 'max_am_share_mb'] = bean.get('MaxAMShareMB', 0)
        data[prefix + 'max_am_share_vcores'] = bean.get('MaxAMShareVCores', 0)

        # 主动应用数和用户数
        data[prefix + 'active_applications'] = bean.get('ActiveApplications', 0)
        data[prefix + 'active_users'] = bean.get('ActiveUsers', 0)

        # 调度延迟
        data[prefix + 'alloc_delay_avg'] = bean.get('AppAttemptFirstContainerAllocationDelayAvgTime', 0.0)
        data[prefix + 'alloc_delay_num_ops'] = bean.get('AppAttemptFirstContainerAllocationDelayNumOps', 0)

        # 聚合容器指标
        data[prefix + 'aggregate_containers_allocated'] = bean.get('AggregateContainersAllocated', 0)
        data[prefix + 'aggregate_containers_preempted'] = bean.get('AggregateContainersPreempted', 0)
        data[prefix + 'aggregate_containers_released'] = bean.get('AggregateContainersReleased', 0)
        data[prefix + 'aggregate_memory_mb_preempted'] = bean.get('AggregateMemoryMBPreempted', 0)
        data[prefix + 'aggregate_vcores_preempted'] = bean.get('AggregateVcoresPreempted', 0)

        # 应用运行时长分布（分桶统计）
        data[prefix + 'running_0'] = bean.get('running_0', 0)
        data[prefix + 'running_60'] = bean.get('running_60', 0)
        data[prefix + 'running_300'] = bean.get('running_300', 0)
        data[prefix + 'running_1440'] = bean.get('running_1440', 0)

        # 数据本地性（容器分配位置）
        data[prefix + 'agg_node_local_containers'] = bean.get('AggregateNodeLocalContainersAllocated', 0)
        data[prefix + 'agg_rack_local_containers'] = bean.get('AggregateRackLocalContainersAllocated', 0)
        data[prefix + 'agg_off_switch_containers'] = bean.get('AggregateOffSwitchContainersAllocated', 0)

        # 计算使用率
        # jmx_vcore_rate: allocatedVCores / cluster_total_vcores * 100，四舍五入留三位小数
        if cluster_total_vcores > 0:
            data[prefix + 'jmx_vcore_rate'] = round(float(bean.get('AllocatedVCores', 0)) / cluster_total_vcores * 100, 3)
        else:
            data[prefix + 'jmx_vcore_rate'] = 0
        # jmx_mem_rate: allocatedMB / cluster_total_MB * 100，四舍五入留三位小数
        allocated_mb_val = bean.get('AllocatedMB', 0)
        if cluster_total_mb > 0:
            data[prefix + 'jmx_mem_rate'] = round(float(allocated_mb_val) / cluster_total_mb * 100, 3)
        else:
            data[prefix + 'jmx_mem_rate'] = 0
        data[prefix + 'jmx_max_vcore_rate'] = _safe_float_div(
            bean.get('AllocatedVCores', 0), max_vcores)
        data[prefix + 'jmx_max_mem_rate'] = _safe_float_div(
            bean.get('AllocatedMB', 0), max_mb)

    # === RM 级别 JMX 指标（非队列指标）===
    # 前缀
    rm_prefix = 'yarn.resourcemanager.'

    for bean in beans:
        name = bean.get('name', '')

        # ClusterMetrics - 集群级别核心指标
        if name == 'Hadoop:service=ResourceManager,name=ClusterMetrics':
            data[rm_prefix + 'am_launch_delay_avg'] = bean.get('AMLaunchDelayAvgTime', 0.0)
            data[rm_prefix + 'am_launch_delay_num_ops'] = bean.get('AMLaunchDelayNumOps', 0)
            data[rm_prefix + 'am_register_delay_avg'] = bean.get('AMRegisterDelayAvgTime', 0.0)
            data[rm_prefix + 'am_register_delay_num_ops'] = bean.get('AMRegisterDelayNumOps', 0)
            data[rm_prefix + 'am_container_alloc_delay_avg'] = bean.get('AMContainerAllocationDelayAvgTime', 0.0)
            data[rm_prefix + 'am_container_alloc_delay_num_ops'] = bean.get('AMContainerAllocationDelayNumOps', 0)
            data[rm_prefix + 'capability_mb'] = bean.get('CapabilityMB', 0)
            data[rm_prefix + 'capability_vcores'] = bean.get('CapabilityVirtualCores', 0)
            data[rm_prefix + 'utilized_mb'] = bean.get('UtilizedMB', 0)
            data[rm_prefix + 'utilized_vcores'] = bean.get('UtilizedVirtualCores', 0)
            data[rm_prefix + 'num_active_nms'] = bean.get('NumActiveNMs', 0)
            data[rm_prefix + 'num_decommissioned_nms'] = bean.get('NumDecommissionedNMs', 0)
            data[rm_prefix + 'num_decommissioning_nms'] = bean.get('NumDecommissioningNMs', 0)
            data[rm_prefix + 'num_unhealthy_nms'] = bean.get('NumUnhealthyNMs', 0)
            data[rm_prefix + 'num_lost_nms'] = bean.get('NumLostNMs', 0)
            data[rm_prefix + 'num_rebooted_nms'] = bean.get('NumRebootedNMs', 0)
            data[rm_prefix + 'num_shutdown_nms'] = bean.get('NumShutdownNMs', 0)
            data[rm_prefix + 'rm_event_proc_cpu_avg'] = bean.get('RmEventProcCPUAvg', 0)
            data[rm_prefix + 'rm_event_proc_cpu_max'] = bean.get('RmEventProcCPUMax', 0)
            data[rm_prefix + 'cluster_mem_rate'] = _safe_float_div(
                bean.get('UtilizedMB', 0), bean.get('CapabilityMB', 0))
            data[rm_prefix + 'cluster_vcore_rate'] = _safe_float_div(
                bean.get('UtilizedVirtualCores', 0), bean.get('CapabilityVirtualCores', 0))

        # FSOpDurations - FairScheduler 操作耗时
        elif name == 'Hadoop:service=ResourceManager,name=FSOpDurations':
            data[rm_prefix + 'fs_node_update_call_avg'] = bean.get('NodeUpdateCallAvgTime', 0.0)
            data[rm_prefix + 'fs_node_update_call_num_ops'] = bean.get('NodeUpdateCallNumOps', 0)
            data[rm_prefix + 'fs_node_update_call_max'] = bean.get('NodeUpdateCallMaxTime', 0.0)
            data[rm_prefix + 'fs_update_thread_run_avg'] = bean.get('UpdateThreadRunAvgTime', 0.0)
            data[rm_prefix + 'fs_update_thread_run_num_ops'] = bean.get('UpdateThreadRunNumOps', 0)
            data[rm_prefix + 'fs_update_thread_run_max'] = bean.get('UpdateThreadRunMaxTime', 0.0)
            data[rm_prefix + 'fs_continuous_scheduling_run_avg'] = bean.get('ContinuousSchedulingRunAvgTime', 0.0)
            data[rm_prefix + 'fs_continuous_scheduling_run_num_ops'] = bean.get('ContinuousSchedulingRunNumOps', 0)

        # ZKRMStateStoreOpDurations - ZK 状态存储操作耗时
        elif name == 'Hadoop:service=ResourceManager,name=ZKRMStateStoreOpDurations':
            data[rm_prefix + 'zk_update_app_state_avg'] = bean.get('UpdateApplicationStateCallAvgTime', 0.0)
            data[rm_prefix + 'zk_update_app_state_num_ops'] = bean.get('UpdateApplicationStateCallNumOps', 0)
            data[rm_prefix + 'zk_store_app_state_avg'] = bean.get('StoreApplicationStateCallAvgTime', 0.0)
            data[rm_prefix + 'zk_store_app_state_num_ops'] = bean.get('StoreApplicationStateCallNumOps', 0)
            data[rm_prefix + 'zk_remove_app_state_avg'] = bean.get('RemoveApplicationStateCallAvgTime', 0.0)
            data[rm_prefix + 'zk_remove_app_state_num_ops'] = bean.get('RemoveApplicationStateCallNumOps', 0)
            data[rm_prefix + 'zk_load_state_avg'] = bean.get('LoadStateCallAvgTime', 0.0)
            data[rm_prefix + 'zk_load_state_num_ops'] = bean.get('LoadStateCallNumOps', 0)

        # UgiMetrics - 用户认证指标
        elif name == 'Hadoop:service=ResourceManager,name=UgiMetrics':
            data[rm_prefix + 'ugi_login_success_avg'] = bean.get('LoginSuccessAvgTime', 0.0)
            data[rm_prefix + 'ugi_login_success_num_ops'] = bean.get('LoginSuccessNumOps', 0)
            data[rm_prefix + 'ugi_login_failure_avg'] = bean.get('LoginFailureAvgTime', 0.0)
            data[rm_prefix + 'ugi_login_failure_num_ops'] = bean.get('LoginFailureNumOps', 0)
            data[rm_prefix + 'ugi_get_groups_avg'] = bean.get('GetGroupsAvgTime', 0.0)
            data[rm_prefix + 'ugi_get_groups_num_ops'] = bean.get('GetGroupsNumOps', 0)
            data[rm_prefix + 'ugi_renewal_failures'] = bean.get('RenewalFailures', 0)
            data[rm_prefix + 'ugi_renewal_failures_total'] = bean.get('RenewalFailuresTotal', 0)

        # RpcActivity - 各端口 RPC 指标
        elif 'RpcActivityForPort' in name:
            port = name.split('Port')[-1].rstrip('}')
            rpc_prefix = rm_prefix + 'rpc_' + port + '_'
            data[rpc_prefix + 'call_queue_length'] = bean.get('CallQueueLength', 0)
            data[rpc_prefix + 'num_open_connections'] = bean.get('NumOpenConnections', 0)
            data[rpc_prefix + 'received_bytes'] = bean.get('ReceivedBytes', 0)
            data[rpc_prefix + 'sent_bytes'] = bean.get('SentBytes', 0)
            data[rpc_prefix + 'rpc_processing_time_avg'] = bean.get('RpcProcessingTimeAvgTime', 0.0)
            data[rpc_prefix + 'rpc_processing_time_num_ops'] = bean.get('RpcProcessingTimeNumOps', 0)
            data[rpc_prefix + 'rpc_queue_time_avg'] = bean.get('RpcQueueTimeAvgTime', 0.0)
            data[rpc_prefix + 'rpc_queue_time_num_ops'] = bean.get('RpcQueueTimeNumOps', 0)
            data[rpc_prefix + 'rpc_slow_calls'] = bean.get('RpcSlowCalls', 0)
            data[rpc_prefix + 'rpc_client_backoff'] = bean.get('RpcClientBackoff', 0)
            data[rpc_prefix + 'rpc_auth_failures'] = bean.get('RpcAuthenticationFailures', 0)
            data[rpc_prefix + 'rpc_auth_successes'] = bean.get('RpcAuthenticationSuccesses', 0)
            data[rpc_prefix + 'rpc_authz_failures'] = bean.get('RpcAuthorizationFailures', 0)
            data[rpc_prefix + 'rpc_authz_successes'] = bean.get('RpcAuthorizationSuccesses', 0)
            data[rpc_prefix + 'num_dropped_connections'] = bean.get('NumDroppedConnections', 0)
            data[rpc_prefix + 'rpc_lock_wait_time_avg'] = bean.get('RpcLockWaitTimeAvgTime', 0.0)
            data[rpc_prefix + 'rpc_lock_wait_time_num_ops'] = bean.get('RpcLockWaitTimeNumOps', 0)

        # RpcDetailedActivity - 各端口详细 RPC 指标
        elif 'RpcDetailedActivityForPort' in name:
            port = name.split('Port')[-1].rstrip('}')
            detail_prefix = rm_prefix + 'rpcd_' + port + '_'
            # 通用关键操作指标
            for op_key, op_name in [
                ('SubmitApplication', 'submit_app'),
                ('ForceKillApplication', 'kill_app'),
                ('GetApplicationReport', 'get_app_report'),
                ('GetApplications', 'get_apps'),
                ('GetNewApplication', 'get_new_app'),
                ('GetClusterMetrics', 'get_cluster_metrics'),
                ('GetClusterNodes', 'get_cluster_nodes'),
                ('GetQueueInfo', 'get_queue_info'),
                ('NodeHeartbeat', 'node_heartbeat'),
                ('RegisterNodeManager', 'register_nm'),
                ('Allocate', 'allocate'),
                ('RegisterApplicationMaster', 'register_am'),
                ('FinishApplicationMaster', 'finish_am'),
                ('RefreshQueues', 'refresh_queues'),
                ('GetServiceStatus', 'get_service_status'),
                ('MonitorHealth', 'monitor_health'),
            ]:
                avg = bean.get(op_key + 'AvgTime', None)
                if avg is not None:
                    data[detail_prefix + op_name + '_avg'] = avg
                    data[detail_prefix + op_name + '_num_ops'] = bean.get(op_key + 'NumOps', 0)

        # JvmMetrics - 补充 GC 阈值指标（现有 rmJvmMetrics 未覆盖的）
        elif name == 'Hadoop:service=ResourceManager,name=JvmMetrics':
            data[rm_prefix + 'gc_num_info_threshold'] = bean.get('GcNumInfoThresholdExceeded', 0)
            data[rm_prefix + 'gc_num_warn_threshold'] = bean.get('GcNumWarnThresholdExceeded', 0)
            data[rm_prefix + 'gc_total_extra_sleep_time'] = bean.get('GcTotalExtraSleepTime', 0)

    data['timestamp'] = time.time()
    return data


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
#    queue_rate = (rm.cluster_scheduler_queue(queue_name=queue_name))['usedCapacity']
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

def NodeManagerInfo(host, nm_metrics):
    '''
    通过restapi获取datanode监控数据
    '''
    try:
        url = 'http://' + host + nm_metrics
        response = requests.get(url=url, timeout=10)
        response.raise_for_status()

        jsonarray = json.loads(response.content)
        jsonarray = jsonarray['beans'][0]

        dic = {}
        for i in nm_list:
            if jsonarray.get(i):
                key = 'yarn.nodemanager.' + i
                value = jsonarray[i]
                dic[key] = value

        dic['timestamp'] = time.time()
        return dic

    except requests.exceptions.ConnectionError:
        print("连接被拒绝: %s - 节点可能已停服" % host)
        return None
    except requests.exceptions.Timeout:
        print("连接超时: %s" % host)
        return None
    except requests.exceptions.RequestException as e:
        print("请求错误 %s: %s" % (host, e))
        return None
    except (KeyError, IndexError, ValueError) as e:
        print("数据解析错误 %s: %s" % (host, e))
        return None

def NodeManagerJvm(host, nm_jvm_metrics):
    '''
    通过restapi获取datanode监控数据
    '''
    try:
        url = 'http://' + host + nm_jvm_metrics
        response = requests.get(url=url, timeout=10)
        response.raise_for_status()

        jsonarray = json.loads(response.content)
        jsonarray = jsonarray['beans'][0]

        dic = {}
        for i in nm_jvm_list:
            if jsonarray.get(i):
                key = 'yarn.nodemanager.' + i
                value = jsonarray[i]
                dic[key] = value

        if jsonarray.get('MemHeapUsedM') and jsonarray.get('MemHeapMaxM'):
            try:
                heap_used = float(jsonarray['MemHeapUsedM'])
                heap_max = float(jsonarray['MemHeapMaxM'])
                if heap_max > 0:
                    dic['yarn.nodemanager.heaprate'] = round(heap_used / heap_max, 3)
            except (ValueError, ZeroDivisionError):
                pass

        dic['timestamp'] = time.time()
        return dic

    except requests.exceptions.ConnectionError:
        print("连接被拒绝: %s - 节点可能已停服" % host)
        return None
    except Exception as e:
        print("获取JVM监控数据失败 %s: %s" % (host, e))
        return None

def rm_mon(activemaster):
    cluster = clusteMetrics(activemaster)
    jvm = rmJvmMetrics(activemaster)
    queue = getQueueRate(activemaster)
    jmx_queue = getQueueJmxMetrics(activemaster)
    # 用 REST API 真实计数覆盖 JMX apps_running（JMX 计数器会漂移）
    running_apps = getQueueRunningApps(activemaster)
    for qname, count in running_apps.items():
        jmx_queue[qname + '.apps_running'] = count
    data1 = dict(cluster, **jvm)
    data2 = dict(data1, **queue)
    data = dict(data2, **jmx_queue)
    return data

wgoff_rm_active = getActiveRM(wgoff_rm[0], wgoff_rm[1])
#li =activemaster.split(':')
#print('youqinbing',li)
#rm = ResourceManager(li[0], li[1])
#res = rm.cluster_applications(state='RUNNING').data['apps']['app']

#hz_rm_active = getActiveRM(hz_rm[0], hz_rm[1])
def nm_monitor_res():
    success_count = 0
    fail_count = 0

    for host in nm_host_list:
        skip_hosts = []

        if host in skip_hosts:
            continue

        try:
            nm_res = NodeManagerInfo(host, nm_metrics)
            nm_jvm_res = NodeManagerJvm(host, nm_jvm_metrics)

            if nm_res and nm_jvm_res:
                ip = host_dict.get(host)
                if ip:
                    post_data_host(ip, nm_res)
                    post_data_host(ip, nm_jvm_res)
                    success_count += 1
                else:
                    print("未找到主机 %s 对应的IP地址" % host)
                    fail_count += 1
            else:
                fail_count += 1
                print("获取 %s 监控数据失败" % host)

        except Exception as e:
            print("处理主机 %s 时发生错误: %s" % (host, e))
            fail_count += 1

    print("NodeManager监控完成: 成功 %d 个, 失败 %d 个" % (success_count, fail_count))
    return success_count > 0


nm_monitor = nm_monitor_res()
