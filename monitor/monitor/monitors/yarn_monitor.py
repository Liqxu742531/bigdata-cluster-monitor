# -*- coding: utf-8 -*-
"""
Refactored YARN Monitor.

Collects metrics from YARN ResourceManager and NodeManagers:
- Cluster metrics (yarn.resourcemanager.*)
- RM JVM metrics (yarn.resourcemanager.*)
- Queue/scheduler metrics (yarn.resourcemanager.queue.*.*)
- Per-NodeManager metrics (yarn.nodemanager.*)
- Per-NodeManager JVM metrics (yarn.nodemanager.*)

All metric names and prefixes match the original views/yarn_monitor.py for Grafana compatibility.
"""
from __future__ import division

import logging

from monitors.base import BaseMonitor

logger = logging.getLogger(__name__)

# Hostname to IP mapping for CDH test cluster
HOST_DICT = {
    'hadoop101': '10.0.6.132',
    'hadoop102': '10.0.6.129',
    'hadoop103': '10.0.6.130',
    'hadoop104': '10.0.6.141',
    'hadoop105': '10.0.6.133',
}


class YARNMonitor(BaseMonitor):
    """YARN ResourceManager and NodeManager metrics collector."""

    def __init__(self, http_client, opentsdb_client, rm_hosts, nm_hosts, nm_skip_hosts,
                 nm_metrics_url, nm_jvm_metrics_url,
                 nm_metrics_list, nm_jvm_list):
        super(YARNMonitor, self).__init__(http_client, opentsdb_client)
        self.rm_hosts = rm_hosts  # List of RM hosts: ['host1:8088', 'host2:8088']
        self.nm_hosts = nm_hosts  # List of NM hostnames (can be empty for auto-discovery)
        self.nm_skip_hosts = nm_skip_hosts  # NM hosts to skip (decommissioned/problem nodes)
        self.nm_metrics_url = nm_metrics_url
        self.nm_jvm_metrics_url = nm_jvm_metrics_url
        self.nm_metrics_list = nm_metrics_list
        self.nm_jvm_list = nm_jvm_list

    def _get_active_rm(self):
        """Find the active ResourceManager from the HA pair."""
        try:
            master1 = self.rm_hosts[0]
            master2 = self.rm_hosts[1]

            url1 = "http://%s/ws/v1/cluster/info" % master1
            data1 = self.http.get_json(url1)
            if not data1:
                logger.warning("Failed to get cluster info from RM1: %s", master1)
                return master2  # Assume second is active if first is down

            url2 = "http://%s/ws/v1/cluster/info" % master2
            data2 = self.http.get_json(url2)
            if not data2:
                logger.warning("Failed to get cluster info from RM2: %s", master2)
                return master1

            ha_state1 = data1.get('clusterInfo', {}).get('haState', '')
            ha_state2 = data2.get('clusterInfo', {}).get('haState', '')

            if ha_state1 == 'ACTIVE':
                return master1
            elif ha_state2 == 'ACTIVE':
                return master2
            else:
                logger.error("No active RM found: %s=%s, %s=%s",
                             master1, ha_state1, master2, ha_state2)
                return master1  # Fallback to first
        except Exception as e:
            logger.error("Error finding active RM: %s", e)
            return self.rm_hosts[0]

    def discover_nodemanager_hosts(self):
        """
        Dynamically discover all RUNNING NodeManager nodes from RM REST API.
        Returns list of (hostname, node_http_address) tuples.
        Skips nodes in nm_skip_hosts and non-RUNNING states.
        """
        active_rm = self._get_active_rm()
        url = "http://%s/ws/v1/cluster/nodes" % active_rm
        data = self.http.get_json(url)
        if not data:
            logger.error("Failed to fetch nodes from RM %s", active_rm)
            return []

        nodes = data.get('nodes', {}).get('node', [])
        nm_list = []
        skip_names = set(self.nm_skip_hosts)
        # Also skip short names (e.g. 'core-1-11') when full hostnames are in skip list
        for node in nodes:
            state = node.get('state', '')
            hostname = node.get('nodeHostName', '')
            if state != 'RUNNING':
                logger.info("Skipping NM %s (state=%s)", hostname, state)
                continue
            if hostname in skip_names:
                logger.info("Skipping NM %s (in skip list)", hostname)
                continue
            # Also skip short name match
            short_name = hostname.split('.')[0]
            if short_name in skip_names:
                logger.info("Skipping NM %s (short name in skip list)", hostname)
                continue
            nm_list.append((hostname, node))
            logger.info("Discovered NM: %s", hostname)

        logger.info("Discovered %d RUNNING NodeManagers", len(nm_list))
        return nm_list

    def collect_node_summary_metrics(self):
        """
        Collect node summary metrics from RM /ws/v1/cluster/nodes API.
        Reports per-node: total/used/available memory & vcores,
        containers count, utilization rates, etc.
        Returns dict of all node metrics.
        """
        discovered = self.discover_nodemanager_hosts()
        if not discovered:
            return {}

        all_metrics = {}
        for hostname, node_info in discovered:
            ip = HOST_DICT.get(hostname, hostname.split('.')[0])
            prefix = 'yarn.nodemanager.summary.'

            # Basic info
            all_metrics[prefix + 'totalMemoryMB'] = node_info.get('totalResource', {}).get('memory', 0)
            all_metrics[prefix + 'totalVirtualCores'] = node_info.get('totalResource', {}).get('vCores', 0)
            all_metrics[prefix + 'usedMemoryMB'] = node_info.get('usedResource', {}).get('memory', 0)
            all_metrics[prefix + 'usedVirtualCores'] = node_info.get('usedResource', {}).get('vCores', 0)
            all_metrics[prefix + 'availableMemoryMB'] = node_info.get('availableResource', {}).get('memory', 0)
            all_metrics[prefix + 'availableVirtualCores'] = node_info.get('availableResource', {}).get('vCores', 0)

            # Containers
            all_metrics[prefix + 'numContainers'] = node_info.get('numContainers', 0)
            all_metrics[prefix + 'numRunningContainers'] = node_info.get('numRunningOpportContainers', 0)
            all_metrics[prefix + 'numQueuedContainers'] = node_info.get('numQueuedContainers', 0)

            # Utilization rates
            all_metrics[prefix + 'memUtilization'] = node_info.get('memUtilization', 0)
            all_metrics[prefix + 'cpuUtilization'] = node_info.get('cpuUtilization', 0)

            # Memory rates
            used_mem = node_info.get('usedResource', {}).get('memory', 0)
            total_mem = node_info.get('totalResource', {}).get('memory', 1)
            all_metrics[prefix + 'memUsedRate'] = round(used_mem / total_mem, 3) if total_mem else 0

            vcores_used = node_info.get('usedResource', {}).get('vCores', 0)
            vcores_total = node_info.get('totalResource', {}).get('vCores', 1)
            all_metrics[prefix + 'vcoreUsedRate'] = round(vcores_used / vcores_total, 3) if vcores_total else 0

            # State
            state = node_info.get('state', 'UNKNOWN')
            all_metrics[prefix + 'state'] = 1 if state == 'RUNNING' else 0

            self.opentsdb.send_batch(all_metrics, host=ip)
            logger.info("Reported NM summary metrics for %s (%s)", hostname, ip)

        return all_metrics

    def _collect_cluster_metrics(self, active_rm):
        """Collect YARN cluster metrics."""
        url = "http://%s/ws/v1/cluster/metrics" % active_rm
        data = self.http.get_json(url)
        if not data:
            return None

        cluster = data.get('clusterMetrics', {})
        if not cluster:
            return None

        metrics = {}
        try:
            allocated_vcores = cluster.get('allocatedVirtualCores', 0)
            total_vcores = cluster.get('totalVirtualCores', 1)
            metrics['VCoresRate'] = round(allocated_vcores / total_vcores, 3) if total_vcores else 0

            allocated_mb = cluster.get('allocatedMB', 0)
            total_mb = cluster.get('totalMB', 1)
            metrics['MemRate'] = round(allocated_mb / total_mb, 3) if total_mb else 0

            metrics['allocatedGB'] = round(float(allocated_mb) / 1024, 3)
            metrics['availableGB'] = round(float(cluster.get('availableMB', 0)) / 1024, 3)
            metrics['totalGB'] = round(float(total_mb) / 1024, 3)

            # Copy remaining fields
            for k, v in cluster.items():
                if k not in ('allocatedMB', 'availableMB', 'totalMB'):
                    metrics[k] = v
        except (TypeError, ValueError, ZeroDivisionError) as e:
            logger.error("Error parsing cluster metrics: %s", e)
            return None

        return self._prefix(metrics, 'yarn.resourcemanager.')

    def _collect_rm_jvm_metrics(self, active_rm):
        """Collect ResourceManager JVM metrics."""
        url = "http://%s/jmx?qry=Hadoop:service=ResourceManager,name=JvmMetrics" % active_rm
        data = self.http.get_json(url)
        if not data or not data.get('beans'):
            return None

        res = data['beans'][0]
        metrics = {}
        try:
            metrics['MemNonHeapUsedM'] = res.get('MemNonHeapUsedM', 0)
            metrics['MemNonHeapCommittedM'] = res.get('MemNonHeapCommittedM', 0)
            metrics['MemNonHeapMaxM'] = res.get('MemNonHeapMaxM', 0)
            metrics['MemHeapUsedM'] = res.get('MemHeapUsedM', 0)
            metrics['MemHeapCommittedM'] = res.get('MemHeapCommittedM', 0)
            metrics['MemHeapMaxM'] = res.get('MemHeapMaxM', 0)
            metrics['MemHeapRate'] = round(
                float(res.get('MemHeapUsedM', 0)) / float(res.get('MemHeapMaxM', 1)), 3)
            metrics['MemMaxM'] = res.get('MemMaxM', 0)
            metrics['GcCount'] = res.get('GcCount', 0)
            metrics['GcTimeMillis'] = res.get('GcTimeMillis', 0)
            metrics['ThreadsNew'] = res.get('ThreadsNew', 0)
            metrics['ThreadsRunnable'] = res.get('ThreadsRunnable', 0)
            metrics['ThreadsBlocked'] = res.get('ThreadsBlocked', 0)
            metrics['ThreadsWaiting'] = res.get('ThreadsWaiting', 0)
            metrics['ThreadsTimedWaiting'] = res.get('ThreadsTimedWaiting', 0)
            metrics['ThreadsTerminated'] = res.get('ThreadsTerminated', 0)
            metrics['LogFatal'] = res.get('LogFatal', 0)
            metrics['LogError'] = res.get('LogError', 0)
            metrics['LogWarn'] = res.get('LogWarn', 0)
            metrics['LogInfo'] = res.get('LogInfo', 0)
        except (TypeError, ValueError) as e:
            logger.error("Error parsing RM JVM metrics: %s", e)
            return None

        return self._prefix(metrics, 'yarn.resourcemanager.')

    @staticmethod
    def _get_res(q, res_key, field):
        """Safely get resource value from queue dict."""
        try:
            return q[res_key][field]
        except (KeyError, TypeError):
            return 0

    @staticmethod
    def _safe_div(a, b):
        """Safe division, returns 0 if denominator is 0."""
        try:
            if b and float(b) != 0:
                return round(float(a) / float(b), 3)
        except (ValueError, ZeroDivisionError, TypeError):
            pass
        return 0

    def _extract_queue_metrics(self, q, cluster_total_mb=0, cluster_total_vcores=0):
        """Extract all metrics from a scheduler API queue node.
        cluster_total_mb: total cluster memory in MB, used for mem_rate calculation.
        cluster_total_vcores: total cluster vcores, used for vcore_rate calculation.
        mem_rate = allocatedMB / cluster_total_MB (ratio 0-1)
        vcore_rate = allocatedVCores / cluster_total_vcores (ratio 0-1)
        """
        used_vcore = self._get_res(q, 'usedResources', 'vCores')
        used_mem_raw = float(self._get_res(q, 'usedResources', 'memory'))
        used_mem = used_mem_raw / 1024
        steady_vcore = self._get_res(q, 'steadyFairResources', 'vCores')
        steady_mem = float(self._get_res(q, 'steadyFairResources', 'memory')) / 1024
        fair_vcore = self._get_res(q, 'fairResources', 'vCores')
        fair_mem = float(self._get_res(q, 'fairResources', 'memory')) / 1024
        max_vcore = self._get_res(q, 'maxResources', 'vCores')
        max_mem = float(self._get_res(q, 'maxResources', 'memory')) / 1024
        min_vcore = self._get_res(q, 'minResources', 'vCores')
        min_mem = float(self._get_res(q, 'minResources', 'memory')) / 1024
        demand_vcore = self._get_res(q, 'demandResources', 'vCores')
        demand_mem = float(self._get_res(q, 'demandResources', 'memory')) / 1024

        am_limit = q.get('AMResourceLimit') or {}
        used_am = q.get('usedAMResource') or {}
        if not isinstance(am_limit, dict):
            am_limit = {}
        if not isinstance(used_am, dict):
            used_am = {}

        # mem_rate: allocatedMB / cluster_total_MB, ratio 0-1, rounded to 3 decimal places
        if cluster_total_mb and float(cluster_total_mb) > 0:
            mem_rate = round(used_mem_raw / float(cluster_total_mb), 3)
        else:
            mem_rate = self._safe_div(used_mem, steady_mem)

        # vcore_rate: allocatedVCores / cluster_total_vcores, ratio 0-1, rounded to 3 decimal places
        if cluster_total_vcores and float(cluster_total_vcores) > 0:
            vcore_rate = round(float(used_vcore) / float(cluster_total_vcores), 3)
        else:
            vcore_rate = self._safe_div(used_vcore, steady_vcore)

        return {
            'used_vcore': used_vcore,
            'used_mem': used_mem,
            'total_vcore': steady_vcore,
            'total_mem': steady_mem,
            'vcore_rate': vcore_rate,
            'mem_rate': mem_rate,
            'fair_vcore': fair_vcore,
            'fair_mem': fair_mem,
            'fair_vcore_rate': self._safe_div(used_vcore, fair_vcore),
            'fair_mem_rate': self._safe_div(used_mem, fair_mem),
            'max_vcore': max_vcore,
            'max_mem': max_mem,
            'max_vcore_rate': self._safe_div(used_vcore, max_vcore),
            'max_mem_rate': self._safe_div(used_mem, max_mem),
            'min_vcore': min_vcore,
            'min_mem': min_mem,
            'demand_vcore': demand_vcore,
            'demand_mem': demand_mem,
            'num_applications': q.get('numApplications', 0),
            'num_active_applications': q.get('numActiveApplications', 0),
            'max_running_apps': q.get('maxRunningApps', 0),
            'am_limit_vcore': am_limit.get('vCores', 0),
            'am_limit_mem': am_limit.get('memory', 0),
            'used_am_vcore': used_am.get('vCores', 0),
            'used_am_mem': used_am.get('memory', 0),
        }

    def _collect_queue_metrics(self, active_rm):
        """Collect YARN queue/scheduler metrics (enhanced).

        Extracts per-queue: used/total/fair/max/min/demand resources,
        utilization rates, app counts, AM resource usage.
        mem_rate = allocatedMB / cluster_total_MB (ratio 0-1, rounded to 3 decimal places)
        vcore_rate = allocatedVCores / cluster_total_vcores (ratio 0-1, rounded to 3 decimal places)
        Handles dynamic 3rd level queues (root.users.* etc).
        """
        url = "http://%s/ws/v1/cluster/scheduler" % active_rm
        data = self.http.get_json(url)
        if not data:
            return None

        try:
            scheduler_info = data.get('scheduler', {}).get('schedulerInfo', {})
            root_queue = scheduler_info.get('rootQueue', {})
        except (AttributeError, TypeError):
            logger.error("Unexpected scheduler info structure")
            return None

        if not root_queue:
            return None

        # Get cluster total memory (MB) and vcores for rate calculations
        cluster_capacity = scheduler_info.get('clusterCapacity', {})
        if not cluster_capacity:
            # Fair Scheduler: cluster capacity is in rootQueue.clusterResources
            cluster_capacity = root_queue.get('clusterResources', {})
        cluster_total_mb = float(cluster_capacity.get('memory', 0)) if cluster_capacity else 0
        cluster_total_vcores = float(cluster_capacity.get('vCores', 0)) if cluster_capacity else 0

        sub_dict = {}
        gd_dict = {}

        for k, v in root_queue.items():
            if not isinstance(v, dict):
                continue
            if k != 'childQueues':
                continue

            queues = v.get('queue', [])
            if not isinstance(queues, list):
                queues = [queues]

            for queue in queues:
                sub_quename = queue.get('queueName', '') + '.'
                metrics = self._extract_queue_metrics(queue, cluster_total_mb, cluster_total_vcores)
                for mk, mv in metrics.items():
                    sub_dict[sub_quename + mk] = mv

                # 3rd level queues (including dynamic root.users.*)
                child_queues = queue.get('childQueues', {})
                if isinstance(child_queues, dict):
                    gc_queues = child_queues.get('queue', [])
                    if not isinstance(gc_queues, list):
                        gc_queues = [gc_queues]
                    for gc_queue in gc_queues:
                        gd_quename = gc_queue.get('queueName', '').strip(';') + '.'
                        metrics = self._extract_queue_metrics(gc_queue, cluster_total_mb, cluster_total_vcores)
                        for mk, mv in metrics.items():
                            gd_dict[gd_quename + mk] = mv

        all_queue_metrics = {}
        all_queue_metrics.update(sub_dict)
        all_queue_metrics.update(gd_dict)
        return all_queue_metrics

    def _collect_queue_jmx_metrics(self, active_rm):
        """Collect queue-level JMX metrics.

        Includes: apps_running/pending/completed/killed/failed/submitted,
        allocated/available resources, FairShare, MaxShare, MinShare,
        SteadyFairShare, pending/reserved resources, AM usage + max AM share,
        allocation delay + num_ops, active applications/users, aggregate containers
        (allocated/preempted/released), preempted resources (MB/vcores),
        app running duration distribution (running_0/60/300/1440),
        data locality (node-local/rack-local/off-switch containers).
        jmx_mem_rate = allocatedMB / cluster_total_MB (ratio 0-1, rounded to 3 decimal places)
        jmx_vcore_rate = allocatedVCores / cluster_total_vcores (ratio 0-1, rounded to 3 decimal places)
        """
        url = "http://%s/jmx" % active_rm
        data = self.http.get_json(url)
        if not data:
            return None

        beans = data.get('beans', [])
        if not beans:
            return None

        # First pass: get cluster total memory (MB) and vcores from ClusterMetrics
        cluster_total_mb = 0
        cluster_total_vcores = 0
        for bean in beans:
            name = bean.get('name', '')
            if name == 'Hadoop:service=ResourceManager,name=ClusterMetrics':
                cluster_total_mb = float(bean.get('CapabilityMB', 0))
                cluster_total_vcores = float(bean.get('CapabilityVirtualCores', 0))
                break

        result = {}
        for bean in beans:
            name = bean.get('name', '')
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
            fair_mb = bean.get('FairShareMB', 0)
            fair_vcores = bean.get('FairShareVCores', 0)
            max_mb = bean.get('MaxShareMB', 0)
            max_vcores = bean.get('MaxShareVCores', 0)

            result[prefix + 'apps_running'] = bean.get('AppsRunning', 0)
            result[prefix + 'apps_pending'] = bean.get('AppsPending', 0)
            result[prefix + 'apps_completed'] = bean.get('AppsCompleted', 0)
            result[prefix + 'apps_killed'] = bean.get('AppsKilled', 0)
            result[prefix + 'apps_failed'] = bean.get('AppsFailed', 0)
            result[prefix + 'apps_submitted'] = bean.get('AppsSubmitted', 0)
            result[prefix + 'allocated_mb'] = bean.get('AllocatedMB', 0)
            result[prefix + 'allocated_vcores'] = bean.get('AllocatedVCores', 0)
            result[prefix + 'allocated_containers'] = bean.get('AllocatedContainers', 0)
            result[prefix + 'available_mb'] = bean.get('AvailableMB', 0)
            result[prefix + 'available_vcores'] = bean.get('AvailableVCores', 0)
            result[prefix + 'fair_share_mb'] = fair_mb
            result[prefix + 'fair_share_vcores'] = fair_vcores
            result[prefix + 'steady_fair_share_mb'] = bean.get('SteadyFairShareMB', 0)
            result[prefix + 'steady_fair_share_vcores'] = bean.get('SteadyFairShareVCores', 0)
            result[prefix + 'max_share_mb'] = max_mb
            result[prefix + 'max_share_vcores'] = max_vcores
            result[prefix + 'max_apps'] = bean.get('MaxApps', 0)
            result[prefix + 'min_share_mb'] = bean.get('MinShareMB', 0)
            result[prefix + 'min_share_vcores'] = bean.get('MinShareVCores', 0)
            result[prefix + 'pending_mb'] = bean.get('PendingMB', 0)
            result[prefix + 'pending_vcores'] = bean.get('PendingVCores', 0)
            result[prefix + 'pending_containers'] = bean.get('PendingContainers', 0)
            result[prefix + 'reserved_mb'] = bean.get('ReservedMB', 0)
            result[prefix + 'reserved_vcores'] = bean.get('ReservedVCores', 0)
            result[prefix + 'reserved_containers'] = bean.get('ReservedContainers', 0)
            result[prefix + 'am_resource_usage_mb'] = bean.get('AmResourceUsageMB', 0)
            result[prefix + 'am_resource_usage_vcores'] = bean.get('AmResourceUsageVCores', 0)
            result[prefix + 'max_am_share_mb'] = bean.get('MaxAMShareMB', 0)
            result[prefix + 'max_am_share_vcores'] = bean.get('MaxAMShareVCores', 0)
            result[prefix + 'active_applications'] = bean.get('ActiveApplications', 0)
            result[prefix + 'active_users'] = bean.get('ActiveUsers', 0)
            result[prefix + 'alloc_delay_avg'] = bean.get('AppAttemptFirstContainerAllocationDelayAvgTime', 0.0)
            result[prefix + 'alloc_delay_num_ops'] = bean.get('AppAttemptFirstContainerAllocationDelayNumOps', 0)
            result[prefix + 'aggregate_containers_allocated'] = bean.get('AggregateContainersAllocated', 0)
            result[prefix + 'aggregate_containers_preempted'] = bean.get('AggregateContainersPreempted', 0)
            result[prefix + 'aggregate_containers_released'] = bean.get('AggregateContainersReleased', 0)
            result[prefix + 'aggregate_memory_mb_preempted'] = bean.get('AggregateMemoryMBPreempted', 0)
            result[prefix + 'aggregate_vcores_preempted'] = bean.get('AggregateVcoresPreempted', 0)
            result[prefix + 'running_0'] = bean.get('running_0', 0)
            result[prefix + 'running_60'] = bean.get('running_60', 0)
            result[prefix + 'running_300'] = bean.get('running_300', 0)
            result[prefix + 'running_1440'] = bean.get('running_1440', 0)
            result[prefix + 'agg_node_local_containers'] = bean.get('AggregateNodeLocalContainersAllocated', 0)
            result[prefix + 'agg_rack_local_containers'] = bean.get('AggregateRackLocalContainersAllocated', 0)
            result[prefix + 'agg_off_switch_containers'] = bean.get('AggregateOffSwitchContainersAllocated', 0)
            result[prefix + 'jmx_vcore_rate'] = round(
                float(bean.get('AllocatedVCores', 0)) / cluster_total_vcores, 3
            ) if cluster_total_vcores > 0 else 0
            # jmx_mem_rate: allocatedMB / cluster_total_MB, ratio 0-1, rounded to 3 decimal places
            allocated_mb_val = bean.get('AllocatedMB', 0)
            if cluster_total_mb > 0:
                result[prefix + 'jmx_mem_rate'] = round(
                    float(allocated_mb_val) / cluster_total_mb, 3)
            else:
                result[prefix + 'jmx_mem_rate'] = 0
            result[prefix + 'jmx_max_vcore_rate'] = self._safe_div(
                bean.get('AllocatedVCores', 0), max_vcores)
            result[prefix + 'jmx_max_mem_rate'] = self._safe_div(
                bean.get('AllocatedMB', 0), max_mb)

        return result

    def _collect_rm_jmx_metrics(self, active_rm):
        """Collect RM-level JMX metrics (non-queue).

        Includes: ClusterMetrics (AM delays, capability, NM counts),
        FSOpDurations, ZKRMStateStoreOpDurations, RpcActivity,
        RpcDetailedActivity, UgiMetrics, JvmMetrics extras.
        """
        url = "http://%s/jmx" % active_rm
        data = self.http.get_json(url)
        if not data:
            return None

        beans = data.get('beans', [])
        if not beans:
            return None

        result = {}
        rm_prefix = 'yarn.resourcemanager.'

        for bean in beans:
            name = bean.get('name', '')

            # ClusterMetrics
            if name == 'Hadoop:service=ResourceManager,name=ClusterMetrics':
                result[rm_prefix + 'am_launch_delay_avg'] = bean.get('AMLaunchDelayAvgTime', 0.0)
                result[rm_prefix + 'am_launch_delay_num_ops'] = bean.get('AMLaunchDelayNumOps', 0)
                result[rm_prefix + 'am_register_delay_avg'] = bean.get('AMRegisterDelayAvgTime', 0.0)
                result[rm_prefix + 'am_register_delay_num_ops'] = bean.get('AMRegisterDelayNumOps', 0)
                result[rm_prefix + 'am_container_alloc_delay_avg'] = bean.get('AMContainerAllocationDelayAvgTime', 0.0)
                result[rm_prefix + 'am_container_alloc_delay_num_ops'] = bean.get('AMContainerAllocationDelayNumOps', 0)
                result[rm_prefix + 'capability_mb'] = bean.get('CapabilityMB', 0)
                result[rm_prefix + 'capability_vcores'] = bean.get('CapabilityVirtualCores', 0)
                result[rm_prefix + 'utilized_mb'] = bean.get('UtilizedMB', 0)
                result[rm_prefix + 'utilized_vcores'] = bean.get('UtilizedVirtualCores', 0)
                result[rm_prefix + 'num_active_nms'] = bean.get('NumActiveNMs', 0)
                result[rm_prefix + 'num_decommissioned_nms'] = bean.get('NumDecommissionedNMs', 0)
                result[rm_prefix + 'num_decommissioning_nms'] = bean.get('NumDecommissioningNMs', 0)
                result[rm_prefix + 'num_unhealthy_nms'] = bean.get('NumUnhealthyNMs', 0)
                result[rm_prefix + 'num_lost_nms'] = bean.get('NumLostNMs', 0)
                result[rm_prefix + 'num_rebooted_nms'] = bean.get('NumRebootedNMs', 0)
                result[rm_prefix + 'num_shutdown_nms'] = bean.get('NumShutdownNMs', 0)
                result[rm_prefix + 'rm_event_proc_cpu_avg'] = bean.get('RmEventProcCPUAvg', 0)
                result[rm_prefix + 'rm_event_proc_cpu_max'] = bean.get('RmEventProcCPUMax', 0)
                result[rm_prefix + 'cluster_mem_rate'] = self._safe_div(
                    bean.get('UtilizedMB', 0), bean.get('CapabilityMB', 0))
                result[rm_prefix + 'cluster_vcore_rate'] = self._safe_div(
                    bean.get('UtilizedVirtualCores', 0), bean.get('CapabilityVirtualCores', 0))

            # FSOpDurations
            elif name == 'Hadoop:service=ResourceManager,name=FSOpDurations':
                result[rm_prefix + 'fs_node_update_call_avg'] = bean.get('NodeUpdateCallAvgTime', 0.0)
                result[rm_prefix + 'fs_node_update_call_num_ops'] = bean.get('NodeUpdateCallNumOps', 0)
                result[rm_prefix + 'fs_node_update_call_max'] = bean.get('NodeUpdateCallMaxTime', 0.0)
                result[rm_prefix + 'fs_update_thread_run_avg'] = bean.get('UpdateThreadRunAvgTime', 0.0)
                result[rm_prefix + 'fs_update_thread_run_num_ops'] = bean.get('UpdateThreadRunNumOps', 0)
                result[rm_prefix + 'fs_update_thread_run_max'] = bean.get('UpdateThreadRunMaxTime', 0.0)
                result[rm_prefix + 'fs_continuous_scheduling_run_avg'] = bean.get('ContinuousSchedulingRunAvgTime', 0.0)
                result[rm_prefix + 'fs_continuous_scheduling_run_num_ops'] = bean.get('ContinuousSchedulingRunNumOps', 0)

            # ZKRMStateStoreOpDurations
            elif name == 'Hadoop:service=ResourceManager,name=ZKRMStateStoreOpDurations':
                result[rm_prefix + 'zk_update_app_state_avg'] = bean.get('UpdateApplicationStateCallAvgTime', 0.0)
                result[rm_prefix + 'zk_update_app_state_num_ops'] = bean.get('UpdateApplicationStateCallNumOps', 0)
                result[rm_prefix + 'zk_store_app_state_avg'] = bean.get('StoreApplicationStateCallAvgTime', 0.0)
                result[rm_prefix + 'zk_store_app_state_num_ops'] = bean.get('StoreApplicationStateCallNumOps', 0)
                result[rm_prefix + 'zk_remove_app_state_avg'] = bean.get('RemoveApplicationStateCallAvgTime', 0.0)
                result[rm_prefix + 'zk_remove_app_state_num_ops'] = bean.get('RemoveApplicationStateCallNumOps', 0)
                result[rm_prefix + 'zk_load_state_avg'] = bean.get('LoadStateCallAvgTime', 0.0)
                result[rm_prefix + 'zk_load_state_num_ops'] = bean.get('LoadStateCallNumOps', 0)

            # UgiMetrics
            elif name == 'Hadoop:service=ResourceManager,name=UgiMetrics':
                result[rm_prefix + 'ugi_login_success_avg'] = bean.get('LoginSuccessAvgTime', 0.0)
                result[rm_prefix + 'ugi_login_success_num_ops'] = bean.get('LoginSuccessNumOps', 0)
                result[rm_prefix + 'ugi_login_failure_avg'] = bean.get('LoginFailureAvgTime', 0.0)
                result[rm_prefix + 'ugi_login_failure_num_ops'] = bean.get('LoginFailureNumOps', 0)
                result[rm_prefix + 'ugi_get_groups_avg'] = bean.get('GetGroupsAvgTime', 0.0)
                result[rm_prefix + 'ugi_get_groups_num_ops'] = bean.get('GetGroupsNumOps', 0)
                result[rm_prefix + 'ugi_renewal_failures'] = bean.get('RenewalFailures', 0)
                result[rm_prefix + 'ugi_renewal_failures_total'] = bean.get('RenewalFailuresTotal', 0)

            # RpcActivity per port
            elif 'RpcActivityForPort' in name:
                port = name.split('Port')[-1].rstrip('}')
                rpc_prefix = rm_prefix + 'rpc_' + port + '_'
                result[rpc_prefix + 'call_queue_length'] = bean.get('CallQueueLength', 0)
                result[rpc_prefix + 'num_open_connections'] = bean.get('NumOpenConnections', 0)
                result[rpc_prefix + 'received_bytes'] = bean.get('ReceivedBytes', 0)
                result[rpc_prefix + 'sent_bytes'] = bean.get('SentBytes', 0)
                result[rpc_prefix + 'rpc_processing_time_avg'] = bean.get('RpcProcessingTimeAvgTime', 0.0)
                result[rpc_prefix + 'rpc_processing_time_num_ops'] = bean.get('RpcProcessingTimeNumOps', 0)
                result[rpc_prefix + 'rpc_queue_time_avg'] = bean.get('RpcQueueTimeAvgTime', 0.0)
                result[rpc_prefix + 'rpc_queue_time_num_ops'] = bean.get('RpcQueueTimeNumOps', 0)
                result[rpc_prefix + 'rpc_slow_calls'] = bean.get('RpcSlowCalls', 0)
                result[rpc_prefix + 'rpc_client_backoff'] = bean.get('RpcClientBackoff', 0)
                result[rpc_prefix + 'rpc_auth_failures'] = bean.get('RpcAuthenticationFailures', 0)
                result[rpc_prefix + 'rpc_auth_successes'] = bean.get('RpcAuthenticationSuccesses', 0)
                result[rpc_prefix + 'rpc_authz_failures'] = bean.get('RpcAuthorizationFailures', 0)
                result[rpc_prefix + 'rpc_authz_successes'] = bean.get('RpcAuthorizationSuccesses', 0)
                result[rpc_prefix + 'num_dropped_connections'] = bean.get('NumDroppedConnections', 0)
                result[rpc_prefix + 'rpc_lock_wait_time_avg'] = bean.get('RpcLockWaitTimeAvgTime', 0.0)
                result[rpc_prefix + 'rpc_lock_wait_time_num_ops'] = bean.get('RpcLockWaitTimeNumOps', 0)

            # RpcDetailedActivity per port
            elif 'RpcDetailedActivityForPort' in name:
                port = name.split('Port')[-1].rstrip('}')
                detail_prefix = rm_prefix + 'rpcd_' + port + '_'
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
                        result[detail_prefix + op_name + '_avg'] = avg
                        result[detail_prefix + op_name + '_num_ops'] = bean.get(op_key + 'NumOps', 0)

            # JvmMetrics - GC threshold extras
            elif name == 'Hadoop:service=ResourceManager,name=JvmMetrics':
                result[rm_prefix + 'gc_num_info_threshold'] = bean.get('GcNumInfoThresholdExceeded', 0)
                result[rm_prefix + 'gc_num_warn_threshold'] = bean.get('GcNumWarnThresholdExceeded', 0)
                result[rm_prefix + 'gc_total_extra_sleep_time'] = bean.get('GcTotalExtraSleepTime', 0)

        return result

    def _collect_queue_running_apps(self, active_rm):
        """Collect real running app counts per queue via REST API.

        JMX AppsRunning counter can drift due to RM restarts, AM retries, etc.
        This queries /ws/v1/cluster/apps?state=RUNNING and counts apps per queue,
        providing accurate counts that match the YARN Web UI.
        Returns dict with keys like 'root.rainbowx.normal.apps_running'.
        """
        url = "http://%s/ws/v1/cluster/apps?state=RUNNING" % active_rm
        data = self.http.get_json(url)
        if not data:
            logger.warning("Failed to fetch running apps from %s", active_rm)
            return {}

        apps = data.get('apps', {}).get('app', [])
        if not isinstance(apps, list):
            apps = [apps] if apps else []

        from collections import Counter
        queue_counts = Counter(app.get('queue', '') for app in apps)
        result = {}
        for queue_name, count in queue_counts.items():
            result[queue_name + '.apps_running'] = count
        logger.info("REST API running apps: %d total, %d queues",
                    len(apps), len(queue_counts))
        return result

    def collect(self):
        """Collect all RM metrics and return combined dict."""
        active_rm = self._get_active_rm()
        logger.info("Active RM: %s", active_rm)

        all_metrics = {}

        # Cluster metrics
        cluster = self._collect_cluster_metrics(active_rm)
        if cluster:
            all_metrics.update(cluster)

        # RM JVM metrics
        jvm = self._collect_rm_jvm_metrics(active_rm)
        if jvm:
            all_metrics.update(jvm)

        # Queue metrics from scheduler API
        queue = self._collect_queue_metrics(active_rm)
        if queue:
            all_metrics.update(queue)

        # Queue JMX metrics (apps, fairshare, pending, reserved, AM, etc.)
        jmx_queue = self._collect_queue_jmx_metrics(active_rm)
        if jmx_queue:
            all_metrics.update(jmx_queue)

        # Override JMX apps_running with REST API real counts (JMX counter drifts)
        running_apps = self._collect_queue_running_apps(active_rm)
        if running_apps:
            all_metrics.update(running_apps)

        # RM-level JMX metrics (ClusterMetrics, FSOpDurations, ZK, RPC, UGI)
        rm_jmx = self._collect_rm_jmx_metrics(active_rm)
        if rm_jmx:
            all_metrics.update(rm_jmx)

        if not all_metrics:
            logger.error("No YARN metrics collected from RM %s", active_rm)

        # Extract RM host label (strip port)
        rm_label = active_rm.split(':')[0]
        return all_metrics, rm_label

    def collect_nodemanager_metrics(self, host):
        """
        Collect per-NodeManager metrics.
        host can be a hostname string or a (hostname, node_info) tuple from discovery.
        Returns (metrics_dict, host_label).
        """
        # Unwrap tuple from discovery
        if isinstance(host, tuple):
            hostname, node_info = host
        else:
            hostname = host

        if hostname in self.nm_skip_hosts:
            return {}, hostname
        # Also skip short name match
        short_name = hostname.split('.')[0]
        if short_name in self.nm_skip_hosts:
            return {}, hostname

        all_metrics = {}
        ip = HOST_DICT.get(hostname, hostname)

        # NM metrics — use IP for HTTP request (more reliable than FQDN)
        url = 'http://' + ip + self.nm_metrics_url
        data = self.http.get_json(url)
        if data and data.get('beans'):
            res = data['beans'][0]
            nm_metrics = {}
            for metric in self.nm_metrics_list:
                if metric in res and res[metric] is not None:
                    nm_metrics['yarn.nodemanager.' + metric] = res[metric]
            all_metrics.update(nm_metrics)
        else:
            logger.warning("No NM metrics from %s", hostname)
            return {}, hostname

        # NM JVM metrics — use IP for HTTP request
        url_jvm = 'http://' + ip + self.nm_jvm_metrics_url
        data_jvm = self.http.get_json(url_jvm)
        if data_jvm and data_jvm.get('beans'):
            res_jvm = data_jvm['beans'][0]
            nm_jvm_metrics = {}
            for metric in self.nm_jvm_list:
                if metric in res_jvm and res_jvm[metric] is not None:
                    nm_jvm_metrics['yarn.nodemanager.' + metric] = res_jvm[metric]

            # Heap rate
            mem_used = float(res_jvm.get('MemHeapUsedM', 0))
            mem_max = float(res_jvm.get('MemHeapMaxM', 1))
            if mem_max > 0:
                nm_jvm_metrics['yarn.nodemanager.heaprate'] = round(mem_used / mem_max, 3)

            all_metrics.update(nm_jvm_metrics)

        self.opentsdb.send_batch(all_metrics, host=ip)
        return all_metrics, ip
