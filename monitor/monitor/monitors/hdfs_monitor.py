# -*- coding: utf-8 -*-
"""
Refactored HDFS Monitor.

Collects metrics from HDFS NameNode and DataNodes:
- NameNode filesystem stats (hdfs.namenode.*)
- NameNode JVM metrics (hdfs.namenode.*)
- NameNode activity (hdfs.namenode.*)
- NameNode RPC stats (hdfs.namenode.*)
- DataNode per-host metrics (hdfs.datanode.*)
- JournalNode JVM metrics (hdfs.jn.jvm.*)

All metric names and prefixes match the original views/hdfs_monitor.py for Grafana compatibility.
"""
from __future__ import division

import json
import logging
import time

from monitors.base import BaseMonitor

logger = logging.getLogger(__name__)

# Hostnames to exclude from DataNode monitoring
EXCLUDED_DN_HOSTS = []

# Hostname to IP mapping (from legacy views/__init__.py host_dict)

HOST_DICT = {'hadoop101': '10.0.6.132', 'hadoop102': '10.0.6.129', 'hadoop103': '10.0.6.130', 'hadoop104': '10.0.6.141', 'hadoop105': '10.0.6.133'}


class HDFSMonitor(BaseMonitor):
    """HDFS NameNode and DataNode metrics collector."""

    def __init__(self, http_client, opentsdb_client, nn_hosts, dn_hosts, jn_hosts,
                 nn_fs_url, nn_jvm_url, nn_activity_url, nn_status_url, nn_state_url,
                 dn_info_url, rpc_url, rpc_detail_url, rpc_detail_8022_url, jn_jvm_url,
                 nn_fs_list, nn_jvm_list, nn_activity_list, fs_state_list,
                 rpc_list, rpc_detail_list, rpc_detail_8022_list, jn_jvm_list):
        super(HDFSMonitor, self).__init__(http_client, opentsdb_client)
        self.nn_hosts = nn_hosts
        self.dn_hosts = dn_hosts
        self.jn_hosts = jn_hosts
        self.nn_fs_url = nn_fs_url
        self.nn_jvm_url = nn_jvm_url
        self.nn_activity_url = nn_activity_url
        self.nn_status_url = nn_status_url
        self.nn_state_url = nn_state_url
        self.dn_info_url = dn_info_url
        self.rpc_url = rpc_url
        self.rpc_detail_url = rpc_detail_url
        self.rpc_detail_8022_url = rpc_detail_8022_url
        self.jn_jvm_url = jn_jvm_url
        self.nn_fs_list = nn_fs_list
        self.nn_jvm_list = nn_jvm_list
        self.nn_activity_list = nn_activity_list
        self.fs_state_list = fs_state_list
        self.rpc_list = rpc_list
        self.rpc_detail_list = rpc_detail_list
        self.rpc_detail_8022_list = rpc_detail_8022_list
        self.jn_jvm_list = jn_jvm_list

    def _get_active_nn(self):
        """Find the active NameNode from the HA pair."""
        try:
            status1 = self._get_nn_state(self.nn_hosts[0])
            status2 = self._get_nn_state(self.nn_hosts[1])
            if status1 == 'active':
                return self.nn_hosts[0]
            elif status2 == 'active':
                return self.nn_hosts[1]
            else:
                logger.error("No active NameNode found: %s=%s, %s=%s",
                             self.nn_hosts[0], status1, self.nn_hosts[1], status2)
                return None
        except Exception as e:
            logger.error("Error finding active NameNode: %s", e)
            return None

    def _get_nn_state(self, host):
        """Get NameNode state (active/standby) from JMX."""
        url = host + self.nn_status_url
        data = self.http.get_json(url)
        if data and data.get('beans'):
            return data['beans'][0].get('State', '')
        return ''

    def _get_jmx_beans(self, host, url_suffix):
        """Fetch JMX data and return beans[0]."""
        url = host + url_suffix
        data = self.http.get_json(url)
        if data and data.get('beans') and len(data['beans']) > 0:
            return data['beans'][0]
        return None

    def _collect_nn_metrics(self, active_nn):
        """Collect all NameNode metrics. Returns combined metrics dict."""
        metrics = {}

        # Filesystem metrics
        nn_fs = self._collect_jmx_metrics(active_nn, self.nn_fs_url, self.nn_fs_list)
        if nn_fs:
            nn_fs['CapacityUsedRate'] = round(
                float(nn_fs.get('CapacityUsedGB', 0)) / float(nn_fs.get('CapacityTotalGB', 1)), 3)
            nn_fs['CapacityRemainingPB'] = str(
                round(float(nn_fs.get('CapacityRemainingGB', 0)) / 1024 / 1024, 2))
            nn_fs['CapacityTotalPB'] = str(
                round(float(nn_fs.get('CapacityTotalGB', 0)) / 1024 / 1024, 2))
            nn_fs['CapacityUsedPB'] = str(
                round(float(nn_fs.get('CapacityUsedGB', 0)) / 1024 / 1024, 2))
            metrics.update(self._prefix(nn_fs, 'hdfs.namenode.'))

        # JVM metrics
        nn_jvm = self._collect_jmx_metrics(active_nn, self.nn_jvm_url, self.nn_jvm_list)
        if nn_jvm:
            nn_jvm['MemHeapRate'] = round(
                float(nn_jvm.get('MemHeapUsedM', 0)) / float(nn_jvm.get('MemHeapMaxM', 1)), 3)
            nn_jvm['MemHeapMaxG'] = round(float(nn_jvm.get('MemHeapMaxM', 0)) / 1024, 2)
            nn_jvm['MemHeapUsedG'] = round(float(nn_jvm.get('MemHeapUsedM', 0)) / 1024, 2)
            nn_jvm['MemHeapCommittedG'] = round(
                float(nn_jvm.get('MemHeapCommittedM', 0)) / 1024, 2)
            metrics.update(self._prefix(nn_jvm, 'hdfs.namenode.'))

        # Activity metrics
        nn_activity = self._collect_jmx_metrics(active_nn, self.nn_activity_url,
                                                self.nn_activity_list)
        if nn_activity:
            metrics.update(self._prefix(nn_activity, 'hdfs.namenode.'))

        # RPC metrics
        nn_rpc = self._collect_jmx_metrics(active_nn, self.rpc_url, self.rpc_list)
        if nn_rpc:
            nn_rpc['RpcQueueTimeAvgTime'] = round(nn_rpc.get('RpcQueueTimeAvgTime', 0), 3)
            nn_rpc['RpcProcessingTimeAvgTime'] = round(
                nn_rpc.get('RpcProcessingTimeAvgTime', 0), 3)
            metrics.update(self._prefix(nn_rpc, 'hdfs.namenode.'))

        # RPC detail metrics
        nn_rpc_detail = self._collect_jmx_metrics(active_nn, self.rpc_detail_url,
                                                  self.rpc_detail_list)
        if nn_rpc_detail:
            metrics.update(self._prefix(nn_rpc_detail, 'hdfs.namenode.'))

        # RPC detail 8022 metrics
        nn_rpc_8022 = self._collect_jmx_metrics(active_nn, self.rpc_detail_8022_url,
                                                self.rpc_detail_8022_list)
        if nn_rpc_8022:
            nn_rpc_8022['BlockReportAvgTime'] = round(
                nn_rpc_8022.get('BlockReportAvgTime', 0), 3)
            metrics.update(self._prefix(nn_rpc_8022, 'hdfs.namenode.'))

        # FS state metrics
        nn_state = self._collect_jmx_metrics(active_nn, self.nn_state_url,
                                             self.fs_state_list)
        if nn_state:
            metrics.update(self._prefix(nn_state, 'hdfs.namenode.'))

        return metrics

    def _collect_jmx_metrics(self, host, url_suffix, metric_list):
        """Collect specific JMX metrics from a host."""
        beans = self._get_jmx_beans(host, url_suffix)
        if not beans:
            return None
        result = {}
        for metric in metric_list:
            if metric in beans:
                result[metric] = beans[metric]
        return result if result else None

    def _prefix(self, metrics_dict, prefix):
        """Add prefix to all metric keys."""
        return {prefix + k: v for k, v in metrics_dict.items()}

    def _collect_datanode_info(self, active_nn):
        """Collect per-DataNode info metrics and send to OpenTSDB."""
        beans = self._get_jmx_beans(active_nn, self.dn_info_url)
        if not beans:
            return
        try:
            live_nodes = json.loads(beans.get('LiveNodes', '{}'))
        except (ValueError, TypeError):
            logger.error("Failed to parse LiveNodes JSON")
            return

        for hostname, node_info in live_nodes.items():
            host_clean = hostname.strip(':50010')
            if host_clean in EXCLUDED_DN_HOSTS:
                continue

            dn_metrics = {}
            try:
                dn_metrics['lastContact'] = node_info.get('lastContact', 0)
                dn_metrics['capacity'] = round(
                    node_info.get('capacity', 0) / 1024 / 1024 / 1024 / 1024, 2)
                dn_metrics['used'] = round(
                    node_info.get('used', 0) / 1024 / 1024 / 1024 / 1024, 2)
                dn_metrics['usedCapacityRate'] = round(
                    dn_metrics['used'] / dn_metrics['capacity'], 3) if dn_metrics['capacity'] else 0
                dn_metrics['nonDfsUsedSpace'] = round(
                    float(node_info.get('nonDfsUsedSpace', 0)), 2)
                dn_metrics['remaining'] = round(
                    float(node_info.get('remaining', 0)) / 1024 / 1024 / 1024 / 1024, 2)
                dn_metrics['numBlocks'] = node_info.get('numBlocks', 0)
                dn_metrics['blockPoolUsed'] = round(
                    float(node_info.get('blockPoolUsed', 0)) / 1024 / 1024 / 1024 / 1024, 2)
                dn_metrics['usedSpace'] = round(
                    float(node_info.get('usedSpace', 0)) / 1024 / 1024 / 1024 / 1024, 2)
                dn_metrics['volfails'] = node_info.get('volfails', 0)
                dn_metrics['blockPoolUsedPercent'] = round(
                    node_info.get('blockPoolUsedPercent', 0), 2)
            except (TypeError, ValueError, ZeroDivisionError) as e:
                logger.error("Error parsing DN info for %s: %s", host_clean, e)
                continue

            prefixed = self._prefix(dn_metrics, 'hdfs.datanode.')
            ip = HOST_DICT.get(host_clean, host_clean)
            self.opentsdb.send_batch(prefixed, host=ip)
            logger.debug("Sent DN info metrics for %s", host_clean)

    def _collect_datanode_rw(self, active_nn):
        """Collect per-DataNode read/write metrics and send to OpenTSDB."""
        beans = self._get_jmx_beans(active_nn, self.dn_info_url)
        if not beans:
            return
        try:
            live_nodes = json.loads(beans.get('LiveNodes', '{}'))
        except (ValueError, TypeError):
            return

        for hostname, node_info in live_nodes.items():
            host_clean = hostname.strip(':50010')
            if host_clean in EXCLUDED_DN_HOSTS:
                continue

            url = "http://%s:50075/jmx?qry=Hadoop:service=DataNode,name=DataNodeActivity-%s-50010" % (
                host_clean, host_clean)
            data = self.http.get_json(url)
            if not data or not data.get('beans'):
                logger.warning("No DN RW data for %s", host_clean)
                continue

            res = data['beans'][0]
            dn_metrics = {}
            try:
                dn_metrics['TBsRead'] = round(
                    float(res.get('BytesRead', 0)) / 1024 / 1024 / 1024 / 1024, 3)
                dn_metrics['TBsWritten'] = round(
                    float(res.get('BytesWritten', 0)) / 1024 / 1024 / 1024 / 1024, 3)
                dn_metrics['BlocksWritten'] = res.get('BlocksWritten', 0)
                dn_metrics['BlocksRead'] = res.get('BlocksRead', 0)
                dn_metrics['BlocksReplicated'] = res.get('BlocksReplicated', 0)
                dn_metrics['BlocksRemoved'] = res.get('BlocksRemoved', 0)
                dn_metrics['BlocksVerified'] = res.get('BlocksVerified', 0)
                dn_metrics['BlockVerificationFailures'] = res.get('BlockVerificationFailures', 0)
                dn_metrics['BlocksCached'] = res.get('BlocksCached', 0)
                dn_metrics['BlocksUncached'] = res.get('BlocksUncached', 0)
                dn_metrics['ReadsFromLocalClient'] = res.get('ReadsFromLocalClient', 0)
                dn_metrics['ReadsFromRemoteClient'] = res.get('ReadsFromRemoteClient', 0)
                dn_metrics['WritesFromLocalClient'] = res.get('WritesFromLocalClient', 0)
                dn_metrics['WritesFromRemoteClient'] = res.get('WritesFromRemoteClient', 0)
                dn_metrics['BlocksGetLocalPathInfo'] = res.get('BlocksGetLocalPathInfo', 0)
                dn_metrics['ReadBlockOpAvgTime'] = res.get('ReadBlockOpAvgTime', 0)
                dn_metrics['WriteBlockOpAvgTime'] = res.get('WriteBlockOpAvgTime', 0)
                dn_metrics['BlockChecksumOpAvgTime'] = res.get('BlockChecksumOpAvgTime', 0)
                dn_metrics['CopyBlockOpAvgTime'] = res.get('CopyBlockOpAvgTime', 0)
                dn_metrics['ReplaceBlockOpAvgTime'] = res.get('ReplaceBlockOpAvgTime', 0)
                dn_metrics['HeartbeatsAvgTime'] = res.get('HeartbeatsAvgTime', 0)
                dn_metrics['BlockReportsAvgTime'] = res.get('BlockReportsAvgTime', 0)
                dn_metrics['IncrementalBlockReportsAvgTime'] = round(
                    res.get('IncrementalBlockReportsAvgTime', 0), 2)
                dn_metrics['CacheReportsAvgTime'] = res.get('CacheReportsAvgTime', 0)
                dn_metrics['PacketAckRoundTripTimeNanosAvgTime'] = round(
                    res.get('PacketAckRoundTripTimeNanosAvgTime', 0), 2)
                dn_metrics['FlushNanosAvgTime'] = round(
                    res.get('FlushNanosAvgTime', 0), 2)
                dn_metrics['FsyncNanosAvgTime'] = res.get('FsyncNanosAvgTime', 0)
                dn_metrics['SendDataPacketBlockedOnNetworkNanosAvgTime'] = round(
                    res.get('SendDataPacketBlockedOnNetworkNanosAvgTime', 0), 2)
                dn_metrics['SendDataPacketTransferNanosAvgTime'] = round(
                    res.get('SendDataPacketTransferNanosAvgTime', 0), 2)
            except (TypeError, ValueError) as e:
                logger.error("Error parsing DN RW metrics for %s: %s", host_clean, e)
                continue

            prefixed = self._prefix(dn_metrics, 'hdfs.datanode.')
            ip = HOST_DICT.get(host_clean, host_clean)
            self.opentsdb.send_batch(prefixed, host=ip)

    def _collect_datanode_heap(self, active_nn):
        """Collect per-DataNode JVM heap metrics and send to OpenTSDB."""
        beans = self._get_jmx_beans(active_nn, self.dn_info_url)
        if not beans:
            return
        try:
            live_nodes = json.loads(beans.get('LiveNodes', '{}'))
        except (ValueError, TypeError):
            return

        for hostname in live_nodes:
            host_clean = hostname.strip(':50010')
            if host_clean in EXCLUDED_DN_HOSTS:
                continue

            url = "http://%s:50075/jmx?qry=Hadoop:service=DataNode,name=JvmMetrics" % host_clean
            data = self.http.get_json(url)
            if not data or not data.get('beans'):
                logger.warning("No DN JVM data for %s", host_clean)
                continue

            res = data['beans'][0]
            dn_metrics = {}
            try:
                dn_metrics['MemNonHeapUsedM'] = res.get('MemNonHeapUsedM', 0)
                dn_metrics['MemNonHeapCommittedM'] = res.get('MemNonHeapCommittedM', 0)
                dn_metrics['MemHeapUsedM'] = res.get('MemHeapUsedM', 0)
                dn_metrics['MemHeapMaxM'] = res.get('MemHeapMaxM', 0)
                dn_metrics['MemMaxM'] = res.get('MemMaxM', 0)
                mem_max = float(res.get('MemMaxM', 1))
                dn_metrics['MemHeapUsedRate'] = round(
                    float(res.get('MemHeapUsedM', 0)) / mem_max, 3) if mem_max else 0
                dn_metrics['MemHeapUsedG'] = round(
                    float(res.get('MemHeapUsedM', 0)) / 1024, 2)
                dn_metrics['MemMaxG'] = round(float(res.get('MemMaxM', 0)) / 1024, 2)
                dn_metrics['MemHeapCommittedM'] = res.get('MemHeapCommittedM', 0)
                dn_metrics['GcCount'] = res.get('GcCount', 0)
                dn_metrics['GcTimeMillis'] = res.get('GcTimeMillis', 0)
                dn_metrics['GcNumWarnThresholdExceeded'] = res.get('GcNumWarnThresholdExceeded', 0)
                dn_metrics['GcNumInfoThresholdExceeded'] = res.get('GcNumInfoThresholdExceeded', 0)
                dn_metrics['GcTotalExtraSleepTime'] = res.get('GcTotalExtraSleepTime', 0)
                dn_metrics['ThreadsNew'] = res.get('ThreadsNew', 0)
                dn_metrics['ThreadsRunnable'] = res.get('ThreadsRunnable', 0)
                dn_metrics['ThreadsBlocked'] = res.get('ThreadsBlocked', 0)
                dn_metrics['ThreadsWaiting'] = res.get('ThreadsWaiting', 0)
                dn_metrics['ThreadsTimedWaiting'] = res.get('ThreadsTimedWaiting', 0)
                dn_metrics['ThreadsTerminated'] = res.get('ThreadsTerminated', 0)
                dn_metrics['LogFatal'] = res.get('LogFatal', 0)
                dn_metrics['LogError'] = res.get('LogError', 0)
                dn_metrics['LogWarn'] = res.get('LogWarn', 0)
                dn_metrics['LogInfo'] = res.get('LogInfo', 0)
            except (TypeError, ValueError, ZeroDivisionError) as e:
                logger.error("Error parsing DN heap metrics for %s: %s", host_clean, e)
                continue

            prefixed = self._prefix(dn_metrics, 'hdfs.datanode.')
            ip = HOST_DICT.get(host_clean, host_clean)
            self.opentsdb.send_batch(prefixed, host=ip)

    def collect_jn_metrics(self, jn_host):
        """
        Collect JournalNode JVM metrics for a single JN host.
        Returns (metrics_dict, host_label).
        """
        url = "http://{0}{1}".format(jn_host, self.jn_jvm_url)
        data = self.http.get_json(url)
        if not data or not data.get('beans'):
            logger.warning("No JN JVM data for %s", jn_host)
            return {}, jn_host

        res = data['beans'][0]
        res_dict = {}
        for j in self.jn_jvm_list:
            if j in res and res[j] is not None:
                res_dict['hdfs.jn.jvm.' + j] = res[j]

        # Add heap rate
        mem_used = float(res.get('MemHeapUsedM', 0))
        mem_max = float(res.get('MemMaxM', 1))
        if mem_max:
            res_dict['hdfs.jn.jvm.rate'] = round(mem_used / mem_max, 3)

        return res_dict, jn_host.strip(':8480')

    def collect(self):
        """
        Collect all NameNode metrics.
        Returns (metrics_dict, host_label).
        Note: DataNode metrics are sent directly during collection (per-host).
        """
        active_nn = self._get_active_nn()
        if not active_nn:
            logger.error("Cannot collect HDFS metrics: no active NameNode")
            return {}, 'hdfs-unknown'

        logger.info("Active NameNode: %s", active_nn)
        metrics = self._collect_nn_metrics(active_nn)

        # Collect and send DataNode metrics (these are per-host, not batch)
        try:
            self._collect_datanode_info(active_nn)
            self._collect_datanode_rw(active_nn)
            self._collect_datanode_heap(active_nn)
        except Exception as e:
            logger.error("Error collecting DataNode metrics: %s", e)

        # Extract active NN IP for host label
        nn_ip = active_nn.split('//')[-1].split(':')[0]
        return metrics, nn_ip
