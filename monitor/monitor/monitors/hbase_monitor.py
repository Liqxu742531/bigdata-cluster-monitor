# -*- coding: utf-8 -*-
"""
Refactored HBase Monitor.

Collects metrics from HBase HMaster and RegionServers:
- HMaster status/assignment/JVM metrics (hbase.hmaster.*)
- RegionServer server/JVM/IPC metrics (hbase.regionserver.*)

All metric names and prefixes match the original views/hbase_monitor.py for Grafana compatibility.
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

# Hostnames to exclude from RS monitoring
EXCLUDED_RS_HOSTS = []


class HBaseMonitor(BaseMonitor):
    """HBase HMaster and RegionServer metrics collector."""

    def __init__(self, http_client, opentsdb_client, hmaster_hosts,
                 rs_url, jvm_url, ipc_url,
                 rs_server_items, rs_ipc_items, rs_jvm_items,
                 status_url, assign_url, hm_jvm_url,
                 status_items, assign_items, hm_jvm_items):
        super(HBaseMonitor, self).__init__(http_client, opentsdb_client)
        self.hmaster_hosts = hmaster_hosts  # List: ['http://host1:16010', 'http://host2:16010']
        self.rs_url = rs_url
        self.jvm_url = jvm_url
        self.ipc_url = ipc_url
        self.rs_server_items = rs_server_items
        self.rs_ipc_items = rs_ipc_items
        self.rs_jvm_items = rs_jvm_items
        self.status_url = status_url
        self.assign_url = assign_url
        self.hm_jvm_url = hm_jvm_url
        self.status_items = status_items
        self.assign_items = assign_items
        self.hm_jvm_items = hm_jvm_items

    def _get_active_master(self):
        """Find the active HBase HMaster from the HA pair."""
        try:
            master1 = self.hmaster_hosts[0]
            master2 = self.hmaster_hosts[1]

            status1 = self._get_hmaster_field(master1, self.status_url, 'tag.isActiveMaster')
            status2 = self._get_hmaster_field(master2, self.status_url, 'tag.isActiveMaster')

            if status1 == 'true':
                return master1
            elif status2 == 'true':
                return master2
            else:
                logger.error("No active HMaster found: %s=%s, %s=%s",
                             master1, status1, master2, status2)
                return master1  # Fallback
        except Exception as e:
            logger.error("Error finding active HMaster: %s", e)
            return self.hmaster_hosts[0]

    def _get_hmaster_field(self, host, url_suffix, field_name):
        """Get a specific field from HMaster JMX beans."""
        url = host + url_suffix
        data = self.http.get_json(url)
        if data and data.get('beans') and len(data['beans']) > 0:
            return data['beans'][0].get(field_name, '')
        return ''

    def _collect_rs_metrics(self, active_master):
        """
        Collect RegionServer metrics by discovering live RS from the active master.
        Sends metrics directly to OpenTSDB per-host.
        """
        url = active_master + self.status_url
        data = self.http.get_json(url)
        if not data or not data.get('beans'):
            logger.warning("No HMaster status data from %s", active_master)
            return

        try:
            live_rs_str = data['beans'][0].get('tag.liveRegionServers', '')
            # Format: "host1:16020;host2:16020" with sub-items separated by commas
            rs_list = [item.split(',')[0] for item in live_rs_str.split(';') if item]
        except (KeyError, TypeError, AttributeError) as e:
            logger.error("Error parsing liveRegionServers: %s", e)
            return

        logger.info("Found %d live RegionServers", len(rs_list))

        for host in rs_list:
            host_clean = host.strip()
            if host_clean in EXCLUDED_RS_HOSTS:
                logger.debug("Skipping excluded RS: %s", host_clean)
                continue

            rs_metrics = {}
            try:
                # Server metrics (port 16030 for RS)
                server_data = self._collect_rs_jmx(host_clean, self.rs_url, self.rs_server_items)
                rs_metrics.update(server_data)

                # JVM metrics
                jvm_data = self._collect_rs_jmx(host_clean, self.jvm_url, self.rs_jvm_items)
                rs_metrics.update(jvm_data)

                # IPC metrics
                ipc_data = self._collect_rs_jmx(host_clean, self.ipc_url, self.rs_ipc_items)
                rs_metrics.update(ipc_data)

                if not rs_metrics:
                    continue

                # Add heap rate
                heap_used = float(rs_metrics.get('hbase.regionserver.MemHeapUsedM', 0))
                heap_max = float(rs_metrics.get('hbase.regionserver.MemHeapMaxM', 1))
                if heap_max > 0:
                    rs_metrics['hbase.regionserver.heaprate'] = round(heap_used / heap_max, 3)

                # Convert heap values to GB
                if 'hbase.regionserver.MemHeapUsedM' in rs_metrics:
                    rs_metrics['hbase.regionserver.MemHeapUsedGB'] = str(
                        round(float(rs_metrics['hbase.regionserver.MemHeapUsedM']) / 1024, 2))

                ip = HOST_DICT.get(host_clean, host_clean)
                self.opentsdb.send_batch(rs_metrics, host=ip)
                logger.debug("Sent RS metrics for %s", host_clean)
            except Exception as e:
                logger.error("Error collecting RS metrics for %s: %s", host_clean, e)

    def _collect_rs_jmx(self, host, url_suffix, item_list):
        """Collect JMX metrics from a RegionServer (port 16030)."""
        url = "http://{0}:16030{1}".format(host, url_suffix)
        data = self.http.get_json(url)
        if not data or not data.get('beans'):
            return {}

        res = data['beans'][0]
        result = {}
        for item in item_list:
            if item in res:
                result['hbase.regionserver.' + item] = res[item]
        return result

    def _collect_hmaster_metrics(self, active_master):
        """Collect all HMaster metrics."""
        metrics = {}

        # Status metrics
        status_dict = self._collect_hmaster_jmx(active_master, self.status_url, self.status_items)
        metrics.update(status_dict)

        # Assignment metrics
        assign_dict = self._collect_hmaster_jmx(active_master, self.assign_url, self.assign_items)
        metrics.update(assign_dict)

        # JVM metrics
        jvm_dict = self._collect_hmaster_jmx(active_master, self.hm_jvm_url, self.hm_jvm_items)
        metrics.update(jvm_dict)

        # Add heap rate
        heap_used = float(metrics.get('hbase.hmaster.MemHeapUsedM', 0))
        heap_max = float(metrics.get('hbase.hmaster.MemHeapMaxM', 1))
        if heap_max > 0:
            metrics['hbase.hmaster.heaprate'] = round(heap_used / heap_max, 3)

        return metrics

    def _collect_hmaster_jmx(self, host, url_suffix, item_list):
        """Collect JMX metrics from the HMaster."""
        url = host + url_suffix
        data = self.http.get_json(url)
        if not data or not data.get('beans'):
            return {}

        res = data['beans'][0]
        result = {}
        for item in item_list:
            if item in res:
                result['hbase.hmaster.' + item] = res[item]
        return result

    def collect(self):
        """
        Collect HMaster metrics and send RegionServer metrics.
        Returns (metrics_dict, host_label).
        """
        active_master = self._get_active_master()
        logger.info("Active HMaster: %s", active_master)

        # Collect RS metrics (per-host, sent directly)
        try:
            self._collect_rs_metrics(active_master)
        except Exception as e:
            logger.error("Error collecting RS metrics: %s", e)

        # Collect HMaster metrics
        metrics = self._collect_hmaster_metrics(active_master)

        # Extract host label
        hm_label = active_master.replace('http://', '').split(':')[0]
        return metrics, hm_label
