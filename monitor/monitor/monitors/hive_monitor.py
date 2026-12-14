# -*- coding: utf-8 -*-
"""
Refactored Hive Monitor.

Collects HiveServer2 JVM heap usage metrics from each Hive server.
Metrics are sent directly to OpenTSDB per-host.

All metric names and prefixes match the original views/hive_monitor.py for Grafana compatibility.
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


class HiveMonitor(BaseMonitor):
    """HiveServer2 heap usage metrics collector."""

    def __init__(self, http_client, opentsdb_client, hive_hosts, jvm_url):
        super(HiveMonitor, self).__init__(http_client, opentsdb_client)
        self.hive_hosts = hive_hosts  # List of HiveServer2 hostnames
        self.jvm_url = jvm_url  # JMX URL suffix for heap usage

    def collect(self, host):
        """
        Collect HiveServer2 heap usage metrics for a single host.
        Returns (metrics_dict, host_label).
        """
        url = "http://{0}:10002{1}".format(host, self.jvm_url)
        data = self.http.get_json(url)
        if not data or not data.get('beans'):
            logger.warning("No HiveServer2 JVM data from %s", host)
            return {}, host

        try:
            res = data['beans'][0]
            metrics = {}
            metrics['hive.hiveserver2.heap.usage'] = res.get('Value', 0)
        except (KeyError, TypeError, IndexError) as e:
            logger.error("Error parsing HiveServer2 metrics for %s: %s", host, e)
            return {}, host

        ip = HOST_DICT.get(host, host)
        return metrics, ip

    def collect_all(self):
        """
        Collect metrics from all HiveServer2 hosts and send to OpenTSDB.
        Returns total number of successful collections.
        """
        success_count = 0
        for host in self.hive_hosts:
            try:
                metrics, ip = self.collect(host)
                if metrics:
                    self.opentsdb.send_batch(metrics, host=ip)
                    success_count += 1
                    logger.info("Sent Hive metrics for %s (%s)", host, ip)
            except Exception as e:
                logger.error("Error collecting Hive metrics for %s: %s", host, e)
        return success_count
