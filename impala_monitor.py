# -*- coding: utf-8 -*-
"""
Refactored Impala Monitor.

Merges functionality from both legacy impala_monitor.py and impala_monitor_mem.py.
Collects metrics from:
- Impala Daemon thread and heap metrics (impala_daemon.thread.*, impala_daemon.heap.rate)
- Impala Daemon memory consumption from /memz endpoint (impala_daemon.usedgb, etc.)
- Impala Catalog server heap metrics (impala_catalog.heap.rate)

All metric names and prefixes match the original views/impala_monitor*.py for Grafana compatibility.
"""
from __future__ import division

import logging
import subprocess
import signal
import re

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


class ImpalaMonitor(BaseMonitor):
    """Impala Daemon and Catalog metrics collector."""

    def __init__(self, http_client, opentsdb_client, impala_hosts, catalog_url,
                 daemon_url, daemon_thread_items):
        super(ImpalaMonitor, self).__init__(http_client, opentsdb_client)
        self.impala_hosts = impala_hosts  # List of Impala daemon IPs
        self.catalog_url = catalog_url  # Full URL to catalog JMX
        self.daemon_url = daemon_url  # JMX URL suffix for daemon
        self.daemon_thread_items = daemon_thread_items  # List of thread metric names

    def _collect_daemon_jmx(self, host):
        """
        Collect Impala daemon JMX metrics (thread counts, heap rate).
        Returns metrics dict.
        """
        url = "http://{0}{1}".format(host, self.daemon_url)
        data = self.http.get_json(url)
        if not data or not data.get('beans'):
            logger.warning("No daemon JMX data from %s", host)
            return {}

        beans = data['beans']
        metrics = {}

        for bean in beans:
            # Thread metrics
            if bean.get('name') == 'java.lang:type=Threading':
                for item in self.daemon_thread_items:
                    if item in bean and bean[item] is not None:
                        metrics['impala_daemon.thread.' + item] = bean[item]

            # Memory/heap metrics
            if bean.get('modelerType') == 'sun.management.MemoryImpl':
                heap_usage = bean.get('HeapMemoryUsage', {})
                used = heap_usage.get('used', 0)
                maxd = heap_usage.get('max', 1)
                if maxd and used is not None:
                    metrics['impala_daemon.heap.rate'] = round(used / maxd, 3)

        return metrics

    def _collect_daemon_mem(self, host):
        """
        Collect Impala daemon memory consumption from /memz endpoint.
        Uses curl + grep to parse the 'Memory consumption / limit' line.
        Returns metrics dict.
        """
        metrics = {}
        try:
            cmd = ("curl -s http://{0}:25000/memz | grep 'Memory consumption / limit'"
                   .format(host))

            # Python 2.7 compatible timeout using signal.alarm
            proc = subprocess.Popen(
                cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE
            )

            old_handler = signal.signal(signal.SIGALRM, lambda *a: None)
            signal.alarm(10)
            try:
                stdout, _ = proc.communicate()
            finally:
                signal.alarm(0)
                signal.signal(signal.SIGALRM, old_handler)

            if not stdout:
                logger.warning("No memz output from %s", host)
                return {}

            stdout = stdout.strip()
            if isinstance(stdout, bytes):
                stdout = stdout.decode('utf-8', errors='replace')

            # Parse: "Memory consumption / limit: <strong>11.46 GB</strong> / <strong>260.00 GB</strong>"
            res_li = stdout.split('strong')
            if len(res_li) < 4:
                logger.warning("Unexpected memz format from %s", host)
                metrics['impala_daemon.usedgb'] = 0
                metrics['impala_daemon.totalgb'] = 0
                metrics['impala_daemon.usedrate'] = 0
                return metrics

            used = res_li[1].strip('\\>').strip('\\</')
            total = res_li[3].strip('\\>').strip('\\</')

            def _parse_mem(s):
                """Parse '11.46 GB' or '256.00 MB' -> (value_in_GB, unit)."""
                s = s.strip()
                if s.endswith('GB'):
                    return float(s[:-2].strip()), 'GB'
                elif s.endswith('MB'):
                    return float(s[:-2].strip()) / 1024, 'GB'
                elif s.endswith('TB'):
                    return float(s[:-2].strip()) * 1024, 'GB'
                else:
                    return float(s), 'GB'

            usedgb, _ = _parse_mem(used)
            totalgb, _ = _parse_mem(total)

            if totalgb > 0:
                usedrate = round(usedgb / totalgb, 3)
            else:
                usedrate = 0

            metrics['impala_daemon.usedgb'] = usedgb
            metrics['impala_daemon.totalgb'] = totalgb
            metrics['impala_daemon.usedrate'] = usedrate
        except Exception as e:
            logger.error("Error collecting memz from %s: %s", host, e)

        return metrics

    def _collect_catalog_heap(self):
        """
        Collect Impala Catalog server heap metrics.
        Returns metrics dict.
        """
        data = self.http.get_json(self.catalog_url)
        if not data or not data.get('beans'):
            logger.warning("No catalog JMX data from %s", self.catalog_url)
            return {}

        metrics = {}
        for bean in data['beans']:
            if bean.get('modelerType') == 'sun.management.MemoryImpl':
                heap_usage = bean.get('HeapMemoryUsage', {})
                used = heap_usage.get('used', 0)
                maxd = heap_usage.get('max', 1)
                if maxd and used is not None:
                    metrics['impala_catalog.heap.rate'] = round(used / maxd, 3)

        return metrics

    def collect_daemon(self, host):
        """
        Collect all metrics for a single Impala daemon.
        Returns (metrics_dict, host_label).
        """
        metrics = {}
        metrics.update(self._collect_daemon_jmx(host))
        metrics.update(self._collect_daemon_mem(host))
        return metrics, host

    def collect_catalog(self):
        """
        Collect Catalog server metrics.
        Returns (metrics_dict, host_label).
        """
        metrics = self._collect_catalog_heap()
        # Extract catalog host IP from URL
        catalog_host = self.catalog_url.replace('http://', '').split(':')[0]
        return metrics, catalog_host

    def collect_all_daemons(self):
        """
        Collect metrics from all Impala daemons and send to OpenTSDB.
        Returns count of successful collections.
        """
        success_count = 0
        for host in self.impala_hosts:
            try:
                metrics, ip = self.collect_daemon(host)
                if metrics:
                    self.opentsdb.send_batch(metrics, host=ip)
                    success_count += 1
                    logger.debug("Sent daemon metrics for %s", host)
            except Exception as e:
                logger.error("Error collecting daemon metrics for %s: %s", host, e)
        return success_count
