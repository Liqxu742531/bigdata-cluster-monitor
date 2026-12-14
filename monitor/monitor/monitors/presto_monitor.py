# -*- coding: utf-8 -*-
"""
Refactored Presto Monitor.

Collects Presto cluster metrics from the coordinator:
- Cluster status (presto.totalInputTB, presto.runningQueries, etc.)
- Memory metrics (presto.maxGB, presto.reservedGB, presto.freeGB)

Also provides per-worker status collection (heap used/available/rate).

All metric names and prefixes match the original views/presto_monitor.py for Grafana compatibility.
"""
from __future__ import division

import logging

from monitors.base import BaseMonitor

logger = logging.getLogger(__name__)


class PrestoMonitor(BaseMonitor):
    """Presto coordinator and worker metrics collector."""

    def __init__(self, http_client, opentsdb_client, coordinator_host,
                 v1_status_url, worker_hosts):
        super(PrestoMonitor, self).__init__(http_client, opentsdb_client)
        self.coordinator_host = coordinator_host  # Coordinator IP (e.g., '10.0.6.132')
        self.v1_status_url = v1_status_url  # URL suffix (e.g., ':8084/v1/status')
        self.worker_hosts = worker_hosts  # List of 'ip:port' strings

    def _coordinator_url(self, path):
        """Build a full URL to the coordinator."""
        return "http://%s%s" % (self.coordinator_host, path)

    def collect(self):
        """
        Collect Presto coordinator cluster and memory metrics.
        Returns (metrics_dict, host_label).
        """
        metrics = {}

        # Cluster status metrics
        cluster_url = self._coordinator_url('/v1/cluster')
        cluster_data = self.http.get_json(cluster_url)
        if cluster_data:
            try:
                total_input_bytes = float(cluster_data.get('totalInputBytes', 0))
                metrics['totalInputTB'] = round(total_input_bytes / 1024 / 1024 / 1024 / 1024, 3)

                # Copy other cluster fields
                for k, v in cluster_data.items():
                    if k != 'totalInputBytes':
                        metrics[k] = v
            except (TypeError, ValueError) as e:
                logger.error("Error parsing Presto cluster data: %s", e)
        else:
            logger.warning("No Presto cluster data from %s", cluster_url)

        # Memory metrics
        mem_url = self._coordinator_url('/v1/cluster/memory')
        mem_data = self.http.get_json(mem_url)
        if mem_data:
            try:
                general = mem_data.get('general', {})
                metrics['maxGB'] = round(float(general.get('maxBytes', 0)) / 1024 / 1024 / 1024, 3)
                metrics['reservedGB'] = round(float(general.get('reservedBytes', 0)) / 1024 / 1024 / 1024, 3)
                metrics['freeGB'] = round(float(general.get('freeBytes', 0)) / 1024 / 1024 / 1024, 3)
            except (TypeError, ValueError) as e:
                logger.error("Error parsing Presto memory data: %s", e)
        else:
            logger.warning("No Presto memory data from %s", mem_url)

        # Add prefix
        prefixed = self._prefix(metrics, 'presto.')

        return prefixed, self.coordinator_host

    def collect_worker(self, host_port):
        """
        Collect per-worker status metrics.
        Returns (metrics_dict, host_label).
        """
        url = 'http://%s/v1/status' % host_port
        data = self.http.get_json(url)
        if not data:
            logger.warning("No worker status from %s", host_port)
            return {}, host_port

        try:
            worker_metrics = {}
            heap_used = float(data.get('heapUsed', 0)) / 1024 / 1024 / 1024
            heap_available = float(data.get('heapAvailable', 0)) / 1024 / 1024 / 1024

            worker_metrics['heapUsed'] = heap_used
            worker_metrics['heapAvailable'] = heap_available
            if heap_available > 0:
                worker_metrics['heaprate'] = round(heap_used / heap_available, 3)

            prefixed = self._prefix(worker_metrics, 'presto.worker.')
            return prefixed, host_port
        except (TypeError, ValueError, ZeroDivisionError) as e:
            logger.error("Error parsing Presto worker metrics for %s: %s", host_port, e)
            return {}, host_port

    def collect_all_workers(self):
        """
        Collect metrics from all Presto workers and send to OpenTSDB.
        Returns count of successful collections.
        """
        success_count = 0
        for host_port in self.worker_hosts:
            try:
                metrics, label = self.collect_worker(host_port)
                if metrics:
                    self.opentsdb.send_batch(metrics, host=label)
                    success_count += 1
                    logger.debug("Sent worker metrics for %s", host_port)
            except Exception as e:
                logger.error("Error collecting Presto worker metrics for %s: %s",
                             host_port, e)
        return success_count
