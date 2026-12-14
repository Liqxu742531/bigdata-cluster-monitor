# -*- coding: utf-8 -*-
"""
Refactored ZooKeeper Monitor.

Connects to ZooKeeper via TCP port 2181 and sends 'mntr' command
to collect monitoring metrics. Returns (metrics_dict, host_label).

All metric names match the original views/zk_monitor.py for Grafana compatibility.
"""
from __future__ import division

import logging
import re
import socket
import time

from monitors.base import BaseMonitor

logger = logging.getLogger(__name__)


def parse_key_with_tags(raw_key):
    """
    Parse a key that may have Prometheus-style tags.
    Example: "zk_election_time{quantile="0.5"}" -> ("zk_election_time", {"quantile": "0.5"})

    Returns:
        Tuple of (base_metric_name, tags_dict)
    """
    match = re.match(r'^([^{]+)(?:\{(.*)\})?$', raw_key)
    if not match:
        return raw_key, {}
    base = match.group(1)
    tags_str = match.group(2)
    tags = {}
    if tags_str:
        for item in tags_str.split(','):
            if '=' not in item:
                continue
            k, v = item.split('=', 1)
            v = v.strip('"')
            tags[k.strip()] = v
    return base, tags


class ZKMonitor(BaseMonitor):
    """ZooKeeper metrics collector via mntr command."""

    def __init__(self, http_client, opentsdb_client, port=2181):
        super(ZKMonitor, self).__init__(http_client, opentsdb_client)
        self.port = port

    def _fetch_mntr(self, host, port=None):
        """
        Connect to ZooKeeper and run the 'mntr' command.
        Returns raw response string or None on failure.
        """
        zk_port = port or self.port
        s = socket.socket()
        s.settimeout(5)
        try:
            s.connect((host, zk_port))
            s.send(b'mntr')
            data = s.recv(65535)
            return data
        except socket.timeout:
            logger.warning("ZK mntr timeout for %s:%d", host, zk_port)
            return None
        except socket.error as e:
            logger.warning("ZK mntr connection error for %s:%d - %s", host, zk_port, e)
            return None
        finally:
            s.close()

    def collect(self, host, port=None):
        """
        Collect ZooKeeper metrics from a single host.

        Args:
            host: ZooKeeper host IP or hostname
            port: ZooKeeper client port (default 2181)

        Returns:
            Tuple of (metrics_dict, host_label)
            metrics_dict keys are 'zookeeper.<metric_name>'
        """
        data = self._fetch_mntr(host, port)
        if data is None:
            return {}, host

        result = {}
        timestamp = time.time()

        # Decode bytes to string (Python 2/3 compatible)
        if isinstance(data, bytes):
            data = data.decode('utf-8', errors='replace')

        for line in data.splitlines():
            line = line.strip()
            if not line:
                continue
            parts = line.split('\t')
            if len(parts) != 2:
                continue

            key = parts[0].strip()
            value_str = parts[1].strip()

            # Special handling for zk_server_state
            if key == 'zk_server_state':
                if value_str == 'leader':
                    value_num = 1
                elif value_str == 'follower':
                    value_num = 0
                else:
                    continue
                base_metric = 'zk_server_state'
            else:
                # Try numeric conversion
                try:
                    value_num = float(value_str)
                    if value_num != value_num:  # NaN check
                        continue
                except ValueError:
                    continue

                base_metric, _ = parse_key_with_tags(key)

            full_metric = 'zookeeper.{}'.format(base_metric)
            result[full_metric] = value_num

        logger.debug("Collected %d ZK metrics from %s", len(result), host)
        return result, host
