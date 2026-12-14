#!/usr/bin/python
# -*- coding: utf-8 -*-
"""
Refactored main monitor orchestrator.

Replaces the original bin/start.py which had:
- Module-level imports that triggered execution at import time
- Scattered print() calls with no logging
- No error handling (one HTTP failure crashed the entire script)
- No HTTP timeouts

This version:
- Loads all config at runtime (not import time)
- Uses structured logging (file + stdout)
- Wraps every monitor in try/except (single failure won't crash the rest)
- Uses SafeHTTPClient with timeout and retry on all HTTP calls
- Sends metrics via centralized OpenTSDBClient
- Preserves ALL metric names and prefixes for Grafana compatibility

Usage:
    python bin/start.py
"""
from __future__ import division

import sys
import time
import os

# Add project root to path so imports work from cron
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from lib.logger import setup_logger
from lib.http_client import SafeHTTPClient
from lib.opentsdb import OpenTSDBClient
from lib.config_loader import get_ini_config, get_config_list, get_metric_list

from monitors.hdfs_monitor import HDFSMonitor
from monitors.yarn_monitor import YARNMonitor
from monitors.zk_monitor import ZKMonitor
from monitors.hbase_monitor import HBaseMonitor
from monitors.hive_monitor import HiveMonitor
from monitors.impala_monitor import ImpalaMonitor
from monitors.presto_monitor import PrestoMonitor


def main():
    """Main entry point. No side effects at import time."""
    # Setup logging (writes to logs/monitor.log AND stdout)
    logger = setup_logger('monitor')

    t_start = time.time()
    logger.info("=" * 60)
    logger.info("Monitor cycle starting")
    logger.info("=" * 60)

    # Initialize shared clients
    http_client = SafeHTTPClient(timeout=10, retries=2)
    opentsdb_client = OpenTSDBClient(host='10.0.6.133', port=4242, mps=90000)

    # Load config
    try:
        config = get_ini_config()
    except IOError as e:
        logger.error("Failed to load config: %s", e)
        sys.exit(1)

    # ---- HDFS Monitor ----
    try:
        logger.info("Initializing HDFS monitor")
        nn_hosts = ['http://' + h.replace('http://', '') for h in get_config_list(config, 'wg_offlinehadoop', 'nn')]
        jn_hosts = get_config_list(config, 'wg_offlinehadoop', 'jn')
        dn_hosts = get_metric_list('hdfs/dn_host')

        hdfs_monitor = HDFSMonitor(
            http_client=http_client,
            opentsdb_client=opentsdb_client,
            nn_hosts=nn_hosts,
            dn_hosts=dn_hosts,
            jn_hosts=jn_hosts,
            nn_fs_url=config.get('url', 'nn_fs'),
            nn_jvm_url=config.get('url', 'nn_jvm'),
            nn_activity_url=config.get('url', 'nn_activity'),
            nn_status_url=config.get('url', 'nn_status'),
            nn_state_url=config.get('url', 'nn_state'),
            dn_info_url=config.get('url', 'dn_info'),
            rpc_url=config.get('url', 'rpc_metrics'),
            rpc_detail_url=config.get('url', 'rpc_detail'),
            rpc_detail_8022_url=config.get('url', 'rpc_detail_8022'),
            jn_jvm_url=config.get('url', 'jn_jvm'),
            nn_fs_list=get_metric_list('hdfs/fs.txt'),
            nn_jvm_list=get_metric_list('hdfs/jvm'),
            nn_activity_list=get_metric_list('hdfs/activity'),
            fs_state_list=get_metric_list('hdfs/fs_state'),
            rpc_list=get_metric_list('hdfs/rpc'),
            rpc_detail_list=get_metric_list('hdfs/rpc_detail'),
            rpc_detail_8022_list=get_metric_list('hdfs/rpc_detail8022'),
            jn_jvm_list=get_metric_list('hdfs/jn_jvm'),
        )

        # Collect and report NN metrics
        hdfs_monitor.report()

        # Collect and report JN metrics
        for jn_host in jn_hosts:
            try:
                jn_metrics, jn_label = hdfs_monitor.collect_jn_metrics(jn_host)
                if jn_metrics:
                    opentsdb_client.send_batch(jn_metrics, host=jn_label)
                    logger.info("Reported %d JN metrics from %s", len(jn_metrics), jn_label)
            except Exception as e:
                logger.error("Error collecting JN metrics for %s: %s", jn_host, e)

        logger.info("HDFS monitor completed")
    except Exception as e:
        logger.error("HDFS monitor failed: %s", e)

    # ---- YARN Monitor ----
    try:
        logger.info("Initializing YARN monitor")
        rm_hosts = get_config_list(config, 'wg_offlinehadoop', 'rm')

        # NodeManagers to skip (decommissioned or known problem nodes)
        nm_skip_hosts = [
            #'core-1-11.emr-demo.cn-north-1.emr.example.com',
            #'core-1-12.emr-demo.cn-north-1.emr.example.com',
            #'core-1-13.emr-demo.cn-north-1.emr.example.com',
            #'core-1-14.emr-demo.cn-north-1.emr.example.com',
            #'core-1-15.emr-demo.cn-north-1.emr.example.com',
            #'core-1-16.emr-demo.cn-north-1.emr.example.com',
            #'core-1-17.emr-demo.cn-north-1.emr.example.com',
            #'core-1-18.emr-demo.cn-north-1.emr.example.com',
            #'core-1-19.emr-demo.cn-north-1.emr.example.com',
            #'core-1-20.emr-demo.cn-north-1.emr.example.com',
        ]

        yarn_monitor = YARNMonitor(
            http_client=http_client,
            opentsdb_client=opentsdb_client,
            rm_hosts=rm_hosts,
            nm_hosts=[],  # Empty = auto-discover from RM API
            nm_skip_hosts=nm_skip_hosts,
            nm_metrics_url=config.get('url', 'nm_metrics'),
            nm_jvm_metrics_url=config.get('url', 'nm_jvm_metrics'),
            nm_metrics_list=get_metric_list('yarn/nm'),
            nm_jvm_list=get_metric_list('yarn/nm_jvm'),
        )

        # Report RM metrics
        yarn_monitor.report()

        # Dynamically discover all RUNNING NodeManagers from RM API
        discovered_nms = yarn_monitor.discover_nodemanager_hosts()
        logger.info("Discovered %d NodeManagers from RM API", len(discovered_nms))

        # Collect per-NM JMX metrics
        for nm_host in discovered_nms:
            try:
                yarn_monitor.collect_nodemanager_metrics(nm_host)
            except Exception as e:
                hostname = nm_host[0] if isinstance(nm_host, tuple) else nm_host
                logger.error("Error collecting NM metrics for %s: %s", hostname, e)

        logger.info("YARN monitor completed")
    except Exception as e:
        logger.error("YARN monitor failed: %s", e)

    # ---- ZooKeeper Monitor ----
    try:
        logger.info("Initializing ZooKeeper monitor")
        zk_hosts = get_config_list(config, 'zookeeper', 'wgoff_zk_host')
        zk_monitor = ZKMonitor(
            http_client=http_client,
            opentsdb_client=opentsdb_client,
            port=2181,
        )
        for zk_host in zk_hosts:
            try:
                zk_metrics, zk_label = zk_monitor.collect(zk_host)
                if zk_metrics:
                    opentsdb_client.send_batch(zk_metrics, host=zk_label)
                    logger.info("Reported %d ZK metrics from %s", len(zk_metrics), zk_label)
            except Exception as e:
                logger.error("Error collecting ZK metrics for %s: %s", zk_host, e)

        logger.info("ZooKeeper monitor completed")
    except Exception as e:
        logger.error("ZooKeeper monitor failed: %s", e)

    # ---- HBase Monitor ----
    try:
        logger.info("Initializing HBase monitor")
        hmaster_hosts = ['http://' + h.replace('http://', '') for h in get_config_list(config, 'hbase_hmaster', 'hmaster')]

        hbase_monitor = HBaseMonitor(
            http_client=http_client,
            opentsdb_client=opentsdb_client,
            hmaster_hosts=hmaster_hosts,
            rs_url=config.get('hbase_rs', 'rs_url'),
            jvm_url=config.get('hbase_rs', 'jvm_url'),
            ipc_url=config.get('hbase_rs', 'ipc_url'),
            rs_server_items=get_config_list(config, 'hbase_rs', 'rs_server_item'),
            rs_ipc_items=get_config_list(config, 'hbase_rs', 'rs_ipc_item'),
            rs_jvm_items=get_config_list(config, 'hbase_rs', 'rs_jvm_item'),
            status_url=config.get('hbase_hmaster', 'status_url'),
            assign_url=config.get('hbase_hmaster', 'assign_url'),
            hm_jvm_url=config.get('hbase_hmaster', 'hm_jvm_url'),
            status_items=get_config_list(config, 'hbase_hmaster', 'status_item'),
            assign_items=get_config_list(config, 'hbase_hmaster', 'assign_item'),
            hm_jvm_items=get_config_list(config, 'hbase_hmaster', 'hm_jvm_item'),
        )

        hbase_monitor.report()
        logger.info("HBase monitor completed")
    except Exception as e:
        logger.error("HBase monitor failed: %s", e)

    # ---- Hive Monitor ----
    try:
        logger.info("Initializing Hive monitor")
        hive_hosts = get_config_list(config, 'hive', 'hs')
        hive_jvm_url = config.get('hive', 'jvm_url')

        hive_monitor = HiveMonitor(
            http_client=http_client,
            opentsdb_client=opentsdb_client,
            hive_hosts=hive_hosts,
            jvm_url=hive_jvm_url,
        )

        count = hive_monitor.collect_all()
        logger.info("Hive monitor completed, collected from %d servers", count)
    except Exception as e:
        logger.error("Hive monitor failed: %s", e)

    # ---- Presto Monitor ----
    try:
        logger.info("Initializing Presto monitor")
        presto_hosts = get_config_list(config, 'presto', 'presto_host')
        # Extract coordinator IP from config (first host or use config value)
        coordinator_ip = '10.0.6.132'
        v1_status_url = config.get('presto', 'v1_status_url')
        # Extract port from v1_status_url (e.g. ':8084/v1/status' -> ':8084')
        presto_port = v1_status_url.split('/')[0] if '/' in v1_status_url else ''

        presto_monitor = PrestoMonitor(
            http_client=http_client,
            opentsdb_client=opentsdb_client,
            coordinator_host=coordinator_ip + presto_port,
            v1_status_url=v1_status_url,
            worker_hosts=['%s:8080' % h for h in presto_hosts],
        )

        # Report coordinator metrics
        presto_monitor.report()

        # Collect worker metrics
        worker_count = presto_monitor.collect_all_workers()
        logger.info("Presto monitor completed, collected from %d workers", worker_count)
    except Exception as e:
        logger.error("Presto monitor failed: %s", e)

    # ---- Summary ----
    t_end = time.time()
    duration = round(t_end - t_start, 2)
    logger.info("Monitor cycle completed in %s seconds", duration)
    logger.info("=" * 60)

    # Flush and close OpenTSDB client cleanly
    opentsdb_client.close()


if __name__ == '__main__':
    main()
