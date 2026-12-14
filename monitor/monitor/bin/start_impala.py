#!/usr/bin/python
# -*- coding: utf-8 -*-
"""
Refactored Impala monitor starter.

Replaces the original bin/start_impala.py which had:
- Module-level imports that triggered execution at import time
- print() calls with no logging
- No error handling or HTTP timeouts

This version:
- Loads all config at runtime (not import time)
- Uses structured logging (file + stdout)
- Wraps every monitor call in try/except
- Uses SafeHTTPClient with timeout and retry
- Merges both daemon and catalog monitoring (from both legacy start_impala.py variants)

Usage:
    python bin/start_impala.py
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
from lib.config_loader import get_ini_config, get_config_list

from monitors.impala_monitor import ImpalaMonitor


def main():
    """Main entry point. No side effects at import time."""
    # Setup logging
    logger = setup_logger('impala_monitor')

    t_start = time.time()
    logger.info("=" * 60)
    logger.info("Impala monitor cycle starting")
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

    try:
        # Build Impala monitor from config
        impala_hosts = get_config_list(config, 'impala', 'impala_host')
        catalog_url = config.get('impala', 'impala_catalog_url')
        daemon_url = config.get('impala', 'impala_daemon_url')
        daemon_thread_items = get_config_list(config, 'impala', 'impala_daemon_thread')

        impala_monitor = ImpalaMonitor(
            http_client=http_client,
            opentsdb_client=opentsdb_client,
            impala_hosts=impala_hosts,
            catalog_url=catalog_url,
            daemon_url=daemon_url,
            daemon_thread_items=daemon_thread_items,
        )

        # Collect and report daemon metrics (JMX + memz)
        logger.info("Collecting Impala daemon metrics from %d hosts", len(impala_hosts))
        daemon_count = impala_monitor.collect_all_daemons()
        logger.info("Collected daemon metrics from %d/%d hosts", daemon_count, len(impala_hosts))

        # Collect and report catalog metrics
        logger.info("Collecting Impala catalog metrics")
        try:
            catalog_metrics, catalog_label = impala_monitor.collect_catalog()
            if catalog_metrics:
                opentsdb_client.send_batch(catalog_metrics, host=catalog_label)
                logger.info("Reported %d catalog metrics from %s", len(catalog_metrics), catalog_label)
        except Exception as e:
            logger.error("Error collecting catalog metrics: %s", e)

    except Exception as e:
        logger.error("Impala monitor failed: %s", e)

    # Summary
    t_end = time.time()
    duration = round(t_end - t_start, 2)
    logger.info("Impala monitor cycle completed in %s seconds", duration)
    logger.info("=" * 60)

    # Flush and close OpenTSDB client cleanly
    opentsdb_client.close()


if __name__ == '__main__':
    main()
