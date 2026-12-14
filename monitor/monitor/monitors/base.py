# -*- coding: utf-8 -*-
import time
import logging

logger = logging.getLogger(__name__)


class BaseMonitor(object):
    """
    Base class for all monitors.
    Provides common functionality: metric prefixing, timestamp, error handling.

    Subclasses must implement collect() which returns (metrics_dict, host_label).
    """

    def __init__(self, http_client, opentsdb_client):
        """
        Args:
            http_client: SafeHTTPClient instance
            opentsdb_client: OpenTSDBClient instance
        """
        self.http = http_client
        self.opentsdb = opentsdb_client

    def collect(self):
        """
        Override in subclass. Collect metrics and return them.

        Returns:
            Tuple of (metrics_dict, host_label)
            metrics_dict: Dict of metric_name -> value
            host_label: String identifier for the host/cluster
        """
        raise NotImplementedError

    def report(self, host=None):
        """
        Collect metrics and report them to OpenTSDB.
        Returns True if successful, False otherwise.

        Args:
            host: Optional host tag override

        Returns:
            bool: True if metrics were collected and sent successfully
        """
        try:
            metrics, label = self.collect()
            if not metrics:
                logger.warning("No metrics collected from %s", label)
                return False
            self.opentsdb.send_batch(metrics, host=host or label)
            logger.info("Reported %d metrics from %s", len(metrics), label)
            return True
        except Exception as e:
            logger.error("Monitor failed for %s: %s", self.__class__.__name__, e)
            return False

    @staticmethod
    def prefix_metrics(metrics_dict, prefix):
        """
        Add prefix to all metric keys.

        Args:
            metrics_dict: Dict of metric_name -> value
            prefix: String prefix to prepend to each key

        Returns:
            New dict with prefixed keys
        """
        return {prefix + k: v for k, v in metrics_dict.items()}

    @staticmethod
    def _prefix(metrics_dict, prefix):
        """Alias for prefix_metrics() - used by some monitors."""
        return {prefix + k: v for k, v in metrics_dict.items()}

    def _make_timestamp(self):
        """Return current Unix timestamp."""
        return time.time()
