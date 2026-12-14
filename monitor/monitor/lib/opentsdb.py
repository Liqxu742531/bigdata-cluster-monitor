# -*- coding: utf-8 -*-
import logging
import time
import potsdb

logger = logging.getLogger(__name__)

# ==================== 指标单位映射 ====================
# 后缀匹配规则（从长到短匹配）
_SUFFIX_RULES = [
    ('CapacityRemainingPB', 'PB'), ('CapacityTotalPB', 'PB'), ('CapacityUsedPB', 'PB'),
    ('totalInputTB', 'TB'),
    ('CapacityTotalGB', 'GB'), ('CapacityUsedGB', 'GB'), ('CapacityRemainingGB', 'GB'),
    ('MemHeapMaxG', 'GB'), ('MemHeapUsedG', 'GB'), ('MemHeapCommittedG', 'GB'),
    ('MemMaxG', 'GB'), ('MemHeapUsedGB', 'GB'),
    ('maxGB', 'GB'), ('reservedGB', 'GB'), ('freeGB', 'GB'),
    ('allocatedGB', 'GB'), ('availableGB', 'GB'), ('totalGB', 'GB'),
    ('usedgb', 'GB'), ('totalgb', 'GB'),
    ('MemHeapUsedM', 'MB'), ('MemHeapMaxM', 'MB'), ('MemHeapCommittedM', 'MB'),
    ('MemNonHeapUsedM', 'MB'), ('MemNonHeapCommittedM', 'MB'), ('MemNonHeapMaxM', 'MB'),
    ('MemMaxM', 'MB'),
    ('totalMemoryMB', 'MB'), ('usedMemoryMB', 'MB'), ('availableMemoryMB', 'MB'),
    ('GcTimeMillis', 'ms'),
    ('AvgTime', 'ms'),
    ('NanosAvgTime', 'ns'),
    ('TBsRead', 'TB'), ('TBsWritten', 'TB'),
    ('Rate', ''),          # 比率/百分比
    ('rate', ''),
    ('Percent', '%'),
    ('Count', ''),
    ('numBlocks', ''),
]

# 精确匹配（小写键 → 单位）
_EXACT_RULES = {
    'hdfs.datanode.capacity': 'TB',
    'hdfs.datanode.used': 'TB',
    'hdfs.datanode.remaining': 'TB',
    'hdfs.datanode.blockpoolused': 'TB',
    'hdfs.datanode.usedspace': 'TB',
    'hdfs.datanode.nondfsusedspace': 'bytes',
}


def _get_unit(metric_name):
    """根据指标名称推断单位，返回单位字符串"""
    # 1. 精确匹配
    lower = metric_name.lower()
    for k, unit in _EXACT_RULES.items():
        if lower.endswith(k):
            return unit
    # 2. 后缀匹配
    for suffix, unit in _SUFFIX_RULES:
        if metric_name.endswith(suffix):
            return unit
    return ''


def _format_with_unit(metric_name, value):
    """将值和单位拼接，如 '1.5 TB'、'2048 MB'"""
    unit = _get_unit(metric_name)
    if unit:
        return '%s %s' % (value, unit)
    return str(value)


def _to_numeric(value):
    """将值转换为数值类型（int 或 float），无法转换时返回 None。

    OpenTSDB 只接受数值类型（int/float），拒绝字符串、None、bool 等。
    参考 OpenTSDB PutDataPointRpc.java:
      - Tags.looksLikeInteger(value) -> parseLong
      - 否则 Float.parseFloat(value)
      - NaN/Infinite 会被拒绝 (IncomingDataPoints.java:407)
    """
    # bool 是 int 的子类，OpenTSDB 不接受 True/False
    if isinstance(value, bool):
        return 1 if value else 0
    if isinstance(value, (int, float)):
        # 检查 NaN 和 Infinite
        if isinstance(value, float) and (value != value or value in (float('inf'), float('-inf'))):
            return None
        return value
    if value is None:
        return None
    # 尝试将字符串（str/unicode/bytes）转换为数值
    try:
        s = str(value).strip()
        if s == '' or s.lower() in ('none', 'null', 'nan'):
            return None
        if s.lower() in ('true',):
            return 1
        if s.lower() in ('false',):
            return 0
        if '.' in s or 'e' in s.lower():
            return float(s)
        return int(s)
    except (ValueError, TypeError):
        try:
            return float(value)
        except (ValueError, TypeError):
            return None


class OpenTSDBClient(object):
    """
    OpenTSDB client wrapper with proper error handling.
    Replaces direct potsdb.Client() calls scattered across monitors.

    Features:
    - Lazy connection initialization
    - Error handling on every send (single metric failure doesn't crash batch)
    - Batch send with flush
    """

    def __init__(self, host='10.0.6.133', port=4242, mps=10000):
        """
        Args:
            host: OpenTSDB server host (default '10.0.6.133')
            port: OpenTSDB server port (default 4242)
            mps: Metrics per second rate limit (default 10000)
        """
        self.host = host
        self.port = port
        self.mps = mps
        self._client = None

    def _get_client(self):
        """Lazily initialize the potsdb client."""
        if self._client is None:
            self._client = potsdb.Client(
                host=self.host, port=self.port,
                mps=self.mps, host_tag=True, check_host=True
            )
        return self._client

    def send(self, metric, value, timestamp=None, host=None, tags=None):
        """
        Send a single metric to OpenTSDB.

        Args:
            metric: Metric name string
            value: Metric value (numeric, will be converted)
            timestamp: Unix timestamp (default: current time)
            host: Host tag override
            tags: Additional tags dict
        """
        if timestamp is None:
            timestamp = time.time()
        num_val = _to_numeric(value)
        if num_val is None:
            logger.warning("Skipping non-numeric metric %s=%r (type=%s)",
                           metric, value, type(value).__name__)
            return
        try:
            client = self._get_client()
            logger.info("[OpenTSDB] send metric=%s value=%s host=%s",
                        metric, _format_with_unit(metric, num_val), host)
            client.send(metric, num_val, timestamp=timestamp, host=host)
        except Exception as e:
            logger.error("Failed to send metric %s: %s", metric, e)

    def flush(self):
        """Flush all pending metrics to OpenTSDB."""
        try:
            self._get_client().wait()
        except Exception as e:
            logger.error("Failed to flush metrics: %s", e)

    def close(self):
        """Flush pending metrics and close the client cleanly."""
        try:
            client = self._get_client()
            client.wait()
            if hasattr(client, 'stop'):
                client.stop()
        except Exception:
            pass

    def send_batch(self, metrics, timestamp=None, host=None):
        """
        Send a batch of metrics to OpenTSDB.
        Individual metric failures are logged but don't stop the batch.
        Non-numeric values are skipped (OpenTSDB only accepts int/float).

        Note: This method does NOT call flush() to avoid closing the potsdb
        worker thread. The caller should call flush() or close() at the end
        of the monitoring cycle.

        Args:
            metrics: Dict of metric_name -> value
            timestamp: Unix timestamp for all metrics (default: current time)
            host: Host tag for all metrics
        """
        if timestamp is None:
            timestamp = time.time()
        client = self._get_client()
        for k, v in metrics.items():
            num_val = _to_numeric(v)
            if num_val is None:
                logger.warning("Skipping non-numeric metric %s=%r (type=%s)",
                               k, v, type(v).__name__)
                continue
            try:
                logger.info("[OpenTSDB] batch metric=%s value=%s host=%s",
                            k, _format_with_unit(k, num_val), host)
                client.send(k, num_val, timestamp=timestamp, host=host)
            except Exception as e:
                logger.error("Failed to send metric %s=%s: %s", k, num_val, e)
