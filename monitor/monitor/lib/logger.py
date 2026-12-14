# -*- coding: utf-8 -*-
import logging
import os
import sys

# Log directory is one level up from lib/
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOG_DIR = os.path.join(PROJECT_ROOT, 'logs')
if not os.path.exists(LOG_DIR):
    os.makedirs(LOG_DIR)


def setup_logger(name='monitor', log_file=None, level=logging.INFO):
    """
    Setup root logger that writes to both file and stdout.
    All modules using logging.getLogger(__name__) will inherit these handlers.
    For cron jobs (stdout redirected to /dev/null), log file is primary.

    Args:
        name: Logger name (kept for backward compatibility, root logger is configured)
        log_file: Path to log file. If None, uses logs/monitor.log
        level: Logging level (default INFO)

    Returns:
        logging.Logger instance (root logger)
    """
    root_logger = logging.getLogger()
    root_logger.setLevel(level)

    # Avoid adding duplicate handlers if called multiple times
    if root_logger.handlers:
        return root_logger

    formatter = logging.Formatter(
        '%(asctime)s [%(levelname)s] %(name)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )

    # File handler - always writes to log file
    # This is the primary output for cron jobs where stdout goes to /dev/null
    if log_file is None:
        log_file = os.path.join(LOG_DIR, 'monitor.log')
    fh = logging.FileHandler(log_file)
    fh.setLevel(level)
    fh.setFormatter(formatter)
    root_logger.addHandler(fh)

    # Console handler - for interactive debugging
    sh = logging.StreamHandler(sys.stdout)
    sh.setLevel(level)
    sh.setFormatter(formatter)
    root_logger.addHandler(sh)

    return root_logger
