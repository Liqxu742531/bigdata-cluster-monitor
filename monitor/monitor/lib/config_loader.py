# -*- coding: utf-8 -*-
import os
import ConfigParser
import logging

logger = logging.getLogger(__name__)

# Config directory is one level up from lib/
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONFIG_DIR = os.path.join(PROJECT_ROOT, 'config')


def get_ini_config():
    """
    Load and parse host.ini, return ConfigParser instance.

    Returns:
        ConfigParser.ConfigParser instance

    Raises:
        IOError: If config file not found
    """
    config = ConfigParser.ConfigParser()
    ini_path = os.path.join(CONFIG_DIR, 'host.ini')
    if not os.path.exists(ini_path):
        raise IOError("Config file not found: %s" % ini_path)
    config.read(ini_path)
    logger.info("Loaded config from %s", ini_path)
    return config


def get_config_list(config, section, option):
    """
    Get a comma-separated list from INI config.

    Args:
        config: ConfigParser instance
        section: INI section name
        option: INI option name

    Returns:
        List of strings
    """
    return config.get(section, option).split(',')


def get_metric_list(filename):
    """
    Read a metric list file (one metric name per line).
    Returns list of stripped metric names, skipping empty lines and comments.

    Args:
        filename: Filename relative to config directory (e.g., 'hdfs/fs.txt')

    Returns:
        List of metric name strings
    """
    filepath = os.path.join(CONFIG_DIR, filename)
    if not os.path.exists(filepath):
        logger.warning("Metric file not found: %s", filepath)
        return []
    metrics = []
    with open(filepath, 'r') as f:
        for line in f:
            line = line.strip()
            # Skip empty lines and comment lines
            if line and not line.startswith('#'):
                metrics.append(line)
    return metrics
