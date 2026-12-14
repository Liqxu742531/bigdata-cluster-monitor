#!/usr/bin/python
# -*- coding: utf-8 -*-
from __future__ import division, print_function
import time
import socket
from cStringIO import StringIO
import re

def parse_key_with_tags(raw_key):
    """
    解析可能带标签的 key，返回 (base_metric, tags_dict)
    例如 "zk_election_time{quantile="0.5"}" -> ("zk_election_time", {"quantile": "0.5"})
    若无标签，tags 为空字典。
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

def get_zkdata(host, port=2181):
    """
    从 ZooKeeper 获取 mntr 数据，返回 (metrics_dict, timestamp)
    metrics_dict 的键为 'zookeeper.<base_metric>'（不包含host，host将作为tag发送）
    值均为数值类型，非数值及 NaN 被过滤。
    """
    s = socket.socket()
    s.settimeout(5)
    try:
        s.connect((host, port))
        s.send(b'mntr')
        data_mntr = s.recv(65535)
    finally:
        s.close()

    h = StringIO(data_mntr)
    result = {}
    timestamp = time.time()  # 浮点数，与原有格式一致

    for line in h.readlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split('\t')
        if len(parts) != 2:
            continue
        key, value_str = parts[0].strip(), parts[1].strip()

        # 处理 zk_server_state 特殊映射
        if key == 'zk_server_state':
            if value_str == 'leader':
                value_num = 1
            elif value_str == 'follower':
                value_num = 0
            else:
                continue
            base_metric = 'zk_server_state'
        else:
            # 尝试数值转换
            try:
                value_num = float(value_str)
                if value_num != value_num:  # NaN 跳过
                    continue
            except ValueError:
                continue

            # 解析 key 中的标签，此处只取 base_metric，忽略标签（若需保留需额外处理）
            base_metric, _ = parse_key_with_tags(key)

        # 构建完整 metric 名称，不包含 host（host 将通过标签传递）
        full_metric = '{}'.format(base_metric)

        # 如果同一个指标名出现多次（理论上不会），取最后一个值
        result[full_metric] = value_num
    print(result)
    return result, timestamp
