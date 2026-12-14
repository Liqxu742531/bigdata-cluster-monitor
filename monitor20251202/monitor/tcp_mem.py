#!/usr/bin/python
#-*- coding: utf-8 -*-

import os
import sys

# ========== 环境设置 - 解决cron执行问题 ==========
def setup_cron_environment():
    """设置cron执行环境"""
    # 设置完整的PATH环境变量
    base_paths = [
        '/usr/local/sbin',
        '/usr/local/bin', 
        '/usr/sbin',
        '/usr/bin',
        '/sbin',
        '/bin',
        '/opt/emr/current/conda/bin'
    ]
    
    current_path = os.environ.get('PATH', '')
    new_path = ':'.join(base_paths) + ':' + current_path
    os.environ['PATH'] = new_path
    
    # 设置其他必要的环境变量
    os.environ['LANG'] = 'en_US.UTF-8'
    os.environ['LC_ALL'] = 'en_US.UTF-8'
    os.environ['HOME'] = '/root'
    
    # 添加Python模块搜索路径
    python_paths = [
        '/opt/emr/current/conda/lib/python2.7/site-packages',
        '/usr/local/lib/python2.7/dist-packages',
        '/usr/lib/python2.7/dist-packages'
    ]
    
    for path in python_paths:
        if os.path.exists(path) and path not in sys.path:
            sys.path.insert(0, path)
    
    # 打印环境信息用于调试
    print("=== Cron Environment Setup ===")
    print("PATH:", os.environ['PATH'])
    print("Python executable:", sys.executable)
    print("Python version:", sys.version)
    print("Python path:", sys.path)
    print("Working directory:", os.getcwd())
    print("=== Environment Setup Completed ===")

# 执行环境设置
setup_cron_environment()
# ========== 环境设置结束 ==========

# 原有的导入
import subprocess
import re
import potsdb
import time
import socket

def get_tcp_mem_usage():
    """获取TCP内存使用量"""
    try:
        # 执行第一个命令获取TCP内存使用
        result = subprocess.Popen(['cat', '/proc/net/sockstat'], 
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        stdout, stderr = result.communicate()
        if result.returncode == 0:
            for line in stdout.splitlines():
                if 'TCP:' in line and 'mem' in line:
                    # 使用正则表达式提取mem后面的数字
                    match = re.search(r'mem\s+(\d+)', line)
                    if match:
                        return int(match.group(1))
        return None
    except Exception as e:
        print("Error getting TCP memory usage: {}".format(e))
        return None

def get_tcp_mem_limit():
    """获取TCP内存限制的中间值"""
    try:
        # 执行第二个命令获取TCP内存限制
        result = subprocess.Popen(['sysctl', '-a'], 
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        stdout, stderr = result.communicate()
        if result.returncode == 0:
            for line in stdout.splitlines():
                if 'tcp_mem' in line:
                    # 提取三个数字，取中间值
                    match = re.search(r'tcp_mem\s*=\s*(\d+)\s+(\d+)\s+(\d+)', line)
                    if match:
                        return int(match.group(2))  # 返回中间值
        return None
    except Exception as e:
        print("Error getting TCP memory limit: {}".format(e))
        return None

def get_host_ip():
    """获取主机IP地址"""
    try:
        hostname = socket.gethostname()
        host_ip = socket.gethostbyname(hostname)
        return host_ip
    except Exception as e:
        print("Error getting host IP: {}".format(e))
        return 'unknown'

def calculate_ratio(mem_usage, mem_limit):
    """计算使用率比例"""
    if mem_usage is None or mem_limit is None or mem_limit == 0:
        return None
    # 在Python 2.7中，确保使用浮点数除法
    return float(mem_usage) / float(mem_limit)

def post_data(monitor, dic, host_tag):
    """发送数据到OpenTSDB"""
    try:
        metrics = potsdb.Client(host='10.0.3.5', port=4242, mps=90000, host_tag=host_tag)
        
        for k, v in monitor.items():
            print("Sending metric: {} = {}".format(k, v))
            metrics.send(k, v, timestamp=dic['timestamp'])
        
        metrics.wait()
        print("Data sent successfully")
    except Exception as e:
        print("Error sending data to OpenTSDB: {}".format(e))

def main():
    # 获取主机IP
    host_tag = get_host_ip()
    print("Host IP: {}".format(host_tag))
    
    # 获取TCP内存使用量
    mem_usage = get_tcp_mem_usage()
    print("TCP memory usage: {}".format(mem_usage))
    
    # 获取TCP内存限制
    mem_limit = get_tcp_mem_limit()
    print("TCP memory limit (middle value): {}".format(mem_limit))
    
    if mem_usage is not None and mem_limit is not None:
        # 计算比例
        ratio = calculate_ratio(mem_usage, mem_limit)
        # 对ratio进行四舍五入保留三位小数
        ratio_rounded = round(ratio, 3)
        print("Memory usage ratio: {} (rounded to {})".format(ratio, ratio_rounded))
        
        # 准备监控数据 - 只对ratio进行四舍五入
        monitor_data = {
            'system.net.tcp.mem.usage': mem_usage,  # 保持原整数值
            'system.net.tcp.mem.ratio': ratio_rounded  # 使用四舍五入后的值
        }
        
        # 准备时间戳和其他元数据
        timestamp_data = {
            'timestamp': int(time.time() * 1000)  # OpenTSDB使用毫秒时间戳
        }
        
        # 发送数据到OpenTSDB
        post_data(monitor_data, timestamp_data, host_tag)
    else:
        print("Failed to get TCP memory data")

if __name__ == "__main__":
    main()
