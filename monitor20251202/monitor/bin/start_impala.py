#!/usr/bin/python
#-*- coding: utf-8 -*-
from __future__ import division
from __future__ import print_function
# from __future__ import unicode_literals
import time
import sys
sys.path.append('/data01/bigdata/monitor')

from views import impala_monitor

if __name__ == '__main__':
    t1 = time.time()
    impala_thread_res = impala_monitor.execute_res
    catalog_execute_res = impala_monitor.catalog_execute_res
    print(impala_thread_res)
    print(catalog_execute_res)
    t2 = time.time()
    print('发一次监控数据的需要%s秒'%(t2-t1))
