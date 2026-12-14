#!/usr/bin/python
#-*- coding: utf-8 -*-

import time
import potsdb
client = potsdb.Client(host='10.0.3.5',port=4242,mps=90000)
metric='cpu.usage'
value = 75.5
timestamp = int(time.time())
#tags = {'host': '10.0.3.3'}
client.send(metric,value,timestamp=timestamp)
client.wait()
client.close()
