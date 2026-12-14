#!/usr/bin/python
#-*- coding: utf-8 -*-
from __future__ import division
from __future__ import print_function
# from __future__ import unicode_literals
import time
import socket
from cStringIO import StringIO

def get_zkdata(host):
    import socket
    from cStringIO import StringIO
    s = socket.socket()
    s.connect((host, 2181))
    s.send('mntr')
    data_mntr = s.recv(2048)
    s.close()
    # print data_mntr
    h = StringIO(data_mntr)
    result = {}
    for line in h.readlines():
        print(line.split('\t'))
        #key, value = map(str.strip, line.split('\t'))
        res = line.split('\t')
        if len(res)>1:
            key = res[0]
            k = 'zookeeper.'+host+'.'+key
            value = res[-1].strip('\n')
            result[k] = value
            if key == 'zk_version':
                result.pop(k)
            if key == 'zk_server_state' and value == 'follower':
                result[k] = 0
            if key == 'zk_server_state' and value == 'leader':
                result[k] = 1
            result['timestamp'] = time.time()
            return result
#def get_zkdata(host,port):
#    s = socket.socket()
#    s.connect((host, port))
#    s.send('mntr')
#    data_mntr = s.recv(2048)
#    s.close()
#    # print data_mntr
#    h = StringIO(data_mntr)
#    result = {}
#    print(host,port)
#    for line in h.readlines():
#        print(line)
#        key, value = map(str.strip, line.split('\t'))
#        k = 'zookeeper.'+host+'.'+key
#        result[k] = value
#        if key == 'zk_version':
#            result.pop(k)
#        if key == 'zk_server_state' and value == 'follower':
#            result[k] = 0
#        if key == 'zk_server_state' and value == 'leader':
#            result[k] = 1
#        #print(k,value)
#    result['timestamp'] = time.time()
#    return result
