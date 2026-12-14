import json
import potsdb
import requests

def post_data(monitor,dic):
    metrics = potsdb.Client(host='10.0.4.5',port=4242,mps=90000,host_tag=dic['host'])
    for k,v in monitor.items():
        #print(k,v)
        metrics.send(k,v,timestamp=dic['timestamp'])
        # metrics.send(k,v,timestamp=dic['timestamp'])
    metrics.wait()


presto_worker_url = 'http://10.0.4.27:8092/v1/status'

def presto_worker(presto_worker_url):
    dic = {}
    res = json.loads(requests.get(url=presto_worker_url).content)
    dic['host'] = res['nodeId']
    
    return res
    
print(presto_worker(presto_worker_url))
