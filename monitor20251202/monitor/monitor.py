#!/usr/bin/python
# coding:utf-8
import urllib2
import urllib
import base64
import json
import time
import os

class HttpConn(object):
    def __init__(self):
        self.url = ""
        self.req_body = {}
        self.headers = {}
        self.con_timeout = 5

    def HttpRequest(self):
        try:
            resp = urllib2.urlopen(self.url,timeout=self.con_timeout)

            response = json.loads(resp.read())
        except Exception as e:
            return e
        return response
    def HttpRequestBody(self):
        try:
            req = urllib2.Request(url=self.url, data=json.dumps(self.req_body),headers=self.headers)
            response = urllib2.urlopen(req)
            res = response.read()
        except Exception as e:
            return e
        return res

    def Httppost(self):
        try:
            data = urllib.urlencode(self.req_body)
            req = urllib2.Request(self.url, data, self.headers)
            f = urllib2.urlopen(req)
            response = f.read()
            f.close()
        except Exception as e:
            return e
        return response


    def BasicAuthHttpRequest(self,authkey):
        try:
            req = urllib2.Request(self.url)
            req.add_header("Authorization", authkey)
            response = urllib2.urlopen(req)
            res = json.loads(response.read())
        except Exception as e:
            return e
        return res

class HadoopMonitor(HttpConn):

    def __init__(self):
        super(HadoopMonitor,self).__init__()
        self.server = ""
        self.authkey = ""
        self.cluster_name = ""
        self.resourcemanagerfile = ""
        self.namenodefile = ""


    def data_init(self):
        self.yarndata = {}
        self.hdfsdata = {}
        self.activeNameNode = {}
        self.activeRM = {}




    # 向eagles推送数据
    def send_eagles(self,serverhostname,value, tag, metric):
        ts = int(time.time())
        payload = [
            {
                "endpoint": serverhostname,
                "metric": metric,
                "timestamp": ts,
                "step": 120,
                "value": value,
                "counterType": "GAUGE",
                "tags": tag,
            },
        ]

        payload = json.dumps(payload)
        r = urllib2.urlopen("http://127.0.0.1:1988/v1/push", payload)
        r.readlines()

    #发送告警
    def runalert(self,priority,alert_title,alert_content,alert_msg):
        alert_time = time.strftime("%Y-%m-%d %X", time.localtime())
        self.url = 'http://kscsms.inner.sdns.ksyun.com:8765/smss/open/sendMail'
        alert_body = {
            "sendTo": "ksc-dc-bigdata@kingsoft.com",
            "subject": "Hadoop 集群自定义报警监控 [{}]".format(alert_title),
            "msg": alert_msg,
            "sendFrom": "service@kingsoft.com",
            "copyTo": "luotao3@kingsoft.com,ksc_sre_paas@kingsoft.com"
        }

        self.headers = {"Content-Type": "application/json"}
        self.req_body = alert_body
        result = self.HttpRequestBody()

        onepiece_url = 'http://alarm.inner.sdns.ksyun.com/alarm/receptor'
        if priority == 1:
            no_deal = 0
        else:
            no_deal = 1

        onepiece_body = {
            "name": "Hadoop 集群自定义报警监控 [{}]".format(alert_title),
            "group":4,
            "product":"BIGDATA",
            "endpont":"127.0.0.1",
            "priority":priority,
            "content":alert_content,
            "no_deal": no_deal,
            "html_content": alert_msg
        }

        self.url = onepiece_url
        self.req_body = onepiece_body
        print self.req_body
        self.headers = {}
        result = self.Httppost()
        print   result

    #发送sla打点数据
    def sendsla(self,type,data):
        self.url = "http://mon.dc.ksyun.com/api/persistlog/%s?autoId=true" % type
        self.headers = {'Content-Type':'application/json'}
        self.req_body = data
        res = self.HttpRequestBody()
        # print res

    def readfilebody(self, file):
        with open(file, "r") as f:
            filebody = f.read()
        return filebody

    def writefile(self, file, body):

        with open(file, "w") as f:
            f.write(body)