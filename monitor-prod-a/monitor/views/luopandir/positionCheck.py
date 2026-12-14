# -*- coding:utf-8 -*-
import os
import sys
import time
import urllib2
import json
import urllib
import  socket
import commands
reload(sys)
sys.setdefaultencoding( "utf-8" )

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
            response = urllib2.urlopen(req,timeout=self.con_timeout)
        except Exception as e:
            return e
        return response.read()



class Monitor(HttpConn):

    def __init__(self,relaypath,pospath,node_metadata):
        HttpConn.__init__(self)
        self.url = "http://log.bigdata.ksyun.com/api/persistlog/logrelay?autoId=true"
        self.relaypath = relaypath
        self.pospath = pospath
        self.node_metadata = node_metadata
        self.nowtime = time.time()
        self.lasttime_tag = int(self.nowtime) - (23 * 60 * 60)
        self.relay_inodedata = {}
        self.diffdata = {}
        self.basicinfo = {}

    def getProjectStat(self,logpath,file_tag):
        fileinodedata ={}
        for root, dirs, files in os.walk(logpath, topdown=False):
            for tfile in files:
                lfile = logpath + tfile
                file_stat = os.stat(lfile)
                if (os.path.isfile(lfile) and file_stat.st_mtime >= self.lasttime_tag):
                    fileinodedata[file_stat.st_ino] = {
                        "inode": file_stat.st_ino,
                        "length": file_stat.st_size,
                        "filename": lfile
                    }
        self.relay_inodedata[file_tag] = fileinodedata
        return fileinodedata

    def readfile(self,file):
        with open(file, "r") as f:
            filebody = f.read()
        return json.loads(filebody)

    def getPos(self,posfile):
        posdata = {}
        if os.path.isfile(posfile) and os.stat(posfile).st_size >0:
            poslist= self.readfile(posfile)
            if poslist:
                for p in poslist:
                    posdata[p["inode"]] = p
        return posdata

    def sendsla(self,data):
        self.headers = {'Content-Type':'application/json'}
        self.req_body = data
        res = self.HttpRequestBody()
        #print data
        #print res

    def getBasicInfo(self):
        if not self.basicinfo:
            hostname = socket.gethostname()
            ts=int(round(self.nowtime * 1000))
            self.basicinfo['hostname']=hostname
            self.basicinfo['timestamp']=ts
            self.basicinfo['ip'] = socket.gethostbyname(hostname)
            self.basicinfo['type'] = 'relay-agent'
        return self.basicinfo

    def putdiffSlaData(self,diffdata):
        basicinfo = self.getBasicInfo()
        basicinfo["ywbs"] = diffdata["key"]
        basicinfo["PosDiff"] = diffdata["value"]
        self.sendsla(basicinfo)

    def getlostcount(self,logpath,posfile,file_tag):
        fileinodedata = self.relay_inodedata.get(file_tag)
        diffcount = []
        diffdata = {}
        if not logpath.endswith('/'):
            logpath += '/'
        if not  fileinodedata:
            fileinodedata = self.getProjectStat(logpath,file_tag)
        if not fileinodedata:
            return diffcount
        posdata = self.getPos(posfile)
        i = 0
        while i <=3:
            if posdata:
                break
            else:
                posdata = self.getPos(posfile)
            time.sleep(1)
            i+=1

        diffdata={
            "key":file_tag,
            "value": 0
        }
        for k,v in fileinodedata.items():

            if not posdata.get(k):
                diffcount.append({"filename":v["filename"],"inode":v["inode"],"diff":v["length"]})
                diffdata["value"] += v["length"]
            else:
                diff = v["length"] - posdata[k]["pos"]
                if diff > 0:
                    diffcount.append({"filename":v["filename"],"inode":v["inode"],"diff":diff})
                    diffdata["value"] += diff
        self.putdiffSlaData(diffdata)
        # print diffdata,diffcount
        # return diffdata,diffcount

    def getFLumeInfo(self,module_list):
        info = {}
        for module in module_list:
            cmd = "ps -ef|grep -v dc_supervisor|grep flume|grep '\-n " + module + "'|grep -v grep|awk '{print $2}'"
            result = commands.getstatusoutput(cmd)
            if (result[0] != 0):
                info['flume.' + module + '.exception'] = info.get('flume.' + module + '.exception', default='') + \
                                                         result[1] + "\n"
                info['flume.' + module + '.count'] = 0
            else:
                if (result == '' or len(result[1].split('\n')) != 1):
                    info['flume.' + module + '.count'] = len(result[1].split('\n'))
                    #info['flume.' + module + '.exception'] = info.get('flume.' + module + '.exception',
                    #                                                  default='') + "there are mor than one process.\n"
                else:
                    pid = result[1]
                    jvminfo = commands.getstatusoutput(
                        "source /etc/profile;$JAVA_HOME/bin/jstat -gcutil " + str(
                            pid) + "|tail -n 1|awk '{print $3,$4}'")
                    if (jvminfo[0] != 0):
                        info['flume.' + module + '.exception'] = info.get('flume.' + module + '.exception',
                                                                          default='') + jvminfo[1] + "\n"
                    else:
                        jvminfo = jvminfo[1].split(' ')
                        pjvm_epercent = float(jvminfo[0])
                        pjvm_opercent = float(jvminfo[1])
                        info['flume.' + module + '.pid'] = pid
                        info['flume.' + module + '.jvm.epercent'] = pjvm_epercent
                        info['flume.' + module + '.jvm.opercent'] = pjvm_opercent
                        info['flume.' + module + '.count'] = 1
        return info

    def getTomcatInfo(self):
        info = {}
        pids = commands.getstatusoutput("ps -ef|grep tomcat|grep -v grep|awk '{print $2}'")
        if (pids[0] != 0 or len(pids[1]) == 0):
            info['tomcat.count'] = 0
        else:
            for pid in pids[1].split('\n'):
                jvminfo = commands.getstatusoutput(
                    "source /etc/profile;$JAVA_HOME/bin/jstat -gcutil " + str(pid) + "|tail -n 1|awk '{print $3,$4}'")
                if (jvminfo[0] != 0):
                    info['tomcat.' + module + '.exception'] = info.get('tomcat.' + module + '.exception', default='') + \
                                                              jvminfo[1] + "\n"
                else:
                    jvminfo = jvminfo[1].split(' ')
                    pjvm_epercent = float(jvminfo[0])
                    pjvm_opercent = float(jvminfo[1])
                    info['tomcat.pid'] = pid
                    info['tomcat.jvm.epercent'] = pjvm_epercent
                    info['tomcat.jvm.opercent'] = pjvm_opercent
                    info['tomcat.count'] = 1
        return info

    def getDirInfo(self,dirs):
        dirinfo = {}
        for dir in dirs:
            if (os.path.exists(dir) == False):
                dirinfo['dir.exception' + dir] = dir + 'does not exist'
                continue
            dirinfo['dir.util.' + dir] = self.getDirUtil(dir, '2')
            dirinfo['dir.percent.' + dir] = self.getDirPercent(dir)
            dirinfo['dir.error.' + dir] = self.getDirIsError(dir)
        return dirinfo

    def getDirUtil(self,dir, interval):
        util = 0
        result = commands.getstatusoutput(
            "cat /proc/mounts|grep -w " + dir + "|awk '{print $1}'|awk -F'/' '{print $NF}'")
        if (result[0] != 0):
            util = 'can not stat ' + dir
        else:
            disk = result[1]
            cmd = "a=`cat /proc/diskstats|grep -w " + disk + "|head -1|awk '{print $13}'`;sleep " + interval + ";b=`cat /proc/diskstats|grep -w " + disk + "|head -1|awk '{print $13}'`;echo $[(b-a)/(" + interval + "*1000)]"
            util = float(commands.getoutput(cmd))
        return util

    def getDirPercent(self,dir):
        hd = {}
        disk = os.statvfs(dir)
        percent = (disk.f_blocks - disk.f_bfree) * 100 / (disk.f_blocks - disk.f_bfree + disk.f_bavail) + 1
        return percent

    def getDirIsError(self,dir):
        result = commands.getstatusoutput("touch " + dir + "/monitor.test")
        return result[0]

    def getMemInfo(self):
        meminfo = {}
        mem = {}
        with open('/proc/meminfo', 'r') as f:
            for line in f:
                name = line.split(':')[0]
                var = line.split(':')[1].split()[0]
                mem[name] = long(var)
            percent = (100 - float(mem['MemFree'] + mem['Buffers'] + mem['Cached']) * 100 / mem['MemTotal'])
            meminfo['mem.percent'] = percent
            return meminfo

    def getCpuInfo(self):
        cpuinfo = {}
        cpuidle = commands.getstatusoutput("/bin/top -b -n 1 | grep 'Cpu(s)' | awk '{print $8}'")
        if (cpuidle[0] != 0):
            cpuinfo['cpu.idle'] = cpuidle[1]
        else:
            cpuinfo['cpu.idle'] = float(cpuidle[1])
        return cpuinfo

    def post_info(self):
        confinfo = {}
        dirinfo = {}
        flumeInfo = {}

        basicinfo = self.getBasicInfo()
        cpuinfo = self.getCpuInfo()
        meminfo = self.getMemInfo()
        tomcatInfo = self.getTomcatInfo()
        confdata = self.node_metadata[basicinfo['hostname']] 
        if (len(confdata) == 0):
            exception = 'can get base conf about this node'
            confinfo['exception'] = exception
        else:
            confinfo['region'] = confdata.get('region')
            confinfo['project'] = confdata.get('project')
            confinfo['sub_type'] = confdata.get('sub_type')
            module_list = confdata.get('module_list')
            flumeInfo = self.getFLumeInfo(module_list)
            check_dirs = confdata.get('check_dirs')
            dirinfo = self.getDirInfo(check_dirs)

        data = dict(
            confinfo.items() + flumeInfo.items() + tomcatInfo.items() + basicinfo.items() + dirinfo.items() + cpuinfo.items() + meminfo.items())
        jsondata = json.dumps(data, sort_keys=True)
        self.sendsla(data)

    def pos_main(self):
        for r, dirs, files in os.walk(self.relaypath, topdown=False):
            if r != self.relaypath :
                file_hdfs = r.split('/')[-1] + "_hdfs_wg"
                file_kafka = r.split('/')[-1] + "_kafka_wg"
                r_hdfs = self.pospath  + file_hdfs + "/position.json"
                r_kafka = self.pospath  + file_kafka + "/position.json"
                if os.path.isfile(r_hdfs):
                    self.getlostcount(r,r_hdfs,file_hdfs)
                if os.path.isfile(r_kafka):
                    self.getlostcount(r,r_kafka,file_kafka)
                self.relay_inodedata = {}


if __name__ == "__main__":
    node_metadata = {
        "bjwg01-public-datacenter120018011.bjwg01.ksyun.com":
            {
                "region":"BJWG",
                "sub_type":"BIG",
                "ip":"10.0.1.11",
                "project":"logrelay",
                "check_dirs": ["/data"],
                "module_list": ["cdn_file_bj","cdn_live_bj","cdn_small_file_bj","cm_exchange","dorado","slalog"]
            }
    }
    # 日志路径
    relaypath = "/data/relay_log/"
    # flume psition文件路径
    pospath = "/data/workdata/dc_flume/position/"
    m = Monitor(relaypath,pospath,node_metadata)
    m.post_info()

# 进程监控

    # m.pos_main(node_metadata)
