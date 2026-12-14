# -*- coding:utf-8 -*-
import socket, time
import os, commands, json, sys
import urllib
import urllib2

# remote pull configuration
def getConfInfo():
    result = {}
    str = ''
    with open('/tmp/confdata.json', 'r') as f:
        for line in f:
            str = str + line
    hostname = socket.gethostname()
    confdata = json.loads(str).get(hostname)
    if (not confdata is None):
        result['region'] = confdata.get('region')
        result['project'] = confdata.get('project')
        result['module_list'] = confdata.get('module_list')
        result['check_dirs'] = confdata.get('check_dirs')
        result['ip'] = confdata.get('ip')
        result['sub_type'] = confdata.get('sub_type')
    return result


def getFLumeInfo(module_list):
    info = {}
    for module in module_list:
        cmd = "ps -ef|grep -v dc_supervisor|grep flume|grep '\-n " + module + "'|grep -v grep|awk '{print $2}'"
        result = commands.getstatusoutput(cmd)
        if (result[0] != 0):
            info['flume.' + module + '.exception'] = info.get('flume.' + module + '.exception', default='') + result[
                1] + "\n"
            info['flume.' + module + '.count'] = 0
        else:
            if (result == '' or len(result[1].split('\n')) != 1):
                info['flume.' + module + '.count'] = len(result[1].split('\n'))
                info['flume.' + module + '.exception'] = info.get('flume.' + module + '.exception',
                                                                  default='') + "there are mor than one process.\n"
            else:
                pid = result[1]
                jvminfo = commands.getstatusoutput(
                    "source /etc/profile;$JAVA_HOME/bin/jstat -gcutil " + str(pid) + "|tail -n 1|awk '{print $3,$4}'")
                if (jvminfo[0] != 0):
                    info['flume.' + module + '.exception'] = info.get('flume.' + module + '.exception', default='') + \
                                                             jvminfo[1] + "\n"
                else:
                    jvminfo = jvminfo[1].split(' ')
                    pjvm_epercent = float(jvminfo[0])
                    pjvm_opercent = float(jvminfo[1])
                    info['flume.' + module + '.pid'] = pid
                    info['flume.' + module + '.jvm.epercent'] = pjvm_epercent
                    info['flume.' + module + '.jvm.opercent'] = pjvm_opercent
                    info['flume.' + module + '.count'] = 1
    return info


def getTomcatInfo():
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


def getBasicInfo():
    basicinfo = {}
    hostname = socket.gethostname()
    ts = int(round(time.time() * 1000))
    basicinfo['hostname'] = hostname
    basicinfo['timestamp'] = ts
    basicinfo['type'] = 'relay-agent'
    return basicinfo


def getDirInfo(dirs):
    dirinfo = {}
    for dir in dirs:
        if (os.path.exists(dir) == False):
            dirinfo['dir.exception' + dir] = dir + 'does not exist'
            continue
        dirinfo['dir.util.' + dir] = getDirUtil(dir, '2')
        dirinfo['dir.percent.' + dir] = getDirPercent(dir)
        dirinfo['dir.error.' + dir] = getDirIsError(dir)
    return dirinfo


def getDirUtil(dir, interval):
    util = 0
    result = commands.getstatusoutput("cat /proc/mounts|grep -w " + dir + "|awk '{print $1}'|awk -F'/' '{print $NF}'")
    if (result[0] != 0):
        util = 'can not stat ' + dir
    else:
        disk = result[1]
        cmd = "a=`cat /proc/diskstats|grep -w " + disk + "|head -1|awk '{print $13}'`;sleep " + interval + ";b=`cat /proc/diskstats|grep -w " + disk + "|head -1|awk '{print $13}'`;echo $[(b-a)/(" + interval + "*1000)]"
        util = float(commands.getoutput(cmd))
    return util


def getDirPercent(dir):
    hd = {}
    disk = os.statvfs(dir)
    percent = (disk.f_blocks - disk.f_bfree) * 100 / (disk.f_blocks - disk.f_bfree + disk.f_bavail) + 1
    return percent


def getDirIsError(dir):
    result = commands.getstatusoutput("touch " + dir + "/monitor.test")
    return result[0]


def getMemInfo():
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


def getCpuInfo():
    cpuinfo = {}
    cpuidle = commands.getstatusoutput("/bin/top -b -n 1 | grep 'Cpu(s)' | awk '{print $8}'")
    if (cpuidle[0] != 0):
        cpuinfo['cpu.idle'] = cpuidle[1]
    else:
        cpuinfo['cpu.idle'] = float(cpuidle[1])
    return cpuinfo


def sendInfo(url, data):
    headers = {'Content-Type': 'application/json'}
    req = urllib2.Request(url=url, data=data, headers=headers)
    res_data = urllib2.urlopen(req)
    res = res_data.read()
    return res


def run():
    confinfo = {}
    dirinfo = {}
    flumeInfo = {}
    basicinfo = {}
    cpuinfo = {}
    meminfo = {}
    tomcatInfo = {}

    confdata = getConfInfo()
    if (len(confdata) == 0):
        exception = 'can get base conf about this node'
        confinfo['exception'] = exception
    else:
        confinfo['region'] = confdata.get('region')
        confinfo['project'] = confdata.get('project')
        confinfo['ip'] = confdata.get('ip')
        confinfo['sub_type'] = confdata.get('sub_type')
        module_list = confdata.get('module_list')
        flumeInfo = getFLumeInfo(module_list)
        check_dirs = confdata.get('check_dirs')
        dirinfo = getDirInfo(check_dirs)
    basicinfo = getBasicInfo()
    cpuinfo = getCpuInfo()
    meminfo = getMemInfo()
    tomcatInfo = getTomcatInfo()

    data = dict(
        confinfo.items() + flumeInfo.items() + tomcatInfo.items() + basicinfo.items() + dirinfo.items() + cpuinfo.items() + meminfo.items())
    jsondata = json.dumps(data, sort_keys=True)
    #    print jsondata
    url = "http://mon.dc.ksyun.com/api/persistlog/logrelay?autoId=true"
    print sendInfo(url, jsondata)


if __name__ == '__main__':
    run()