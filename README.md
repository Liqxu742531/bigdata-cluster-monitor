# 大数据集群监控（HDFS / YARN / HBase / Impala / Presto）

面向 Hadoop 生态集群的指标采集与可视化方案：Python 采集器定时通过各组件的 **JMX / REST API**
拉取运行指标，写入 **OpenTSDB** 时序库，再由 **Grafana** 看板统一展示与告警。

## 功能概览

- **组件覆盖**：HDFS（NameNode / JournalNode / DataNode）、YARN（RM / NM）、HBase（Master / RegionServer）、
  Hive、Impala、Presto、ZooKeeper
- **采集方式**：JMX（`/jmx?qry=...`）与 REST（`/ws/v1/cluster/metrics`、`/v1/status` 等），无需在节点上安装 Agent
- **指标入库**：统一写入 OpenTSDB，按 `host + metric + tag` 组织时间线
- **可视化**：提供 Grafana 看板 JSON 模板，导入即可用
- **多集群适配**：通过 `config/host.ini` 描述集群拓扑，切换配置文件即可对接不同集群

## 技术栈

| 类别 | 选型 |
| --- | --- |
| 语言 | Python 2.7 |
| 采集协议 | HTTP / JMX / REST |
| 时序存储 | OpenTSDB（基于 HBase） |
| 可视化 | Grafana |
| 调度 | 常驻进程 / crontab |

## 目录结构

```
monitor/monitor/                     # 采集器主体
  config/host.ini                    # 集群拓扑与 JMX 端点配置
  monitors/                          # 各组件采集实现（hdfs/yarn/hbase/impala/presto/zk/hive）
  lib/                               # 公共库（http_client / opentsdb / logger / config_loader）
  bin/                               # 启动脚本
monitor-prod-a/monitor/              # 某一生产集群的部署副本（配置不同）
monitor20251202/monitor/             # 另一集群（EMR）的部署副本
grafana_templates/grafana_templates/ # Grafana 看板模板（CDH / EMR 两套）
20260928/20260928/                   # 看板导出归档
CDH-Impala-Monitor.json              # 单文件看板导出
CDH-Presto-Monitor.json
impala_monitor.py                    # Impala 指标采集脚本
```

## 使用方式

```bash
# 1) 修改集群拓扑
vim monitor/monitor/config/host.ini

# 2) 启动采集
cd monitor/monitor && python bin/start.py

# 3) 导入看板
#    Grafana -> Dashboards -> Import -> 选择 grafana_templates/ 下的 JSON
```

`host.ini` 中按 `[url]` 段落定义了各组件 JMX 查询路径，按 `[hbase_rs]`、`[impala]` 等段落
定义待采集的指标项，新增指标只需在该处追加字段名。

## 说明

- 仓库**未包含**运行日志（`impala.log` 约 151MB、`monitor.log` 等）、`.pyc` 编译产物、
  本地 Grafana 数据库与废弃脚本目录，请在部署后自行生成。
- `config/host.ini` 中保留的是示例集群地址，对接自己的集群时请替换为主机名与端口。

## 关于配置中的主机名

仓库内所有 `config/*` 里的主机名与 IP 已做**脱敏处理**，替换为占位值：

| 原始类型 | 占位形式 | 说明 |
| --- | --- | --- |
| 集群节点域名 | `hadoop-01.example.internal` ~ `hadoop-49` | 按节点逐一映射，主从关系保留 |
| EMR 集群域名 | `emr-demo.cn-north-1.emr.example.com` | 集群 ID 与地域已抹除 |
| 内网 IP | `10.0.1.x` ~ `10.0.6.x` | 按原网段分组映射，同网段内主机号不变 |

同一节点在所有文件中映射到同一个占位名，因此各组件配置之间的对应关系仍然成立；
部署到真实集群时按上表反向替换即可（或直接用自己的 `host.ini` 覆盖）。
