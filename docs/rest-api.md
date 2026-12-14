# 2.1 资源快照 REST API

## 接口

```http
GET /api/v1/resources/snapshot/latest
```

服务在后台持续执行现场采集。每轮采集先并发读取 Kubernetes 的 Node、Pod、Metrics、Volcano Queue和PV以建立基础快照，再并发执行各个补充采集接口；Node Exporter Pod的宿主机事实与TCP链路探测也会并发执行。无训练的G-BOAS控制器根据在线变化概率、不确定度、数据新鲜度和拓扑优先级动态调整下一轮采集间隔；Kubernetes Node/Pod Watch事件可以提前唤醒采集。接口立即返回最近一次成功生成的完整批次，包含：

- `resource_profile`：原始 `ResourceProfile` 消息信封。
- `resource_state`：原始 `ResourceState` 消息信封。
- `resource_topology`：原始 `ResourceTopology` 消息信封。
- `snapshot_id`、`snapshot_time`、`trace_id`、`cluster_id`、`profile_version`：批次标识。
- `age_seconds`：服务响应时快照距当前时间的秒数。
- `refresh_status`：后台是否正在采集，以及最近一次采集错误。
- `adaptive_sensing`：G-BOAS是否启用、下一次采集间隔、变化概率、变化节点及拓扑传播后的节点优先级。

三份消息必须具有相同的 `trace_id`、`cluster_id` 和 `profile_version`，服务才会发布该批次。后台采集失败时继续保留上一次成功快照；服务启动后还没有任何完整快照时返回 HTTP `503`。

## 启动

在 `backend` 目录执行：

```bash
python3 -m pip install -r requirements.txt
uvicorn app.api:app --host 0.0.0.0 --port 8000 --workers 1
```

只能使用一个 Uvicorn worker，避免多个进程同时执行现场采集。G-BOAS默认以5秒为基础间隔，在检测到重大变化时缩短到1秒，稳定时逐步放宽到最长30秒。首次启动及默认每300秒执行一次全量校准，其余周期按优先级采集排名靠前的35%节点；Node/NPU Exporter作为快速动态域，ICMP和TCP延迟默认每30秒探测一次，主机静态信息和DMI按较长TTL刷新。算法只观察本轮真正刷新的关键字段，连续指标至少两个同时突变才进入1秒模式，健康和故障状态变化仍会立即触发。部分采集结果先合并到内存物化状态，再输出字段完整的三个JSON。以上参数均在`collection-config.json`的`adaptive_sensing`中配置。环境变量仍作为旧配置缺失时的基础间隔回退值：

```bash
export RESOURCE_API_REFRESH_INTERVAL_SECONDS=5
```

磁盘速率通过相邻两次全量校准快照的累计计数器差值计算，不会在单次采集中额外等待 30 秒。实际刷新周期等于本次选择性或全量采集耗时再加上算法决定的等待时间；GET 请求本身不等待采集过程。`refresh_status.collection_plan`会返回最近一次采集模式、节点、采集域及各来源新鲜度。

可选路径变量：

- `RESOURCE_COLLECTION_CONFIG`
- `RESOURCE_OUTPUT_DIR`
- `RESOURCE_HISTORY_FILE`
- `RESOURCE_RAW_OUTPUT`
- `RESOURCE_ADAPTIVE_STATE_FILE`

不设置时使用 `backend` 目录下现有的 `collection-config.json`、`outputs`、`runtime/process-history.json`和`runtime/adaptive-sensing-state.json`。

## 调用

```bash
curl -sS http://127.0.0.1:8000/api/v1/resources/snapshot/latest \
  -o resource-snapshot-latest.json
```

查看批次信息：

```bash
python3 -c "import json; p=json.load(open('resource-snapshot-latest.json')); print(p['snapshot_id'], p['snapshot_time'], p['trace_id'])"
```

OpenAPI 文档地址：

```text
http://服务器IP:8000/docs
```
