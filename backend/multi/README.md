# 多集群资源快照接口

## 目录职责

本目录保存多集群专属的 API 入口和配置。多集群能力作为现有单集群资源感知链路的外围协调层实现，每个集群仍使用一套独立的 `ResourceSnapshotService`，原有 input、process、output 逻辑以及单集群接口均不变。

每个集群拥有独立的 Kubernetes 连接配置、后台采集线程、三类标准 JSON 输出目录、历史计算状态和自适应感知状态。一个集群采集失败不会阻塞其他集群返回数据。

## 配置文件

- `multi-cluster-config.json`：实际运行的集群注册表；
- `multi-cluster-config.example.json`：双集群配置示例；
- `collection-config-C-AI-01.json`：当前 `C-AI-01` 的完整采集配置。

新增集群时，复制一份 `collection-config-<cluster_id>.json`，修改其中 Kubernetes 接口的 `kubeconfig_path`、`context` 和节点范围，然后将它登记到 `multi-cluster-config.json`。

默认输出和运行状态按集群隔离到：

```text
backend/multi/outputs/clusters/<cluster_id>/
backend/multi/runtime/clusters/<cluster_id>/process-history.json
backend/multi/runtime/clusters/<cluster_id>/adaptive-sensing-state.json
```

可通过环境变量 `RESOURCE_MULTI_CLUSTER_CONFIG` 指定其他注册表路径。

## 启动与调用

在 `backend` 目录执行：

```bash
python -m uvicorn multi.api:app --host 0.0.0.0 --port 18081
```

调用多集群接口：

```bash
curl http://127.0.0.1:18081/api/v1/resources/clusters/snapshots/latest
```

原有单集群服务仍可单独启动：

```bash
python -m uvicorn app.api:app --host 0.0.0.0 --port 18080
```

多集群接口中每个可用集群的 `snapshot` 仍包含 `resource_profile`、`resource_state` 和 `resource_topology`。只要至少一个集群有完整快照，接口就返回 HTTP 200；所有集群均不可用时才返回 HTTP 503。
