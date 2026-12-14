> backend/multi/multi-cluster-config.json 由示例生成，仅供测试加载。正式部署前请替换。

# 2.1 异构资源统一表征与状态感知模块

本包包含业务源码、测试、接口说明及采集服务部署脚本。节点地址、区域、业务命名空间和云端域名已替换为示例值。下文中的节点配置仅供参考。

1. 按下方安装说明创建环境并安装依赖。将 backend/collection-config.example.json 复制为同目录的 collection-config.json，在自己的环境中配置 Kubernetes 访问权限、节点名、资源池、网卡和设备映射。请按目标站点设置 region。
2. 进入 backend 目录后运行 python -m uvicorn app.api:app --host 127.0.0.1 --port 8000 。首次采集成功后可访问 GET /api/v1/resources/snapshot/latest 。接口说明见 docs/rest-api.md。
3. 多集群用法见 backend/multi/README.md，需自行准备各集群配置。部署目录中的回放联调依赖独立的 ascend-replay 项目，未随包提供。部署时请设置 COLLECTOR_PUBLIC_ORIGIN。
4. 运行单元测试需另装 pytest 和 httpx。在 backend 目录执行 python -m pytest -q app/tests ../deployment/collector 。

# Backend

## NPU物理卡关系

节点`192.0.2.166`和`192.0.2.167`分别由Kubernetes暴露16个Ascend分配单元，
现场硬件为8张物理卡、每卡2个Die。Process层保留全部`devices[]`实时状态，
只为每个Die增加`physical_card_id`和`die_index_on_card`，不会聚合或替换原始
利用率、HBM、功耗、温度和可用性数据。未在节点Profile中明确配置物理卡关系
时不进行推断。

快速动态感知按采集开始时间计算目标周期，采集耗时会从等待时间中扣除；当前
现场模板使用1秒基础周期、3秒稳定状态上限，并在每轮快速采集中覆盖两个资源
节点。若单轮采集超过目标周期，下一轮会在本轮结束后立即开始，但不会并发重叠。

该程序部署在堡垒机上，通过 Kubernetes API、节点 Exporter 和 ICMP 采集集群节点数据。程序不会在堡垒机执行 `lscpu`、`lsblk` 等本地命令并把结果当作工作节点数据。

## 安装

在项目根目录创建虚拟环境，使`.venv`与`backend`处于同一级：

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r backend/requirements.txt
cd backend
```

## 输入接口

- `kubernetes`：节点、Pod、Metrics API、Volcano Queue、PV和拓扑标签。
- `node_exporter`：CPU型号/频率（指标存在时）、内存、负载、文件系统容量、磁盘和网络累计计数器。
- `node_exporter_pod`：通过现有Node Exporter Pod读取各节点宿主机的NUMA、物理磁盘、驱动/CANN、RDMA、AI框架、HPC库和算子库；启用`tcp_latency_enabled`后，还会从每个计算节点到其逻辑邻居的Node Exporter 9100端口分批测量TCP连接耗时，并写入拓扑`latency_ms`。
- `ascend_device_plugin_pod`：通过现有特权Ascend Device Plugin Pod读取计算节点DMI，动态识别CPU型号并计算理论内存带宽。
- `npu_exporter`：逐设备采集NPU利用率、温度、功率、HBM容量/使用量/带宽利用率、AI Core当前频率、Vector利用率、设备—容器关联，以及HCCS、RoCE、MAC/FCS/Pause/PFC通信指标，并读取Exporter公开的驱动/CANN标签。
- `icmp`：堡垒机到节点管理IP的延迟和丢包；它不是节点间RoCE链路测量。

## Process计算

Input阶段先通过Kubernetes API建立基础节点快照，其中Node、Pod、Metrics、Volcano Queue和PV五类独立请求并发执行；随后`node_exporter_pod`、`ascend_device_plugin_pod`和Node/NPU Exporter等快速接口并发采集，各接口内部继续按节点并发。ICMP与TCP链路探测由独立后台任务彼此并发执行，不阻塞快速状态快照；完成后只把相对任务基线发生变化的网络字段原子合并到内存物化状态，避免晚返回的网络结果覆盖更新的CPU/NPU值。每个接口写入独立状态副本，采集完成后按配置顺序合并，避免并发修改同一字典。

Kubernetes接口的`included_node_names`用于定义本系统可调度的资源节点白名单。配置后，程序分别读取名单中的Node、节点Metrics和已调度Pod，不获取其他节点的这些对象；Node Exporter Pod、Ascend Device Plugin Pod、Node/NPU Exporter、ICMP和TCP探针也只访问名单内节点。其他可见节点不会进入三个正式输出、拓扑或聚合统计，也不会触发Watch刷新。未指定该字段时保持兼容，采集全部可见节点。当前现场模板只纳入`192.0.2.166`和`192.0.2.167`。

NPU Exporter指标按节点内的`id`分组，并使用`pcie_bus_info`和`vdie_id`辅助标识。`ResourceState.nodes[].accelerator.devices`保留每张NPU的利用率、温度、功率、HBM总量/已用量/剩余量/容量利用率/带宽利用率、AI Core当前频率、Vector利用率、健康、网络、ECC/CRC增量和可识别的业务Pod关联。容器指标存在时，`assigned_workloads`进一步保留Container ID、容器级HBM总量/已用量/剩余量及NPU利用率；容器指标消失时清除旧映射，Exporter采集失败时保留上一份有效状态。设备是否可调度仍以Kubernetes分配状态为主，不会因为容器利用率为0而把已分配整卡判为空闲。

通信指标中，HCCS总收发及1～7号端口Gauge按华为官方`GB/s`单位乘以8转换为`Gbps`，采样时长按官方`ms`输出；采集失败值`-1`只保留在原始感知证据中。兼容用`raw`字段暂时保留。HCCS统计、RoCE、MAC、FCS、Pause和PFC累计计数器只输出相邻有效快照的增量及关键每秒速率，并在计数器重置时重新建立基线。设备级通信错误会形成`network_error_delta`和网络健康状态。由于现场尚未确认HCCS端口的对端NPU，当前不会把端口号直接伪装成`ResourceTopology`设备互联边。

`app/process/node_state_calculator.py`负责单次快照计算：

- CPU可用量：`CPU Allocatable - 活动Pod CPU Requests`。
- NPU可用量：`NPU Allocatable - 活动Pod NPU Requests`。
- 内存可用量：优先使用Node Exporter；缺失时使用`Memory Allocatable - Pod Memory Requests`。
- 队列长度：Volcano所有队列的`inqueue + pending`；队列API失败时不写0。
- 预留资源：按节点汇总活动Pod的CPU、内存和NPU Requests。
- 运行任务数：排除配置命名空间及DaemonSet后的Running Pod数量。
- 存储读写带宽：比较相邻两次成功采集中的Node Exporter磁盘累计字节计数器，并按两次快照的实际时间间隔计算；只统计配置匹配的业务物理NVMe设备。首次采集只建立基线，不输出速率。
- 可用性评分：Ready作为门控，NPU/CPU/内存权重为50%/30%/20%；缺少不适用的资源分量时对剩余权重归一化。

`app/process/historical_metric_calculator.py`使用最近10次历史计算：

- 预计等待时间：前10次固定输出0秒，从第11次起使用前10次业务Pod实际调度等待时间的平均值；默认0不写入平均值。
- 资源碎片率：从前10次业务Pod Requests取中位数参考任务，比较聚合资源理论放置数与逐节点实际放置数；前10次保持为空。
- 能效评分：使用`NPU利用率 / NPU功率`与该节点前10次平均值比较，最高100分；前10次保持为空。
- 近期失败率：最近10次快照内按Pod UID去重，使用已结束业务Pod中的`Failed / (Succeeded + Failed)`，按节点计算。

历史默认保存在`runtime/process-history.json`，每个集群只保留最近10个快照，累计采样次数单独保存。该文件是运行产物，已被仓库忽略。ICMP默认向每个节点管理IP探测10次、单次超时1秒，生成堡垒机到节点的延迟和丢包率。

网络累计计数器本身不能替代ICMP丢包。拓扑`latency_ms`来自启用`tcp_latency_enabled`后的节点间TCP连接耗时；它用于描述当前采集口径下的逻辑链路代价，不等同于RoCE数据面时延。没有对应输入时字段保持为空。

拓扑`cost_score`将延迟和带宽归一化为0～100的综合代价，数值越低表示链路越好。默认延迟权重70%、带宽权重30%，5ms及以上按满延迟代价计算，100Gbps及以上按零带宽代价计算：

```text
latency_cost = min(latency_ms / 5, 1)
bandwidth_cost = clamp(1 - bandwidth_gbps / 100, 0, 1)
cost_score = 100 * (latency_cost * 0.7 + bandwidth_cost * 0.3)
```

阈值和权重通过`link_cost_scoring`配置；延迟缺失时`cost_score`保持为空。

复制并按现场环境调整配置：

```bash
cp collection-config.example.json collection-config.json
```

如果Exporter暴露 `node_network_speed_bytes`，在 `default_network_interfaces` 或按节点设置 `network_interfaces` 后可自动计算带宽。Exporter没有公开的静态字段可通过配置补充：

```json
{
  "profile_defaults": {
    "cpu": {
      "cpu_model": "Kunpeng 920 7286Z",
      "cpu_frequency_ghz": 3.1
    },
    "network_capability": {
      "network_bandwidth_gbps": 50,
      "interconnect_type": "Ethernet-LACP"
    }
  },
  "node_profile_overrides": {
    "NODE_NAME": {
      "network_capability": {
        "network_bandwidth_gbps": 100,
        "interconnect_type": "RoCE"
      }
    }
  }
}
```

`profile_defaults` 会应用到所有节点，`node_profile_overrides` 使用 Kubernetes `metadata.name` 覆盖单个节点；不要把只在一个节点确认的硬件值直接配置成全局默认值。

## 运行

`run.py`中的单一`run()`按顺序执行Input、Process和Output。堡垒机上直接运行：

```bash
python run.py \
  --config collection-config.json \
  --output-dir outputs
```

该命令会生成`ResourceProfile`、`ResourceState`和`ResourceTopology`三个JSON文件。如需同时保留输入层原始JSON用于现场排查，可增加：

```bash
  --raw-output outputs/SensedResourceState.json
```

默认历史文件为`runtime/process-history.json`。如需改位置，可增加：

```bash
  --history-file /path/to/process-history.json
```

注意：磁盘速率使用相邻成功快照的累计计数器差值，单次采集不再为该指标额外等待30秒。首次采集建立基线，从下一次成功采集开始才可能产生速率。

接口的 `required` 为 `false` 时，访问失败会写入节点的 `collection_errors`，其他接口继续采集。DMI内存带宽是根据SMBIOS通道数、配置速率和数据位宽计算的理论峰值，不是STREAM实测带宽；控制节点没有Ascend Device Plugin时仍需配置或其他特权采集源。

## REST API

也可以启动后台持续采集服务，立即返回最近一次成功的完整批次：

```bash
uvicorn app.api:app --host 0.0.0.0 --port 8000 --workers 1
```

接口为`GET /api/v1/resources/snapshot/latest`。必须使用单个worker，避免多个进程同时采集和写入历史文件。详细说明见`docs/rest-api.md`。

后台启用无训练的G-BOAS在线自适应感知：Kalman递推估计状态和不确定度，在线贝叶斯创新概率识别突变，结合字段新鲜度、关键性和拓扑`cost_score`计算节点优先级，并动态调整下一轮采集间隔。算法只观察本轮实际刷新的调度关键状态，使用相对噪声抑制正常波动；连续指标需要联合变化才进入1秒突发模式，健康或故障状态变化仍会立即触发。首次及周期性执行快速全量校准，其余轮次只刷新优先级靠前的节点和动态采集域；ICMP与TCP链路探测按独立周期在单航班后台任务中并发执行，结果完成后原子合并并立即唤醒一次快照刷新。网络任务未完成或失败时沿用上一份有效网络数据。Kubernetes Node/Pod Watch事件会在去抖后立即唤醒相关节点的Kubernetes及动态指标采集；下游仍使用普通REST API，不使用WebSocket。算法运行状态保存在`runtime/adaptive-sensing-state.json`，不会改变三个正式JSON的结构。

REST返回中的`refresh_status.collection_plan.network_probe`会给出异步网络批次是否运行、最近开始/完成时间、覆盖节点数和错误信息；冷启动没有历史网络结果时，链路延迟会在首个后台批次完成后的下一份快照中出现。

现场进行5分钟连续测试时，可在`backend`目录执行：

```bash
python3 run_10min_test.py --validate-only
python3 run_10min_test.py
# 精确保存1000条成功快照（5秒间隔，预计至少83分20秒）
python3 run_10min_test.py --samples 1000 --interval 1
```

脚本默认运行300秒并每5秒请求一次REST接口，将完整快照、每次API请求耗时、采集计划、服务日志、算法状态和独立测试输出保存到`test-results`，结束后生成一个`resource-test-*.tar.gz`压缩包。可用`--duration`、`--interval`、`--config`和`--port`覆盖默认值；`--samples`按`(snapshot_id, snapshot_time)`不同的唯一新快照数量停止，并优先于`--duration`。重复API响应仍写入`requests.jsonl`用于耗时分析，但不会重复保存完整快照。测试使用独立的运行目录，不覆盖正式`outputs`和`runtime`。脚本文件名为兼容现有堡垒机命令继续保留`run_10min_test.py`。

压缩包拉回本地后，可在`backend`目录使用纯Python离线分析脚本，不需要在堡垒机安装Grafana、W&B或可视化依赖：

```bash
python analyze_sensing_results.py --input test-results/resource-test-YYYYMMDD-HHMMSS.tar.gz
```

脚本生成`report.html`、`request_metrics.csv`、`snapshot_metrics.csv`、`node_metrics.csv`、`device_metrics.csv`和`analysis_summary.json`。其中HTML首页以每次API请求耗时为主视图，包含逐请求时间、HTTP状态、耗时、快照ID、新旧快照标记、快照年龄以及P50/P95/P99统计，文件完全自包含，可在本地浏览器直接打开。

科研汇报或论文插图可在本地安装可视化依赖后调用独立的 `show` 函数：

```bash
python -m pip install -r requirements-visualization.txt
python show_sensing_results.py \
  --input test-results/resource-test-YYYYMMDD-HHMMSS.tar.gz \
  --show
```

脚本默认将结果写入项目根目录的 `results` 文件夹，同时生成 300 DPI PNG、矢量 PDF 和可复核的 `scientific-metrics.json`。原总览内容拆分为 API 响应耗时、响应耗时经验分布、有效快照更新间隔、数据新鲜度、结构完整性与一致性、节点资源负载六组独立中文图；`sensing-per-die-load` 图按节点绘制16个可调度 NPU Die 的 HBM 占用折线，颜色表示物理卡，实线和虚线表示卡内两个 Die。堡垒机只负责生成原始测试包，无需安装 Matplotlib；建议把压缩包拉回本地后绘图。
