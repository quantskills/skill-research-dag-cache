---
name: research-dag-cache
description: 为量化研究节点提供依赖图、稳定缓存键、日期增量、重试、断点恢复和可审计运行报告。
---
# Research DAG Cache

`scripts/dag_cache.py` 提供一个纯 Python 的研究 DAG 执行器。节点只负责计算，缓存层负责依赖顺序、任务键、落盘和运行报告。

## Entrypoint

```python
from research_dag_cache.scripts.dag_cache import ResearchDAGCache

engine = ResearchDAGCache(".research_dag_cache")  # 默认只使用 simulated PandaAI client
engine.register_node("prices", load_prices, params=[])
engine.register_node("signals", build_signals, dependencies=["prices"], params=["window"])
engine.register_node("report", build_report, dependencies=["signals"], params=["format"], config={"schema": 2})
result = engine.run_pipeline(
    targets=["report"],
    start_date="2026-09-01",
    end_date="2026-09-05",
    params={"window": 20, "format": "json", "unrelated": True},
    node_params={"report": {"format": "json"}},
)
```

一个 PandaAI 数据节点可以直接调用已验证的 `panda_data` SDK：

```python
from common.pandaai import make_pandaai_data_node

def trade_cal_request(inputs, context):
    day = context["date"].replace("-", "")
    return {"start_date": day, "end_date": day, "exchange": "SH"}

engine.register_node(
    "trade_cal",
    make_pandaai_data_node("get_trade_cal", request_builder=trade_cal_request),
)
```

节点函数推荐签名为 `func(inputs, context)`。`inputs` 只包含声明的直接依赖，且每次调用/retry 都是 JSON 依赖结果的深拷贝；`context["params"]` 是按 `register_node(params=...)` 筛选并合并 `run_pipeline(node_params=...)` 后的副本，`context["config"]` 是节点配置副本。`context["pandaai"]` 保持客户端引用。也兼容无参函数和单参数函数。

## Guarantees

- 注册和运行时进行拓扑排序、缺失依赖检查和循环检测；环注册失败会回滚替换前的节点。
- 缓存键包含节点 source fingerprint、选中的参数/config/input fingerprint、日期和上游结果 fingerprint；参数或代码变化只影响使用它们的节点。
- 缓存读回会重新计算 `result_fingerprint`，不匹配的记录按 miss 处理；首次和缓存返回值都使用同一 JSON-safe 类型。
- 日期范围按日展开，可用 `dates=[...]` 传入稀疏增量日期。
- 每个任务原子写入 JSON 缓存，运行过程写入 JSONL 事件和 JSON report；报告包含 input/config/code/output fingerprint、duration、output/cache path、失败历史和增量任务。
- `retries` 或 `max_retries` 控制重试；同一 `run_id` 可在失败后恢复，已完成节点从缓存继续。
- `fail_fast=False` 会把失败节点的所有依赖下游标记为 `blocked`，独立分支继续执行；`cache=False` 节点每次运行，适合健康监控等副作用节点。
- `invalidate` 可按节点、日期、参数清理，并默认清理下游节点；run/invalidate 使用 cache root writer lock。
- `engine.export_graph_json(path)` 和 `engine.export_graph_mermaid(path)` 导出当前可信注册图；`engine.to_mermaid()` 返回 Mermaid 文本。
- live 模式优先使用已验证的 `panda_data==0.0.12` SDK，调用 `panda_data.init_token(username=..., password=...)`；只有设置了 `PANDA_DATA_BASE_URL` 时才把 `base_url` 传入。
- 没有 `PANDA_DATA_USERNAME`/`PANDA_DATA_PASSWORD`，或 SDK 不可用时使用确定性的模拟客户端；模拟模式不发网络请求。
- SDK 的任意 `get_xxx` 方法都可通过 `context["pandaai"].get_xxx(...)` 或 `client.call("get_xxx", ...)` 透传；`make_pandaai_data_node` 会把 DataFrame 等返回值转成可缓存 JSON。

## Boundary

本 Skill 不在代码、配置文件、缓存和日志中接受或保存凭证参数。`PANDA_DATA_USERNAME` 和 `PANDA_DATA_PASSWORD` 必须由项目外部的 env 文件/secret manager 注入进程；代码只读取进程环境，不打开或复制 env 文件，也不打印密钥。节点如需调用 PandaAI，只能使用 `context["pandaai"]`。已提供小范围真实 smoke：

```powershell
$python = "C:\Users\徐文昆\Documents\kimi\workspace\skill-fund-holding-xray\.venv\Scripts\python.exe"
& $python research_dag_cache\scripts\smoke_pandaai.py --method get_trade_cal --start-date 20260105 --end-date 20260106
```

运行前先用外部机制注入环境变量。smoke 只输出安全元数据和结果形状，不保存或输出凭证/返回行；默认最多查询 8 个日历日，`get_stock_daily` 只允许一个 `--symbol`。

live 依赖固定在根目录 `requirements.txt`。普通离线调用不会初始化 SDK；生产 live 调用必须显式构造客户端并把它传入：

```python
from common.pandaai import PandaAIClient

live_client = PandaAIClient.from_env(simulate_if_missing=False)
engine = ResearchDAGCache(".research_dag_cache", pandaai=live_client)
```

不要把凭证写入节点参数、config、缓存或报告；由外部 secret/env 机制注入进程环境。

## Structured build and checks

`scripts/build.py` 提供标准 `run(input_data, config=None)` 和 `validate_input`。结构化声明只包含节点名、依赖和 JSON-safe 选项；每个节点名必须先通过 `register_local_node(name, trusted_callable)` 注册。本入口不会从 JSON 读取、eval 或 import callable。

无参数离线 demo：

```powershell
python research_dag_cache\scripts\build.py
```

直接回归入口和标准收集命令：

```powershell
python research_dag_cache\scripts\test.py
python -m pytest -q research_dag_cache\scripts
```

生产调用先完成小范围只读 live smoke，再把同一显式 live client 传给 DAG；`smoke_pandaai.py` 是独立验证脚本，不由普通 offline build 自动调用。

详细 API 见 `references/api_guide.md`，可运行示例见 `demo/run_demo.py`。
