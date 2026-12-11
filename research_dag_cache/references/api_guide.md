# Research DAG Cache API Guide

## `register_node`

```python
engine.register_node(
    name,
    func,
    dependencies=(),
    version="1",
    code_version=None,
    retries=0,
    metadata=None,
    params=None,
    config=None,
    input_fingerprint=None,
    cache=True,
)
```

`name` must be unique and non-empty. Re-registering a name replaces its node
definition; a failed cycle check restores the previous definition. Missing
dependencies are reported by `topological_order` or `run_pipeline`, and cycles
raise `CycleError`.

`params` is an optional whitelist of run parameters visible to this node. With
the default `None`, the node sees the merged global `params` and its
`node_params[name]`; an empty list means it sees no run parameters. `config` is
static, node-local configuration. `input_fingerprint` may be JSON-safe data or
a trusted callable that returns JSON-safe data for the current direct inputs.
Set `cache=False` for side-effect nodes: they execute on every run and are
never loaded from or written to the cache.

## Node function

Supported call shapes are `func(inputs, context)`, `func(context)`, and
`func()`. The recommended shape is:

```python
def node(inputs, context):
    date_value = context["date"]
    scale = context["params"].get("scale", 1)
    return {"date": date_value, "value": scale}
```

`inputs` contains only the node's explicitly declared direct dependencies. The
dependency values, selected params, and node config are deep-copied for each
invocation and retry, so an in-place cleaner cannot mutate a sibling's input.
`context["pandaai"]` remains the shared client object. `context` itself is not
cached; only the normalized JSON-safe return value and safe task metadata are
persisted.

## `run_pipeline`

```python
engine.run_pipeline(
    targets=None,
    params=None,
    node_params=None,
    dates=None,
    start_date=None,
    end_date=None,
    run_id=None,
    resume=True,
    max_retries=None,
    retry_backoff=0.0,
    retry_backoff_multiplier=2.0,
    fail_fast=True,
)
```

`node_params` maps node names to parameter mappings. Dates are inclusive; when
no date is supplied, one global task with `date=None` is run. `targets` selects
the requested nodes and their ancestors; omitted targets run all registered
nodes. `dates` cannot be combined with `start_date`/`end_date`.

With `fail_fast=False`, a failed node and every dependent descendant are
recorded as `failed`/`blocked`, while independent branches continue. The
pipeline returns status `completed_with_errors` and does not raise for those
node failures. With `fail_fast=True`, exhausting retries raises
`NodeExecutionError` after the failure report is written. `KeyboardInterrupt`
is recorded as `interrupted`, including task duration and attempt history.
Durations cover cached, blocked, successful, failed, and interrupted tasks.

The normalized return value is JSON-safe. Therefore a first execution and a
cache hit expose the same result type. Every cache read rechecks the stored
result hash and result type; malformed or tampered records are cache misses.

Resume requires the same dates, target plan, graph plan, `params`, and
`node_params`. Existing failure records and task attempt history are retained.
Fresh runs report new date partitions, and runs can be locally invalidated by
node, date, and parameter fingerprint.

## Cache keys and invalidation

The task key is a stable SHA-256 over the schema, node name, date, selected
params, node source/signature fingerprint, node config fingerprint, declared
input fingerprint, direct upstream cache keys, and direct upstream result
fingerprints. Source snapshots include callable code, constants, defaults,
and JSON-safe closure configuration. Use `code_version` for an opaque callable
whose configuration cannot be inspected, or provide `input_fingerprint` (or a
callable `__cache_identity__`) explicitly.

Do not put mutable counters, random values, or current time into an inspected
closure. Put intentional runtime variation in `params`, `node_params`, or an
explicit input fingerprint. A callable `func.__cache_identity__` is included in
the node signature when present. PandaAI data nodes additionally include the
client's non-secret `cache_identity()` result, isolating live/mock mode, data
source, endpoint namespace, and SDK/builder versions without persisting
credentials.

```python
engine.invalidate(
    node="prices",
    dates=["2026-09-03"],
    params={"universe": "CSI_ALL"},
    include_downstream=True,
)
engine.inspect_run("run-id")
```

Invalidation is serialized with runs under `<cache_dir>/.writer.lock` and
writes `<cache_dir>/invalidations.jsonl`. Run reports are stored at
`<cache_dir>/runs/<run_id>.json` with event logs at
`<cache_dir>/runs/<run_id>.jsonl`; cache records are stored at
`<cache_dir>/cache/<sha256>.json`.

## Graph export

```python
engine.graph_definition(targets=["report"])
engine.export_graph("graph.json", format="json", targets=["report"])
engine.export_graph("graph.mmd", format="mermaid", targets=["report"])
```

`graph_definition` returns JSON-safe nodes, signatures, and edges. The
Mermaid export is a `graph TD` dependency diagram. Both use the same resolved
target graph plan used by a run.

## Safe structured build entrypoint

`research_dag_cache/scripts/build.py` exposes:

```python
from research_dag_cache.scripts.build import run, validate_input

validate_input(input_data)
result = run(input_data, config={"cache_dir": "./cache"})
```

The declaration is data only. Node names must already be registered through
`register_local_node(name, trusted_callable, ...)`; the builder never `eval`s
or imports code named by input JSON. A no-argument invocation runs the
offline, simulated two-node demo. `scripts/test.py` is the direct offline
test entrypoint.

## PandaAI boundary

`ResearchDAGCache` and the demo default to `PandaAIClient(simulated=True)` so
ordinary offline DAGs do not initialize or log in to a real SDK. Live callers
must explicitly construct `PandaAIClient.from_env(simulate_if_missing=False)`.
That call reads process environment variables only:

```text
PANDA_DATA_USERNAME
PANDA_DATA_PASSWORD
PANDA_DATA_BASE_URL (optional)
PANDA_DATA_TIMEOUT_SECONDS (optional, default 30; finite value in (0, 300])
```

With credentials, the client lazily imports the verified
`panda_data==0.0.12` SDK and calls:

```python
panda_data.init_token(username=username, password=password)
# Only when PANDA_DATA_BASE_URL is set:
panda_data.init_token(username=username, password=password, base_url=base_url)
```

Missing credentials or SDK support raise when `simulate_if_missing=False`;
real token initialization failures do not silently downgrade. Usernames,
passwords, tokens, and other secrets are not written to cache files, reports,
logs, or object reprs.

The wrapper reuses one session per account in a dedicated process. It suppresses
SDK auth-file persistence only during controlled calls and never edits installed
SDK files or existing credential files. Do not mix concurrent raw SDK calls into
that process. Node cache identities distinguish live/simulated sources, account,
endpoint, SDK version and declared request arguments. Same-date data corrections
still require an updated input revision or an explicit `invalidate()`.

### SDK passthrough

SDK module-level `get_xxx` methods pass through the client and return the SDK
object unchanged:

```python
client = PandaAIClient.from_env(simulate_if_missing=False)
frame = client.get_trade_cal(start_date="20260105", end_date="20260106")
frame = client.call("get_stock_daily", symbol="000001.SZ", start_date="20260105", end_date="20260106")
```

To put a data request in the DAG, use `make_pandaai_data_node`. It converts a
DataFrame to records and preserves `method`, `date`, `mode`, and `data` fields:

```python
from common.pandaai import make_pandaai_data_node

def request_for_date(inputs, context):
    day = context["date"].replace("-", "")
    return {"start_date": day, "end_date": day, "exchange": "SH"}

engine.register_node(
    "trade_cal",
    make_pandaai_data_node("get_trade_cal", request_builder=request_for_date),
    code_version="trade-cal-node-v1",
)
```

`PandaAIClient.data_node(...)` is the bound-adapter shortcut.
`to_jsonable(value)` can independently convert SDK results to JSON-safe data.

生产监控应由独立 runner 轮询生产结果和 manifest，不应只作为 DAG 成功后的依赖下游。DAG 上游失败会使下游变为 `blocked`；`cache=False` 只防止缓存，不能保证节点一定执行。原始 PandaAI 行情不能映射成 fake Alpha 结果；真实 Alpha 验证必须由负责人提供已上线结果和对应基线。

The limited real smoke is intentionally separate from offline tests and may
be run only with the external environment already configured:

```powershell
$python = "C:\Users\徐文昆\Documents\kimi\workspace\skill-fund-holding-xray\.venv\Scripts\python.exe"
& $python research_dag_cache\scripts\smoke_pandaai.py --method get_trade_cal --start-date 20260105 --end-date 20260106
```

That script does not save or print credentials or returned rows; it prints
safe client metadata, request summary, and result shape only.
