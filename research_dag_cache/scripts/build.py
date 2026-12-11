"""Safe structured entrypoint for locally registered research DAG nodes."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from collections.abc import Mapping
from pathlib import Path
from typing import Any

if __package__ in (None, ""):
    _ROOT = Path(__file__).resolve().parents[2]
    if str(_ROOT) not in sys.path:
        sys.path.insert(0, str(_ROOT))

from common.canonical import canonicalize, stable_json  # noqa: E402
from common.pandaai import PandaAIClient  # noqa: E402
from research_dag_cache.scripts.dag_cache import NodeFunction, ResearchDAGCache  # noqa: E402


LOCAL_NODES: dict[str, tuple[NodeFunction, dict[str, Any]]] = {}
_NODE_DECLARATION_KEYS = {
    "dependencies",
    "version",
    "code_version",
    "retries",
    "metadata",
    "params",
    "config",
    "input_fingerprint",
    "cache",
}
_RUN_KEYS = {
    "nodes",
    "targets",
    "params",
    "node_params",
    "dates",
    "start_date",
    "end_date",
    "run_id",
    "resume",
    "max_retries",
    "retry_backoff",
    "retry_backoff_multiplier",
    "fail_fast",
    "cache_dir",
}


def register_local_node(name: str, func: NodeFunction, **register_kwargs: Any) -> None:
    """Register a trusted Python callable used by structured declarations."""
    if not isinstance(name, str) or not name.strip():
        raise ValueError("local node name must be a non-empty string")
    if not callable(func):
        raise TypeError("local node func must be callable")
    unknown = set(register_kwargs) - _NODE_DECLARATION_KEYS
    if unknown:
        raise ValueError(f"unsupported node registration options: {sorted(unknown)}")
    LOCAL_NODES[name] = (func, dict(register_kwargs))


def _validate_json_value(value: Any, label: str) -> Any:
    try:
        normalized = canonicalize(value)
        stable_json(normalized)
        return normalized
    except (TypeError, ValueError, OverflowError, RecursionError) as exc:
        raise ValueError(f"{label} must be JSON-serializable") from exc


def validate_input(input_data: Mapping[str, Any]) -> dict[str, Any]:
    """Validate a DAG declaration without evaluating code from its data."""
    if not isinstance(input_data, Mapping):
        raise TypeError("input_data must be a mapping")
    unknown = set(input_data) - _RUN_KEYS
    if unknown:
        raise ValueError(f"unsupported input fields: {sorted(str(item) for item in unknown)}")
    declarations = input_data.get("nodes")
    if not isinstance(declarations, Mapping) or not declarations:
        raise ValueError("input_data.nodes must be a non-empty mapping")

    normalized_nodes: dict[str, dict[str, Any]] = {}
    for raw_name, raw_declaration in declarations.items():
        name = str(raw_name)
        if name not in LOCAL_NODES:
            raise ValueError(f"node {name!r} must be registered locally before run")
        if not isinstance(raw_declaration, Mapping):
            raise TypeError(f"nodes[{name!r}] must be a mapping")
        unknown_node_fields = set(raw_declaration) - _NODE_DECLARATION_KEYS
        if unknown_node_fields:
            raise ValueError(
                f"unsupported declaration fields for {name!r}: "
                f"{sorted(str(item) for item in unknown_node_fields)}"
            )
        declaration = dict(raw_declaration)
        if "dependencies" in declaration:
            dependencies = declaration["dependencies"]
            if isinstance(dependencies, (str, bytes)):
                raise TypeError(f"nodes[{name!r}].dependencies must be a sequence")
            declaration["dependencies"] = [str(item) for item in dependencies]
        if "metadata" in declaration:
            declaration["metadata"] = _validate_json_value(declaration["metadata"], f"metadata for {name!r}")
        if "config" in declaration:
            declaration["config"] = _validate_json_value(declaration["config"], f"config for {name!r}")
        if "input_fingerprint" in declaration and callable(declaration["input_fingerprint"]):
            raise TypeError("structured input cannot contain callable input_fingerprint")
        if "input_fingerprint" in declaration:
            declaration["input_fingerprint"] = _validate_json_value(
                declaration["input_fingerprint"], f"input_fingerprint for {name!r}"
            )
        normalized_nodes[name] = declaration

    normalized: dict[str, Any] = dict(input_data)
    normalized["nodes"] = normalized_nodes
    if "params" in normalized:
        normalized["params"] = dict(_validate_json_value(normalized["params"], "params"))
    if "node_params" in normalized:
        normalized["node_params"] = dict(_validate_json_value(normalized["node_params"], "node_params"))
    if "targets" in normalized:
        targets = normalized["targets"]
        if isinstance(targets, (str, bytes)):
            raise TypeError("targets must be a sequence")
        normalized["targets"] = [str(item) for item in targets]
    if "dates" in normalized:
        dates = normalized["dates"]
        if isinstance(dates, (str, bytes)):
            raise TypeError("dates must be a sequence")
        normalized["dates"] = list(dates)
    if ("start_date" in normalized) != ("end_date" in normalized):
        raise ValueError("start_date and end_date must be provided together")
    return normalized


def run(input_data: Mapping[str, Any], config: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Build and run a DAG from declarations and trusted local callables.

    ``config`` is Python-side runtime configuration. It may provide
    ``cache_dir``, ``pandaai`` or an existing ``engine``; it cannot provide
    node code or override the structured ``nodes`` declaration.
    """
    payload = validate_input(input_data)
    if config is not None and not isinstance(config, Mapping):
        raise TypeError("config must be a mapping")
    runtime = dict(config or {})
    if "nodes" in runtime:
        raise ValueError("config cannot provide nodes")
    allowed_runtime = _RUN_KEYS - {"nodes"}
    unknown_runtime = set(runtime) - (allowed_runtime | {"engine", "pandaai"})
    if unknown_runtime:
        raise ValueError(f"unsupported runtime config fields: {sorted(str(item) for item in unknown_runtime)}")

    engine = runtime.get("engine")
    if engine is None:
        cache_dir = runtime.get("cache_dir", payload.get("cache_dir", ".research_dag_cache"))
        pandaai = runtime.get("pandaai", PandaAIClient(simulated=True))
        engine = ResearchDAGCache(cache_dir, pandaai=pandaai)
    if not isinstance(engine, ResearchDAGCache):
        raise TypeError("config.engine must be a ResearchDAGCache")

    for name, declaration in payload["nodes"].items():
        func, registered_options = LOCAL_NODES[name]
        options = dict(registered_options)
        options.update(declaration)
        engine.register_node(name, func, **options)

    execution = {
        key: payload[key]
        for key in _RUN_KEYS
        if key not in {"nodes", "cache_dir"} and key in payload
    }
    for key, value in runtime.items():
        if key in allowed_runtime and key != "cache_dir":
            execution[key] = value
    return engine.run_pipeline(**execution)


def _register_demo_nodes() -> None:
    def demo_source():
        return {"value": 2}

    def demo_report(inputs, context):
        return {"value": inputs["demo_source"]["value"] + 1, "mode": context["config"].get("mode", "offline")}

    register_local_node("demo_source", demo_source, params=[])
    register_local_node("demo_report", demo_report, dependencies=["demo_source"], config={"mode": "offline"})


def _demo() -> dict[str, Any]:
    _register_demo_nodes()
    with tempfile.TemporaryDirectory(prefix="research-dag-build-") as directory:
        return run(
            {
                "nodes": {
                    "demo_source": {},
                    "demo_report": {},
                },
                "targets": ["demo_report"],
                "run_id": "build-demo",
                "resume": False,
            },
            {"cache_dir": Path(directory)},
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run a structured local-node DAG")
    parser.add_argument("--input", type=Path, help="JSON declaration file; node names must be locally registered")
    args = parser.parse_args(argv)
    if args.input is None:
        result = _demo()
    else:
        _register_demo_nodes()
        with args.input.open("r", encoding="utf-8") as handle:
            result = run(json.load(handle))
    print(json.dumps({"run_id": result["run_id"], "status": result["status"], "summary": result["report"]["summary"]}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
