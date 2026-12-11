"""Dependency-aware research DAG cache with retries and resumable run reports."""

from __future__ import annotations

import copy
import functools
import inspect
import json
import sys
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from collections.abc import Sequence
from pathlib import Path
from types import CodeType
from typing import Any, Callable, Mapping

if __package__ in (None, ""):
    _ROOT = Path(__file__).resolve().parents[2]
    if str(_ROOT) not in sys.path:
        sys.path.insert(0, str(_ROOT))

from common.canonical import (
    append_jsonl,
    atomic_write_json,
    atomic_write_text,
    canonicalize,
    read_json,
    stable_hash,
    stable_json,
)
from common.locking import exclusive_lock
from common.pandaai import PandaAIClient
from common.timeutils import iso_utc, normalize_dates


NodeFunction = Callable[..., Any]


def _type_name(value: Any) -> str:
    value_type = type(value)
    return f"{value_type.__module__}.{value_type.__qualname__}"


def _canonical_value(value: Any, label: str) -> Any:
    try:
        normalized = canonicalize(value)
        stable_json(normalized)
        return normalized
    except (TypeError, ValueError, OverflowError, RecursionError) as exc:
        raise ValueError(f"{label} must be JSON-serializable") from exc


def _snapshot_value(value: Any) -> tuple[Any, bool]:
    try:
        normalized = canonicalize(value)
        stable_json(normalized)
        return normalized, False
    except (TypeError, ValueError, OverflowError, RecursionError):
        return {"opaque_type": _type_name(value)}, True


def _code_payload(code: CodeType | None) -> tuple[dict[str, Any] | None, bool]:
    if code is None:
        return None, True
    opaque = False

    def encode_constant(value: Any) -> Any:
        nonlocal opaque
        if isinstance(value, CodeType):
            nested, nested_opaque = _code_payload(value)
            opaque = opaque or nested_opaque
            return {"code": nested}
        normalized, value_opaque = _snapshot_value(value)
        opaque = opaque or value_opaque
        return normalized if not value_opaque else {"opaque_constant": _type_name(value)}

    return (
        {
            "argcount": code.co_argcount,
            "posonlyargcount": getattr(code, "co_posonlyargcount", 0),
            "kwonlyargcount": code.co_kwonlyargcount,
            "nlocals": code.co_nlocals,
            "stacksize": code.co_stacksize,
            "flags": code.co_flags,
            "bytecode": code.co_code.hex(),
            "consts": [encode_constant(value) for value in code.co_consts],
            "names": list(code.co_names),
            "varnames": list(code.co_varnames),
            "freevars": list(code.co_freevars),
            "cellvars": list(code.co_cellvars),
        },
        opaque,
    )


def _callable_payload(function: Any) -> tuple[dict[str, Any], bool]:
    """Snapshot callable code and closure configuration once at registration."""
    target = function
    code = getattr(target, "__code__", None)
    if code is None and not isinstance(target, functools.partial):
        call_method = getattr(type(target), "__call__", None)
        code = getattr(call_method, "__code__", None)
        if code is not None:
            target = call_method

    opaque = code is None
    try:
        source = inspect.getsource(function)
    except (OSError, TypeError, IndentationError):
        source = None

    code_payload, code_opaque = _code_payload(code)
    opaque = opaque or code_opaque
    defaults, defaults_opaque = _snapshot_value(getattr(target, "__defaults__", None))
    kwdefaults, kwdefaults_opaque = _snapshot_value(getattr(target, "__kwdefaults__", None))
    opaque = opaque or defaults_opaque or kwdefaults_opaque

    closure_payload: list[Any] = []
    closure = getattr(target, "__closure__", None)
    if closure:
        for cell in closure:
            try:
                cell_value = cell.cell_contents
            except ValueError:
                closure_payload.append({"opaque_cell": True})
                opaque = True
                continue
            snapshot, cell_opaque = _snapshot_value(cell_value)
            closure_payload.append(snapshot if not cell_opaque else {"opaque_cell": _type_name(cell_value)})
            opaque = opaque or cell_opaque

    object_state = None
    if not isinstance(function, (type, functools.partial)) and hasattr(function, "__dict__"):
        object_state, state_opaque = _snapshot_value(vars(function))
        opaque = opaque or state_opaque

    return (
        {
            "module": getattr(function, "__module__", type(function).__module__),
            "qualname": getattr(function, "__qualname__", type(function).__qualname__),
            "source": source,
            "code": code_payload,
            "defaults": defaults,
            "kwdefaults": kwdefaults,
            "closure": closure_payload,
            "object_state": object_state,
        },
        opaque,
    )


def _callable_source_fingerprint(function: Any, *, allow_opaque: bool = False) -> str:
    payload, opaque = _callable_payload(function)
    if opaque and not allow_opaque:
        raise ValueError("opaque callable configuration requires explicit code_version or input_fingerprint")
    return stable_hash(payload)


def _resolve_cache_identity(function: Any) -> Any:
    identity = getattr(function, "__cache_identity__", None)
    if callable(identity):
        identity = identity()
    if identity is None:
        return None
    return _canonical_value(identity, "__cache_identity__")


def _identity_fingerprint(identity: Any) -> str | None:
    return None if identity is None else stable_hash(identity)


class DAGError(RuntimeError):
    """Base class for graph and pipeline errors."""


class CycleError(DAGError):
    """Raised when registered dependencies contain a cycle."""


class MissingDependencyError(DAGError):
    """Raised when a node refers to a node that has not been registered."""


class NodeExecutionError(DAGError):
    """Raised after a node exhausts its retry budget."""

    def __init__(self, node_name: str, date_value: str | None, message: str) -> None:
        self.node_name = node_name
        self.date_value = date_value
        self.message = message
        suffix = f" for {date_value}" if date_value else ""
        super().__init__(f"node {node_name!r}{suffix} failed: {message}")


@dataclass
class NodeSpec:
    name: str
    func: NodeFunction
    dependencies: tuple[str, ...] = ()
    version: str = "1"
    code_version: str | None = None
    retries: int = 0
    metadata: dict[str, Any] = field(default_factory=dict)
    params: tuple[str, ...] | None = None
    config: dict[str, Any] = field(default_factory=dict)
    input_fingerprint: Any = None
    cache: bool = True
    _source_fingerprint: str = field(init=False, repr=False)
    _config_fingerprint: str = field(init=False, repr=False)
    _metadata_fingerprint: str = field(init=False, repr=False)
    _input_fingerprint_descriptor: dict[str, Any] = field(init=False, repr=False)

    def __post_init__(self) -> None:
        self.config = dict(_canonical_value(self.config, "config"))
        self.metadata = dict(_canonical_value(self.metadata, "metadata"))
        self._config_fingerprint = stable_hash(self.config)
        self._metadata_fingerprint = stable_hash(self.metadata)
        if self.input_fingerprint is None:
            self._input_fingerprint_descriptor = {"kind": "none", "fingerprint": None}
        elif callable(self.input_fingerprint):
            self._input_fingerprint_descriptor = {
                "kind": "callable",
                "fingerprint": _callable_source_fingerprint(self.input_fingerprint, allow_opaque=True),
            }
        else:
            normalized = _canonical_value(self.input_fingerprint, "input_fingerprint")
            self._input_fingerprint_descriptor = {"kind": "value", "fingerprint": stable_hash(normalized)}
        if self.code_version is not None:
            self._source_fingerprint = f"explicit:{self.code_version}"
        else:
            payload, opaque = _callable_payload(self.func)
            has_explicit_identity = getattr(self.func, "__cache_identity__", None) is not None
            if opaque and self.input_fingerprint is None and not has_explicit_identity:
                raise ValueError(
                    f"node {self.name!r} uses an opaque callable; provide code_version, input_fingerprint, or __cache_identity__"
                )
            self._source_fingerprint = stable_hash(payload)

    @property
    def source_fingerprint(self) -> str:
        return self._source_fingerprint

    @property
    def config_fingerprint(self) -> str:
        return self._config_fingerprint

    def code_fingerprint(self) -> str:
        """Backward-compatible name for the frozen node source fingerprint."""
        return self._source_fingerprint

    def signature(self) -> dict[str, Any]:
        function_identity = _resolve_cache_identity(self.func)
        return {
            "name": self.name,
            "version": self.version,
            "source_fingerprint": self.source_fingerprint,
            "code_fingerprint": self.source_fingerprint,
            "function_identity_fingerprint": _identity_fingerprint(function_identity),
            "dependencies": list(self.dependencies),
            "params": None if self.params is None else list(self.params),
            "config_fingerprint": self.config_fingerprint,
            "metadata_fingerprint": self._metadata_fingerprint,
            "input_fingerprint_descriptor": self._input_fingerprint_descriptor,
            "cache": self.cache,
        }


class CacheStore:
    """Atomic JSON cache storage with read-time result integrity validation."""

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.cache_dir = self.root / "cache"
        self.runs_dir = self.root / "runs"
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.runs_dir.mkdir(parents=True, exist_ok=True)

    def path_for(self, key: str) -> Path:
        return self.cache_dir / f"{key}.json"

    def load(self, key: str) -> dict[str, Any] | None:
        path = self.path_for(key)
        if not path.exists():
            return None
        try:
            record = read_json(path)
            if not isinstance(record, dict) or record.get("key") != key or "result" not in record:
                return None
            result_fingerprint = record.get("result_fingerprint")
            if not isinstance(result_fingerprint, str):
                return None
            if stable_hash(record["result"]) != result_fingerprint:
                return None
            result_type = record.get("result_type")
            if result_type is not None and result_type != _type_name(record["result"]):
                return None
        except (OSError, ValueError, TypeError, OverflowError, RecursionError, json.JSONDecodeError):
            return None
        return record

    def save(self, key: str, record: Mapping[str, Any]) -> Path:
        return atomic_write_json(self.path_for(key), {**dict(record), "key": key})

    def delete(self, key: str) -> None:
        path = self.path_for(key)
        if path.exists():
            path.unlink()


class ResearchDAGCache:
    """Register research nodes and execute them with deterministic caching."""

    def __init__(self, cache_dir: str | Path = ".research_dag_cache", pandaai: PandaAIClient | None = None) -> None:
        self.store = CacheStore(cache_dir)
        self.nodes: dict[str, NodeSpec] = {}
        # Offline by default. Live access is an explicit PandaAIClient.from_env call.
        self.pandaai = pandaai if pandaai is not None else PandaAIClient(simulated=True)

    @staticmethod
    def _normalize_param_names(params: Sequence[str] | str | None) -> tuple[str, ...] | None:
        if params is None:
            return None
        if isinstance(params, str):
            params = (params,)
        if isinstance(params, (bytes, bytearray)):
            raise TypeError("params must be a sequence of parameter names")
        names = tuple(str(item) for item in params)
        if any(not name for name in names):
            raise ValueError("params names must be non-empty")
        if len(set(names)) != len(names):
            raise ValueError("params must not contain duplicate names")
        return names

    def register_node(
        self,
        name: str,
        func: NodeFunction,
        *,
        dependencies: list[str] | tuple[str, ...] = (),
        version: str = "1",
        code_version: str | None = None,
        retries: int = 0,
        metadata: Mapping[str, Any] | None = None,
        params: Sequence[str] | str | None = None,
        config: Mapping[str, Any] | None = None,
        input_fingerprint: Any = None,
        cache: bool = True,
    ) -> NodeSpec:
        if not isinstance(name, str) or not name.strip():
            raise ValueError("node name must be a non-empty string")
        if not callable(func):
            raise TypeError("node func must be callable")
        if isinstance(dependencies, (str, bytes)):
            raise TypeError("dependencies must be a sequence of node names")
        normalized_dependencies = tuple(str(item) for item in dependencies)
        if name in normalized_dependencies:
            raise CycleError(f"node {name!r} cannot depend on itself")
        if len(set(normalized_dependencies)) != len(normalized_dependencies):
            raise ValueError("dependencies must not contain duplicates")
        if int(retries) < 0:
            raise ValueError("retries must be non-negative")
        if config is not None and not isinstance(config, Mapping):
            raise TypeError("config must be a mapping")
        if metadata is not None and not isinstance(metadata, Mapping):
            raise TypeError("metadata must be a mapping")
        spec = NodeSpec(
            name=name,
            func=func,
            dependencies=normalized_dependencies,
            version=str(version),
            code_version=None if code_version is None else str(code_version),
            retries=int(retries),
            metadata=dict(metadata or {}),
            params=self._normalize_param_names(params),
            config=dict(config or {}),
            input_fingerprint=input_fingerprint,
            cache=bool(cache),
        )
        previous = self.nodes.get(name)
        self.nodes[name] = spec
        try:
            self._validate_cycles_only()
        except Exception:
            if previous is None:
                self.nodes.pop(name, None)
            else:
                self.nodes[name] = previous
            raise
        return spec

    def _validate_cycles_only(self) -> None:
        temporary: set[str] = set()
        permanent: set[str] = set()

        def visit(name: str, trail: list[str]) -> None:
            if name not in self.nodes:
                return
            if name in temporary:
                cycle_start = trail.index(name) if name in trail else 0
                raise CycleError("dependency cycle: " + " -> ".join(trail[cycle_start:] + [name]))
            if name in permanent:
                return
            temporary.add(name)
            for dependency in self.nodes[name].dependencies:
                visit(dependency, trail + [name])
            temporary.remove(name)
            permanent.add(name)

        for name in sorted(self.nodes):
            visit(name, [])

    def topological_order(self, targets: list[str] | tuple[str, ...] | None = None) -> list[str]:
        if isinstance(targets, (str, bytes)):
            raise TypeError("targets must be a sequence of node names")
        selected = sorted(self.nodes) if targets is None else sorted(dict.fromkeys(str(item) for item in targets))
        temporary: set[str] = set()
        permanent: set[str] = set()
        order: list[str] = []

        def visit(name: str, trail: list[str]) -> None:
            if name not in self.nodes:
                parent = trail[-1] if trail else "<root>"
                raise MissingDependencyError(f"{parent!r} depends on unregistered node {name!r}")
            if name in temporary:
                cycle_start = trail.index(name) if name in trail else 0
                raise CycleError("dependency cycle: " + " -> ".join(trail[cycle_start:] + [name]))
            if name in permanent:
                return
            temporary.add(name)
            for dependency in self.nodes[name].dependencies:
                visit(dependency, trail + [name])
            temporary.remove(name)
            permanent.add(name)
            order.append(name)

        for name in selected:
            visit(name, [])
        return order

    def _descendants(self, name: str) -> set[str]:
        descendants = {name}
        changed = True
        while changed:
            changed = False
            for node_name, spec in self.nodes.items():
                if node_name not in descendants and any(dep in descendants for dep in spec.dependencies):
                    descendants.add(node_name)
                    changed = True
        return descendants

    def _run_paths(self, run_id: str) -> tuple[Path, Path]:
        if Path(run_id).name != run_id or run_id in {"", ".", ".."}:
            raise ValueError("run_id must be a simple file-safe identifier")
        return self.store.runs_dir / f"{run_id}.json", self.store.runs_dir / f"{run_id}.jsonl"

    def _pandaai_identity_fingerprint(self, spec: NodeSpec) -> str | None:
        if not bool(getattr(spec.func, "__pandaai_data_node__", False)):
            return None
        identity_getter = getattr(self.pandaai, "cache_identity", None)
        if callable(identity_getter):
            identity = identity_getter()
        else:
            public_getter = getattr(self.pandaai, "public_dict", None)
            public = public_getter() if callable(public_getter) else {}
            if not isinstance(public, Mapping):
                public = {}
            allowed = ("mode", "sdk", "sdk_version", "base_url", "simulation_reason", "timeout")
            identity = {key: public.get(key) for key in allowed if key in public}
        return _identity_fingerprint(_canonical_value(identity, "pandaai cache identity"))

    def _node_signature(self, spec: NodeSpec) -> dict[str, Any]:
        signature = spec.signature()
        signature["pandaai_identity_fingerprint"] = self._pandaai_identity_fingerprint(spec)
        return signature

    def _graph_plan(self, order: Sequence[str]) -> list[dict[str, Any]]:
        return [self._node_signature(self.nodes[name]) for name in order]

    def graph_definition(
        self,
        targets: list[str] | tuple[str, ...] | None = None,
    ) -> dict[str, Any]:
        selected_targets = sorted(self.nodes) if targets is None else sorted(dict.fromkeys(str(item) for item in targets))
        order = self.topological_order(selected_targets)
        nodes = []
        for name in order:
            spec = self.nodes[name]
            node = self._node_signature(spec)
            node["metadata"] = spec.metadata
            nodes.append(node)
        return {
            "schema_version": "2.0",
            "targets": selected_targets,
            "nodes": nodes,
            "edges": [
                {"from": dependency, "to": name}
                for name in order
                for dependency in self.nodes[name].dependencies
                if dependency in order
            ],
        }

    def to_mermaid(self, targets: list[str] | tuple[str, ...] | None = None) -> str:
        definition = self.graph_definition(targets)
        node_ids = {node["name"]: f"n{index}" for index, node in enumerate(definition["nodes"])}
        lines = ["graph TD"]
        for node in definition["nodes"]:
            label = str(node["name"]).replace("\\", "\\\\").replace('"', "&quot;")
            lines.append(f'    {node_ids[node["name"]]}["{label}"]')
        for edge in definition["edges"]:
            lines.append(f'    {node_ids[edge["from"]]} --> {node_ids[edge["to"]]}')
        return "\n".join(lines) + "\n"

    def export_graph(
        self,
        path: str | Path,
        *,
        format: str | None = None,
        targets: list[str] | tuple[str, ...] | None = None,
    ) -> Path:
        destination = Path(path)
        selected_format = (format or destination.suffix.lstrip(".") or "json").lower()
        if selected_format == "json":
            return atomic_write_json(destination, self.graph_definition(targets))
        if selected_format in {"mmd", "mermaid"}:
            return atomic_write_text(destination, self.to_mermaid(targets))
        raise ValueError("graph format must be json or mermaid")

    def export_graph_json(self, path: str | Path, targets: list[str] | tuple[str, ...] | None = None) -> Path:
        return self.export_graph(path, format="json", targets=targets)

    def export_graph_mermaid(self, path: str | Path, targets: list[str] | tuple[str, ...] | None = None) -> Path:
        return self.export_graph(path, format="mermaid", targets=targets)

    def _task_key(
        self,
        spec: NodeSpec,
        *,
        date_value: str | None,
        params: Mapping[str, Any],
        dependency_keys: Mapping[str, str | None],
        dependency_result_fingerprints: Mapping[str, str | None] | None = None,
        input_fingerprint: Any = None,
        pandaai_identity_fingerprint: str | None = None,
    ) -> str:
        upstream_results = dict(sorted((dependency_result_fingerprints or {}).items()))
        upstream_keys = dict(sorted(dependency_keys.items()))
        signature = self._node_signature(spec)
        if pandaai_identity_fingerprint is not None:
            signature["pandaai_identity_fingerprint"] = pandaai_identity_fingerprint
        return stable_hash(
            {
                "schema_version": "2.0",
                "node_name": spec.name,
                "node_source_fingerprint": spec.source_fingerprint,
                "node_signature": signature,
                "date": date_value,
                "params": params,
                "config_fingerprint": spec.config_fingerprint,
                "input_fingerprint": input_fingerprint,
                "upstream_cache_keys": upstream_keys,
                "upstream_result_fingerprints": upstream_results,
            }
        )

    def _safe_error(self, error: BaseException) -> str:
        message = str(error)
        redactor = getattr(self.pandaai, "redact_text", None)
        if callable(redactor):
            message = redactor(message)
        return message[:2000]

    def _write_report(self, path: Path, report: dict[str, Any]) -> None:
        atomic_write_json(path, report)

    def _log(self, event_path: Path, report: dict[str, Any], event: str, **fields: Any) -> None:
        event_record = {"event": event, "at": iso_utc(), "run_id": report["run_id"], **fields}
        append_jsonl(event_path, event_record)
        report["event_count"] = int(report.get("event_count", 0)) + 1

    @staticmethod
    def _invoke(function: NodeFunction, inputs: Mapping[str, Any], context: Mapping[str, Any]) -> Any:
        """Support ``func(inputs, context)``, ``func(context)``, and ``func()``."""
        try:
            signature = inspect.signature(function)
            parameters = list(signature.parameters.values())
        except (TypeError, ValueError):
            return function(inputs, context)
        positional = [
            parameter
            for parameter in parameters
            if parameter.kind in (parameter.POSITIONAL_ONLY, parameter.POSITIONAL_OR_KEYWORD)
        ]
        if len(positional) == 0:
            return function()
        if len(positional) == 1:
            return function(inputs if positional[0].name in {"inputs", "deps", "dependencies"} else context)
        return function(inputs, context)

    @staticmethod
    def _normalize_node_params(
        node_params: Mapping[str, Mapping[str, Any]] | None,
        nodes: Mapping[str, NodeSpec],
    ) -> dict[str, dict[str, Any]]:
        if node_params is None:
            return {}
        if not isinstance(node_params, Mapping):
            raise TypeError("node_params must map node names to mappings")
        normalized: dict[str, dict[str, Any]] = {}
        for node_name, values in node_params.items():
            name = str(node_name)
            if name not in nodes:
                raise ValueError(f"node_params refers to unregistered node {name!r}")
            if not isinstance(values, Mapping):
                raise TypeError(f"node_params[{name!r}] must be a mapping")
            normalized[name] = dict(_canonical_value(values, f"node_params[{name!r}]"))
        return normalized

    @staticmethod
    def _effective_params(
        spec: NodeSpec,
        run_params: Mapping[str, Any],
        node_params: Mapping[str, Mapping[str, Any]],
    ) -> dict[str, Any]:
        merged = dict(run_params)
        merged.update(node_params.get(spec.name, {}))
        selected = merged if spec.params is None else {
            name: merged[name] for name in spec.params if name in merged
        }
        return dict(_canonical_value(selected, f"params for node {spec.name!r}"))

    @staticmethod
    def _resolve_input_fingerprint(
        spec: NodeSpec,
        inputs: Mapping[str, Any],
        context: Mapping[str, Any],
    ) -> Any:
        if spec.input_fingerprint is None:
            return None
        value = (
            ResearchDAGCache._invoke(spec.input_fingerprint, inputs, context)
            if callable(spec.input_fingerprint)
            else spec.input_fingerprint
        )
        return _canonical_value(value, f"input_fingerprint for node {spec.name!r}")

    @staticmethod
    def _new_summary() -> dict[str, int]:
        return {
            "task_count": 0,
            "cache_hits": 0,
            "cache_misses": 0,
            "noncache_tasks": 0,
            "retry_count": 0,
            "failed_tasks": 0,
            "blocked_tasks": 0,
        }

    def _existing_cache_dates(self, node_names: Sequence[str]) -> set[str | None]:
        """Find date partitions backed by at least one valid cache record."""
        selected = set(node_names)
        dates: set[str | None] = set()
        for path in self.store.cache_dir.glob("*.json"):
            try:
                record = read_json(path, default=None)
            except (OSError, ValueError, TypeError, json.JSONDecodeError):
                continue
            if not isinstance(record, Mapping) or record.get("node_name") not in selected:
                continue
            key = record.get("key")
            if isinstance(key, str) and self.store.load(key) is not None:
                dates.add(record.get("date"))
        return dates

    @staticmethod
    def _append_once(report: dict[str, Any], field: str, value: str) -> None:
        values = report.setdefault("incremental", {}).setdefault(field, [])
        if value not in values:
            values.append(value)

    @staticmethod
    def _normalize_result(result: Any) -> Any:
        normalized = canonicalize(result)
        stable_json(normalized)
        return normalized

    def _new_report_v2(
        self,
        *,
        run_id: str,
        dates: list[str | None],
        targets: list[str],
        graph_plan: list[dict[str, Any]],
        params: Mapping[str, Any],
        node_params: Mapping[str, Mapping[str, Any]],
    ) -> dict[str, Any]:
        return {
            "schema_version": "2.0",
            "run_id": run_id,
            "status": "running",
            "created_at": iso_utc(),
            "started_at": iso_utc(),
            "finished_at": None,
            "dates": dates,
            "targets": targets,
            "target_plan": targets,
            "graph_plan": graph_plan,
            "graph_plan_fingerprint": stable_hash(graph_plan),
            "params_fingerprint": stable_hash(params),
            "node_params_fingerprint": stable_hash(node_params),
            "run_input_fingerprint": stable_hash({"params": params, "node_params": node_params}),
            "tasks": {},
            "failures": [],
            "event_count": 0,
            "incremental": {
                "is_resume": False,
                "previous_status": None,
                "new_dates": dates,
                "reused_task_ids": [],
                "computed_task_ids": [],
                "failed_task_ids": [],
                "blocked_task_ids": [],
                "partitions": {},
            },
            "summary": self._new_summary(),
        }

    @staticmethod
    def _validate_resume(
        previous: Mapping[str, Any],
        *,
        dates: list[str | None],
        targets: list[str],
        graph_plan_fingerprint: str,
        params: Mapping[str, Any],
        node_params: Mapping[str, Mapping[str, Any]],
    ) -> None:
        if previous.get("dates") != dates:
            raise ValueError("resume run dates do not match the existing checkpoint")
        if previous.get("target_plan", previous.get("targets")) != targets:
            raise ValueError("resume run targets do not match the existing checkpoint")
        if previous.get("graph_plan_fingerprint") != graph_plan_fingerprint:
            raise ValueError("resume graph plan does not match the existing checkpoint")
        expected = stable_hash({"params": params, "node_params": node_params})
        if previous.get("run_input_fingerprint") != expected:
            raise ValueError("resume run parameters or node_params do not match the existing checkpoint")

    @contextmanager
    def _writer(self):
        with exclusive_lock(self.store.root / ".writer.lock"):
            yield

    def run_pipeline(
        self,
        targets: list[str] | tuple[str, ...] | None = None,
        *,
        params: Mapping[str, Any] | None = None,
        node_params: Mapping[str, Mapping[str, Any]] | None = None,
        dates: list[Any] | tuple[Any, ...] | None = None,
        start_date: Any | None = None,
        end_date: Any | None = None,
        run_id: str | None = None,
        resume: bool = True,
        max_retries: int | None = None,
        retry_backoff: float = 0.0,
        retry_backoff_multiplier: float = 2.0,
        fail_fast: bool = True,
    ) -> dict[str, Any]:
        run_params = dict(_canonical_value(dict(params or {}), "params"))
        selected_node_params = self._normalize_node_params(node_params, self.nodes)
        normalized_dates = normalize_dates(dates, start=start_date, end=end_date)
        if isinstance(targets, (str, bytes)):
            raise TypeError("targets must be a sequence of node names")
        selected_targets = sorted(self.nodes) if targets is None else sorted(dict.fromkeys(str(item) for item in targets))
        order = self.topological_order(selected_targets)
        graph_plan = self._graph_plan(order)
        graph_plan_fingerprint = stable_hash(graph_plan)
        identifier = run_id or f"run-{uuid.uuid4().hex}"
        report_path, event_path = self._run_paths(identifier)
        if max_retries is not None and int(max_retries) < 0:
            raise ValueError("max_retries must be non-negative")
        if float(retry_backoff) < 0 or float(retry_backoff_multiplier) < 0:
            raise ValueError("retry backoff values must be non-negative")

        with self._writer():
            return self._run_pipeline_v2(
                identifier,
                report_path,
                event_path,
                run_params=run_params,
                node_params=selected_node_params,
                normalized_dates=normalized_dates,
                selected_targets=selected_targets,
                order=order,
                graph_plan=graph_plan,
                graph_plan_fingerprint=graph_plan_fingerprint,
                resume=resume,
                max_retries=max_retries,
                retry_backoff=float(retry_backoff),
                retry_backoff_multiplier=float(retry_backoff_multiplier),
                fail_fast=bool(fail_fast),
            )

    def _run_pipeline_v2(
        self,
        identifier: str,
        report_path: Path,
        event_path: Path,
        *,
        run_params: dict[str, Any],
        node_params: dict[str, dict[str, Any]],
        normalized_dates: list[str | None],
        selected_targets: list[str],
        order: list[str],
        graph_plan: list[dict[str, Any]],
        graph_plan_fingerprint: str,
        resume: bool,
        max_retries: int | None,
        retry_backoff: float,
        retry_backoff_multiplier: float,
        fail_fast: bool,
    ) -> dict[str, Any]:
        previous = read_json(report_path) if report_path.exists() else None
        if previous is not None and not isinstance(previous, dict):
            raise ValueError("existing run report is not a JSON object")
        if previous is not None and not resume:
            raise ValueError(f"run {identifier!r} already exists; use resume=True")
        if previous is not None:
            self._validate_resume(
                previous,
                dates=normalized_dates,
                targets=selected_targets,
                graph_plan_fingerprint=graph_plan_fingerprint,
                params=run_params,
                node_params=node_params,
            )
            prior_status = previous.get("status")
            report = previous
            report["status"] = "running"
            report["started_at"] = iso_utc()
            report["finished_at"] = None
            report.pop("error", None)
            report.setdefault("tasks", {})
            report.setdefault("failures", [])
            report["graph_plan"] = graph_plan
            report["graph_plan_fingerprint"] = graph_plan_fingerprint
            report["target_plan"] = selected_targets
            report["incremental"] = {
                "is_resume": True,
                "previous_status": prior_status,
                "new_dates": [date_value for date_value in normalized_dates if date_value not in previous.get("dates", [])],
                "reused_task_ids": [],
                "computed_task_ids": [],
                "failed_task_ids": [],
                "blocked_task_ids": [],
                "partitions": {},
            }
            report["summary"] = self._new_summary()
        else:
            report = self._new_report_v2(
                run_id=identifier,
                dates=normalized_dates,
                targets=selected_targets,
                graph_plan=graph_plan,
                params=run_params,
                node_params=node_params,
            )
            if event_path.exists():
                event_path.unlink()
            existing_dates = self._existing_cache_dates(order)
            report["incremental"]["new_dates"] = [
                date_value for date_value in normalized_dates if date_value not in existing_dates
            ]

        self._write_report(report_path, report)
        self._log(event_path, report, "pipeline_started", dates=normalized_dates, targets=selected_targets)
        self._write_report(report_path, report)

        results: dict[str, dict[str, Any]] = {}
        task_keys: dict[str, dict[str, str | None]] = {}
        output_fingerprints: dict[str, dict[str, str | None]] = {}
        states: dict[str, dict[str, str]] = {}
        active_task: tuple[str, dict[str, Any], float] | None = None

        try:
            for date_value in normalized_dates:
                date_key = date_value or "__global__"
                results.setdefault(date_key, {})
                task_keys.setdefault(date_key, {})
                output_fingerprints.setdefault(date_key, {})
                states.setdefault(date_key, {})
                report["incremental"]["partitions"][date_key] = {
                    "date": date_value,
                    "new": date_value in report["incremental"].get("new_dates", []),
                }

                for node_name in order:
                    spec = self.nodes[node_name]
                    dependency_states = {
                        dependency: states[date_key].get(dependency, "missing")
                        for dependency in spec.dependencies
                    }
                    blocked_by = [
                        {"node_name": dependency, "status": dependency_states[dependency]}
                        for dependency in spec.dependencies
                        if dependency_states[dependency] not in {"success", "cached"}
                    ]
                    dependency_keys = {
                        dependency: task_keys[date_key].get(dependency)
                        for dependency in spec.dependencies
                    }
                    upstream_result_fingerprints = {
                        dependency: output_fingerprints[date_key].get(dependency)
                        for dependency in spec.dependencies
                    }
                    dependency_inputs = {
                        dependency: results[date_key][dependency]
                        for dependency in spec.dependencies
                        if dependency_states[dependency] in {"success", "cached"}
                        and dependency in results[date_key]
                    }
                    effective_params = self._effective_params(spec, run_params, node_params)
                    pandaai_identity_fingerprint = self._pandaai_identity_fingerprint(spec)
                    key_context = {
                        "run_id": identifier,
                        "node_name": node_name,
                        "date": date_value,
                        "params": copy.deepcopy(effective_params),
                        "config": copy.deepcopy(spec.config),
                        "attempt": 0,
                        "dependency_keys": dict(dependency_keys),
                        "upstream_result_fingerprints": dict(upstream_result_fingerprints),
                        "cache_dir": str(self.store.root),
                        "pandaai": self.pandaai,
                    }
                    declared_input_fingerprint = (
                        None
                        if blocked_by
                        else self._resolve_input_fingerprint(spec, copy.deepcopy(dependency_inputs), key_context)
                    )
                    input_fingerprint = stable_hash({
                        "date": date_value,
                        "params": effective_params,
                        "declared": declared_input_fingerprint,
                    })
                    key = self._task_key(
                        spec,
                        date_value=date_value,
                        params=effective_params,
                        dependency_keys=dependency_keys,
                        dependency_result_fingerprints=upstream_result_fingerprints,
                        input_fingerprint=declared_input_fingerprint,
                        pandaai_identity_fingerprint=pandaai_identity_fingerprint,
                    )
                    task_id = f"{date_key}::{node_name}"
                    cache_path = self.store.path_for(key) if spec.cache else None
                    prior_task = report.get("tasks", {}).get(task_id)
                    prior_history = list(prior_task.get("attempt_history", [])) if isinstance(prior_task, Mapping) else []
                    task_record: dict[str, Any] = {
                        "node_name": node_name,
                        "date": date_value,
                        "cache_key": key,
                        "cache_enabled": spec.cache,
                        "cache_hit": False,
                        "cache_path": str(cache_path) if cache_path is not None else None,
                        "output_path": str(cache_path) if cache_path is not None else None,
                        "status": "pending",
                        "attempts": 0,
                        "started_at": iso_utc(),
                        "finished_at": None,
                        "duration": None,
                        "duration_seconds": None,
                        "dependency_keys": dependency_keys,
                        "upstream_result_fingerprints": upstream_result_fingerprints,
                        "input_fingerprint": input_fingerprint,
                        "config_fingerprint": spec.config_fingerprint,
                        "code_fingerprint": spec.code_fingerprint(),
                        "source_fingerprint": spec.source_fingerprint,
                        "pandaai_identity_fingerprint": pandaai_identity_fingerprint,
                        "params_fingerprint": stable_hash(effective_params),
                        "output_fingerprint": None,
                        "attempt_history": prior_history,
                    }
                    if isinstance(prior_task, Mapping) and prior_task.get("status") not in {None, "pending"}:
                        task_record["previous_status"] = prior_task.get("status")
                    report["tasks"][task_id] = task_record
                    report["summary"]["task_count"] += 1
                    task_started_clock = time.perf_counter()
                    active_task = (task_id, task_record, task_started_clock)
                    task_keys[date_key][node_name] = key

                    def finish_task(status: str, output_fingerprint: str | None = None, **fields: Any) -> None:
                        finished_at = iso_utc()
                        duration = time.perf_counter() - task_started_clock
                        task_record.update({
                            "status": status,
                            "finished_at": finished_at,
                            "duration": duration,
                            "duration_seconds": duration,
                            "output_fingerprint": output_fingerprint,
                            **fields,
                        })
                        report["tasks"][task_id] = task_record

                    if blocked_by:
                        finish_task("blocked", error="upstream dependency did not succeed", blocked_by=blocked_by)
                        states[date_key][node_name] = "blocked"
                        report["summary"]["blocked_tasks"] += 1
                        self._append_once(report, "blocked_task_ids", task_id)
                        self._log(event_path, report, "node_blocked", task_id=task_id, blocked_by=blocked_by)
                        self._write_report(report_path, report)
                        active_task = None
                        continue

                    cache_record = self.store.load(key) if spec.cache else None
                    if cache_record is not None:
                        cached_result = cache_record["result"]
                        result_fingerprint = cache_record["result_fingerprint"]
                        results[date_key][node_name] = cached_result
                        output_fingerprints[date_key][node_name] = result_fingerprint
                        states[date_key][node_name] = "cached"
                        finish_task(
                            "cached",
                            output_fingerprint=result_fingerprint,
                            cache_hit=True,
                            attempts=0,
                            created_at=cache_record.get("created_at"),
                            result_type=cache_record.get("result_type", _type_name(cached_result)),
                        )
                        report["summary"]["cache_hits"] += 1
                        self._append_once(report, "reused_task_ids", task_id)
                        self._log(event_path, report, "cache_hit", task_id=task_id, cache_key=key)
                        self._write_report(report_path, report)
                        active_task = None
                        continue
                    if spec.cache:
                        report["summary"]["cache_misses"] += 1
                        if cache_path is not None and cache_path.exists():
                            self._log(event_path, report, "cache_invalid", task_id=task_id, cache_key=key)
                    else:
                        report["summary"]["noncache_tasks"] += 1

                    retry_limit = spec.retries if max_retries is None else int(max_retries)
                    succeeded = False
                    last_error = "unknown error"
                    for attempt in range(1, retry_limit + 2):
                        task_record["attempts"] = attempt
                        attempt_started_clock = time.perf_counter()
                        self._log(event_path, report, "node_attempt", task_id=task_id, attempt=attempt)
                        self._write_report(report_path, report)
                        context = {
                            "run_id": identifier,
                            "node_name": node_name,
                            "date": date_value,
                            "params": copy.deepcopy(effective_params),
                            "config": copy.deepcopy(spec.config),
                            "attempt": attempt,
                            "dependency_keys": dict(dependency_keys),
                            "upstream_result_fingerprints": dict(upstream_result_fingerprints),
                            "cache_dir": str(self.store.root),
                            "pandaai": self.pandaai,
                        }
                        try:
                            result = self._invoke(spec.func, copy.deepcopy(dependency_inputs), context)
                            normalized_result = self._normalize_result(result)
                            result_fingerprint = stable_hash(normalized_result)
                            saved_path = None
                            if spec.cache:
                                saved_path = self.store.save(key, {
                                    "schema_version": "2.0",
                                    "node_name": node_name,
                                    "date": date_value,
                                    "params_fingerprint": stable_hash(effective_params),
                                    "input_fingerprint": input_fingerprint,
                                    "config_fingerprint": spec.config_fingerprint,
                                    "code_fingerprint": spec.code_fingerprint(),
                                    "source_fingerprint": spec.source_fingerprint,
                                    "pandaai_identity_fingerprint": pandaai_identity_fingerprint,
                                    "dependency_keys": dependency_keys,
                                    "upstream_result_fingerprints": upstream_result_fingerprints,
                                    "created_at": iso_utc(),
                                    "result": normalized_result,
                                    "result_fingerprint": result_fingerprint,
                                    "result_type": _type_name(normalized_result),
                                })
                            results[date_key][node_name] = normalized_result
                            output_fingerprints[date_key][node_name] = result_fingerprint
                            states[date_key][node_name] = "success"
                            task_record["attempt_history"].append({
                                "attempt": attempt,
                                "status": "success",
                                "duration": time.perf_counter() - attempt_started_clock,
                                "output_fingerprint": result_fingerprint,
                            })
                            finish_task(
                                "success",
                                output_fingerprint=result_fingerprint,
                                output_path=str(saved_path) if saved_path is not None else None,
                                result_type=_type_name(normalized_result),
                            )
                            self._append_once(report, "computed_task_ids", task_id)
                            self._log(event_path, report, "node_succeeded", task_id=task_id, attempt=attempt, output_fingerprint=result_fingerprint)
                            succeeded = True
                            break
                        except KeyboardInterrupt as exc:
                            interruption = self._safe_error(exc) or "keyboard interrupt"
                            task_record["attempt_history"].append({
                                "attempt": attempt,
                                "status": "interrupted",
                                "duration": time.perf_counter() - attempt_started_clock,
                                "error": interruption,
                            })
                            finish_task("interrupted", error=interruption)
                            report["error"] = {
                                "type": "KeyboardInterrupt",
                                "node_name": node_name,
                                "date": date_value,
                                "message": interruption,
                            }
                            self._log(event_path, report, "node_interrupted", task_id=task_id, attempt=attempt)
                            self._write_report(report_path, report)
                            raise
                        except Exception as exc:
                            last_error = self._safe_error(exc)
                            task_record["attempt_history"].append({
                                "attempt": attempt,
                                "status": "error",
                                "duration": time.perf_counter() - attempt_started_clock,
                                "error": last_error,
                            })
                            task_record["last_error"] = last_error
                            self._log(event_path, report, "node_attempt_failed", task_id=task_id, attempt=attempt, error=last_error)
                            self._write_report(report_path, report)
                            if attempt <= retry_limit:
                                report["summary"]["retry_count"] += 1
                                delay = retry_backoff * (retry_backoff_multiplier ** (attempt - 1))
                                if delay:
                                    time.sleep(delay)

                    if not succeeded:
                        finish_task("failed", error=last_error)
                        states[date_key][node_name] = "failed"
                        report["summary"]["failed_tasks"] += 1
                        failure = {
                            "task_id": task_id,
                            "node_name": node_name,
                            "date": date_value,
                            "cache_key": key,
                            "attempts": task_record["attempts"],
                            "error": last_error,
                            "at": iso_utc(),
                        }
                        report.setdefault("failures", []).append(failure)
                        self._append_once(report, "failed_task_ids", task_id)
                        report["error"] = {"node_name": node_name, "date": date_value, "message": last_error}
                        self._log(event_path, report, "node_failed", task_id=task_id, error=last_error)
                        self._write_report(report_path, report)
                        active_task = None
                        if fail_fast:
                            report["status"] = "failed"
                            report["finished_at"] = iso_utc()
                            self._log(event_path, report, "pipeline_failed", task_id=task_id, error=last_error)
                            self._write_report(report_path, report)
                            raise NodeExecutionError(node_name, date_value, last_error)
                        continue

                    self._write_report(report_path, report)
                    active_task = None

            if report["summary"]["failed_tasks"] or report["summary"]["blocked_tasks"]:
                report["status"] = "completed_with_errors"
            else:
                report["status"] = "completed"
                report.pop("error", None)
            report["finished_at"] = iso_utc()
            self._log(event_path, report, "pipeline_completed", summary=report["summary"])
            self._write_report(report_path, report)
        except KeyboardInterrupt:
            if active_task is not None:
                task_id, task_record, task_started_clock = active_task
                if task_record.get("status") == "pending":
                    duration = time.perf_counter() - task_started_clock
                    task_record.update({
                        "status": "interrupted",
                        "finished_at": iso_utc(),
                        "duration": duration,
                        "duration_seconds": duration,
                        "error": "keyboard interrupt",
                    })
                    report["tasks"][task_id] = task_record
            report["status"] = "interrupted"
            report["finished_at"] = iso_utc()
            report.setdefault("error", {"type": "KeyboardInterrupt", "message": "keyboard interrupt"})
            self._log(event_path, report, "pipeline_interrupted")
            self._write_report(report_path, report)
            raise
        except Exception as exc:
            if report.get("status") not in {"failed", "completed_with_errors"}:
                report["status"] = "failed"
                report["finished_at"] = iso_utc()
                report.setdefault("error", {"type": _type_name(exc), "message": self._safe_error(exc)})
            self._write_report(report_path, report)
            raise

        inspected = self.inspect_run(identifier)
        return {"run_id": identifier, "status": report["status"], "results": results, "report": inspected}

    def invalidate(
        self,
        node: str | None = None,
        *,
        dates: list[Any] | tuple[Any, ...] | Any | None = None,
        params: Mapping[str, Any] | None = None,
        include_downstream: bool = True,
        reason: str = "manual invalidation",
    ) -> dict[str, Any]:
        with self._writer():
            if isinstance(dates, (str, bytes)):
                requested_dates = {normalize_dates([dates])[0]}
            elif dates is None:
                requested_dates = None
            else:
                requested_dates = set(normalize_dates(dates))
            selected_nodes: set[str] | None
            if node is None:
                selected_nodes = None
            else:
                if node not in self.nodes:
                    raise MissingDependencyError(f"cannot invalidate unregistered node {node!r}")
                selected_nodes = self._descendants(node) if include_downstream else {node}
            params_fingerprint = (
                stable_hash(_canonical_value(dict(params or {}), "invalidate params"))
                if params is not None
                else None
            )
            removed: list[str] = []
            for path in self.store.cache_dir.glob("*.json"):
                try:
                    record = read_json(path, default=None)
                except (OSError, ValueError, TypeError, json.JSONDecodeError):
                    continue
                if not isinstance(record, dict):
                    continue
                if selected_nodes is not None and record.get("node_name") not in selected_nodes:
                    continue
                if requested_dates is not None and record.get("date") not in requested_dates:
                    continue
                if params_fingerprint is not None and record.get("params_fingerprint") != params_fingerprint:
                    continue
                key = record.get("key")
                if isinstance(key, str):
                    path.unlink()
                    removed.append(key)
            event = {
                "event": "cache_invalidated",
                "at": iso_utc(),
                "node": node,
                "selected_nodes": sorted(selected_nodes) if selected_nodes is not None else None,
                "dates": sorted(requested_dates) if requested_dates is not None else None,
                "params_fingerprint": params_fingerprint,
                "removed_count": len(removed),
                "reason": reason,
            }
            append_jsonl(self.store.root / "invalidations.jsonl", event)
            return {"removed_count": len(removed), "removed_keys": removed, "event": event}

    def inspect_run(self, run_id: str, *, include_events: bool = True) -> dict[str, Any]:
        report_path, event_path = self._run_paths(run_id)
        report = read_json(report_path)
        if report is None:
            raise FileNotFoundError(f"run report not found: {run_id}")
        if include_events:
            events: list[dict[str, Any]] = []
            if event_path.exists():
                with event_path.open("r", encoding="utf-8") as handle:
                    for line in handle:
                        if line.strip():
                            events.append(json.loads(line))
            report["events"] = events
        return report


_DEFAULT_ENGINE: ResearchDAGCache | None = None


def _default_engine() -> ResearchDAGCache:
    global _DEFAULT_ENGINE
    if _DEFAULT_ENGINE is None:
        _DEFAULT_ENGINE = ResearchDAGCache()
    return _DEFAULT_ENGINE


def register_node(
    name: str,
    func: NodeFunction,
    *,
    dependencies: list[str] | tuple[str, ...] = (),
    version: str = "1",
    code_version: str | None = None,
    retries: int = 0,
    metadata: Mapping[str, Any] | None = None,
    params: Sequence[str] | str | None = None,
    config: Mapping[str, Any] | None = None,
    input_fingerprint: Any = None,
    cache: bool = True,
    engine: ResearchDAGCache | None = None,
) -> NodeSpec:
    return (engine or _default_engine()).register_node(
        name,
        func,
        dependencies=dependencies,
        version=version,
        code_version=code_version,
        retries=retries,
        metadata=metadata,
        params=params,
        config=config,
        input_fingerprint=input_fingerprint,
        cache=cache,
    )


def run_pipeline(*args: Any, engine: ResearchDAGCache | None = None, **kwargs: Any) -> dict[str, Any]:
    return (engine or _default_engine()).run_pipeline(*args, **kwargs)


def invalidate(*args: Any, engine: ResearchDAGCache | None = None, **kwargs: Any) -> dict[str, Any]:
    return (engine or _default_engine()).invalidate(*args, **kwargs)


def inspect_run(run_id: str, *, engine: ResearchDAGCache | None = None, include_events: bool = True) -> dict[str, Any]:
    return (engine or _default_engine()).inspect_run(run_id, include_events=include_events)


__all__ = [
    "CycleError",
    "DAGError",
    "MissingDependencyError",
    "NodeExecutionError",
    "ResearchDAGCache",
    "inspect_run",
    "invalidate",
    "register_node",
    "run_pipeline",
]
