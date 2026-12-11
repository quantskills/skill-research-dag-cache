"""Offline-first DAG delivery demonstration.

The delivery path is deliberately small: read a per-day snapshot, validate and
clean it, aggregate the clean rows, then render a report. Metadata is an
independent branch so it can still complete and be cached when market input is
bad. No live API is called by this module.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from datetime import date, datetime
import hashlib
import json
import math
from pathlib import Path
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass, field
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common.canonical import atomic_write_json
from common.timeutils import iso_utc, normalize_dates
from research_dag_cache.scripts.dag_cache import ResearchDAGCache


DEFAULT_SYMBOL = "000001.SZ"
DEFAULT_DATES = ("2026-09-07", "2026-09-08")
REQUIRED_COLUMNS = ("date", "symbol", "close")


@dataclass
class DeliveryInput:
    output_dir: Path
    source_kind: str
    source_path: str | None
    source_readonly_copy: Path
    dates: list[str]
    work_copies: dict[str, Path]
    source_bytes: int
    source_sha256: str
    rows_by_date: dict[str, list[dict[str, Any]]] = field(repr=False)
    receipt_validation: dict[str, Any] = field(default_factory=dict)


@dataclass
class DeliverySession:
    """Prepared input plus a cache-backed delivery engine."""

    prepared: DeliveryInput
    engine: ResearchDAGCache

    def run(self, *, dates: Sequence[str] | None = None, style: str = "table", run_id: str | None = None) -> dict[str, Any]:
        selected_dates = list(dates or self.prepared.dates)
        return _run_pipeline(self.prepared, self.engine, selected_dates, style=style, run_id=run_id)

    def revise_date(self, date_value: str, close: Any, *, revision_kind: str = "test_revision") -> Path:
        return revise_working_copy(self.prepared, date_value, close, revision_kind=revision_kind)


def _manifest_path(output_dir: str | Path) -> Path:
    return Path(output_dir) / "prepared.json"


def _import_pandas():
    try:
        import pandas as pd
    except Exception as exc:  # pragma: no cover - exercised by dependency checks
        raise RuntimeError("pandas is required for DAG delivery Parquet input") from exc
    return pd


def _normal_date(value: Any) -> str:
    if isinstance(value, datetime):
        value = value.date()
    if isinstance(value, date):
        return value.isoformat()
    text = str(value).strip()
    if len(text) == 8 and text.isdigit():
        return datetime.strptime(text, "%Y%m%d").date().isoformat()
    return date.fromisoformat(text[:10]).isoformat()


def _file_fingerprint(path: Path) -> dict[str, Any]:
    payload = path.read_bytes()
    return {"bytes": len(payload), "sha256": hashlib.sha256(payload).hexdigest()}


def _synthetic_rows() -> list[dict[str, Any]]:
    return [
        {"date": "20260907", "symbol": DEFAULT_SYMBOL, "close": 11.70, "open": 11.87},
        {"date": "20260908", "symbol": DEFAULT_SYMBOL, "close": 11.78, "open": 11.66},
    ]


def prepare_delivery_input(
    output_dir: str | Path,
    source_parquet: str | Path | None = None,
    *,
    dates: Sequence[str] | None = None,
    live_report: str | Path | None = None,
) -> DeliveryInput:
    """Read source once and materialize isolated, per-date Parquet copies.

    An explicitly supplied source must exist. Omitting it creates a clearly
    labelled cleanroom fixture and never labels that data as live.
    """
    pd = _import_pandas()
    output = Path(output_dir)
    output.mkdir(parents=True, exist_ok=True)
    input_dir = output / "input"
    snapshots_dir = output / "snapshots"
    input_dir.mkdir(parents=True, exist_ok=True)
    snapshots_dir.mkdir(parents=True, exist_ok=True)

    source = None if source_parquet is None else Path(source_parquet).expanduser().resolve()
    if source is not None:
        if not source.is_file():
            raise FileNotFoundError(f"source parquet does not exist: {source}")
        source_copy = input_dir / "source_readonly.parquet"
        shutil.copyfile(source, source_copy)
        frame = pd.read_parquet(source)
        source_bytes = source.stat().st_size
        source_sha256 = hashlib.sha256(source.read_bytes()).hexdigest()
        source_path = str(source)
    else:
        source_kind = "synthetic_cleanroom"
        rows = _synthetic_rows()
        frame = pd.DataFrame(rows)
        source_copy = input_dir / "synthetic_source_readonly.parquet"
        frame.to_parquet(source_copy, index=False)
        source_bytes = source_copy.stat().st_size
        source_sha256 = hashlib.sha256(source_copy.read_bytes()).hexdigest()
        source_path = None

    if "date" not in frame.columns:
        raise ValueError("source parquet lacks required date column")
    frame = frame.copy()
    frame["_delivery_date"] = frame["date"].map(_normal_date)
    available = sorted(str(item) for item in frame["_delivery_date"].dropna().unique())
    selected = available if dates is None else sorted(set(normalize_dates(dates)))
    if not selected:
        raise ValueError("source parquet contains no dates")
    missing = sorted(set(selected) - set(available))
    if missing:
        raise ValueError(f"requested dates are absent from source parquet: {missing}")

    source_fingerprint = {"bytes": source_bytes, "sha256": source_sha256}
    receipt_validation = _validate_live_receipt(source, live_report, frame, available, source_fingerprint)
    source_kind = "live_source_snapshot" if receipt_validation.get("valid") else (
        "provided_snapshot" if source is not None else "synthetic_cleanroom"
    )

    rows_by_date: dict[str, list[dict[str, Any]]] = {}
    work_copies: dict[str, Path] = {}
    for day in selected:
        day_frame = frame.loc[frame["_delivery_date"] == day].drop(columns=["_delivery_date"])
        path = snapshots_dir / day / "market_snapshot.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        day_frame.to_parquet(path, index=False)
        work_copies[day] = path
        rows_by_date[day] = json.loads(day_frame.to_json(orient="records", date_format="iso"))

    prepared = DeliveryInput(
        output_dir=output,
        source_kind=source_kind,
        source_path=source_path,
        source_readonly_copy=source_copy,
        dates=selected,
        work_copies=work_copies,
        source_bytes=source_bytes,
        source_sha256=source_sha256,
        rows_by_date=rows_by_date,
        receipt_validation=receipt_validation,
    )
    atomic_write_json(_manifest_path(output), {
        "schema_version": "1.0",
        "output_dir": str(output),
        "source_kind": source_kind,
        "source_path": source_path,
        "source_readonly_copy": str(source_copy),
        "source_bytes": source_bytes,
        "source_sha256": source_sha256,
        "receipt_validation": receipt_validation,
        "dates": selected,
        "work_copies": {day: str(path) for day, path in work_copies.items()},
    })
    return prepared


def _validate_live_receipt(
    source: Path | None,
    live_report: str | Path | None,
    frame: Any,
    available_dates: Sequence[str],
    source_fingerprint: Mapping[str, Any],
) -> dict[str, Any]:
    """Accept a live label only after matching receipt evidence is checked."""
    result = {"valid": False, "reason": "no live receipt supplied"}
    if source is None or live_report is None:
        return result
    try:
        report_path = Path(live_report).expanduser().resolve()
        report = json.loads(report_path.read_text(encoding="utf-8"))
        if not isinstance(report, Mapping):
            return {"valid": False, "reason": "live receipt is not a JSON object"}
        if report.get("status") != "passed":
            return {"valid": False, "reason": "receipt status is not passed"}
        if report.get("source") != "live_panda_data":
            return {"valid": False, "reason": "receipt source is not live_panda_data"}
        receipt_path = report.get("parquet_path")
        if not isinstance(receipt_path, str) or Path(receipt_path).expanduser().resolve() != source:
            return {"valid": False, "reason": "receipt parquet path does not match source"}
        receipt_hash = report.get("parquet_sha256") or report.get("source_sha256")
        if receipt_hash != source_fingerprint["sha256"]:
            return {"valid": False, "reason": "receipt Parquet SHA-256 is missing or mismatched"}
        receipt_dates = report.get("dates")
        if not isinstance(receipt_dates, list) or sorted(_normal_date(item) for item in receipt_dates) != sorted(available_dates):
            return {"valid": False, "reason": "receipt dates do not match Parquet dates"}
        if report.get("parquet_rows") != len(frame):
            return {"valid": False, "reason": "receipt row count does not match Parquet"}
        return {
            "valid": True,
            "reason": "matched live receipt, source, SHA-256, dates, and row count",
            "receipt_path": str(report_path),
        }
    except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
        return {"valid": False, "reason": f"live receipt validation failed: {type(exc).__name__}"}


def load_prepared_input(output_dir: str | Path) -> DeliveryInput:
    """Load a manifest without re-reading the source or rewriting work copies."""
    manifest = json.loads(_manifest_path(output_dir).read_text(encoding="utf-8"))
    if not isinstance(manifest, Mapping) or manifest.get("schema_version") != "1.0":
        raise ValueError("prepared manifest is invalid")
    output = Path(output_dir)
    work_copies = {str(day): Path(path) for day, path in manifest["work_copies"].items()}
    for path in work_copies.values():
        if not path.is_file():
            raise FileNotFoundError(f"prepared date snapshot is missing: {path}")
    return DeliveryInput(
        output_dir=output,
        source_kind=str(manifest["source_kind"]),
        source_path=manifest.get("source_path"),
        source_readonly_copy=Path(manifest["source_readonly_copy"]),
        dates=[str(day) for day in manifest["dates"]],
        work_copies=work_copies,
        source_bytes=int(manifest["source_bytes"]),
        source_sha256=str(manifest["source_sha256"]),
        rows_by_date={},
        receipt_validation=dict(manifest.get("receipt_validation") or {}),
    )


def revise_working_copy(
    prepared: DeliveryInput,
    date_value: str,
    close: Any,
    *,
    revision_kind: str = "test_revision",
) -> Path:
    """Change only one isolated date copy and mark it as a test revision."""
    pd = _import_pandas()
    day = _normal_date(date_value)
    path = prepared.work_copies.get(day)
    if path is None:
        raise KeyError(f"date is not prepared: {day}")
    frame = pd.read_parquet(path)
    if frame.empty:
        raise ValueError(f"date snapshot is empty: {day}")
    frame["close"] = frame["close"].astype(object)
    frame.loc[:, "close"] = [close] * len(frame)
    frame.loc[:, "revision_kind"] = str(revision_kind)
    frame.to_parquet(path, index=False)
    return path


def _snapshot_fingerprint(inputs: Mapping[str, Any], context: Mapping[str, Any]) -> dict[str, Any]:
    path = Path(context["config"]["work_dir"]) / context["date"] / "market_snapshot.parquet"
    return _file_fingerprint(path)


# The script entrypoint is also used by the warm subprocess. Keep the callable
# descriptor stable when Python names this module ``__main__``.
_snapshot_fingerprint.__module__ = "demo.dag_delivery"


def _make_nodes(prepared: DeliveryInput, engine: ResearchDAGCache) -> None:
    work_root = prepared.output_dir / "snapshots"

    def snapshot(inputs, context):
        day = context["date"]
        path = Path(context["config"]["work_dir"]) / day / "market_snapshot.parquet"
        pd = _import_pandas()
        frame = pd.read_parquet(path)
        rows = json.loads(frame.to_json(orient="records", date_format="iso"))
        fingerprint = _file_fingerprint(path)
        return {
            "date": day,
            "source_kind": prepared.source_kind,
            "source_boundary": "read-only source; isolated date working copy",
            "work_copy": str(path),
            "file_bytes": fingerprint["bytes"],
            "file_sha256": fingerprint["sha256"],
            "rows": rows,
        }

    def clean(inputs, context):
        snapshot_result = inputs.get("snapshot")
        if not isinstance(snapshot_result, Mapping):
            raise ValueError("snapshot result is missing")
        rows = snapshot_result.get("rows")
        if not isinstance(rows, list) or not rows:
            raise ValueError("daily snapshot must contain at least one row")
        cleaned: list[dict[str, Any]] = []
        seen: set[tuple[str, str]] = set()
        for index, row in enumerate(rows):
            if not isinstance(row, Mapping) or not set(REQUIRED_COLUMNS).issubset(row):
                raise ValueError(f"row {index} lacks date/symbol/close")
            row_date = _normal_date(row["date"])
            symbol = str(row["symbol"])
            close = row["close"]
            if row_date != context["date"]:
                raise ValueError(f"row {index} date does not match {context['date']}")
            if not symbol:
                raise ValueError(f"row {index} symbol is empty")
            if isinstance(close, bool) or not isinstance(close, (int, float)) or not math.isfinite(float(close)):
                raise ValueError(f"row {index} close must be a finite number")
            key = (row_date, symbol)
            if key in seen:
                raise ValueError(f"duplicate date/symbol key: {key}")
            seen.add(key)
            clean_row = dict(row)
            clean_row["date"] = row_date
            clean_row["symbol"] = symbol
            clean_row["close"] = float(close)
            cleaned.append(clean_row)
        return {"date": context["date"], "rows": cleaned, "cleaned": True}

    def aggregate(inputs, context):
        clean_result = inputs.get("clean")
        if not isinstance(clean_result, Mapping):
            raise ValueError("clean result is missing")
        rows = clean_result.get("rows")
        if not isinstance(rows, list) or not rows:
            raise ValueError("clean result has no rows")
        closes = [float(row["close"]) for row in rows]
        return {
            "date": context["date"],
            "symbol_count": len({str(row["symbol"]) for row in rows}),
            "row_count": len(rows),
            "close_sum": round(sum(closes), 8),
            "close_mean": round(sum(closes) / len(closes), 8),
            "source_kind": prepared.source_kind,
        }

    def report(inputs, context):
        aggregate_result = inputs.get("aggregate")
        if not isinstance(aggregate_result, Mapping):
            raise ValueError("aggregate result is missing")
        style = context["params"].get("style", "table")
        return {
            "date": context["date"],
            "style": style,
            "delivery_status": "ready",
            "summary": dict(aggregate_result),
        }

    def metadata(inputs, context):
        return {
            "branch": "metadata",
            "delivery_contract": "daily-snapshot-clean-aggregate-report-v1",
            "source_kind": context["config"]["source_kind"],
            "source_boundary": "market data is read-only; metadata has no file dependency",
        }

    engine.register_node(
        "snapshot",
        snapshot,
        params=[],
        config={"work_dir": str(work_root)},
        input_fingerprint=_snapshot_fingerprint,
        code_version="dag-delivery-snapshot-v1",
        metadata={"stage": "按日快照读取", "file_fingerprint": "per-date bytes+sha256"},
    )
    engine.register_node(
        "clean",
        clean,
        dependencies=["snapshot"],
        params=[],
        code_version="dag-delivery-clean-v1",
        metadata={"stage": "校验清洗", "rejects_bad_close": True},
    )
    engine.register_node(
        "aggregate",
        aggregate,
        dependencies=["clean"],
        params=[],
        code_version="dag-delivery-aggregate-v1",
        metadata={"stage": "汇总", "uses_factor_or_backtest": False},
    )
    engine.register_node(
        "report",
        report,
        dependencies=["aggregate"],
        params=["style"],
        code_version="dag-delivery-report-v1",
        metadata={"stage": "报告", "style_param_visible_here_only": True},
    )
    engine.register_node(
        "metadata",
        metadata,
        params=[],
        config={"source_kind": prepared.source_kind},
        code_version="dag-delivery-metadata-v1",
        metadata={"stage": "metadata独立分支", "file_dependency": False},
    )


def create_delivery_session(
    output_dir: str | Path,
    source_parquet: str | Path | None = None,
    *,
    dates: Sequence[str] | None = None,
    live_report: str | Path | None = None,
    prepared: DeliveryInput | None = None,
    engine: ResearchDAGCache | None = None,
) -> DeliverySession:
    prepared = prepared or prepare_delivery_input(output_dir, source_parquet, dates=dates, live_report=live_report)
    dag_engine = engine or ResearchDAGCache(prepared.output_dir / "dag")
    _make_nodes(prepared, dag_engine)
    dag_engine.export_graph(prepared.output_dir / "graph.json", format="json")
    dag_engine.export_graph(prepared.output_dir / "graph.mmd", format="mermaid")
    return DeliverySession(prepared, dag_engine)


def run_warm_only(output_dir: str | Path, *, style: str = "compact") -> dict[str, Any]:
    """Run a new Python process's logical entrypoint against an existing manifest."""
    prepared = load_prepared_input(output_dir)
    session = create_delivery_session(output_dir, prepared=prepared)
    result = session.run(dates=prepared.dates, style=style, run_id=f"warm-process-{time.time_ns()}")
    statuses = _statuses(result)
    all_cached = bool(statuses) and all(status == "cached" for status in statuses.values())
    if result["status"] != "completed" or not all_cached:
        raise AssertionError(f"warm-only expected all cached: {statuses}")
    return {
        "status": "passed",
        "run_id": result["run_id"],
        "all_cached": all_cached,
        "task_count": len(statuses),
        "status_counts": _status_counts(result),
        "report_path": str(session.engine.store.runs_dir / f"{result['run_id']}.json"),
    }


def _run_warm_subprocess(output_dir: Path, *, style: str, before: Mapping[str, Mapping[str, Any]]) -> dict[str, Any]:
    command = [sys.executable, str(Path(__file__).resolve()), "--warm-only", "--output", str(output_dir), "--style", style]
    completed = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, check=False)
    if completed.returncode != 0:
        raise AssertionError(f"warm-only subprocess failed with exit code {completed.returncode}")
    try:
        payload = json.loads(completed.stdout.strip().splitlines()[-1])
    except (json.JSONDecodeError, IndexError) as exc:
        raise AssertionError("warm-only subprocess did not return a JSON summary") from exc
    if payload.get("status") != "passed" or payload.get("all_cached") is not True:
        raise AssertionError(f"warm-only subprocess was not all cached: {payload}")
    for day, fingerprint in before.items():
        path = output_dir / "snapshots" / day / "market_snapshot.parquet"
        if _file_fingerprint(path) != dict(fingerprint):
            raise AssertionError(f"warm-only changed work copy: {day}")
    return {
        "status": "passed",
        "returncode": completed.returncode,
        "run_id": payload.get("run_id"),
        "all_cached": payload.get("all_cached"),
        "task_count": payload.get("task_count"),
        "status_counts": payload.get("status_counts"),
        "report_path": payload.get("report_path"),
        "work_copies_unchanged": True,
    }


def _run_pipeline(
    prepared: DeliveryInput,
    engine: ResearchDAGCache,
    dates: Sequence[str],
    *,
    style: str,
    run_id: str | None = None,
) -> dict[str, Any]:
    normalized = list(normalize_dates(dates))
    return engine.run_pipeline(
        params={"style": style},
        node_params={"report": {"style": style}},
        dates=normalized,
        run_id=run_id,
        resume=False,
        fail_fast=False,
    )


def _statuses(result: Mapping[str, Any]) -> dict[str, str]:
    return {task_id: task["status"] for task_id, task in result["report"]["tasks"].items()}


def _assert_statuses(result: Mapping[str, Any], date_value: str, expected: Mapping[str, str]) -> None:
    tasks = result["report"]["tasks"]
    for node, status in expected.items():
        assert tasks[f"{date_value}::{node}"]["status"] == status, (node, tasks[f"{date_value}::{node}"])


def run_delivery_scenario(
    output_dir: str | Path,
    source_parquet: str | Path | None = None,
    *,
    present: bool = False,
    pause_seconds: float = 0.0,
    live_report: str | Path | None = None,
) -> dict[str, Any]:
    """Run and assert the complete delivery acceptance scenario."""
    if pause_seconds < 0:
        raise ValueError("pause_seconds must be non-negative")
    session = create_delivery_session(output_dir, source_parquet, live_report=live_report)
    dates = session.prepared.dates
    if len(dates) < 2:
        raise ValueError("delivery scenario needs at least two dates")
    first, second = dates[:2]
    phase_results: dict[str, dict[str, Any]] = {}
    live_summary = _read_live_report_summary(live_report) if live_report else None

    def phase(name: str, result: dict[str, Any]) -> None:
        phase_results[name] = result
        if present:
            _present_phase(name, result, session, pause_seconds)

    if present:
        _present_wait("DAG交付演示准备", "输入来源与边界已确定，按回车开始")
        _present_preparation(session, live_summary, pause_seconds)
    phase("first", session.run(dates=[first], run_id="first"))
    _assert_statuses(phase_results["first"], first, {"snapshot": "success", "clean": "success", "aggregate": "success", "report": "success", "metadata": "success"})

    phase("repeat", session.run(dates=[first], run_id="repeat"))
    _assert_statuses(phase_results["repeat"], first, {node: "cached" for node in ("snapshot", "clean", "aggregate", "report", "metadata")})

    phase("new_date", session.run(dates=[first, second], run_id="new-date"))
    _assert_statuses(phase_results["new_date"], first, {node: "cached" for node in ("snapshot", "clean", "aggregate", "report", "metadata")})
    _assert_statuses(phase_results["new_date"], second, {node: "success" for node in ("snapshot", "clean", "aggregate", "report", "metadata")})

    phase("report_change", session.run(dates=[first, second], style="compact", run_id="report-change"))
    for day in (first, second):
        _assert_statuses(phase_results["report_change"], day, {"snapshot": "cached", "clean": "cached", "aggregate": "cached", "report": "success", "metadata": "cached"})
    assert phase_results["report_change"]["report"]["summary"]["cache_misses"] == 2

    session.revise_date(first, 11.71)
    phase("test_revision", session.run(dates=[first, second], style="compact", run_id="test-revision"))
    _assert_statuses(phase_results["test_revision"], first, {"snapshot": "success", "clean": "success", "aggregate": "success", "report": "success", "metadata": "cached"})
    _assert_statuses(phase_results["test_revision"], second, {node: "cached" for node in ("snapshot", "clean", "aggregate", "report", "metadata")})

    session.revise_date(first, "BAD_CLOSE", revision_kind="test_revision")
    phase("bad_value", session.run(dates=[first, second], style="compact", run_id="bad-value"))
    _assert_statuses(phase_results["bad_value"], first, {"snapshot": "success", "clean": "failed", "aggregate": "blocked", "report": "blocked", "metadata": "cached"})
    _assert_statuses(phase_results["bad_value"], second, {node: "cached" for node in ("snapshot", "clean", "aggregate", "report", "metadata")})
    assert phase_results["bad_value"]["status"] == "completed_with_errors"
    assert phase_results["bad_value"]["report"]["failures"]

    session.revise_date(first, 11.70, revision_kind="test_revision")
    phase("repaired", session.run(dates=[first, second], style="compact", run_id="repaired"))
    _assert_statuses(phase_results["repaired"], first, {node: "success" for node in ("snapshot", "clean", "aggregate", "report")})
    _assert_statuses(phase_results["repaired"], second, {node: "cached" for node in ("snapshot", "clean", "aggregate", "report", "metadata")})
    assert phase_results["repaired"]["report"]["tasks"][f"{first}::metadata"]["status"] == "cached"

    work_copy_fingerprints = {day: _file_fingerprint(path) for day, path in session.prepared.work_copies.items()}
    warm_process = _run_warm_subprocess(session.prepared.output_dir, style="compact", before=work_copy_fingerprints)
    assert warm_process["all_cached"] is True
    if present:
        _present_warm_phase(warm_process, session, pause_seconds)
    source_hash_unchanged = True
    if session.prepared.source_path:
        source_hash_unchanged = _file_fingerprint(Path(session.prepared.source_path))["sha256"] == session.prepared.source_sha256
    assert source_hash_unchanged

    delivery = {
        "schema_version": "1.0",
        "status": "passed",
        "stage_count": 9,
        "stages": [
            "准备/来源边界",
            "首日首次",
            "首日重复",
            "新增第二日",
            "报告参数变化",
            "隔离副本test_revision",
            "坏值注入",
            "修复后重跑",
            "跨进程warm cache",
        ],
        "created_at": iso_utc(),
        "source": {
            "kind": session.prepared.source_kind,
            "path": session.prepared.source_path,
            "readonly_copy": str(session.prepared.source_readonly_copy),
            "bytes": session.prepared.source_bytes,
            "sha256": session.prepared.source_sha256,
            "boundary": "source parquet is read-only; date copies are isolated and mutable only for test_revision",
            "receipt_validation": session.prepared.receipt_validation,
        },
        "dates": dates,
        "date_snapshots": {day: {"path": str(path), **_file_fingerprint(path)} for day, path in session.prepared.work_copies.items()},
        "graph": str(session.prepared.output_dir / "graph.json"),
        "graph_mermaid": str(session.prepared.output_dir / "graph.mmd"),
        "prepared_manifest": str(_manifest_path(session.prepared.output_dir)),
        "source_hash_unchanged_at_end": source_hash_unchanged,
        "warm_process": warm_process,
        "runs": {name: {"run_id": result["run_id"], "status": result["status"], "report_path": str(session.engine.store.runs_dir / f"{result['run_id']}.json"), "statuses": _statuses(result), "summary": result["report"]["summary"]} for name, result in phase_results.items()},
        "run_reports": {name: result["report"] for name, result in phase_results.items()},
        "assertions": {
            "first_then_repeat": True,
            "new_date_only_new_partition": True,
            "report_style_only_report_recomputed": True,
            "test_revision_only_date_and_downstream_recomputed": True,
            "bad_input_blocks_downstream_metadata_survives": True,
            "repair_recovers": True,
        },
        "live_report_read_only_summary": live_summary,
        "limits": "No factor, backtest, trade execution, or network call; live API取数与源快照读取是两回事。",
    }
    atomic_write_json(session.prepared.output_dir / "delivery.json", delivery)
    return delivery


def _read_live_report_summary(path: str | Path) -> dict[str, Any]:
    """Read only safe fields; this function never performs network access."""
    report = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(report, Mapping):
        raise ValueError("live report must be a JSON object")
    client = report.get("client") if isinstance(report.get("client"), Mapping) else {}
    allowed_client = {key: client[key] for key in ("mode", "sdk", "sdk_version", "has_credentials") if key in client}
    return {key: report[key] for key in ("status", "source", "symbol", "dates", "requests", "parquet_rows") if key in report} | {"client": allowed_client}


def _clear_screen() -> None:
    import os

    os.system("cls" if os.name == "nt" else "clear")


def _present_wait(title: str, message: str) -> None:
    _clear_screen()
    print(title)
    print(message)
    input("按回车继续：")


def _status_counts(result: Mapping[str, Any]) -> dict[str, int]:
    counts = {"success": 0, "cached": 0, "failed": 0, "blocked": 0}
    for task in result["report"]["tasks"].values():
        status = task.get("status")
        if status in counts:
            counts[status] += 1
    return counts


def _present_preparation(session: DeliverySession, live_summary: Mapping[str, Any] | None, pause_seconds: float) -> None:
    _clear_screen()
    print("DAG交付：准备/来源边界")
    print("来源：", session.prepared.source_kind, "；源文件只读；日期副本隔离")
    print("日期：", ", ".join(session.prepared.dates[:2]), "；快照数：", len(session.prepared.work_copies))
    if live_summary:
        print("上游真实取数：safe概要已读；本阶段未触发网络")
        print("上游状态/请求：", live_summary.get("status", "?"), "/", live_summary.get("requests", "未提供"))
    else:
        print("上游真实取数：未提供；本次使用当前来源，不触发网络")
    print("结果阅读等待：", pause_seconds, "秒")
    if pause_seconds:
        time.sleep(pause_seconds)


def _present_phase(name: str, result: Mapping[str, Any], session: DeliverySession, pause_seconds: float) -> None:
    _clear_screen()
    labels = {"first": "首日首次", "repeat": "首日重复", "new_date": "新增第二日", "report_change": "报告参数变化", "test_revision": "隔离副本 test_revision", "bad_value": "坏值注入", "repaired": "修复后重跑"}
    print(f"DAG交付：{labels.get(name, name)}")
    print("来源边界：", session.prepared.source_kind, "；不触发网络")
    print("实际状态：", result["status"])
    print("cache：命中", result["report"]["summary"]["cache_hits"], "miss", result["report"]["summary"]["cache_misses"])
    counts = _status_counts(result)
    print("任务汇总：success", counts["success"], "cached", counts["cached"], "failed", counts["failed"], "blocked", counts["blocked"])
    for day in result["report"]["dates"]:
        short = []
        for node in ("snapshot", "clean", "aggregate", "report", "metadata"):
            status = result["report"]["tasks"][f"{day}::{node}"]["status"]
            short.append(f"{node}={status}")
        print(str(day), " ".join(short))
    if name == "bad_value":
        print("失败隔离：metadata 成功/缓存；clean 失败；下游 blocked")
    if name == "test_revision":
        print("修订标记：test_revision，非供应商修订")
    print("结果阅读等待：", pause_seconds, "秒")
    if pause_seconds:
        time.sleep(pause_seconds)


def _present_warm_phase(warm_process: Mapping[str, Any], session: DeliverySession, pause_seconds: float) -> None:
    _clear_screen()
    print("DAG交付：跨进程warm cache")
    print("来源边界：prepared manifest + 现有日期副本；不重置副本；不触发网络")
    print("实际状态：", warm_process["status"], "；新 Python 子进程")
    print("任务汇总：全部 cached；数量", warm_process["task_count"])
    for day in session.prepared.dates[:2]:
        print(str(day), "snapshot=cached clean=cached aggregate=cached report=cached metadata=cached")
    print("结果阅读等待：", pause_seconds, "秒")
    if pause_seconds:
        time.sleep(pause_seconds)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-parquet", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--present", action="store_true")
    parser.add_argument("--pause-seconds", type=float, default=0.0)
    parser.add_argument("--live-report", type=Path)
    parser.add_argument("--warm-only", action="store_true")
    parser.add_argument("--style", default="compact")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if args.warm_only:
        warm = run_warm_only(args.output, style=args.style)
        print(json.dumps(warm, ensure_ascii=False))
        return 0
    delivery = run_delivery_scenario(
        args.output,
        args.source_parquet,
        present=args.present,
        pause_seconds=args.pause_seconds,
        live_report=args.live_report,
    )
    print(json.dumps({"status": delivery["status"], "delivery": "delivery.json", "source_kind": delivery["source"]["kind"]}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
