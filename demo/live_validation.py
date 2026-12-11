"""Bounded real-data DAG acceptance. No factor calculation or trading."""

from __future__ import annotations

import argparse
from collections.abc import Mapping
from datetime import date, datetime
import json
import hashlib
import math
import numbers
import os
from pathlib import Path
import re
import sys
import tempfile
import uuid

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common.canonical import atomic_write_json
from common.pandaai import PandaAIClient
from common.timeutils import iso_utc
from research_dag_cache.scripts.dag_cache import NodeExecutionError, ResearchDAGCache


ENV_KEYS = (
    "PANDA_DATA_USERNAME",
    "PANDA_DATA_PASSWORD",
    "PANDA_DATA_BASE_URL",
    "PANDA_DATA_TIMEOUT_SECONDS",
)
_MISSING = object()
_URL_RE = re.compile(r"(?i)\b(?:https?|wss?)://[^\s\"']+")


class LiveValidationError(RuntimeError):
    """A safe, stage-labelled preflight or acceptance error."""

    def __init__(self, phase: str, message: str) -> None:
        self.phase = phase
        super().__init__(message)


class SafeArgumentParser(argparse.ArgumentParser):
    """Do not echo arbitrary command-line text into an error message."""

    def error(self, message: str) -> None:
        raise LiveValidationError("parameters", "invalid command-line arguments")


def request_for_date(inputs, context):
    day = context["date"].replace("-", "")
    return {"start_date": day, "end_date": day}


def _parse_cli_date(value: str) -> date:
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except (TypeError, ValueError) as exc:
        raise argparse.ArgumentTypeError("dates must use YYYY-MM-DD") from exc


def _validate_args(args):
    try:
        parsed_dates = [
            item if isinstance(item, date) and not isinstance(item, datetime)
            else _parse_cli_date(str(item))
            for item in args.dates
        ]
    except (TypeError, ValueError, argparse.ArgumentTypeError) as exc:
        raise LiveValidationError("parameters", "dates must contain two YYYY-MM-DD values") from exc
    dates = sorted(set(parsed_dates))
    if len(dates) != 2 or (dates[1] - dates[0]).days > 7:
        raise LiveValidationError("parameters", "provide two different dates within 8 calendar days")
    if not isinstance(args.symbol, str) or not re.fullmatch(r"\d{6}\.(?:SZ|SH|BJ)", args.symbol):
        raise LiveValidationError("parameters", "provide exactly one A-share symbol")

    args.dates = [item.isoformat() for item in dates]
    args.output = Path(args.output)
    if args.output.exists() and not args.output.is_dir():
        raise LiveValidationError("parameters", "output path is not a directory")
    if args.cache_dir is not None:
        args.cache_dir = Path(args.cache_dir)
        if args.cache_dir.exists() and not args.cache_dir.is_dir():
            raise LiveValidationError("parameters", "cache-dir path is not a directory")
    if args.env_file is not None:
        env_file = Path(args.env_file).expanduser().resolve()
        project_root = ROOT.resolve()
        if env_file == project_root or project_root in env_file.parents:
            raise LiveValidationError("environment", "env file must be explicit and outside the project")
        if not env_file.is_file():
            raise LiveValidationError("environment", "external env file does not exist")
        args.env_file = env_file
    return args


def _validate_local_dependencies(*, require_env_parser: bool):
    """Prove local pandas/Parquet support before any SDK import or login."""
    try:
        import pandas as pd
    except Exception as exc:
        raise LiveValidationError("dependencies", "pandas is unavailable") from exc

    try:
        with tempfile.TemporaryDirectory(prefix="live-validation-") as directory:
            probe = Path(directory) / "probe.parquet"
            pd.DataFrame({"probe": [1]}).to_parquet(probe, index=False)
            roundtrip = pd.read_parquet(probe)
            if len(roundtrip) != 1:
                raise ValueError("Parquet probe returned an unexpected row count")
    except Exception as exc:
        raise LiveValidationError("dependencies", "pandas Parquet read/write support is unavailable") from exc

    if require_env_parser:
        try:
            from dotenv import dotenv_values  # noqa: F401
        except Exception as exc:
            raise LiveValidationError("dependencies", "python-dotenv is unavailable") from exc
    return pd


def _read_external_env(path: Path) -> dict[str, str]:
    """Read only an explicitly supplied, project-external env file."""
    try:
        from dotenv import dotenv_values

        values = dotenv_values(path, encoding="utf-8-sig", interpolate=False)
    except Exception as exc:
        raise LiveValidationError("environment", "external env file could not be read") from exc
    if not isinstance(values, Mapping):
        raise LiveValidationError("environment", "external env file has an invalid format")
    if not all(values.get(key) for key in ("PANDA_DATA_USERNAME", "PANDA_DATA_PASSWORD")):
        raise LiveValidationError(
            "environment",
            "external env file must contain PANDA_DATA_USERNAME and PANDA_DATA_PASSWORD",
        )
    return {
        key: str(values[key])
        for key in ENV_KEYS
        if values.get(key) is not None and str(values[key]) != ""
    }


def _inject_environment(values: Mapping[str, str]) -> dict[str, object]:
    previous: dict[str, object] = {}
    for key in ENV_KEYS:
        if key not in values:
            continue
        previous[key] = os.environ.get(key, _MISSING)
        os.environ[key] = values[key]
    return previous


def _restore_environment(previous: Mapping[str, object]) -> None:
    for key, value in previous.items():
        if value is _MISSING:
            os.environ.pop(key, None)
        else:
            os.environ[key] = str(value)


def _redact_error(exc: BaseException, *, client=None, env_values: Mapping[str, str] | None = None) -> str:
    message = str(exc) or type(exc).__name__
    if client is not None:
        redact = getattr(client, "redact_text", None)
        if callable(redact):
            try:
                message = redact(message)
            except Exception:
                pass
    message = _URL_RE.sub("<redacted-url>", message)
    for value in (env_values or {}).values():
        if value:
            message = message.replace(str(value), "<redacted>")
    message = re.sub(
        r"(?i)\b(PANDA_DATA_(?:USERNAME|PASSWORD|TOKEN|BASE_URL|TIMEOUT_SECONDS))\s*=\s*[^\s,;]+",
        r"\1=<redacted>",
        message,
    )
    return message[:500]


def _market_date(value) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if not isinstance(value, str):
        return None
    text = value.strip()
    for fmt in ("%Y%m%d", "%Y-%m-%d"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            pass
    try:
        return datetime.fromisoformat(text).date()
    except ValueError:
        return None


def _validate_daily_rows(rows, context_date, requested_symbol: str):
    if not isinstance(rows, list) or not rows:
        raise ValueError("get_stock_daily response data must be a non-empty list")
    expected_date = _market_date(context_date)
    if expected_date is None:
        raise ValueError("current context date is invalid")
    required = {"date", "symbol", "close"}
    seen: set[tuple[str, str]] = set()
    for index, row in enumerate(rows):
        if not isinstance(row, Mapping):
            raise ValueError(f"get_stock_daily row {index} is not an object")
        if not required <= set(row):
            raise ValueError(f"get_stock_daily row {index} lacks date/symbol/close")
        actual_date = _market_date(row["date"])
        if actual_date != expected_date:
            raise ValueError(f"get_stock_daily row {index} date does not match context date")
        if row["symbol"] != requested_symbol:
            raise ValueError(f"get_stock_daily row {index} symbol does not match the requested symbol")
        primary_key = (actual_date.isoformat(), str(row["symbol"]))
        if primary_key in seen:
            raise ValueError("get_stock_daily response contains duplicate date/symbol primary keys")
        seen.add(primary_key)
        close = row["close"]
        if isinstance(close, bool) or not isinstance(close, numbers.Number):
            raise ValueError(f"get_stock_daily row {index} close is not a finite number")
        try:
            finite = math.isfinite(float(close))
        except (TypeError, ValueError, OverflowError):
            finite = False
        if not finite:
            raise ValueError(f"get_stock_daily row {index} close is not a finite number")
    return rows


def validated_prices_node(client, symbol: str):
    """Validate the normalized SDK result before the DAG can persist it."""
    delegate = client.data_node(
        "get_stock_daily",
        kwargs={"symbol": symbol},
        request_builder=request_for_date,
    )

    def node(inputs, context):
        result = delegate(inputs, context)
        if not isinstance(result, Mapping):
            raise ValueError("get_stock_daily data node returned an invalid envelope")
        _validate_daily_rows(result.get("data"), context["date"], symbol)
        return result

    node.__name__ = "validated_get_stock_daily"
    node.__qualname__ = node.__name__
    node.__pandaai_data_node__ = True
    identity = getattr(delegate, "__cache_identity__", None)
    if callable(identity):
        # Keep the SDK/account/request identity from the bound data node.
        node.__cache_identity__ = identity
    else:
        node.__cache_identity__ = lambda: {
            "method": "get_stock_daily",
            "kwargs": {"symbol": symbol},
            "validation": "daily-v1",
        }
    return node


def _requested_symbol(context: Mapping) -> str:
    config = context.get("config")
    if isinstance(config, Mapping) and isinstance(config.get("symbol"), str):
        return config["symbol"]
    if isinstance(context.get("symbol"), str):
        return context["symbol"]
    raise ValueError("requested symbol is missing from the validation context")


def summarize(inputs, context):
    prices = inputs.get("prices") if isinstance(inputs, Mapping) else None
    if not isinstance(prices, Mapping):
        raise ValueError("live response envelope is missing")
    rows = prices.get("data")
    symbol = _requested_symbol(context)
    _validate_daily_rows(rows, context["date"], symbol)
    columns = sorted({str(key) for row in rows for key in row})
    return {"rows": len(rows), "columns": columns, "source_mode": prices.get("mode")}


def _cache_phase_stats(engine, result, phase: str, expected_dates: list[str], *, require_all_cached: bool = False,
                       cached_dates: tuple[str, ...] = ()) -> dict:
    report = result.get("report") if isinstance(result, Mapping) else None
    if not isinstance(report, Mapping) or report.get("status") != "completed":
        raise LiveValidationError("cache_integrity", f"{phase} DAG report did not complete")
    tasks = report.get("tasks")
    if not isinstance(tasks, Mapping):
        raise LiveValidationError("cache_integrity", f"{phase} DAG report has no task records")
    expected_ids = {f"{day}::{node}" for day in expected_dates for node in ("prices", "summary")}
    if set(tasks) != expected_ids:
        raise LiveValidationError("cache_integrity", f"{phase} DAG task plan is incomplete")

    cache_keys = {}
    valid_records = 0
    for task_id, task in tasks.items():
        if not isinstance(task, Mapping) or task.get("cache_enabled") is not True:
            raise LiveValidationError("cache_integrity", f"{phase} has a non-cacheable task")
        status = task.get("status")
        if status not in {"success", "cached"}:
            raise LiveValidationError("cache_integrity", f"{phase} has an unsuccessful task")
        key = task.get("cache_key")
        if not isinstance(key, str) or not re.fullmatch(r"[0-9a-f]{64}", key):
            raise LiveValidationError("cache_integrity", f"{phase} has an invalid cache key")
        cache_path = task.get("cache_path")
        expected_path = engine.store.path_for(key)
        if not isinstance(cache_path, str) or Path(cache_path).resolve() != expected_path.resolve():
            raise LiveValidationError("cache_integrity", f"{phase} cache path does not match its key")
        if engine.store.load(key) is None:
            raise LiveValidationError("cache_integrity", f"{phase} cache record failed integrity validation")
        valid_records += 1
        cache_keys[task_id] = key

    summary = report.get("summary")
    if not isinstance(summary, Mapping):
        raise LiveValidationError("cache_integrity", f"{phase} has no cache summary")
    observed_hits = sum(task.get("status") == "cached" for task in tasks.values())
    observed_misses = sum(task.get("status") == "success" for task in tasks.values())
    if summary.get("task_count") != len(expected_ids):
        raise LiveValidationError("cache_integrity", f"{phase} task count is inconsistent")
    if summary.get("cache_hits") != observed_hits or summary.get("cache_misses") != observed_misses:
        raise LiveValidationError("cache_integrity", f"{phase} cache hit/miss counts are inconsistent")
    if observed_hits + observed_misses != len(expected_ids):
        raise LiveValidationError("cache_integrity", f"{phase} cache accounting is incomplete")
    for day in cached_dates:
        for node in ("prices", "summary"):
            if tasks[f"{day}::{node}"].get("status") != "cached":
                raise LiveValidationError("cache_integrity", f"{phase} did not reuse cached date {day}")
    if require_all_cached and any(task.get("status") != "cached" for task in tasks.values()):
        raise LiveValidationError("cache_integrity", f"{phase} was expected to be entirely cached")
    expected_sdk_requests = sum(
        task.get("node_name") == "prices" and task.get("status") == "success"
        for task in tasks.values()
    )
    return {
        "task_count": len(expected_ids),
        "cache_hits": observed_hits,
        "cache_misses": observed_misses,
        "valid_cache_records": valid_records,
        "expected_valid_cache_records": len(expected_ids),
        "cache_records_complete": valid_records == len(expected_ids),
        "expected_sdk_requests": expected_sdk_requests,
        "cache_keys": cache_keys,
    }


def _safe_client_dict(client) -> dict | None:
    getter = getattr(client, "public_dict", None)
    if not callable(getter):
        return None
    try:
        public = getter()
    except Exception:
        return None
    if not isinstance(public, Mapping):
        return None
    allowed = ("mode", "sdk", "sdk_version", "base_url", "has_credentials", "credential_kind", "timeout",
               "simulation_reason")
    result = {key: public[key] for key in allowed if key in public}
    if isinstance(result.get("base_url"), str):
        result["base_url"] = _URL_RE.sub("<redacted-url>", result["base_url"])
    return result


def _write_failure_report(run_dir: Path | None, args, phase: str, error: str, client, cache_root, run_ids) -> Path | None:
    if run_dir is None:
        return None
    payload = {
        "status": "failed",
        "phase": phase,
        "checked_at": iso_utc(),
        "source": "live_panda_data",
        "symbol": getattr(args, "symbol", None),
        "dates": getattr(args, "dates", None),
        "error": error,
        "run_ids": dict(run_ids),
    }
    if client is not None:
        payload["client"] = _safe_client_dict(client)
    if cache_root is not None:
        payload["cache_dir"] = str(cache_root)
    try:
        return atomic_write_json(run_dir / "validation.json", payload)
    except Exception:
        return None


def _build_parser() -> argparse.ArgumentParser:
    parser = SafeArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path)
    parser.add_argument("--dates", nargs=2, type=_parse_cli_date, default=["2026-01-05", "2026-01-06"])
    parser.add_argument("--symbol", default="000001.SZ")
    parser.add_argument("--output", type=Path, default=ROOT / "artifacts" / "live")
    parser.add_argument("--cache-dir", type=Path, help="reuse a persistent DAG cache across processes")
    return parser


def main(argv=None) -> int:
    parser = _build_parser()
    args = None
    client = None
    env_values: dict[str, str] = {}
    previous_env: dict[str, object] = {}
    run_dir: Path | None = None
    cache_root: Path | None = None
    run_ids: dict[str, str] = {}
    phase = "parameters"
    try:
        args = _validate_args(parser.parse_args(argv))
        phase = "dependencies"
        pd = _validate_local_dependencies(require_env_parser=args.env_file is not None)
        phase = "environment"
        if args.env_file is not None:
            env_values = _read_external_env(args.env_file)
            previous_env = _inject_environment(env_values)

        run_dir = args.output / (datetime.now().strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:8])
        run_dir.mkdir(parents=True, exist_ok=False)
        cache_root = args.cache_dir if args.cache_dir is not None else run_dir / "dag"

        phase = "authentication"
        client = PandaAIClient.from_env(simulate_if_missing=False)
        engine = ResearchDAGCache(cache_root, pandaai=client)
        engine.register_node(
            "prices",
            validated_prices_node(client, args.symbol),
            code_version="sdk-prices-validated-v1",
        )
        engine.register_node(
            "summary",
            summarize,
            dependencies=["prices"],
            config={"symbol": args.symbol},
            code_version="summary-validated-v1",
        )

        def run_phase(name: str, phase_dates: list[str]):
            run_id = str(uuid.uuid4())
            run_ids[name] = run_id
            return engine.run_pipeline(dates=phase_dates, run_id=run_id, resume=False)

        phase = "sdk_result"
        initial = run_phase("initial", [args.dates[0]])
        requests_cold = client.request_count
        phase = "cache_integrity"
        initial_cache = _cache_phase_stats(engine, initial, "cold", [args.dates[0]])

        phase = "sdk_result"
        repeat = run_phase("repeat", [args.dates[0]])
        requests_repeat = client.request_count - requests_cold
        phase = "cache_integrity"
        repeat_cache = _cache_phase_stats(
            engine,
            repeat,
            "repeat",
            [args.dates[0]],
            require_all_cached=True,
        )
        if requests_repeat != 0:
            raise LiveValidationError("cache_integrity", "repeat must make zero SDK data requests")

        phase = "sdk_result"
        warm = run_phase("incremental", args.dates)
        requests_warm = client.request_count - requests_cold - requests_repeat
        phase = "cache_integrity"
        warm_cache = _cache_phase_stats(
            engine,
            warm,
            "warm",
            args.dates,
            cached_dates=(args.dates[0],),
        )
        if initial_cache["cache_keys"] != dict(repeat_cache["cache_keys"]):
            raise LiveValidationError("cache_integrity", "same-date cache keys changed across UUID run ids")
        warm_existing = {
            task_id: key
            for task_id, key in warm_cache["cache_keys"].items()
            if task_id.startswith(f"{args.dates[0]}::")
        }
        if initial_cache["cache_keys"] != warm_existing:
            raise LiveValidationError("cache_integrity", "incremental cache key changed for an existing date")
        if requests_cold != initial_cache["expected_sdk_requests"]:
            raise LiveValidationError("cache_integrity", "cold SDK request count disagrees with prices task status")
        if requests_warm != warm_cache["expected_sdk_requests"]:
            raise LiveValidationError("cache_integrity", "warm SDK request count disagrees with prices task status")

        phase = "result_validation"
        rows = []
        for day in args.dates:
            prices = warm["results"][day]["prices"]
            _validate_daily_rows(prices["data"], day, args.symbol)
            rows.extend(prices["data"])

        phase = "parquet"
        parquet_path = run_dir / "market_sample.parquet"
        pd.DataFrame(rows).to_parquet(parquet_path, index=False)
        parquet_sha256 = hashlib.sha256(parquet_path.read_bytes()).hexdigest()
        roundtrip = pd.read_parquet(parquet_path)
        if len(roundtrip) != len(rows) or len(rows) == 0:
            raise ValueError("Parquet roundtrip row count is invalid")

        phase = "report"
        cache_integrity = {
            "expected": {
                "all_phase_cache_records_valid": True,
                "same_date_keys_stable_across_uuid_runs": True,
                "repeat_all_tasks_cached": True,
                "repeat_sdk_requests": 0,
                "sdk_requests_equal_uncached_prices_tasks": True,
            },
            "observed": {
                "valid_records": sum(
                    item["valid_cache_records"] for item in (initial_cache, repeat_cache, warm_cache)
                ),
                "phase_records": {
                    name: item["valid_cache_records"]
                    for name, item in (("cold", initial_cache), ("repeat", repeat_cache), ("warm", warm_cache))
                },
            },
        }
        report = {
            "status": "passed",
            "checked_at": iso_utc(),
            "source": "live_panda_data",
            "symbol": args.symbol,
            "dates": args.dates,
            "client": _safe_client_dict(client),
            "run_ids": dict(run_ids),
            "requests": {"cold": requests_cold, "repeat": requests_repeat, "warm": requests_warm,
                          "initial": requests_cold, "incremental": requests_warm},
            "cache": {
                "mode": "cold_default" if args.cache_dir is None else "persistent",
                "root": str(cache_root),
                "phases": {"cold": initial_cache, "repeat": repeat_cache, "warm": warm_cache},
            },
            "cache_integrity": cache_integrity,
            "runs": {
                name: {
                    "run_id": run_ids[name],
                    "report_path": str(cache_root / "runs" / f"{run_ids[name]}.json"),
                    **dict(result["report"]["summary"]),
                }
                for name, result in (("initial", initial), ("repeat", repeat), ("incremental", warm))
            },
            "parquet_rows": len(roundtrip),
            "parquet_path": str(parquet_path),
            "parquet_sha256": parquet_sha256,
            "limits": "Two single-symbol historical queries. No production Alpha, backtest, or trade execution.",
        }
        report_path = atomic_write_json(run_dir / "validation.json", report)
        print(json.dumps({"status": "passed", "report": str(report_path), "requests": report["requests"],
                          "parquet_rows": len(roundtrip)}, ensure_ascii=False))
        return 0
    except SystemExit:
        raise
    except Exception as exc:
        failure_phase = exc.phase if isinstance(exc, LiveValidationError) else phase
        if isinstance(exc, NodeExecutionError):
            if exc.node_name == "prices":
                failure_phase = "sdk_result"
            elif exc.node_name == "summary":
                failure_phase = "result_validation"
        message = _redact_error(exc, client=client, env_values=env_values)
        failure_path = _write_failure_report(run_dir, args, failure_phase, message, client, cache_root, run_ids)
        output = {"status": "failed", "phase": failure_phase, "error": message}
        if failure_path is not None:
            output["report"] = str(failure_path)
        print(json.dumps(output, ensure_ascii=False), file=sys.stderr)
        return 1
    finally:
        _restore_environment(previous_env)


if __name__ == "__main__":
    raise SystemExit(main())
