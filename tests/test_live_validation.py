import copy
import io
import json
import os
from contextlib import redirect_stderr, redirect_stdout
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
import uuid

from research_dag_cache.scripts.dag_cache import NodeExecutionError, ResearchDAGCache


ROOT = Path(__file__).resolve().parents[1]
SPEC = spec_from_file_location("live_validation_under_test", ROOT / "demo" / "live_validation.py")
LIVE = module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(LIVE)


def parquet_dependencies_available():
    try:
        import pandas as pd
        pd.io.parquet.get_engine("auto")
    except Exception:
        return False
    return True


def row(day="20260105", symbol="000001.SZ", close=11.5):
    return {"date": day, "symbol": symbol, "close": close}


class FakeClient:
    def __init__(self, rows_by_day, *, timeout=17.0):
        self.rows_by_day = rows_by_day
        self.timeout = timeout
        self.request_count = 0

    def cache_identity(self):
        return {"mode": "live", "source": "fake-account", "sdk_version": "fake-1", "timeout": self.timeout}

    def public_dict(self):
        return {
            "mode": "live", "sdk": "fake", "sdk_version": "fake-1", "base_url": None,
            "has_credentials": True, "credential_kind": "password", "timeout": self.timeout,
            "simulation_reason": None,
        }

    def redact_text(self, value):
        return str(value).replace("unit-user", "<redacted>").replace("unit-password", "<redacted>")

    def data_node(self, method_name, *, kwargs=None, request_builder=None):
        self.assert_request = (method_name, dict(kwargs or {}), request_builder)

        def node(inputs, context):
            self.request_count += 1
            day = context["date"].replace("-", "")
            return {
                "method": method_name,
                "date": context["date"],
                "mode": "live",
                "data": copy.deepcopy(self.rows_by_day[day]),
            }

        node.__name__ = "fake_get_stock_daily"
        node.__pandaai_data_node__ = True
        node.__cache_identity__ = lambda: {
            "method": method_name,
            "kwargs": dict(kwargs or {}),
            "request_builder": "request_for_date-v1",
        }
        return node


def run_main(argv):
    stdout = io.StringIO()
    stderr = io.StringIO()
    with redirect_stdout(stdout), redirect_stderr(stderr):
        code = LIVE.main(argv)
    out = json.loads(stdout.getvalue()) if stdout.getvalue().strip() else None
    err = json.loads(stderr.getvalue()) if stderr.getvalue().strip() else None
    return code, out, err


class LiveValidationTests(unittest.TestCase):
    def test_daily_response_rejects_wrongday_symbol_duplicate_bool_nonfinite_and_empty(self):
        cases = {
            "wrongday": [row(day="20260106")],
            "wrongsymbol": [row(symbol="600519.SH")],
            "duplicate": [row(), row()],
            "bool": [row(close=True)],
            "nonfiniteclose": [row(close=float("nan"))],
            "empty": [],
        }
        context = {"date": "2026-01-05", "config": {"symbol": "000001.SZ"}}
        for name, rows in cases.items():
            with self.subTest(name=name):
                with self.assertRaises(ValueError):
                    LIVE.summarize({"prices": {"data": rows, "mode": "live"}}, context)

    def test_bad_response_is_not_cached_and_correct_retry_succeeds(self):
        client = FakeClient({"20260105": [row(day="20260106")]})
        with tempfile.TemporaryDirectory() as directory:
            cache_root = Path(directory) / "cache"
            engine = ResearchDAGCache(cache_root, pandaai=client)
            engine.register_node(
                "prices", LIVE.validated_prices_node(client, "000001.SZ"), code_version="sdk-prices-validated-v1"
            )
            engine.register_node(
                "summary", LIVE.summarize, dependencies=["prices"], config={"symbol": "000001.SZ"},
                code_version="summary-validated-v1"
            )
            with self.assertRaises(NodeExecutionError):
                engine.run_pipeline(dates=["2026-01-05"], run_id=str(uuid.uuid4()), resume=False)
            self.assertEqual(list((cache_root / "cache").glob("*.json")), [])

            client.rows_by_day["20260105"] = [row()]
            result = engine.run_pipeline(dates=["2026-01-05"], run_id=str(uuid.uuid4()), resume=False)
            self.assertEqual(result["status"], "completed")
            self.assertEqual(client.request_count, 2)
            self.assertEqual(len(list((cache_root / "cache").glob("*.json"))), 2)

    @unittest.skipUnless(parquet_dependencies_available(), "pandas with a Parquet engine is required")
    def test_persistent_cache_is_warm_across_instances_without_fixed_request_counts(self):
        rows = {"20260105": [row()], "20260106": [row(day="20260106", close=11.67)]}
        first_client = FakeClient(rows)
        second_client = FakeClient(rows)
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {}, clear=True):
            root = Path(directory)
            cache_dir = root / "persistent-cache"
            auth = Mock(side_effect=[first_client, second_client])
            with patch.object(LIVE.PandaAIClient, "from_env", auth):
                first_code, first_out, first_err = run_main([
                    "--output", str(root / "out-one"), "--cache-dir", str(cache_dir),
                ])
                second_code, second_out, second_err = run_main([
                    "--output", str(root / "out-two"), "--cache-dir", str(cache_dir),
                ])
            first_report = json.loads(Path(first_out["report"]).read_text(encoding="utf-8"))
            second_report = json.loads(Path(second_out["report"]).read_text(encoding="utf-8"))
        self.assertEqual((first_code, first_err), (0, None))
        self.assertEqual((second_code, second_err), (0, None))
        self.assertEqual(first_out["requests"], {"cold": 1, "repeat": 0, "warm": 1, "initial": 1, "incremental": 1})
        self.assertEqual(second_out["requests"], {"cold": 0, "repeat": 0, "warm": 0, "initial": 0, "incremental": 0})
        self.assertEqual(first_client.request_count, 2)
        self.assertEqual(second_client.request_count, 0)
        self.assertEqual(auth.call_count, 2)
        self.assertEqual(
            first_report["cache"]["phases"]["cold"]["cache_keys"],
            second_report["cache"]["phases"]["cold"]["cache_keys"],
        )
        self.assertTrue(second_report["cache_integrity"]["expected"]["all_phase_cache_records_valid"])
        self.assertTrue(second_report["cache"]["phases"]["warm"]["cache_records_complete"])
        run_ids = list(second_report["run_ids"].values())
        self.assertEqual(len(set(run_ids)), 3)
        for run_id in run_ids:
            uuid.UUID(run_id)

    def test_invalid_args_and_missing_dependency_fail_before_auth(self):
        auth = Mock(side_effect=AssertionError("authentication must not run"))
        with patch.object(LIVE.PandaAIClient, "from_env", auth):
            code, output, error = run_main(["--symbol", "not-a-symbol"])
        self.assertEqual(code, 1)
        self.assertIsNone(output)
        self.assertEqual(error["phase"], "parameters")
        auth.assert_not_called()

        auth.reset_mock()
        with patch.object(
            LIVE,
            "_validate_local_dependencies",
            side_effect=LIVE.LiveValidationError("dependencies", "pandas is unavailable"),
        ), patch.object(LIVE.PandaAIClient, "from_env", auth):
            code, output, error = run_main([])
        self.assertEqual(code, 1)
        self.assertIsNone(output)
        self.assertEqual(error["phase"], "dependencies")
        auth.assert_not_called()

    def test_external_env_injects_timeout_and_is_restored(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {}, clear=True):
            env_file = Path(directory) / ".env"
            env_file.write_text(
                "PANDA_DATA_USERNAME=unit-user\nPANDA_DATA_PASSWORD=unit-password\n"
                "PANDA_DATA_TIMEOUT_SECONDS=17\n",
                encoding="utf-8",
            )
            values = LIVE._read_external_env(env_file)
            previous = LIVE._inject_environment(values)
            self.assertEqual(os.environ["PANDA_DATA_TIMEOUT_SECONDS"], "17")
            self.assertEqual(os.environ["PANDA_DATA_USERNAME"], "unit-user")
            LIVE._restore_environment(previous)
            self.assertNotIn("PANDA_DATA_TIMEOUT_SECONDS", os.environ)
            self.assertNotIn("PANDA_DATA_USERNAME", os.environ)

    def test_auth_failure_redacts_env_values_and_url_query(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {}, clear=True):
            env_file = Path(directory) / ".env"
            env_file.write_text(
                "PANDA_DATA_USERNAME=unit-user\nPANDA_DATA_PASSWORD=unit-password\n"
                "PANDA_DATA_BASE_URL=https://unit-user:unit-password@example.invalid/api?token=unit-token\n",
                encoding="utf-8",
            )
            failure = RuntimeError(
                "login failed https://unit-user:unit-password@example.invalid/api?token=unit-token"
            )
            with patch.object(LIVE, "_validate_local_dependencies", return_value=None), \
                    patch.object(LIVE.PandaAIClient, "from_env", side_effect=failure):
                code, output, error = run_main(["--env-file", str(env_file)])
        self.assertEqual(code, 1)
        self.assertIsNone(output)
        self.assertEqual(error["phase"], "authentication")
        rendered = json.dumps(error)
        for secret in ("unit-user", "unit-password", "unit-token", "?token=", "https://"):
            self.assertNotIn(secret, rendered)
        partial = LIVE._redact_error(
            RuntimeError("SDK error https://<redacted>:<redacted>@example.invalid/api?token=unknown")
        )
        self.assertNotIn("https://", partial)
        self.assertNotIn("?token=unknown", partial)


if __name__ == "__main__":
    unittest.main()
