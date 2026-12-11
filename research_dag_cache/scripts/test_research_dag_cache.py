from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common.pandaai import PandaAIClient, PandaAIConfigurationError, to_jsonable  # noqa: E402
from research_dag_cache.scripts.dag_cache import (  # noqa: E402
    CycleError,
    MissingDependencyError,
    NodeExecutionError,
    ResearchDAGCache,
)


class ResearchDAGCacheTests(unittest.TestCase):
    def test_topology_missing_dependency_and_cycle_detection(self):
        with tempfile.TemporaryDirectory() as directory:
            engine = ResearchDAGCache(directory)
            engine.register_node("source", lambda: 1)
            engine.register_node("middle", lambda inputs, context: inputs["source"] + 1, dependencies=["source"])
            engine.register_node("sink", lambda inputs, context: inputs["middle"] + 1, dependencies=["middle"])
            self.assertEqual(engine.topological_order(["sink"]), ["source", "middle", "sink"])

            missing = ResearchDAGCache(Path(directory) / "missing")
            missing.register_node("sink", lambda: 1, dependencies=["unknown"])
            with self.assertRaises(MissingDependencyError):
                missing.topological_order()

            cycle = ResearchDAGCache(Path(directory) / "cycle")
            cycle.register_node("a", lambda: 1, dependencies=["b"])
            with self.assertRaises(CycleError):
                cycle.register_node("b", lambda: 1, dependencies=["a"])

    def test_cache_hits_dates_parameter_and_code_invalidation(self):
        with tempfile.TemporaryDirectory() as directory:
            engine = ResearchDAGCache(directory)
            calls = {"source": 0, "transform": 0}

            def source(inputs, context):
                calls["source"] += 1
                return {"date": context["date"], "value": 10}

            def transform(inputs, context):
                calls["transform"] += 1
                return {"value": inputs["source"]["value"] * context["params"].get("scale", 1)}

            engine.register_node("source", source, code_version="source-v1")
            engine.register_node("transform", transform, dependencies=["source"], code_version="transform-v1")
            first = engine.run_pipeline(
                targets=["transform"],
                dates=["2026-09-01", "2026-09-02"],
                params={"scale": 1},
                run_id="first",
            )
            self.assertEqual(first["report"]["summary"]["cache_hits"], 0)
            self.assertEqual(calls, {"source": 2, "transform": 2})

            second = engine.run_pipeline(
                targets=["transform"],
                dates=["2026-09-01", "2026-09-02"],
                params={"scale": 1},
                run_id="second",
            )
            self.assertEqual(second["report"]["summary"]["cache_hits"], 4)
            self.assertEqual(calls, {"source": 2, "transform": 2})

            changed_params = engine.run_pipeline(
                targets=["transform"],
                dates=["2026-09-01", "2026-09-02"],
                params={"scale": 2},
                run_id="changed-params",
            )
            self.assertEqual(changed_params["report"]["summary"]["cache_misses"], 4)
            self.assertEqual(calls, {"source": 4, "transform": 4})

            engine.register_node("source", source, code_version="source-v2")
            changed_code = engine.run_pipeline(
                targets=["transform"],
                dates=["2026-09-01", "2026-09-02"],
                params={"scale": 2},
                run_id="changed-code",
            )
            self.assertEqual(changed_code["report"]["summary"]["cache_misses"], 4)
            self.assertEqual(calls, {"source": 6, "transform": 6})

            invalidated = engine.invalidate("source", dates=["2026-09-01", "2026-09-02"], params={"scale": 2})
            self.assertEqual(invalidated["removed_count"], 8)
            after_invalidation = engine.run_pipeline(
                targets=["transform"],
                dates=["2026-09-01", "2026-09-02"],
                params={"scale": 2},
                run_id="after-invalidation",
            )
            self.assertEqual(after_invalidation["report"]["summary"]["cache_misses"], 4)
            self.assertEqual(calls, {"source": 8, "transform": 8})

    def test_retry_checkpoint_resume_and_run_log(self):
        with tempfile.TemporaryDirectory() as directory:
            engine = ResearchDAGCache(directory)
            calls = {"source": 0, "flaky": 0}
            state = {"allow": False}

            def source():
                calls["source"] += 1
                return "source-result"

            def flaky(inputs, context):
                calls["flaky"] += 1
                if not state["allow"]:
                    raise RuntimeError("temporary failure")
                return {"upstream": inputs["source"]}

            engine.register_node("source", source)
            engine.register_node("flaky", flaky, dependencies=["source"], retries=1)
            with self.assertRaises(NodeExecutionError):
                engine.run_pipeline(targets=["flaky"], run_id="resume-me", max_retries=0)
            failed = engine.inspect_run("resume-me")
            self.assertEqual(failed["status"], "failed")
            self.assertEqual(failed["tasks"]["__global__::flaky"]["attempts"], 1)
            self.assertEqual(calls, {"source": 1, "flaky": 1})

            state["allow"] = True
            resumed = engine.run_pipeline(targets=["flaky"], run_id="resume-me", max_retries=0)
            self.assertEqual(resumed["status"], "completed")
            self.assertEqual(calls, {"source": 1, "flaky": 2})
            self.assertTrue(any(event["event"] == "cache_hit" for event in resumed["report"]["events"]))
            self.assertTrue(any(event["event"] == "pipeline_completed" for event in resumed["report"]["events"]))

    def test_pandaai_environment_boundary_and_simulation(self):
        with patch.dict(os.environ, {}, clear=True):
            simulated = PandaAIClient.from_env()
            self.assertTrue(simulated.simulated)
            self.assertFalse(simulated.has_credentials)
            self.assertEqual(simulated.public_dict()["simulation_reason"], "credentials_missing")
            self.assertNotIn("password", repr(simulated).lower())
            self.assertEqual(simulated.get_trade_cal()["data"], [])
            with tempfile.TemporaryDirectory() as directory:
                engine = ResearchDAGCache(directory, pandaai=simulated)
                engine.register_node("probe", lambda inputs, context: context["pandaai"].public_dict())
                result = engine.run_pipeline(run_id="simulated")
                self.assertEqual(result["results"]["__global__"]["probe"]["mode"], "simulated")

        username = "unit-user"
        password = "unit-password"
        with patch.dict(
            os.environ,
            {
                "PANDA_DATA_USERNAME": username,
                "PANDA_DATA_PASSWORD": password,
                "PANDA_DATA_BASE_URL": "https://panda-data.example/api",
            },
            clear=True,
        ):
            with patch("common.pandaai.importlib.import_module", side_effect=ImportError):
                simulated_without_sdk = PandaAIClient.from_env()
            self.assertTrue(simulated_without_sdk.simulated)
            self.assertEqual(simulated_without_sdk.public_dict()["simulation_reason"], "sdk_unavailable")

        class FakeFrame:
            def to_dict(self, orient=None):
                self.orient = orient
                return [{"cal_date": "20260901", "is_open": 1}]

        class FakeSDK:
            __version__ = "0.0.12"
            init_calls = []

            @classmethod
            def init_token(cls, **kwargs):
                cls.init_calls.append(kwargs)
                return "test-token-never-printed"

            @classmethod
            def get_trade_cal(cls, **kwargs):
                cls.last_kwargs = kwargs
                return FakeFrame()

        with patch.dict(
            os.environ,
            {
                "PANDA_DATA_USERNAME": username,
                "PANDA_DATA_PASSWORD": password,
                "PANDA_DATA_BASE_URL": "https://panda-data.example/api",
            },
            clear=True,
        ), patch("common.pandaai.importlib.import_module", return_value=FakeSDK):
            live = PandaAIClient.from_env(simulate_if_missing=False)
            self.assertTrue(live.has_credentials)
            self.assertEqual(FakeSDK.init_calls[-1], {
                "username": username,
                "password": password,
                "base_url": "https://panda-data.example/api",
            })
            raw = live.get_trade_cal(start_date="20260901", end_date="20260901")
            self.assertIsInstance(raw, FakeFrame)
            self.assertEqual(to_jsonable(raw), [{"cal_date": "20260901", "is_open": 1}])
            safe_text = repr(live) + json.dumps(live.public_dict())
            self.assertNotIn(username, safe_text)
            self.assertNotIn(password, safe_text)

            with tempfile.TemporaryDirectory() as directory:
                engine = ResearchDAGCache(directory, pandaai=live)
                engine.register_node(
                    "calendar",
                    live.data_node("get_trade_cal", kwargs={"exchange": "SH"}),
                    code_version="calendar-v1",
                )
                result = engine.run_pipeline(
                    targets=["calendar"],
                    dates=["2026-09-01"],
                    run_id="live-adapter",
                )
                self.assertEqual(
                    result["results"]["2026-09-01"]["calendar"]["data"],
                    [{"cal_date": "20260901", "is_open": 1}],
                )
                self.assertEqual(FakeSDK.last_kwargs["exchange"], "SH")

        with patch.dict(
            os.environ,
            {
                "PANDA_DATA_USERNAME": username,
                "PANDA_DATA_PASSWORD": password,
            },
            clear=True,
        ), patch("common.pandaai.importlib.import_module", return_value=FakeSDK):
            PandaAIClient.from_env(simulate_if_missing=False)
            self.assertEqual(FakeSDK.init_calls[-1], {
                "username": username,
                "password": password,
            })

        with patch.dict(
            os.environ,
            {"PANDA_DATA_USERNAME": username},
            clear=True,
        ):
            with self.assertRaisesRegex(PandaAIConfigurationError, "provided together"):
                PandaAIClient.from_env(simulate_if_missing=False)

        with patch.dict(
            os.environ,
            {
                "PANDA_DATA_USERNAME": username,
                "PANDA_DATA_PASSWORD": password,
            },
            clear=True,
        ), patch("common.pandaai.importlib.import_module", side_effect=ImportError):
            with self.assertRaises(PandaAIConfigurationError):
                PandaAIClient.from_env(simulate_if_missing=False)


if __name__ == "__main__":
    unittest.main()
