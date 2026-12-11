from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in __import__("sys").path:
    __import__("sys").path.insert(0, str(ROOT))

from common.pandaai import PandaAIClient  # noqa: E402
from research_dag_cache.scripts.dag_cache import (  # noqa: E402
    CycleError,
    NodeExecutionError,
    ResearchDAGCache,
)


class ResearchDAGCacheRegressionTests(unittest.TestCase):
    @staticmethod
    def _engine(directory: str | Path) -> ResearchDAGCache:
        return ResearchDAGCache(directory, pandaai=PandaAIClient(simulated=True))

    def test_fail_fast_false_blocks_dependents_and_limits_inputs(self):
        with tempfile.TemporaryDirectory() as directory:
            engine = self._engine(directory)
            calls: list[str] = []

            def bad():
                calls.append("bad")
                raise RuntimeError("upstream failed")

            def blocked(inputs, context):
                calls.append("blocked")
                return inputs

            def independent(inputs, context):
                self.assertEqual(inputs, {})
                calls.append("independent")
                return {"value": 3}

            def independent_child(inputs, context):
                self.assertEqual(set(inputs), {"independent"})
                calls.append("independent_child")
                return {"value": inputs["independent"]["value"] + 1}

            engine.register_node("bad", bad)
            engine.register_node("blocked", blocked, dependencies=["bad"])
            engine.register_node("independent", independent, code_version="reg-independent-v1")
            engine.register_node(
                "independent_child",
                independent_child,
                dependencies=["independent"],
                code_version="reg-independent-child-v1",
            )
            result = engine.run_pipeline(fail_fast=False, run_id="blocked-run")

            tasks = result["report"]["tasks"]
            self.assertEqual(result["status"], "completed_with_errors")
            self.assertEqual(tasks["__global__::bad"]["status"], "failed")
            self.assertEqual(tasks["__global__::blocked"]["status"], "blocked")
            self.assertEqual(tasks["__global__::independent"]["status"], "success")
            self.assertEqual(tasks["__global__::independent_child"]["status"], "success")
            self.assertNotIn("blocked", calls)
            self.assertEqual(result["results"]["__global__"]["independent_child"]["value"], 4)
            self.assertEqual(result["report"]["summary"]["blocked_tasks"], 1)

    def test_sibling_in_place_transform_cannot_mutate_shared_upstream_result(self):
        with tempfile.TemporaryDirectory() as directory:
            engine = self._engine(directory)

            def source():
                return {"values": [1]}

            def mutator(inputs, context):
                inputs["source"]["values"].append(2)
                return inputs["source"]

            def observer(inputs, context):
                return {"values": list(inputs["source"]["values"])}

            engine.register_node("source", source)
            engine.register_node("mutator", mutator, dependencies=["source"])
            engine.register_node("observer", observer, dependencies=["source"])
            result = engine.run_pipeline(run_id="sibling-copy")

            self.assertEqual(result["results"]["__global__"]["observer"], {"values": [1]})
            self.assertEqual(result["results"]["__global__"]["mutator"], {"values": [1, 2]})

    def test_cycle_registration_rolls_back_replaced_node(self):
        with tempfile.TemporaryDirectory() as directory:
            engine = self._engine(directory)
            engine.register_node("a", lambda: "original")
            engine.register_node("b", lambda inputs, context: inputs["a"], dependencies=["a"])
            original = engine.nodes["a"]

            with self.assertRaises(CycleError):
                engine.register_node("a", lambda: "replacement", dependencies=["b"])

            self.assertIs(engine.nodes["a"], original)
            self.assertEqual(engine.topological_order(["b"]), ["a", "b"])

    def test_result_hash_type_and_stable_closure_snapshot(self):
        with tempfile.TemporaryDirectory() as directory:
            engine = self._engine(directory)

            def make_node(configuration: str):
                state = {"calls": 0}

                def node():
                    state["calls"] += 1
                    return {"configuration": configuration, "calls": state["calls"], "tuple": (1, 2)}

                return node

            engine.register_node("node", make_node("A"))
            first = engine.run_pipeline(run_id="first")
            second = engine.run_pipeline(run_id="second")
            first_result = first["results"]["__global__"]["node"]
            second_result = second["results"]["__global__"]["node"]
            self.assertIsInstance(first_result["tuple"], list)
            self.assertEqual(first_result, second_result)
            self.assertEqual(second["report"]["summary"]["cache_hits"], 1)

            cache_path = Path(first["report"]["tasks"]["__global__::node"]["cache_path"])
            record = json.loads(cache_path.read_text(encoding="utf-8"))
            record["result"]["configuration"] = "tampered"
            cache_path.write_text(json.dumps(record), encoding="utf-8")
            repaired = engine.run_pipeline(run_id="repaired")
            self.assertEqual(repaired["report"]["summary"]["cache_misses"], 1)
            self.assertEqual(repaired["results"]["__global__"]["node"]["calls"], 2)

            engine.register_node("node", make_node("B"))
            changed_closure = engine.run_pipeline(run_id="changed-closure")
            self.assertEqual(changed_closure["results"]["__global__"]["node"]["configuration"], "B")
            self.assertEqual(changed_closure["report"]["summary"]["cache_misses"], 1)

            opaque_value = object()

            def opaque():
                return opaque_value

            with self.assertRaisesRegex(ValueError, "opaque callable"):
                engine.register_node("opaque", opaque)
            engine.register_node("opaque", opaque, input_fingerprint="opaque-v1")

    def test_node_params_only_recompute_selected_report(self):
        with tempfile.TemporaryDirectory() as directory:
            engine = self._engine(directory)
            calls = {"source": 0, "signal": 0, "report": 0}

            def source(inputs, context):
                self.assertEqual(inputs, {})
                self.assertEqual(context["params"], {})
                calls["source"] += 1
                return {"value": 10}

            def signal(inputs, context):
                self.assertEqual(set(inputs), {"source"})
                self.assertEqual(context["params"], {})
                calls["signal"] += 1
                return {"value": inputs["source"]["value"] + 1}

            def report(inputs, context):
                self.assertEqual(set(inputs), {"signal"})
                self.assertEqual(set(context["params"]), {"format"})
                calls["report"] += 1
                return {"format": context["params"]["format"], "value": inputs["signal"]["value"]}

            engine.register_node("source", source, params=[], code_version="reg-source-v1")
            engine.register_node(
                "signal",
                signal,
                dependencies=["source"],
                params=[],
                code_version="reg-signal-v1",
            )
            engine.register_node(
                "report",
                report,
                dependencies=["signal"],
                params=["format"],
                code_version="reg-report-v1",
            )
            first = engine.run_pipeline(
                params={"format": "json", "unused": 1},
                node_params={"report": {"format": "json"}},
                targets=["report"],
                run_id="report-json",
            )
            second = engine.run_pipeline(
                params={"format": "json", "unused": 999},
                node_params={"report": {"format": "csv"}},
                targets=["report"],
                run_id="report-csv",
            )
            self.assertEqual(calls, {"source": 1, "signal": 1, "report": 2})
            self.assertEqual(first["results"]["__global__"]["report"]["format"], "json")
            self.assertEqual(second["results"]["__global__"]["report"]["format"], "csv")
            self.assertEqual(second["report"]["summary"]["cache_hits"], 2)
            self.assertEqual(second["report"]["summary"]["cache_misses"], 1)

    def test_retry_resume_keeps_failure_history_and_plan_validation(self):
        with tempfile.TemporaryDirectory() as directory:
            engine = self._engine(directory)
            state = {"allow": False}

            def flaky():
                if not state["allow"]:
                    raise RuntimeError("temporary")
                return {"ok": True}

            engine.register_node("flaky", flaky)
            with self.assertRaises(NodeExecutionError):
                engine.run_pipeline(run_id="resume", max_retries=0)
            failed = engine.inspect_run("resume")
            self.assertEqual(len(failed["failures"]), 1)
            self.assertEqual(failed["tasks"]["__global__::flaky"]["status"], "failed")

            state["allow"] = True
            resumed = engine.run_pipeline(run_id="resume", max_retries=0)
            task = resumed["report"]["tasks"]["__global__::flaky"]
            self.assertEqual(resumed["status"], "completed")
            self.assertEqual(len(resumed["report"]["failures"]), 1)
            self.assertEqual([item["status"] for item in task["attempt_history"]], ["error", "success"])

            with self.assertRaisesRegex(ValueError, "targets"):
                engine.run_pipeline(run_id="resume", targets=[])

    def test_noncache_dates_partial_invalidation_interrupt_and_graph_export(self):
        with tempfile.TemporaryDirectory() as directory:
            engine = self._engine(directory)
            calls = {"side": 0, "dated": 0}

            def side_effect():
                calls["side"] += 1
                return {"call": calls["side"]}

            def dated(inputs, context):
                calls["dated"] += 1
                return {"date": context["date"]}

            engine.register_node("side", side_effect, cache=False)
            engine.register_node("dated", dated)
            first = engine.run_pipeline(dates=["2026-09-01"], run_id="side-first")
            second = engine.run_pipeline(dates=["2026-09-01", "2026-09-02"], run_id="side-second")
            self.assertEqual(calls, {"side": 3, "dated": 2})
            self.assertEqual(first["report"]["tasks"]["2026-09-01::side"]["cache_hit"], False)
            self.assertEqual(second["report"]["summary"]["cache_hits"], 1)
            self.assertEqual(second["report"]["incremental"]["new_dates"], ["2026-09-02"])

            removed = engine.invalidate("dated", dates=["2026-09-01"])
            self.assertEqual(removed["removed_count"], 1)
            third = engine.run_pipeline(dates=["2026-09-01"], run_id="dated-after-invalidate")
            self.assertEqual(third["report"]["summary"]["cache_misses"], 1)

            graph_json = engine.export_graph_json(Path(directory) / "graph.json")
            graph_mmd = engine.export_graph_mermaid(Path(directory) / "graph.mmd")
            self.assertTrue(graph_json.exists())
            self.assertIn("graph TD", graph_mmd.read_text(encoding="utf-8"))
            self.assertIn('"nodes"', graph_json.read_text(encoding="utf-8"))

            interrupt_engine = self._engine(Path(directory) / "interrupt")

            def interrupt():
                raise KeyboardInterrupt()

            interrupt_engine.register_node("interrupt", interrupt)
            with self.assertRaises(KeyboardInterrupt):
                interrupt_engine.run_pipeline(run_id="interrupt-run")
            interrupted = interrupt_engine.inspect_run("interrupt-run")
            self.assertEqual(interrupted["status"], "interrupted")
            self.assertEqual(interrupted["tasks"]["__global__::interrupt"]["status"], "interrupted")
            self.assertIsNotNone(interrupted["tasks"]["__global__::interrupt"]["duration"])

    def test_pandaai_identity_is_part_of_data_node_key(self):
        with tempfile.TemporaryDirectory() as directory:
            client = PandaAIClient(simulated=True)
            namespace = {"value": "mock-a"}

            def data_node():
                return {"source": namespace["value"]}

            data_node.__pandaai_data_node__ = True
            data_node.__cache_identity__ = lambda: {"method": "get_demo", "args": []}
            client.cache_identity = lambda: {"mode": namespace["value"]}
            engine = ResearchDAGCache(directory, pandaai=client)
            engine.register_node("data", data_node)
            first = engine.run_pipeline(run_id="data-a")
            namespace["value"] = "mock-b"
            second = engine.run_pipeline(run_id="data-b")
            self.assertNotEqual(
                first["report"]["tasks"]["__global__::data"]["cache_key"],
                second["report"]["tasks"]["__global__::data"]["cache_key"],
            )
            self.assertEqual(second["report"]["summary"]["cache_misses"], 1)
            self.assertTrue(second["report"]["tasks"]["__global__::data"]["pandaai_identity_fingerprint"])


if __name__ == "__main__":
    unittest.main()
