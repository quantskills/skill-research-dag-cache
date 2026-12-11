from __future__ import annotations

import json
import hashlib
from pathlib import Path
import tempfile

from demo.dag_delivery import (
    create_delivery_session,
    run_delivery_scenario,
)


def test_delivery_scenario_covers_cache_isolation_and_recovery():
    with tempfile.TemporaryDirectory() as directory:
        delivery = run_delivery_scenario(directory)

        assert delivery["status"] == "passed"
        assert delivery["stage_count"] == 9
        assert delivery["source"]["kind"] == "synthetic_cleanroom"
        assert Path(delivery["graph"]).is_file()
        assert Path(directory, "delivery.json").is_file()
        assert len(delivery["date_snapshots"]) == 2

        first = delivery["run_reports"]["first"]
        repeat = delivery["run_reports"]["repeat"]
        assert first["summary"]["cache_misses"] == 5
        assert repeat["summary"]["cache_hits"] == 5
        assert all(status == "cached" for status in delivery["runs"]["repeat"]["statuses"].values())

        changed = delivery["run_reports"]["report_change"]
        assert changed["summary"]["cache_hits"] == 8
        assert changed["summary"]["cache_misses"] == 2
        assert changed["tasks"]["2026-09-07::report"]["status"] == "success"
        assert changed["tasks"]["2026-09-07::aggregate"]["status"] == "cached"
        assert changed["tasks"]["2026-09-07::metadata"]["status"] == "cached"

        bad = delivery["run_reports"]["bad_value"]
        assert bad["tasks"]["2026-09-07::clean"]["status"] == "failed"
        assert bad["tasks"]["2026-09-07::aggregate"]["status"] == "blocked"
        assert bad["tasks"]["2026-09-07::report"]["status"] == "blocked"
        assert bad["tasks"]["2026-09-07::metadata"]["status"] == "cached"
        assert all(bad["tasks"][f"2026-09-08::{node}"]["status"] == "cached" for node in ("snapshot", "clean", "aggregate", "report", "metadata"))
        assert not any(item["node_name"] == "clean" and item["date"] == "2026-09-07" for item in bad.get("successful_cache_records", []))

        repaired = delivery["run_reports"]["repaired"]
        assert repaired["status"] == "completed"
        assert repaired["tasks"]["2026-09-07::clean"]["status"] == "success"
        assert all(repaired["tasks"][f"2026-09-08::{node}"]["status"] == "cached" for node in ("snapshot", "clean", "aggregate", "report", "metadata"))
        assert delivery["warm_process"]["all_cached"] is True
        assert delivery["warm_process"]["task_count"] == 10
        assert delivery["warm_process"]["status_counts"] == {"success": 0, "cached": 10, "failed": 0, "blocked": 0}
        assert delivery["warm_process"]["work_copies_unchanged"] is True
        assert delivery["source_hash_unchanged_at_end"] is True


def test_disk_cache_is_reused_by_a_new_engine_instance():
    with tempfile.TemporaryDirectory() as directory:
        first_session = create_delivery_session(directory)
        first = first_session.run(dates=["2026-09-07"], run_id="disk-first")
        assert first["report"]["summary"]["cache_misses"] == 5

        second_session = create_delivery_session(directory)
        second = second_session.run(dates=["2026-09-07"], run_id="disk-second")
        assert second["report"]["summary"]["cache_hits"] == 5
        assert all(status == "cached" for status in second["report"]["tasks"].values() for status in [status["status"]])

        graph = json.loads(Path(directory, "graph.json").read_text(encoding="utf-8"))
        nodes = {node["name"]: node for node in graph["nodes"]}
        assert nodes["metadata"]["params"] == []
        assert nodes["metadata"]["input_fingerprint_descriptor"]["kind"] == "none"
        assert nodes["report"]["params"] == ["style"]
        assert {tuple(edge.values()) for edge in graph["edges"]} >= {
            ("snapshot", "clean"),
            ("clean", "aggregate"),
            ("aggregate", "report"),
        }


def test_provided_parquet_needs_matching_live_receipt_for_live_label(tmp_path):
    import pandas as pd

    source = tmp_path / "market_sample.parquet"
    pd.DataFrame([
        {"date": "20260907", "symbol": "000001.SZ", "close": 11.70},
        {"date": "20260908", "symbol": "000001.SZ", "close": 11.78},
    ]).to_parquet(source, index=False)
    source_hash = hashlib.sha256(source.read_bytes()).hexdigest()
    ordinary = create_delivery_session(tmp_path / "ordinary", source)
    assert ordinary.prepared.source_kind == "provided_snapshot"

    receipt = tmp_path / "live-receipt.json"
    receipt.write_text(json.dumps({
        "status": "passed",
        "source": "live_panda_data",
        "parquet_path": str(source.resolve()),
        "parquet_sha256": source_hash,
        "dates": ["2026-09-07", "2026-09-08"],
        "parquet_rows": 2,
    }), encoding="utf-8")
    session = create_delivery_session(tmp_path / "live", source, live_report=receipt)
    assert session.prepared.source_kind == "live_source_snapshot"
