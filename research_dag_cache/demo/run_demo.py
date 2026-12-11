from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common.pandaai import PandaAIClient, make_pandaai_data_node
from research_dag_cache.scripts.dag_cache import ResearchDAGCache


with tempfile.TemporaryDirectory() as directory:
    engine = ResearchDAGCache(Path(directory) / "cache", pandaai=PandaAIClient(simulated=True))

    def trade_cal_request(inputs, context):
        date_value = context["date"] or "20260105"
        compact_date = date_value.replace("-", "")
        return {
            "start_date": compact_date,
            "end_date": compact_date,
            "exchange": "SH",
        }

    def signal(inputs, context):
        data = inputs["trade_cal"]["data"]
        return {
            "date": context["date"],
            "signal": "hold",
            "calendar_rows": len(data) if isinstance(data, list) else 0,
        }

    engine.register_node(
        "trade_cal",
        make_pandaai_data_node("get_trade_cal", request_builder=trade_cal_request),
        code_version="demo-trade-cal-v1",
    )
    engine.register_node("signal", signal, dependencies=["trade_cal"], code_version="demo-signal-v1")
    result = engine.run_pipeline(
        targets=["signal"],
        start_date="2026-09-01",
        end_date="2026-09-02",
        params={"universe": "demo"},
        run_id="demo-run",
    )
    print(
        json.dumps(
            {
                "run_id": result["run_id"],
                "status": result["status"],
                "summary": result["report"]["summary"],
                "pandaai": engine.pandaai.public_dict(),
            },
            ensure_ascii=False,
        )
    )
