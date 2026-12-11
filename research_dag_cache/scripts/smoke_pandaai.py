"""Small credential-safe live smoke for the panda_data SDK.

The caller must inject PANDA_DATA_USERNAME/PANDA_DATA_PASSWORD into the
process environment before starting this script. This script never opens an
env file, writes credentials, or prints returned rows.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Mapping
from datetime import datetime
from pathlib import Path
from typing import Any

if __package__ in (None, ""):
    _ROOT = Path(__file__).resolve().parents[2]
    if str(_ROOT) not in sys.path:
        sys.path.insert(0, str(_ROOT))

from common.pandaai import PandaAIClient, to_jsonable  # noqa: E402


def _validate_date(value: str) -> str:
    try:
        datetime.strptime(value, "%Y%m%d")
    except ValueError as exc:
        raise argparse.ArgumentTypeError("date must use YYYYMMDD") from exc
    return value


def _request(method: str, start_date: str, end_date: str, exchange: str, symbol: str) -> dict[str, Any]:
    start = datetime.strptime(start_date, "%Y%m%d")
    end = datetime.strptime(end_date, "%Y%m%d")
    if end < start:
        raise ValueError("end-date must not be before start-date")
    if (end - start).days > 7:
        raise ValueError("smoke range is limited to 8 calendar days")

    if method == "get_trade_cal":
        return {"start_date": start_date, "end_date": end_date, "exchange": exchange}
    if not re.fullmatch(r"\d{6}\.(SZ|SH|BJ)", symbol):
        raise ValueError("get_stock_daily smoke accepts exactly one --symbol")
    return {"symbol": symbol, "start_date": start_date, "end_date": end_date}


def _result_summary(result: Any) -> dict[str, Any]:
    normalized = to_jsonable(result)
    if isinstance(normalized, list):
        rows = normalized
    elif isinstance(normalized, Mapping):
        rows = normalized.get("data") if isinstance(normalized.get("data"), list) else []
    else:
        rows = []
    columns = sorted(
        {
            str(key)
            for row in rows
            if isinstance(row, Mapping)
            for key in row.keys()
        }
    )
    return {
        "result_type": type(result).__name__,
        "row_count": len(rows),
        "columns": columns,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Run a small live panda_data smoke without printing data")
    parser.add_argument("--method", choices=("get_trade_cal", "get_stock_daily"), default="get_trade_cal")
    parser.add_argument("--start-date", type=_validate_date, default="20260105")
    parser.add_argument("--end-date", type=_validate_date, default="20260106")
    parser.add_argument("--exchange", default="SH")
    parser.add_argument("--symbol", default="000001.SZ")
    args = parser.parse_args()

    client: PandaAIClient | None = None
    try:
        request = _request(args.method, args.start_date, args.end_date, args.exchange, args.symbol)
        client = PandaAIClient.from_env(simulate_if_missing=False)
        result = client.call(args.method, **request)
        summary = _result_summary(result)
        if summary["row_count"] == 0:
            raise ValueError("empty response: authentication may work but data availability is unverified")
        output = {
            "status": "ok",
            "client": client.public_dict(),
            "method": args.method,
            "request": request,
            "result": summary,
        }
        print(json.dumps(output, ensure_ascii=False, sort_keys=True))
        return 0
    except Exception as exc:
        message = client.redact_text(str(exc)) if client is not None else "preflight or SDK authentication failed"
        print(
            json.dumps(
                {"status": "error", "error": message[:500]},
                ensure_ascii=False,
                sort_keys=True,
            ),
            file=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
