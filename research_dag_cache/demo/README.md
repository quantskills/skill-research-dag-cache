# Demo

From the workspace root:

```text
python research_dag_cache/demo/run_demo.py
```

The demo runs two dates with a two-node DAG in a temporary directory. Its
first node calls `get_trade_cal` through a deliberately simulated PandaAI
data-node adapter. Injecting credentials does not change this offline demo and
it never makes a network request. Use the explicit live smoke below for real data.

For a real SDK smoke, inject `PANDA_DATA_USERNAME` and
`PANDA_DATA_PASSWORD` from an external secret/env-file mechanism, then run:

```text
python research_dag_cache/scripts/smoke_pandaai.py --method get_trade_cal --start-date 20260105 --end-date 20260106
```

The smoke prints only safe metadata and result shape. It does not save or
print credentials or returned rows. Use `--method get_stock_daily` with one
symbol for the alternate small smoke path.
