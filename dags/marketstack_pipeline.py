import os
from datetime import datetime, timedelta, date
from pathlib import Path

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator

PROJECT_ROOT = "/opt/airflow"          # db.py / ingest.py use relative path data/raw, so chdir first
MONTHLY_CREDITS = 100                  # free plan quota
SAFETY_MARGIN = 10                     # keep a buffer
INITIAL_CREDITS_USED = 50              # initial ingestion already used (confirm with Part A)
KNOWN_MISSING_CLOSE = 70               # known gaps in the initial raw data (kept as-is)
MAX_MISSING_CLOSE_RATIO = 0.02         # above 2% is treated as abnormal

CREATE_RUNS_TABLE = """
CREATE TABLE IF NOT EXISTS pipeline_runs (
    id BIGSERIAL PRIMARY KEY,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    status TEXT,
    started_at TIMESTAMPTZ,
    ended_at TIMESTAMPTZ,
    duration_sec NUMERIC(12, 3),
    rows_loaded BIGINT,
    api_credits_used INT NOT NULL DEFAULT 0,
    logged_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
"""


def _prepare():
    os.chdir(PROJECT_ROOT)


MODES = ["bootstrap", "incremental", "load_only"]


def _symbols(ctx):
    """Requested symbols; an empty list means the full 25-symbol universe."""
    from src import ingest
    return list(ctx["params"]["symbols"]) or ingest.get_symbols()


def _bootstrap_plan(ctx):
    """Raw files the initial download would still have to fetch (1 credit each).

    The EOD file name matches the one ingest_eod_batch writes, so the estimate
    equals the number of requests that will really be sent.
    """
    from src import ingest
    _prepare()
    d_from = ctx["params"]["date_from"] or ingest.DATE_FROM
    d_to = ctx["params"]["date_to"] or ingest.DATE_TO
    if date.fromisoformat(d_from) > date.fromisoformat(d_to):
        raise AirflowFailException(f"date_from {d_from} is after date_to {d_to}")
    raw = Path("data/raw")
    symbols = _symbols(ctx)
    tickers = [s for s in symbols if not (raw / "tickers" / f"{s}.json").exists()]
    eod = [s for s in symbols
           if not (raw / "eod" / f"{s}_{d_from}_{d_to}.json").exists()]
    return tickers, eod, d_from, d_to


def _has_weekday(start, end):
    return any((start + timedelta(days=i)).weekday() < 5
               for i in range((end - start).days + 1))


def _incremental_plan(ctx):
    """Split symbols by what an incremental run would do (1 credit per symbol fetched).

    fetch        : saved data ends before date_to and the gap contains a weekday
    up_to_date   : nothing new can exist, so no API call is made
    no_baseline  : no saved EOD file yet; incremental needs a bootstrap first
    """
    from src import ingest
    _prepare()
    end = date.fromisoformat(ctx["params"]["date_to"] or ctx["ds"])
    fetch, up_to_date, no_baseline = [], [], []
    for s in _symbols(ctx):
        latest = ingest.get_latest_saved_eod_date(s)
        if latest is None:
            no_baseline.append(s)
        elif _has_weekday(date.fromisoformat(latest) + timedelta(days=1), end):
            fetch.append(s)
        else:
            up_to_date.append(s)
    return fetch, up_to_date, no_baseline, end.isoformat()


def branch_fn(**ctx):
    """Route the run by ingestion_mode; load_only never touches the API."""
    mode = ctx["params"]["ingestion_mode"]
    if mode == "bootstrap":
        return "credit_guard_bootstrap"
    if mode == "incremental":
        return "credit_guard_incremental"
    return "skip_ingest"


def credit_guard_fn(mode, **ctx):
    """Estimate the credits this run needs and stop before any API request if over budget."""
    from src import db
    if mode == "bootstrap":
        tickers, eod, _, _ = _bootstrap_plan(ctx)
        n = len(tickers) + len(eod)
        detail = f"{len(tickers)} ticker + {len(eod)} EOD files to download"
    else:
        fetch, up_to_date, no_baseline, _ = _incremental_plan(ctx)
        if no_baseline:
            raise AirflowFailException(
                f"No saved EOD data for {no_baseline}. "
                "Run ingestion_mode=bootstrap for these symbols first."
            )
        n = len(fetch)
        detail = f"{len(fetch)} symbols to update, {len(up_to_date)} already up to date"
    with db.get_connection() as conn, conn.cursor() as cur:
        cur.execute(CREATE_RUNS_TABLE)
        cur.execute(
            """
            SELECT COALESCE(SUM(api_credits_used), 0) FROM pipeline_runs
            WHERE date_trunc('month', started_at) = date_trunc('month', now())
            """
        )
        used = int(ctx["params"]["credits_already_used"]) + int(cur.fetchone()[0])
    limit = MONTHLY_CREDITS - SAFETY_MARGIN
    print(f"[{mode}] {detail}. Credits used so far: {used}; this run needs: {n}; limit: {limit}")
    if used + n > limit:
        raise AirflowFailException(f"Credit budget exceeded: {used}+{n} > {limit}")


def _client():
    from src.api_client import MarketstackClient
    return MarketstackClient()


def ingest_tickers_fn(**ctx):
    """Initial download of ticker/company metadata (one JSON per symbol)."""
    from src import ingest
    tickers, _, _, _ = _bootstrap_plan(ctx)
    if not tickers:
        return {"credits": 0, "files": 0}
    saved = ingest.ingest_ticker_batch(_client(), symbols=tickers)
    return {"credits": len(saved), "files": len(saved)}


def ingest_initial_eod_fn(**ctx):
    """Initial download of historical EOD data for the requested window."""
    from src import ingest
    _, eod, d_from, d_to = _bootstrap_plan(ctx)
    if not eod:
        return {"credits": 0, "files": 0}
    saved = ingest.ingest_eod_batch(_client(), symbols=eod, date_from=d_from, date_to=d_to)
    return {"credits": len(saved), "files": len(saved)}


def ingest_incremental_eod_fn(**ctx):
    """Fetch EOD data after each symbol's latest saved date, up to date_to."""
    from src import ingest
    fetch, _, no_baseline, end = _incremental_plan(ctx)
    if no_baseline:
        raise AirflowFailException(f"No saved EOD data for {no_baseline}; bootstrap first.")
    if not fetch:
        return {"credits": 0, "files": 0}
    client = _client()
    saved = [ingest.ingest_eod_incremental(client, s, date_to=end) for s in fetch]
    return {"credits": len(fetch), "files": sum(1 for f in saved if f)}


def _require_raw(loader):
    """Run a loader and turn a missing-raw-data error into an actionable message."""
    try:
        return loader()
    except FileNotFoundError as e:
        raise AirflowFailException(
            f"{e} Trigger with ingestion_mode=bootstrap to download it, "
            "or copy data/raw from the initial download."
        )


def load_tickers_fn(**_):
    from src import db
    _prepare()
    with db.get_connection() as conn:
        return _require_raw(lambda: db.load_tickers(conn))


def load_eod_fn(**_):
    from src import db
    _prepare()
    with db.get_connection() as conn:
        return _require_raw(lambda: db.load_eod_data(conn))


def quality_fn(**_):
    from src import db
    _prepare()
    with db.get_connection() as conn:
        r = db.run_quality_checks(conn)

    total = r["eod_prices"]
    if total == 0:
        raise AirflowFailException("eod_prices is empty")
    if r["duplicate_eod_keys"] != 0:
        raise AirflowFailException("Duplicate (ticker, date) rows found")

    ratio = r["missing_close"] / total
    if ratio > MAX_MISSING_CLOSE_RATIO:
        raise AirflowFailException(f"missing close ratio too high: {ratio:.2%}")
    if r["missing_close"] > KNOWN_MISSING_CLOSE:
        print(f"WARNING: {r['missing_close']} missing close "
              f"(known baseline {KNOWN_MISSING_CLOSE}); new data may add gaps.")
    if r["missing_close"] != r["missing_adj_close"]:
        print("WARNING: missing close and adj_close counts differ.")

    r["missing_close_ratio"] = round(ratio, 4)
    return r


def log_metrics_fn(**ctx):
    """Write per-task duration/status/rows/credits to pipeline_runs, plus end-to-end total."""
    from src import db
    dag_run, ti = ctx["dag_run"], ctx["ti"]
    rows, starts, ends = [], [], []
    task_instances = [
        task_instance
        for task_instance in dag_run.get_task_instances()
        if task_instance.task_id != ti.task_id
    ]

    for t in task_instances:
        out = ti.xcom_pull(task_ids=t.task_id)
        rows_loaded = None
        credits = 0
        if isinstance(out, int):
            rows_loaded = out
        elif isinstance(out, dict):
            rows_loaded = out.get("eod_prices")
            credits = out.get("credits", 0)
        if t.start_date:
            starts.append(t.start_date)
        if t.end_date:
            ends.append(t.end_date)
        rows.append((dag_run.run_id, t.task_id, t.state, t.start_date, t.end_date,
                     t.duration, rows_loaded, credits))

    if starts and ends:
        total = (max(ends) - min(starts)).total_seconds()
        failed_states = {"failed", "upstream_failed"}
        pipeline_status = (
            "failed"
            if any(t.state in failed_states for t in task_instances)
            else "success"
        )
        rows.append((dag_run.run_id, "__pipeline_total__", pipeline_status,
                     min(starts), max(ends), total, None, 0))

    with db.get_connection() as conn, conn.cursor() as cur:
        cur.execute(CREATE_RUNS_TABLE)
        cur.executemany(
            """
            INSERT INTO pipeline_runs
            (run_id, task_id, status, started_at, ended_at, duration_sec,
             rows_loaded, api_credits_used)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
            """,
            rows,
        )


with DAG(
    dag_id="marketstack_pipeline",
    description="Marketstack bootstrap/incremental/load_only ingest -> Postgres load -> quality check -> metrics",
    start_date=datetime(2026, 11, 1),
    schedule=None,                 # manual trigger to protect the free-tier quota
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    params={
        "ingestion_mode": Param(
            "load_only", type="string", enum=MODES,
            description="bootstrap = initial tickers + EOD download; "
                        "incremental = EOD after each symbol's latest saved date; "
                        "load_only = no API calls (0 credits)"),
        "symbols": Param(
            [], type="array",
            description="Symbols included in the API request; empty = all 25 "
                        "(24 stocks + SPY)"),
        "date_from": Param(
            "2026-01-01", type="string",
            description="Bootstrap start date YYYY-MM-DD"),
        "date_to": Param(
            None, type=["null", "string"],
            description="Bootstrap or incremental end date YYYY-MM-DD; empty = "
                        "2026-11-19 for bootstrap, the run date for incremental"),
        "credits_already_used": Param(
            INITIAL_CREDITS_USED, type="integer", minimum=0,
            description="Credits already spent this month outside this DAG "
                        "(0 for a fresh API key)"),
    },
    tags=["marketstack"],
) as dag:

    branch = BranchPythonOperator(task_id="branch_ingestion_mode", python_callable=branch_fn)
    guard_bootstrap = PythonOperator(task_id="credit_guard_bootstrap",
                                     python_callable=credit_guard_fn,
                                     op_kwargs={"mode": "bootstrap"})
    ingest_tickers = PythonOperator(task_id="ingest_tickers", python_callable=ingest_tickers_fn)
    ingest_initial_eod = PythonOperator(task_id="ingest_initial_eod",
                                        python_callable=ingest_initial_eod_fn)
    guard_incremental = PythonOperator(task_id="credit_guard_incremental",
                                       python_callable=credit_guard_fn,
                                       op_kwargs={"mode": "incremental"})
    ingest_incremental_eod = PythonOperator(task_id="ingest_incremental_eod",
                                            python_callable=ingest_incremental_eod_fn)
    skip_ingest = EmptyOperator(task_id="skip_ingest")

    load_tickers = PythonOperator(task_id="load_tickers", python_callable=load_tickers_fn,
                                  trigger_rule="none_failed_min_one_success")
    load_eod = PythonOperator(task_id="load_eod", python_callable=load_eod_fn)
    quality = PythonOperator(task_id="quality_checks", python_callable=quality_fn)
    log_metrics = PythonOperator(task_id="log_run_metrics", python_callable=log_metrics_fn,
                                 trigger_rule="all_done")

    branch >> [guard_bootstrap, guard_incremental, skip_ingest]
    guard_bootstrap >> ingest_tickers >> ingest_initial_eod
    guard_incremental >> ingest_incremental_eod
    [ingest_initial_eod, ingest_incremental_eod, skip_ingest] >> load_tickers
    load_tickers >> load_eod >> quality >> log_metrics
