# MLDS 400 Stock Market Data Pipeline

This project implements an end-to-end data engineering pipeline for U.S. stock
market analysis. It retrieves data from the Marketstack V2 API, preserves the
original responses as raw JSON, normalizes the data into PostgreSQL, orchestrates
the workflow with Apache Airflow, performs automated quality checks, records
pipeline metrics, and exposes an interactive Streamlit EDA application.

## Architecture

```text
Marketstack V2 API
        |
        v
Raw JSON files (data/raw)
        |
        v
Python validation and normalization
        |
        v
PostgreSQL 16 (Docker volume)
        |
        +----> automated quality checks
        +----> pipeline_runs metrics
        +----> Streamlit EDA

Airflow orchestrates bootstrap, incremental, and load-only runs.
```

The project follows an ETL pattern: API responses are extracted into an
unchanged raw layer, transformed in Python, and loaded into normalized
PostgreSQL tables through parameterized SQL upserts.

## Key Features

- Marketstack API pagination, retries, throttling, and error handling
- Initial historical ingestion and incremental EOD updates
- Unmodified Raw JSON storage
- PostgreSQL schema with primary keys, foreign keys, checks, and indexes
- Idempotent loading through composite unique constraints and upserts
- Airflow credit protection, task dependencies, retries, and run metrics
- Automated row-count, duplicate-key, and missing-price checks
- Interactive price, return, risk, benchmark, and portfolio analysis
- Dockerized PostgreSQL and Airflow services with persistent volumes

## Data Scope

The original analysis uses 24 U.S. stocks across six sectors and SPY as a
market benchmark.

| Sector | Symbols |
|---|---|
| Technology | AAPL, MSFT, NVDA, AVGO |
| Financials | JPM, BAC, GS, MS |
| Healthcare | JNJ, MRK, ABBV, LLY |
| Consumer Staples | WMT, PG, KO, COST |
| Energy | XOM, CVX, COP, EOG |
| Industrials | CAT, DE, HON, UNP |
| Benchmark | SPY |

The initial project dataset covers January 1 through November 19, 2026, at a
daily frequency. It contains 25 symbols, 5,575 EOD records, and 87 positive
dividend events after database normalization.

This is the original analysis snapshot, not the default date range for future
runs. Initial EOD ingestion now defaults to the most recent 12 months. For the
Marketstack Free Plan, users can select a start and end date within this rolling
window; invalid date ranges are rejected before API requests are sent.

The project uses these Marketstack endpoints:

| Endpoint | Purpose |
|---|---|
| `/v2/eod` | Historical end-of-day prices, volume, splits, and dividends |
| `/v2/tickers/{symbol}` | Company, sector, industry, and exchange metadata |

## Repository Structure

```text
MLDS_400_Stock_Analysis/
├── dags/
│   └── marketstack_pipeline.py    # Airflow orchestration
├── data/
│   └── raw/                       # Generated API data; excluded from Git
│       ├── eod/
│       └── tickers/
├── docs/
│   └── Final Project.ipynb        # Original project requirements
├── presentation/                  # Final PPTX/PDF presentation files
├── sql/
│   └── schema.sql                 # PostgreSQL schema and indexes
├── src/
│   ├── api_client.py              # Marketstack client
│   ├── ingest.py                  # Raw API ingestion
│   └── db.py                      # PostgreSQL loader and quality checks
├── tests/
│   ├── test_api_client.py
│   ├── test_ingest.py
│   └── test_db.py
├── Dockerfile.airflow
├── docker-compose.yml
├── streamlit_stock_eda.py
├── requirements.txt
├── .env.example
└── README.md
```

## Prerequisites

- Docker Desktop with Docker Compose
- Python 3.12
- A valid Marketstack API key
- Sufficient Marketstack API credits for the requested symbols and endpoints

Raw API data is intentionally not committed to this repository. A new user
creates the raw layer by running the Airflow pipeline in `bootstrap` mode with
their own API key.

## Environment Setup

Clone the repository and enter the project directory:

```bash
git clone https://github.com/KatrinaC04/MLDS_400_Stock_Analysis.git
cd MLDS_400_Stock_Analysis
```

Create the local environment file:

```bash
cp .env.example .env
```

Open `.env` and provide a Marketstack key:

```env
MARKETSTACK_API_KEY=your_api_key_here

POSTGRES_DB=stock_analysis
POSTGRES_USER=stock_user
POSTGRES_PASSWORD=stock_password
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
```

Never commit `.env` or an API key to GitHub.

To run Python commands outside Docker, create an environment and install the
dependencies:

```bash
conda create -n stock_pipeline python=3.12 -y
conda activate stock_pipeline
python -m pip install -r requirements.txt
```

## Start PostgreSQL and Airflow

Build and start the services:

```bash
docker compose up -d --build
docker compose ps
```

Docker Compose starts:

- PostgreSQL 16 on `localhost:5432` by default
- Airflow webserver and scheduler on `http://localhost:8080`
- a named PostgreSQL volume that preserves database data across container
  restarts
- an Airflow metadata volume

The PostgreSQL image automatically applies `sql/schema.sql` when its data
volume is initialized for the first time.

Open Airflow at <http://localhost:8080> and sign in with the local development
credentials:

```text
username: admin
password: admin
```

These credentials are for local course-project use only.

## Airflow Pipeline Modes

Trigger the `marketstack_pipeline` DAG with one of three ingestion modes.

| Mode | Behavior | API usage |
|---|---|---:|
| `bootstrap` | Downloads initial ticker metadata and historical EOD data, then loads PostgreSQL | ticker + EOD credits |
| `incremental` | Starts after each symbol's latest locally saved EOD date, saves new JSON, and reloads PostgreSQL | EOD credits only |
| `load_only` | Skips API calls and loads existing Raw JSON into PostgreSQL | 0 credits |

Expected DAG parameters include:

| Parameter | Meaning |
|---|---|
| `ingestion_mode` | `bootstrap`, `incremental`, or `load_only` |
| `symbols` | Symbols included in the API request |
| `date_from` | Initial historical start date for bootstrap runs |
| `date_to` | Historical or incremental end date |

For a direct Python initial EOD run, both dates can also be set via the CLI:

```bash
python -m src.ingest --mode eod --symbols AAPL \
  --date-from 2026-06-01 --date-to 2026-11-19 --confirm-live
```

Omitting the dates uses the rolling 12-month default. The start date must not
exceed the end date; future dates and dates older than the Free Plan window are
rejected. Incremental ingestion still derives its start date from the latest
locally saved EOD record.

For the original project dataset, use all 25 symbols and the fixed historical
period from `2026-01-01` through `2026-11-19`. API access to that historical
range depends on the user's Marketstack subscription and the date of execution.

The intended task flow is:

```text
branch_ingestion_mode
    ├── bootstrap:   credit_guard -> ingest_tickers -> ingest_initial_eod
    ├── incremental: credit_guard -> ingest_incremental_eod
    └── load_only:   skip_ingest
                              |
                              v
                         load_tickers
                              |
                              v
                           load_eod
                              |
                              v
                       quality_checks
                              |
                              v
                       log_run_metrics
```

The DAG is manually triggered to prevent accidental API-credit use. The credit
guard estimates the credits required by a run and blocks requests that exceed
the configured safety threshold.

## Raw Data Layer

API responses are saved without filtering or imputing fields:

```text
data/raw/tickers/AAPL.json
data/raw/eod/AAPL_2026-01-01_2026-11-19.json
```

Incremental responses are stored in additional date-range-specific files rather
than overwriting the initial extraction. Existing files are skipped to avoid
unnecessary repeated API calls.

The database loader reads all matching Raw JSON files, so `load_only` can be
used to rebuild or update PostgreSQL without consuming API credits.

## PostgreSQL Data Model

The normalized schema contains five tables:

| Table | Purpose | Business uniqueness rule |
|---|---|---|
| `exchanges` | Exchange reference information | `mic` |
| `tickers` | Security and company metadata | `symbol` |
| `eod_prices` | Daily OHLCV and adjusted prices | `(ticker_id, price_date)` |
| `dividends` | Positive dividend events extracted from EOD records | `(ticker_id, dividend_date)` |
| `pipeline_runs` | Airflow status, duration, row, and credit metrics | Operational log |

The loader uses PostgreSQL `INSERT ... ON CONFLICT DO UPDATE` statements. A new
business key is inserted; an existing key is updated instead of duplicated.
This makes database loading idempotent and safe to rerun.

The named Docker volume stores PostgreSQL's database files outside the
container. `docker compose down` removes the containers but preserves the data.
Running `docker compose down -v` also deletes the volumes and database data.

## Data Quality and Pipeline Metrics

The database quality checks report:

- table row counts
- duplicate `(ticker_id, price_date)` combinations
- missing `close`
- missing `adj_close`
- the missing-close ratio

The initial dataset produced:

| Check | Result |
|---|---:|
| Exchanges | 3 |
| Tickers | 25 |
| EOD prices | 5,575 |
| Dividends | 87 |
| Missing `close` | 70 |
| Missing `adj_close` | 70 |
| Duplicate ticker/date keys | 0 |

Missing prices are preserved as PostgreSQL `NULL` values rather than imputed.
The raw data also contains two zero-valued SPY closing prices on April 7 and 8,
2026. The Streamlit application treats these as invalid prices, so its
missing-or-invalid price metric is 72 rather than 70.

Every DAG run writes per-task status, start and end times, duration, loaded rows,
and API credits to `pipeline_runs`. It also writes an `__pipeline_total__` row.
The total status is `failed` if any upstream task fails or is upstream-failed;
otherwise it is `success`. Tasks skipped by the selected branch do not make the
pipeline fail.

Inspect recent metrics with:

```bash
docker compose exec postgres psql \
  -U stock_user -d stock_analysis \
  -c "SELECT run_id, task_id, status, duration_sec, rows_loaded, api_credits_used FROM pipeline_runs ORDER BY id DESC LIMIT 30;"
```

## Exploratory Data Analysis

Start the Streamlit application from the project root after PostgreSQL contains
the EOD data:

```bash
streamlit run streamlit_stock_eda.py
```

Open <http://localhost:8501>. The application supports:

- ticker and date filters
- adjusted-close or close-based calculations
- cumulative and period returns
- annualized volatility and maximum drawdown
- return correlations and large-move detection
- trading-volume and calendar analysis
- comparison with SPY, including estimated beta
- equal-weight portfolio analysis
- database quality and Airflow-run views

### Key Findings from the Initial Dataset

The following results use adjusted closing prices over the original fixed
2026 analysis period:

- COP had the highest period return, approximately **+39.6%**.
- NVDA had the lowest period return, approximately **-22.7%**.
- AVGO had the highest annualized volatility, approximately **47.2%**.
- CAT experienced the deepest maximum drawdown, approximately **-49.5%**.
- GS and MS had the strongest absolute daily-return correlation,
  approximately **0.87**.
- SPY returned approximately **+4.8%** over its available period.
- Across 218 common price dates, the hypothetical equal-weight portfolio
  returned approximately **+18.7%**, about **13.9 percentage points above SPY**.
- Equal-weight portfolio volatility was approximately **10.6%**, compared with
  approximately **29.3% average individual-asset volatility**. This result is
  descriptive and excludes transaction costs.

EDA results depend on the selected date range, price field, symbols, and data
available from the API. The dashboard is intended for exploratory analysis, not
investment advice.

## Testing

Run the unit tests without consuming API credits:

```bash
python -m pytest tests/ -v
```

The tests use mocked API and database objects and cover:

- pagination, retries, rate limiting, and API errors
- stock-universe configuration
- Raw JSON file creation and skip-existing behavior
- incremental date calculations
- configurable initial EOD dates and Free Plan date-range validation
- exchange, ticker, price, and dividend database mappings
- missing values and dividend-event filtering

The initial database load and quality results were also verified against the
locally retrieved Marketstack data.

## Limitations and Reproducibility

- **Future API availability:** The pipeline is rerunnable, but the historical
  range returned by Marketstack depends on the subscription plan and the data
  available at execution time. Future API runs may process a different date
  range and may not reproduce the exact 2026 dataset analyzed here.
- **Historical gap detection:** Incremental ingestion starts from the day after
  the latest locally saved date. It does not automatically detect or backfill
  missing trading dates within an already downloaded date range.

### Long-Term Execution

Five years from now, users should still be able to run the same pipeline with a
valid Marketstack API key, retrieve the historical data available at that time,
and execute the same Raw JSON storage, PostgreSQL loading, quality-check, and
EDA workflow. Because API historical coverage and source data may change,
future analytical results may differ from the 2026 findings above.

## Stop or Reset the Environment

Stop the containers while preserving the database volumes:

```bash
docker compose down
```

Delete the containers and all project volumes only when a full reset is
intended:

```bash
docker compose down -v
```
