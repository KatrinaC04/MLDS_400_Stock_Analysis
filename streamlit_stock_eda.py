"""Explore the stock price data stored in PostgreSQL."""

import os
from datetime import timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.express as px
import streamlit as st
from dotenv import load_dotenv
from sqlalchemy import URL, bindparam, create_engine, inspect, text


MAX_ROWS = 250_000
SCHEMA = "public"

load_dotenv(Path(__file__).resolve().parent / ".env")

st.set_page_config(page_title = "Stock Market EDA", layout = "wide")
st.title("Stock Market EDA")
st.caption("Historical prices from PostgreSQL")


@st.cache_resource
def get_engine():
    # Streamlit runs in WSL, so connect through Docker's published port.
    url = URL.create(
        "postgresql+psycopg",
        username = os.getenv("POSTGRES_USER"),
        password = os.getenv("POSTGRES_PASSWORD"),
        host = os.getenv("STREAMLIT_DB_HOST", "127.0.0.1"),
        port = int(os.getenv("STREAMLIT_DB_PORT", os.getenv("POSTGRES_PORT", "5432"))),
        database = os.getenv("POSTGRES_DB"),
    )
    return create_engine(url, pool_pre_ping = True)


def q(name):
    """Quote a column or table name obtained from the database schema."""
    return get_engine().dialect.identifier_preparer.quote(name)


def first_present(options, names):
    return next((name for name in names if name in options), None)


def show_chart(fig):
    st.plotly_chart(fig, width = "stretch")


@st.cache_data(ttl = 300, show_spinner = False)
def discover_schema():
    inspector = inspect(get_engine())
    tables = inspector.get_table_names(schema = SCHEMA)

    if "eod_prices" not in tables:
        raise ValueError(
            f"Table {SCHEMA}.eod_prices not found. Available tables: {', '.join(tables)}"
        )

    eod_cols = {
        col["name"]
        for col in inspector.get_columns("eod_prices", schema = SCHEMA)
    }

    # Allow a few alternative column names in case the database schema changes.
    mapping = {
        "date": first_present(
            eod_cols,
            ["date", "trade_date", "price_date", "eod_date", "datetime", "date_time", "timestamp"],
        ),
        "close": first_present(eod_cols, ["close", "closing_price"]),
        "adjusted_close": first_present(
            eod_cols, ["adj_close", "adjusted_close", "adjusted_close_price"]
        ),
        "open": first_present(eod_cols, ["open", "opening_price"]),
        "high": first_present(eod_cols, ["high"]),
        "low": first_present(eod_cols, ["low"]),
        "volume": first_present(eod_cols, ["volume", "trading_volume"]),
    }

    if not mapping["date"] or not (mapping["close"] or mapping["adjusted_close"]):
        raise ValueError(
            "The EOD table needs a date and a closing price column. "
            f"Found: {', '.join(sorted(eod_cols))}"
        )

    direct_symbol = first_present(
        eod_cols, ["symbol", "ticker", "ticker_symbol", "stock_symbol"]
    )
    join = ""

    if direct_symbol:
        symbol_expression = f"e.{q(direct_symbol)}::text"
    else:
        fk = first_present(eod_cols, ["ticker_id", "stock_id"])
        ticker_table = first_present(tables, ["tickers", "ticker", "ticker_metadata"])

        if fk and ticker_table:
            ticker_cols = {
                col["name"]
                for col in inspector.get_columns(ticker_table, schema = SCHEMA)
            }
            pk = first_present(ticker_cols, ["id", "ticker_id", "stock_id"])
            ticker_symbol = first_present(
                ticker_cols, ["symbol", "ticker", "ticker_symbol", "stock_symbol"]
            )

            if pk and ticker_symbol:
                join = (
                    f"LEFT JOIN {q(SCHEMA)}.{q(ticker_table)} t "
                    f"ON e.{q(fk)} = t.{q(pk)}"
                )
                symbol_expression = (
                    f"COALESCE(t.{q(ticker_symbol)}::text, e.{q(fk)}::text)"
                )
            else:
                symbol_expression = f"e.{q(fk)}::text"
        elif fk:
            symbol_expression = f"e.{q(fk)}::text"
        else:
            raise ValueError(
                "Could not find a ticker symbol or ticker ID column. "
                f"Found: {', '.join(sorted(eod_cols))}"
            )

    return {
        "mapping": mapping,
        "symbol_expression": symbol_expression,
        "base_from": f"FROM {q(SCHEMA)}.{q('eod_prices')} e {join}",
        "date_expression": f"e.{q(mapping['date'])}",
        "tables": tables,
    }


@st.cache_data(ttl = 300, show_spinner = False)
def get_boundaries_and_symbols():
    layout = discover_schema()
    symbol = layout["symbol_expression"]
    from_sql = layout["base_from"]
    trade_date = layout["date_expression"]

    with get_engine().connect() as conn:
        bounds = conn.execute(text(f"""
            SELECT MIN({trade_date}::date), MAX({trade_date}::date), COUNT(*)
            {from_sql}
        """)).one()

        symbols = conn.execute(text(f"""
            SELECT DISTINCT {symbol} AS symbol
            {from_sql}
            WHERE {symbol} IS NOT NULL
            ORDER BY symbol
            LIMIT 5001
        """)).scalars().all()

    return bounds, list(symbols)


@st.cache_data(ttl = 120, show_spinner = "Loading prices...")
def fetch_prices(symbols, start, end):
    layout = discover_schema()
    mapping = layout["mapping"]

    columns = [
        f"{layout['symbol_expression']} AS symbol",
        f"{layout['date_expression']}::date AS trade_date",
    ]
    for col in ["open", "high", "low", "close", "adjusted_close", "volume"]:
        value = f"e.{q(mapping[col])}" if mapping[col] else "NULL::numeric"
        columns.append(f"{value} AS {col}")

    sql = f"""
        SELECT {', '.join(columns)}
        {layout['base_from']}
        WHERE {layout['date_expression']} >= :date_from
          AND {layout['date_expression']} < :date_to_exclusive
          AND {layout['symbol_expression']} IN :symbols
        ORDER BY symbol, trade_date
        LIMIT :row_limit
    """

    statement = text(sql).bindparams(bindparam("symbols", expanding = True))
    params = {
        "date_from": start,
        "date_to_exclusive": end + timedelta(days = 1),
        "symbols": list(symbols),
        "row_limit": MAX_ROWS + 1,
    }

    with get_engine().connect() as conn:
        return pd.read_sql_query(statement, conn, params = params)


def prepare_frames(raw, price_column):
    raw = raw.copy()
    raw["trade_date"] = pd.to_datetime(raw["trade_date"], errors = "coerce")
    raw["symbol"] = raw["symbol"].astype("string")

    price_fields = ["open", "high", "low", "close", "adjusted_close", "volume"]
    for col in price_fields:
        raw[col] = pd.to_numeric(raw[col], errors = "coerce")

    # Keep duplicates in raw data so they still show up in the quality checks.
    clean = raw.dropna(subset = ["symbol", "trade_date"]).copy()
    clean = clean.sort_values(["symbol", "trade_date"]).drop_duplicates(
        ["symbol", "trade_date"], keep = "last"
    )

    clean["price"] = clean[price_column].where(clean[price_column] > 0)
    grouped = clean.groupby("symbol")["price"]

    clean["daily_return"] = grouped.pct_change(fill_method = None)
    clean["cumulative_return"] = clean["price"] / grouped.transform("first") - 1
    clean["drawdown"] = clean["price"] / grouped.cummax() - 1
    clean["rolling_vol_21d"] = clean.groupby("symbol")["daily_return"].transform(
        lambda series: series.rolling(21, min_periods = 10).std() * np.sqrt(252)
    )
    clean["abs_return"] = clean["daily_return"].abs()

    return raw, clean


def make_summary(df):
    summary = df.groupby("symbol").agg(
        observations = ("price", "count"),
        first_date = ("trade_date", "min"),
        last_date = ("trade_date", "max"),
        first_price = ("price", "first"),
        last_price = ("price", "last"),
        avg_daily_volume = ("volume", "mean"),
        daily_volatility = ("daily_return", "std"),
        max_drawdown = ("drawdown", "min"),
        best_day = ("daily_return", "max"),
        worst_day = ("daily_return", "min"),
        return_observations = ("daily_return", "count"),
    )

    summary["period_return"] = summary["last_price"] / summary["first_price"] - 1
    summary["annualized_volatility"] = summary["daily_volatility"] * np.sqrt(252)
    summary.loc[
        summary["return_observations"] < 2, "annualized_volatility"
    ] = np.nan

    return summary.reset_index()


# Connect to the database and set up the sidebar.
try:
    layout = discover_schema()
    (oldest, newest, database_rows), all_symbols = get_boundaries_and_symbols()
except Exception as exc:
    st.error(f"Could not read the database: {exc}")
    st.info("Check the PostgreSQL container, .env settings, and eod_prices table.")
    st.stop()

if oldest is None or newest is None or not all_symbols:
    st.warning("No price records found. Check the Airflow loading tasks.")
    st.stop()

st.sidebar.header("Filters")
preferred = [symbol for symbol in ["AAPL", "JPM", "XOM", "SPY"] if symbol in all_symbols]
selected_symbols = st.sidebar.multiselect(
    "Tickers",
    all_symbols,
    default = preferred or all_symbols[:4],
    max_selections = 30,
)

if len(all_symbols) > 5000:
    st.sidebar.caption("Showing the first 5,000 symbols.")

start_default = max(oldest, newest - timedelta(days = 365))
start_date = st.sidebar.date_input(
    "From", value = start_default, min_value = oldest, max_value = newest
)
end_date = st.sidebar.date_input(
    "To", value = newest, min_value = oldest, max_value = newest
)

if not selected_symbols or start_date > end_date:
    st.warning("Select at least one ticker and a valid date range.")
    st.stop()

try:
    loaded = fetch_prices(tuple(selected_symbols), start_date, end_date)
except Exception as exc:
    st.error(f"Could not load prices: {exc}")
    st.stop()

is_truncated = len(loaded) > MAX_ROWS
raw_rows = loaded.iloc[:MAX_ROWS].copy()

if is_truncated:
    st.warning(
        f"More than {MAX_ROWS:,} rows matched. Narrow the filters to avoid incomplete results."
    )

if raw_rows.empty:
    st.info("No records match these filters.")
    st.stop()

price_candidates = [
    col for col in ["adjusted_close", "close"]
    if layout["mapping"][col] and raw_rows[col].notna().any()
]

if not price_candidates:
    st.error("No valid closing prices in the selected records.")
    st.stop()

price_column = st.sidebar.selectbox(
    "Price used for returns",
    price_candidates,
    help = "Adjusted close is generally better for comparing historical returns.",
)
outlier_threshold = st.sidebar.slider(
    "Flag daily returns above (%)", 5, 100, 20, 5
) / 100
st.sidebar.caption(f"Total records in database: {database_rows:,}")

raw, data = prepare_frames(raw_rows, price_column)
summary = make_summary(data)
duplicate_count = int(raw.duplicated(["symbol", "trade_date"]).sum())
missing_prices = int(data["price"].isna().sum())

col1, col2, col3, col4 = st.columns(4)
col1.metric("Rows", f"{len(raw):,}")
col2.metric("Tickers", f"{data['symbol'].nunique():,}")
col3.metric("Trading dates", f"{data['trade_date'].nunique():,}")
col4.metric("Missing or invalid prices", f"{missing_prices:,}")

st.caption(
    f"{start_date} to {end_date}  |  {price_column}  |  "
    f"{duplicate_count:,} duplicate ticker-date rows"
)

(
    overview_tab,
    quality_tab,
    prices_tab,
    risk_tab,
    activity_tab,
    benchmark_tab,
    portfolio_tab,
    insights_tab,
) = st.tabs([
    "Overview",
    "Data quality",
    "Prices and returns",
    "Risk and correlation",
    "Trading activity",
    "Market benchmark",
    "Portfolio analysis",
    "Key findings",
])


with overview_tab:
    st.subheader("Stock summary")

    display_cols = [
        "symbol", "observations", "first_date", "last_date", "first_price",
        "last_price", "period_return", "annualized_volatility", "max_drawdown",
        "avg_daily_volume",
    ]
    st.dataframe(
        summary[display_cols].sort_values("period_return", ascending = False),
        width = "stretch",
        hide_index = True,
    )

    st.subheader("Price records")
    st.dataframe(raw.head(500), width = "stretch", hide_index = True)
    st.download_button(
        "Download selected data",
        raw.to_csv(index = False).encode("utf-8"),
        file_name = "filtered_eod.csv",
        mime = "text/csv",
    )

    counts = data.groupby("symbol")["trade_date"].nunique().sort_values(ascending = False)
    fig = px.bar(
        x = counts.index.astype(str),
        y = counts.values,
        labels = {"x": "Ticker", "y": "Trading days"},
        title = "Trading days available by ticker",
    )
    show_chart(fig)


with quality_tab:
    st.subheader("Missing values")

    available_cols = ["symbol", "trade_date"] + [
        col for col in ["open", "high", "low", "close", "adjusted_close", "volume"]
        if layout["mapping"][col]
    ]
    missing = pd.DataFrame({
        "column": available_cols,
        "missing_count": [raw[col].isna().sum() for col in available_cols],
        "missing_percent": [raw[col].isna().mean() * 100 for col in available_cols],
    })

    st.dataframe(missing, width = "stretch", hide_index = True)
    fig = px.bar(
        missing,
        x = "column",
        y = "missing_percent",
        title = "Missing values by column (%)",
    )
    show_chart(fig)

    col1, col2, col3 = st.columns(3)
    col1.metric("Duplicate ticker-date rows", f"{duplicate_count:,}")
    col2.metric("Missing dates", f"{raw['trade_date'].isna().sum():,}")
    nonpositive = ((raw[price_column] <= 0) & raw[price_column].notna()).sum()
    col3.metric("Nonpositive prices", f"{nonpositive:,}")

    if duplicate_count:
        st.caption("Duplicates are removed for return calculations, but retained here.")
        duplicates = raw[raw.duplicated(["symbol", "trade_date"], keep = False)]
        st.dataframe(duplicates.head(50), width = "stretch", hide_index = True)

    all_dates = max(data["trade_date"].nunique(), 1)
    completeness = data.groupby("symbol").agg(
        observed_dates = ("trade_date", "nunique"),
        missing_prices = ("price", lambda series: int(series.isna().sum())),
    ).reset_index()
    completeness["coverage_of_selected_dates"] = completeness["observed_dates"] / all_dates

    st.subheader("Date coverage")
    st.dataframe(completeness, width = "stretch", hide_index = True)
    st.caption(
        "Coverage uses all dates in the selected sample. A newer listing may have fewer dates."
    )

    with st.expander("Recent Airflow runs"):
        if "pipeline_runs" in layout["tables"]:
            try:
                with get_engine().connect() as conn:
                    pipeline = pd.read_sql_query(text("""
                        SELECT run_id, task_id, status, started_at, duration_sec,
                               rows_loaded, api_credits_used
                        FROM public.pipeline_runs
                        ORDER BY logged_at DESC
                        LIMIT 50
                    """), conn)
                st.dataframe(pipeline, width = "stretch", hide_index = True)
            except Exception as exc:
                st.warning(f"Could not load pipeline history: {exc}")
        else:
            st.info("No pipeline_runs table found.")


with prices_tab:
    st.subheader("Cumulative returns")
    st.caption("Each ticker starts at 0% on its first available date in the selection.")

    fig = px.line(
        data.dropna(subset = ["cumulative_return"]),
        x = "trade_date",
        y = "cumulative_return",
        color = "symbol",
        title = "Cumulative price returns",
    )
    show_chart(fig)

    fig = px.bar(
        summary,
        x = "symbol",
        y = "period_return",
        title = "Return over selected period",
    )
    show_chart(fig)

    st.subheader("Daily returns")
    valid_returns = data.dropna(subset = ["daily_return"])

    if not valid_returns.empty:
        fig = px.histogram(
            valid_returns,
            x = "daily_return",
            color = "symbol",
            nbins = 70,
            barmode = "overlay",
            opacity = 0.55,
            title = "Distribution of daily returns",
        )
        show_chart(fig)

        fig = px.box(
            valid_returns,
            x = "symbol",
            y = "daily_return",
            title = "Daily return spread and outliers",
        )
        show_chart(fig)
    else:
        st.info("At least two valid prices are needed to calculate returns.")


with risk_tab:
    st.subheader("Risk-Return Analysis")

    risk_return = summary.dropna(
        subset=["period_return", "annualized_volatility"]
    ).copy()

    if not risk_return.empty:
        risk_return["category"] = np.where(
            risk_return["symbol"] == "SPY",
            "Market benchmark",
            "Stock"
        )

        fig = px.scatter(
            risk_return,
            x="annualized_volatility",
            y="period_return",
            color="category",
            text="symbol",
            title="Risk vs. Return",
            labels={
                "annualized_volatility": "Annualized volatility",
                "period_return": "Period return",
                "category": "Asset type"
            },
            hover_data=["max_drawdown", "observations"]
        )

        fig.update_traces(
            textposition="top center",
            marker=dict(size=12)
        )

        fig.update_xaxes(tickformat=".0%")
        fig.update_yaxes(tickformat=".0%")
        fig.add_hline(y=0, line_dash="dash")

        show_chart(fig)

        st.caption(
            "Period returns use each ticker's available price history, "
            "while volatility is annualized."
        )
    else:
        st.info("Not enough data for risk-return analysis.")

    st.subheader("Volatility and drawdown")

    fig = px.bar(
        summary,
        x = "symbol",
        y = "annualized_volatility",
        title = "Annualized volatility",
    )
    show_chart(fig)

    fig = px.bar(
        summary,
        x = "symbol",
        y = "max_drawdown",
        title = "Maximum drawdown",
    )
    show_chart(fig)

    fig = px.line(
        data,
        x = "trade_date",
        y = "rolling_vol_21d",
        color = "symbol",
        title = "21-day rolling volatility (annualized)",
    )
    show_chart(fig)

    st.subheader("Return correlation")
    returns_wide = data.pivot(
        index = "trade_date", columns = "symbol", values = "daily_return"
    )
    corr = None

    if returns_wide.shape[1] >= 2:
        corr = returns_wide.corr(min_periods = 30)

        if corr.notna().any().any():
            fig = px.imshow(
                corr,
                zmin = -1,
                zmax = 1,
                color_continuous_scale = "RdBu_r",
                text_auto = ".2f",
                title = "Correlation of daily returns",
            )
            show_chart(fig)
            st.caption("Pearson correlation, with at least 30 overlapping returns per pair.")
        else:
            st.info("Not enough overlapping returns to calculate correlations.")
    else:
        st.info("Select at least two tickers to compare returns.")

    st.subheader(f"Daily moves greater than {outlier_threshold:.0%}")
    outliers = data.loc[
        data["abs_return"] > outlier_threshold,
        ["symbol", "trade_date", "price", "daily_return", "volume"],
    ]
    outliers = outliers.sort_values(
        "daily_return", key = lambda series: series.abs(), ascending = False
    )
    st.dataframe(outliers.head(100), width = "stretch", hide_index = True)
    st.caption("Large moves may reflect splits, missing records, or data errors.")


with activity_tab:
    st.subheader("Trading volume")

    if layout["mapping"]["volume"]:
        fig = px.line(
            data,
            x = "trade_date",
            y = "volume",
            color = "symbol",
            title = "Daily trading volume",
        )
        show_chart(fig)

        volume_data = data.dropna(subset = ["volume", "abs_return"])
        volume_data = volume_data[volume_data["volume"] > 0]

        if not volume_data.empty:
            sample = volume_data.sample(n = min(15000, len(volume_data)), random_state = 42)
            fig = px.scatter(
                sample,
                x = "volume",
                y = "abs_return",
                color = "symbol",
                log_x = True,
                opacity = 0.45,
                hover_data = ["trade_date"],
                title = "Volume vs. absolute daily return",
            )
            show_chart(fig)

        st.caption("Volume is not directly comparable across stocks and ETFs.")
    else:
        st.info("No volume column found.")

    st.subheader("Calendar patterns")
    if data["daily_return"].notna().any():
        weekdays = (
            data.assign(day = data["trade_date"].dt.day_name())
            .groupby("day")["daily_return"]
            .mean()
            .reindex(["Monday", "Tuesday", "Wednesday", "Thursday", "Friday"])
        )
        fig = px.bar(
            x = weekdays.index,
            y = weekdays.values,
            labels = {"x": "Day of week", "y": "Average daily return"},
            title = "Average return by weekday",
        )
        show_chart(fig)

    focus = st.selectbox(
        "Ticker for monthly returns", sorted(data["symbol"].dropna().unique())
    )
    monthly_prices = (
        data.loc[data["symbol"] == focus]
        .set_index("trade_date")["price"]
        .dropna()
        .resample("ME")
        .last()
    )
    monthly_returns = monthly_prices.pct_change(fill_method = None).dropna()

    if not monthly_returns.empty:
        monthly = monthly_returns.to_frame("return")
        monthly["year"] = monthly.index.year
        monthly["month"] = monthly.index.month
        heatmap = monthly.pivot(index = "year", columns = "month", values = "return")
        heatmap = heatmap.reindex(columns = range(1, 13))

        fig = px.imshow(
            heatmap,
            labels = {"x": "Month", "y": "Year", "color": "Return"},
            color_continuous_scale = "RdBu",
            color_continuous_midpoint = 0,
            text_auto = ".1%",
            aspect = "auto",
            title = f"Monthly returns: {focus}",
        )
        show_chart(fig)
    else:
        st.info("Not enough month-end prices to calculate monthly returns.")


with benchmark_tab:
    st.subheader("Market Benchmark Comparison")
    st.caption("SPY is used as a proxy for the S&P 500 market.")

    prices_wide = data.pivot(
        index="trade_date",
        columns="symbol",
        values="price"
    ).sort_index()

    if "SPY" not in prices_wide.columns:
        st.info("Select SPY in the sidebar to enable benchmark analysis.")

    elif prices_wide.shape[1] < 2:
        st.info("Select at least one stock in addition to SPY.")

    else:
        common = prices_wide.dropna()

        if len(common) >= 2:
            period_returns = common.iloc[-1] / common.iloc[0] - 1

            benchmark = pd.DataFrame({
                "symbol": period_returns.index,
                "period_return": period_returns.values
            })

            benchmark["excess_pp"] = (
                benchmark["period_return"] - period_returns["SPY"]
            ) * 100

            benchmark = benchmark.sort_values(
                "excess_pp", ascending=False
            )

            benchmark["performance"] = np.where(
                benchmark["symbol"] == "SPY",
                "Benchmark",
                np.where(
                    np.isclose(benchmark["excess_pp"], 0),
                    "Matched benchmark",
                    np.where(
                        benchmark["excess_pp"] > 0,
                        "Outperformed",
                        "Underperformed"
                    )
                )
            )

            fig = px.bar(
                benchmark,
                x="symbol",
                y="excess_pp",
                color="performance",
                title="Return Relative to SPY",
                labels={
                    "symbol": "Ticker",
                    "excess_pp": "Return difference"
                },
                color_discrete_map={
                    "Outperformed": "#2ca02c",
                    "Underperformed": "#d62728",
                    "Benchmark": "#888888",
                    "Matched benchmark": "#aaaaaa"
                }
            )

            fig.update_yaxes(ticksuffix=" pp")
            fig.add_hline(y=0)
            show_chart(fig)

            st.caption(
                f"Common comparison period: "
                f"{common.index[0]:%Y-%m-%d} to "
                f"{common.index[-1]:%Y-%m-%d}."
            )

            stocks = benchmark[benchmark["symbol"] != "SPY"]
            top = stocks.iloc[0]

            st.markdown(
                f"**Best relative performer:** {top['symbol']} "
                f"({top['excess_pp']:+.2f} percentage points "
                f"relative to SPY)."
            )

            st.markdown(
                f"**Market return:** {period_returns['SPY']:+.2%}."
            )

        else:
            st.info("Not enough common price dates for comparison.")

        st.subheader("Market Beta")

        daily = prices_wide.pct_change(fill_method=None)
        beta_rows = []

        for symbol in daily.columns:
            if symbol == "SPY":
                continue

            pair = daily[[symbol, "SPY"]].dropna()
            market_var = pair["SPY"].var()

            if len(pair) >= 30 and market_var > 0:
                beta = pair[symbol].cov(pair["SPY"]) / market_var

                beta_rows.append({
                    "symbol": symbol,
                    "beta": beta,
                    "observations": len(pair)
                })

        beta_df = pd.DataFrame(beta_rows)

        if not beta_df.empty:
            beta_df = pd.concat([
                beta_df,
                pd.DataFrame([{
                    "symbol": "SPY",
                    "beta": 1.0,
                    "observations": daily["SPY"].count()
                }])
            ], ignore_index=True)

            fig = px.bar(
                beta_df.sort_values("beta", ascending=False),
                x="symbol",
                y="beta",
                title="Market Beta Relative to SPY",
                labels={"symbol": "Ticker", "beta": "Market Beta"},
                hover_data=["observations"]
            )

            fig.add_hline(y=1, line_dash="dash")
            fig.add_hline(y=0)

            show_chart(fig)

            st.caption(
                "Beta is estimated using at least 30 overlapping "
                "daily returns. Missing prices are not forward-filled."
            )

            stock_betas = beta_df[beta_df["symbol"] != "SPY"]
            highest = stock_betas.loc[stock_betas["beta"].idxmax()]

            st.markdown(
                f"**Highest estimated market beta:** "
                f"{highest['symbol']} ({highest['beta']:.2f})."
            )

            negative = stock_betas.loc[
                stock_betas["beta"] < 0, "symbol"
            ].tolist()

            if negative:
                st.markdown(
                    "**Negative beta:** " + ", ".join(negative) +
                    " showed an inverse relationship with the market "
                    "during the selected sample."
                )

        else:
            st.info("Not enough overlapping daily returns for beta.")


portfolio_findings = []

with portfolio_tab:
    st.subheader("Portfolio Diversification")

    st.caption(
        "An equal-weight portfolio of the selected assets, "
        "excluding SPY. SPY is used as the market benchmark."
    )

    wide = data.pivot(
        index="trade_date",
        columns="symbol",
        values="price"
    ).sort_index()

    assets = [s for s in wide.columns if s != "SPY"]

    if len(assets) < 2:
        st.info("Select at least two assets other than SPY.")

    else:
        portfolio_name = "Equal-weight portfolio"
        common = wide.dropna()

        if len(common) < 2:
            st.info("Not enough common price dates.")

        else:
            interval_returns = common.pct_change(
                fill_method=None
            ).iloc[1:]

            interval_returns[portfolio_name] = (
                interval_returns[assets].mean(axis=1)
            )

            wealth = pd.concat([
                pd.DataFrame(
                    1.0,
                    index=common.index[:1],
                    columns=interval_returns.columns
                ),
                (1 + interval_returns).cumprod()
            ])

            show_individual = st.checkbox(
                "Show individual assets",
                value=True
            )

            plot_columns = [portfolio_name]

            if "SPY" in wealth.columns:
                plot_columns.append("SPY")

            if show_individual:
                plot_columns.extend(assets)

            plot_data = (
                wealth[plot_columns] - 1
            ).reset_index().melt(
                id_vars="trade_date",
                var_name="asset",
                value_name="cumulative_return"
            )

            fig = px.line(
                plot_data,
                x="trade_date",
                y="cumulative_return",
                color="asset",
                title="Portfolio vs. Individual Assets",
                labels={
                    "trade_date": "Date",
                    "cumulative_return": "Cumulative return",
                    "asset": "Asset"
                }
            )

            fig.update_yaxes(tickformat=".0%")

            fig.update_traces(
                selector=dict(name=portfolio_name),
                line=dict(width=4)
            )

            show_chart(fig)

            positions = wide.index.get_indexer(common.index)

            daily_sample = interval_returns.loc[
                np.diff(positions) == 1
            ]

            metrics = pd.DataFrame({
                "period_return": wealth.iloc[-1] - 1,
                "annualized_volatility": (
                    daily_sample.std() * np.sqrt(252)
                    if len(daily_sample) >= 30
                    else np.nan
                ),
                "max_drawdown": (
                    wealth / wealth.cummax() - 1
                ).min()
            }).rename_axis("asset").reset_index()

            st.subheader("Portfolio Performance Summary")

            display = metrics.copy()

            for col in [
                "period_return",
                "annualized_volatility",
                "max_drawdown"
            ]:
                display[col] = display[col].map(
                    lambda x: f"{x:.2%}"
                    if pd.notna(x) else "N/A"
                )

            st.dataframe(
                display,
                width="stretch",
                hide_index=True
            )

            vol_data = metrics.dropna(
                subset=["annualized_volatility"]
            ).copy()

            if not vol_data.empty:

                vol_data["category"] = np.where(
                    vol_data["asset"] == portfolio_name,
                    "Portfolio",
                    np.where(
                        vol_data["asset"] == "SPY",
                        "Benchmark",
                        "Individual asset"
                    )
                )

                fig = px.bar(
                    vol_data.sort_values(
                        "annualized_volatility"
                    ),
                    x="asset",
                    y="annualized_volatility",
                    color="category",
                    title="Portfolio Risk Comparison",
                    labels={
                        "asset": "Asset",
                        "annualized_volatility":
                            "Annualized volatility"
                    }
                )

                fig.update_yaxes(tickformat=".0%")
                show_chart(fig)

                portfolio_vol = daily_sample[
                    portfolio_name
                ].std() * np.sqrt(252)

                average_vol = (
                    daily_sample[assets].std()
                    * np.sqrt(252)
                ).mean()

                reduction = average_vol - portfolio_vol

                portfolio_findings.append(
                    f"**Diversification:** Portfolio volatility "
                    f"was {portfolio_vol:.2%}, compared with "
                    f"{average_vol:.2%} average individual "
                    f"asset volatility."
                )

                if reduction > 0:
                    portfolio_findings.append(
                        f"**Risk reduction:** "
                        f"{reduction * 100:.2f} percentage "
                        f"points below average individual "
                        f"asset volatility."
                    )

                if "XOM" in assets:
                    without_xom = [
                        s for s in assets if s != "XOM"
                    ]

                    vol_without_xom = (
                        daily_sample[without_xom]
                        .mean(axis=1).std() * np.sqrt(252)
                    )

                    portfolio_findings.append(
                        f"**XOM comparison:** Portfolio "
                        f"volatility was {portfolio_vol:.2%} "
                        f"with XOM and "
                        f"{vol_without_xom:.2%} without XOM."
                    )

            if "SPY" in wealth.columns:
                difference = (
                    wealth[portfolio_name].iloc[-1]
                    - wealth["SPY"].iloc[-1]
                )

                portfolio_findings.append(
                    f"**Portfolio vs. SPY:** "
                    f"{difference * 100:+.2f} percentage "
                    f"points over the common sample period."
                )

            st.subheader("Portfolio Insights")

            for finding in portfolio_findings:
                st.markdown(finding)

            st.caption(
                f"{len(assets)} portfolio assets | "
                f"{len(common)} common price dates | "
                f"{len(daily_sample)} daily return observations"
            )

            st.caption(
                "The hypothetical portfolio is rebalanced at "
                "each common price date, without trading costs. "
                "Missing prices are not forward-filled. "
                "Volatility uses adjacent observed trading "
                "sessions and requires at least 30 returns. "
                "Drawdown is measured on common price dates."
            )


with insights_tab:
    st.subheader("Key findings")

    for finding in portfolio_findings:
        st.markdown(finding)


    valid_perf = summary[
        (summary["observations"] >= 2) & summary["period_return"].notna()
    ]
    if not valid_perf.empty:
        top = valid_perf.loc[valid_perf["period_return"].idxmax()]
        bottom = valid_perf.loc[valid_perf["period_return"].idxmin()]
        st.markdown(
            f"**Highest return:** {top['symbol']} ({top['period_return']:+.1%}). "
            f"**Lowest return:** {bottom['symbol']} ({bottom['period_return']:+.1%})."
        )

    valid_vol = summary.dropna(subset = ["annualized_volatility"])
    if not valid_vol.empty:
        most_volatile = valid_vol.loc[valid_vol["annualized_volatility"].idxmax()]
        st.markdown(
            f"**Most volatile:** {most_volatile['symbol']} "
            f"({most_volatile['annualized_volatility']:.1%} annualized)."
        )

    valid_dd = summary.dropna(subset = ["max_drawdown"])
    if not valid_dd.empty:
        deepest = valid_dd.loc[valid_dd["max_drawdown"].idxmin()]
        st.markdown(
            f"**Largest drawdown:** {deepest['symbol']} ({deepest['max_drawdown']:.1%})."
        )

    if duplicate_count:
        st.warning(f"Found {duplicate_count:,} duplicate ticker-date rows.")

    if missing_prices:
        missing_pct = missing_prices / max(len(data), 1)
        st.markdown(
            f"**Missing prices:** {missing_prices:,} records ({missing_pct:.2%}) "
            f"have missing or invalid {price_column} values."
        )

    unusual = data[data["abs_return"] > outlier_threshold]
    st.markdown(
        f"**Large daily moves:** {len(unusual):,} returns exceeded "
        f"{outlier_threshold:.0%} in absolute value."
    )

    if corr is not None and corr.shape[1] >= 2:
        upper = corr.where(np.triu(np.ones(corr.shape), k = 1).astype(bool))
        pairs = upper.stack()

        if not pairs.empty:
            best_pair = pairs.abs().idxmax()
            correlation = pairs.loc[best_pair]
            st.markdown(
                f"**Strongest return correlation:** {best_pair[0]} and {best_pair[1]} "
                f"(r = {correlation:+.2f})."
            )
