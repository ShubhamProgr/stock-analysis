"""Run a date-grouped pooled next-day volatility experiment without changing live forecasts."""

import json

import numpy as np
import pandas as pd
from scipy.stats import spearmanr
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import mean_absolute_error, r2_score
from dotenv import find_dotenv, load_dotenv
from sqlalchemy import create_engine, inspect, text

from db_config import get_database_url


def build_panel(prices: pd.DataFrame, sentiment: pd.DataFrame | None = None) -> pd.DataFrame:
    required = {"Ticker", "Date", "Open", "High", "Low", "Close", "Volume"}
    if not required.issubset(prices.columns):
        raise ValueError(f"Price data is missing columns: {sorted(required - set(prices.columns))}")
    frame = prices.copy()
    frame["Date"] = pd.to_datetime(frame["Date"]).dt.normalize()
    frame = frame.sort_values(["Ticker", "Date"]).reset_index(drop=True)
    groups = frame.groupby("Ticker", group_keys=False)
    frame["Return"] = groups["Close"].pct_change()
    frame["Target_Abs_Return"] = groups["Return"].shift(-1).abs()
    frame["Rolling_Abs_Return_20"] = groups["Return"].transform(
        lambda series: series.abs().rolling(20, min_periods=5).mean()
    )
    frame["Intraday_Range"] = (frame["High"] - frame["Low"]) / frame["Close"]
    frame["Volume_Change"] = groups["Volume"].pct_change().replace([np.inf, -np.inf], np.nan)
    frame["Close_to_Open"] = (frame["Close"] - frame["Open"]) / frame["Open"]
    ticker_features = pd.get_dummies(frame["Ticker"], prefix="Ticker", dtype=float)
    frame = pd.concat([frame, ticker_features], axis=1)
    if sentiment is not None and not sentiment.empty:
        sentiment_frame = sentiment.copy()
        sentiment_frame["Date"] = pd.to_datetime(sentiment_frame["Date"]).dt.normalize()
        sentiment_frame = sentiment_frame.sort_values("Recorded_At").drop_duplicates(["Ticker", "Date"], keep="first")
        frame = frame.merge(
            sentiment_frame[["Ticker", "Date", "Score"]].rename(columns={"Score": "Sentiment_Score"}),
            on=["Ticker", "Date"], how="left",
        )
    if "Sentiment_Score" not in frame:
        frame["Sentiment_Score"] = 0.0
    frame["Sentiment_Score"] = frame["Sentiment_Score"].fillna(0.0)
    return frame.replace([np.inf, -np.inf], np.nan)


def run_date_grouped_experiment(panel: pd.DataFrame) -> dict:
    ticker_features = [column for column in panel.columns if column.startswith("Ticker_")]
    base_features = ["Return", "Rolling_Abs_Return_20", "Intraday_Range", "Volume_Change", "Close_to_Open"] + ticker_features
    valid = panel.dropna(subset=base_features + ["Target_Abs_Return"]).copy()
    dates = sorted(valid["Date"].unique())
    if len(dates) < 10:
        raise ValueError("At least ten distinct trading dates are required for a date-grouped holdout.")
    split_date = dates[max(1, int(len(dates) * 0.8))]
    train, test = valid[valid["Date"] < split_date], valid[valid["Date"] >= split_date]
    if train.empty or test.empty or set(train["Date"]) & set(test["Date"]):
        raise RuntimeError("Date-grouped split is empty or contains overlapping dates.")

    def fit_score(features: list[str]) -> dict[str, float]:
        model = HistGradientBoostingRegressor(max_iter=150, learning_rate=0.06, max_leaf_nodes=15, random_state=42)
        model.fit(train[features], train["Target_Abs_Return"])
        predicted = model.predict(test[features])
        actual = test["Target_Abs_Return"].to_numpy()
        corr = spearmanr(actual, predicted).statistic if len(actual) > 1 else 0.0
        return {
            "mae": float(mean_absolute_error(actual, predicted)),
            "r2": float(r2_score(actual, predicted, force_finite=True)) if len(actual) > 1 else 0.0,
            "rank_correlation": float(corr) if np.isfinite(corr) else 0.0,
        }

    with_sentiment = fit_score(base_features + ["Sentiment_Score"])
    without_sentiment = fit_score(base_features)
    actual = test["Target_Abs_Return"].to_numpy()
    rolling = test["Rolling_Abs_Return_20"].to_numpy()
    corr = spearmanr(actual, rolling).statistic if len(actual) > 1 else 0.0
    rolling_baseline = {
        "mae": float(mean_absolute_error(actual, rolling)),
        "r2": float(r2_score(actual, rolling, force_finite=True)) if len(actual) > 1 else 0.0,
        "rank_correlation": float(corr) if np.isfinite(corr) else 0.0,
    }
    zero_move_baseline = {
        "mae": float(mean_absolute_error(actual, np.zeros_like(actual))),
        "r2": float(r2_score(actual, np.zeros_like(actual), force_finite=True)) if len(actual) > 1 else 0.0,
    }
    return {
        "train_start": str(train["Date"].min().date()), "train_end": str(train["Date"].max().date()),
        "test_start": str(test["Date"].min().date()), "test_end": str(test["Date"].max().date()),
        "train_rows": int(len(train)), "test_rows": int(len(test)),
        "train_dates": int(train["Date"].nunique()), "test_dates": int(test["Date"].nunique()),
        "pooled_with_sentiment": with_sentiment,
        "pooled_without_sentiment": without_sentiment,
        "rolling_volatility_baseline": rolling_baseline,
        "zero_move_baseline": zero_move_baseline,
    }


def main() -> None:
    load_dotenv(find_dotenv())
    engine = create_engine(get_database_url(), pool_pre_ping=True)
    try:
        with engine.connect() as connection:
            prices = pd.read_sql(text('''
                SELECT "Ticker", "Date", "Open", "High", "Low", "Close", "Volume"
                FROM stock_data WHERE "Close" > 0 ORDER BY "Date", "Ticker"
            '''), connection)
        sentiment = None
        if inspect(engine).has_table("company_daily_sentiment_history"):
            with engine.connect() as connection:
                sentiment = pd.read_sql(text('''
                    SELECT DISTINCT ON ("Ticker", "Date") "Ticker", "Date", "Recorded_At", "Score"
                    FROM company_daily_sentiment_history
                    ORDER BY "Ticker", "Date", "Recorded_At"
                '''), connection)
        metrics = run_date_grouped_experiment(build_panel(prices, sentiment))
        print(json.dumps(metrics, indent=2))
        with engine.begin() as connection:
            connection.execute(text('''
                CREATE TABLE IF NOT EXISTS pooled_model_evaluation_runs (
                    id BIGSERIAL PRIMARY KEY, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    test_start DATE NOT NULL, test_end DATE NOT NULL,
                    train_rows INTEGER NOT NULL, test_rows INTEGER NOT NULL, metrics JSONB NOT NULL
                )
            '''))
            connection.execute(text('''
                INSERT INTO pooled_model_evaluation_runs
                    (test_start, test_end, train_rows, test_rows, metrics)
                VALUES (:test_start, :test_end, :train_rows, :test_rows, CAST(:metrics AS JSONB))
            '''), {
                "test_start": metrics["test_start"], "test_end": metrics["test_end"],
                "train_rows": metrics["train_rows"], "test_rows": metrics["test_rows"],
                "metrics": json.dumps(metrics),
            })
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
