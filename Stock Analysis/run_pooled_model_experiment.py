"""Run a date-grouped pooled next-day volatility experiment without changing live forecasts."""

import json

import pandas as pd
from dotenv import find_dotenv, load_dotenv
from sqlalchemy import create_engine, inspect, text

from db_config import get_database_url
from pooled_model_experiment import build_panel, run_date_grouped_experiment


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
