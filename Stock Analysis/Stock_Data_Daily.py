import sys
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

NSE_CLOSED_DATES = {
    # NSE capital-market holidays from circular NSE/CMTR/71775 (2026).
    date(2026, 1, 26), date(2026, 3, 3), date(2026, 3, 26), date(2026, 3, 31),
    date(2026, 4, 3), date(2026, 4, 14), date(2026, 5, 1), date(2026, 5, 28),
    date(2026, 6, 26), date(2026, 9, 14), date(2026, 10, 2), date(2026, 10, 20),
    date(2026, 11, 10), date(2026, 11, 24), date(2026, 12, 25),
    # NSE capital-market holidays from circular NSE/CMTR/78111 (2027).
    date(2027, 1, 26), date(2027, 3, 10), date(2027, 3, 22), date(2027, 3, 26),
    date(2027, 4, 14), date(2027, 4, 15), date(2027, 4, 19), date(2027, 5, 17),
    date(2027, 6, 16), date(2027, 10, 29),
}


def is_trading_day(day: date) -> bool:
    return day.weekday() < 5 and day not in NSE_CLOSED_DATES


def next_trading_day(day: date) -> date:
    candidate = day + timedelta(days=1)
    while not is_trading_day(candidate):
        candidate += timedelta(days=1)
    return candidate


if len(sys.argv) > 1 and sys.argv[1] in {"--calendar-check", "--next-trading-day"}:
    command = sys.argv[1]
    requested_day = date.fromisoformat(sys.argv[2]) if len(sys.argv) > 2 else datetime.now(ZoneInfo("Asia/Kolkata")).date()
    if command == "--calendar-check":
        print(str(is_trading_day(requested_day)).lower())
    else:
        print(next_trading_day(requested_day).isoformat())
    raise SystemExit(0)

from dotenv import load_dotenv, find_dotenv
from db_config import get_database_url
import os
import yfinance as yf
import pandas as pd
from sqlalchemy import create_engine, text
import time
import gc

load_dotenv(find_dotenv())

if not is_trading_day(datetime.now(ZoneInfo("Asia/Kolkata")).date()):
    print("NSE is closed today; skipping daily stock ingestion.")
    raise SystemExit(0)

DATABASE_URL = get_database_url()

tickers = [
    'RELIANCE.NS', 'TCS.NS', 'INFY.NS', 'HDFCBANK.NS', 'ICICIBANK.NS',
    'KOTAKBANK.NS', 'HCLTECH.NS', 'LT.NS', 'ITC.NS', 'SBIN.NS',
    'BHARTIARTL.NS', 'ASIANPAINT.NS', 'BAJFINANCE.NS', 'BAJAJFINSV.NS', 'HINDUNILVR.NS',
    'MARUTI.NS', 'NESTLEIND.NS', 'NTPC.NS', 'ONGC.NS', 'POWERGRID.NS',
    'TITAN.NS', 'ULTRACEMCO.NS', 'WIPRO.NS', 'TECHM.NS', 'SUNPHARMA.NS',
    'ADANIENT.NS', 'DIVISLAB.NS', 'EICHERMOT.NS', 'APOLLOHOSP.NS', 'GRASIM.NS', 'LTM.NS',
    'JSWSTEEL.NS', 'TATASTEEL.NS', 'DRREDDY.NS', 'HEROMOTOCO.NS', 'CIPLA.NS',
    'COALINDIA.NS', 'HDFCLIFE.NS', 'HINDALCO.NS', 'INDUSINDBK.NS', 'BAJAJ-AUTO.NS',
    'BRITANNIA.NS', 'SBILIFE.NS', 'UPL.NS', 'AXISBANK.NS', 'SHREECEM.NS',
    'TATACONSUM.NS', 'M&M.NS', 'HAL.NS', 'DLF.NS', 'ABB.NS', 'ADANIGREEN.NS',
    'ADANIPOWER.NS', 'ADANIPORTS.NS', 'AMBUJACEM.NS', 'BAJAJHLDNG.NS', 'BANKBARODA.NS',
    'BPCL.NS', 'BOSCHLTD.NS', 'CANBK.NS', 'ACC.NS', 'DMART.NS', 'BANDHANBNK.NS', 'BIOCON.NS',
    'CHOLAFIN.NS', 'COLPAL.NS', 'GAIL.NS', 'GODREJCP.NS', 'ICICIGI.NS', 'ICICILIFE.NS',
    'INDHOTEL.NS', 'INDUSTOWER.NS', 'NAUKRI.NS', 'INDIGO.NS', 'LICI.NS', 'MARICO.NS',
    'MPHASIS.NS', 'MUTHOOTFIN.NS', 'PAYTM.NS', 'PIIND.NS', 'PIDILITIND.NS', 'SBICARD.NS',
    'SRF.NS', 'MOTHERSON.NS', 'SIEMENS.NS', 'TATAPOWER.NS', 'TORNTPHARM.NS', 'UNITDSPR.NS',
    'VEDL.NS', 'ETERNAL.NS', 'PETRONET.NS', 'PGHH.NS', 'POLYCAB.NS', 'HAVELLS.NS',
    'CONCOR.NS', 'IRCTC.NS', 'TRENT.NS', 'TVSMOTOR.NS', 'JUBLFOOD.NS'
]

engine = create_engine(DATABASE_URL, pool_pre_ping=True)

with engine.begin() as conn:
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS stock_data (
            "Ticker" TEXT NOT NULL,
            "Date" DATE NOT NULL,
            "Open" DOUBLE PRECISION,
            "High" DOUBLE PRECISION,
            "Low" DOUBLE PRECISION,
            "Close" DOUBLE PRECISION,
            "Volume" BIGINT,
            PRIMARY KEY ("Ticker", "Date")
        )
    """))
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS ticker_ingestion_status (
            ticker TEXT PRIMARY KEY,
            last_check_date DATE NOT NULL,
            consecutive_failures INTEGER NOT NULL DEFAULT 0,
            last_error TEXT,
            alert_emitted BOOLEAN NOT NULL DEFAULT FALSE
        )
    """))

def download_with_retry(ticker, period='5d', max_retries=3, initial_wait=2):
    for attempt in range(max_retries):
        try:
            time.sleep(5)
            # Added timeout=10 to prevent hanging
            data = yf.download(ticker, period=period, auto_adjust=False, progress=False, timeout=10)

            # Force an error if yfinance returns empty data due to a rate limit
            if data is None or data.empty:
                raise ValueError("Empty data returned. Likely rate-limited.")

            return data
        except Exception as e:
            if attempt < max_retries - 1:
                wait_time = initial_wait * (2 ** attempt)
                print(f"Retry {attempt + 1} for {ticker} after {wait_time}s...")
                time.sleep(wait_time)
            else:
                print(f"Failed to fetch data for {ticker}: {e}")
                return None

all_data_list = []
ticker_statuses = []

print(f"Starting data download for {len(tickers)} tickers...")
for ticker in tickers:
    # Request extra days so a delayed provider response still includes the
    # most recent completed trading session.
    data = download_with_retry(ticker, period='5d')

    if data is None or data.empty:
        ticker_statuses.append((ticker, False))
        continue

    if isinstance(data.columns, pd.MultiIndex):
        data.columns = data.columns.get_level_values(0)

    data = data.reset_index()
    # Add capitalized Ticker column
    data['Ticker'] = ticker

    # Keep exactly the capitalized columns needed
    keep_cols = ['Ticker', 'Date', 'Open', 'High', 'Low', 'Close', 'Volume']
    data = data[[col for col in keep_cols if col in data.columns]]

    all_data_list.append(data)
    ticker_statuses.append((ticker, True))
    print(f"Downloaded {ticker}")

if all_data_list:
    final_df = pd.concat(all_data_list, ignore_index=True)

    # Process using the capitalized column names
    final_df['Date'] = pd.to_datetime(final_df['Date']).dt.date
    for col in ['Open', 'High', 'Low', 'Close']:
        final_df[col] = pd.to_numeric(final_df[col], errors='coerce')
        
    final_df = final_df.dropna(subset=['Close'])
    final_df = final_df[final_df['Close'] > 0.0]
    
    final_df['Volume'] = pd.to_numeric(final_df['Volume'], errors='coerce').fillna(0).astype(int)

    print(f"Total rows fetched: {len(final_df)}. Inserting any new (ticker, date) rows...")

    with engine.begin() as conn:
        conn.execute(text("CREATE TEMP TABLE temp_stock_data (LIKE stock_data INCLUDING DEFAULTS) ON COMMIT DROP;"))

        # Lowered chunksize to 5000 to prevent PostgreSQL parameter crash
        final_df.to_sql('temp_stock_data', con=conn, if_exists='append', index=False, method='multi', chunksize=5000)

        # Skip-duplicates: if a (Ticker, Date) row already exists, leave it alone.
        # Ensure all columns are wrapped in double quotes for Postgres case sensitivity.
        conn.execute(text("""
            INSERT INTO stock_data ("Ticker", "Date", "Open", "High", "Low", "Close", "Volume")
            SELECT "Ticker", "Date", "Open", "High", "Low", "Close", "Volume" FROM temp_stock_data
            ON CONFLICT ("Ticker", "Date") DO NOTHING;
        """))

    print("Database sync completed successfully.")
    del final_df
    del all_data_list
    gc.collect()
else:
    print("No data collected to upload.")

with engine.begin() as conn:
    for ticker, succeeded in ticker_statuses:
        result = conn.execute(text("""
            INSERT INTO ticker_ingestion_status
                (ticker, last_check_date, consecutive_failures, last_error, alert_emitted)
            VALUES (:ticker, CURRENT_DATE, :failures, :error, FALSE)
            ON CONFLICT (ticker) DO UPDATE SET
                consecutive_failures = CASE
                    WHEN EXCLUDED.consecutive_failures = 0 THEN 0
                    WHEN ticker_ingestion_status.last_check_date = CURRENT_DATE
                        THEN ticker_ingestion_status.consecutive_failures
                    ELSE ticker_ingestion_status.consecutive_failures + 1
                END,
                last_check_date = CURRENT_DATE,
                last_error = EXCLUDED.last_error,
                alert_emitted = CASE WHEN EXCLUDED.consecutive_failures = 0
                    THEN FALSE ELSE ticker_ingestion_status.alert_emitted END
            RETURNING consecutive_failures, alert_emitted
        """), {
            "ticker": ticker,
            "failures": 0 if succeeded else 1,
            "error": None if succeeded else "No usable market data after retries",
        }).one()
        if result.consecutive_failures >= 3 and not result.alert_emitted:
            print(f"ALERT: {ticker} has returned no usable data for {result.consecutive_failures} consecutive trading days.")
            conn.execute(text("""
                UPDATE ticker_ingestion_status SET alert_emitted = TRUE WHERE ticker = :ticker
            """), {"ticker": ticker})
