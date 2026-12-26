"""NSE capital-market trading calendar helpers."""

from datetime import date, timedelta
from datetime import datetime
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


if __name__ == "__main__":
    print(str(is_trading_day(datetime.now(ZoneInfo("Asia/Kolkata")).date())).lower())
