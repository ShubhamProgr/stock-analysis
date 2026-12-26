"""Configurable Indian cash-equity delivery cost model for paper trades."""

import os


def _rate(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


def transaction_costs(buy_notional: float, sell_notional: float) -> dict[str, float]:
    mode = os.getenv("PAPER_TRADE_MODE", "intraday").strip().lower()
    if mode not in {"intraday", "delivery"}:
        raise ValueError("PAPER_TRADE_MODE must be intraday or delivery.")
    brokerage_flat = _rate("PAPER_BROKERAGE_FLAT", 20.0 if mode == "intraday" else 0.0)
    brokerage_rate = _rate("PAPER_BROKERAGE_RATE", 0.0003 if mode == "intraday" else 0.0)
    exchange_rate = _rate("PAPER_EXCHANGE_RATE", 0.0000307)
    sebi_rate = _rate("PAPER_SEBI_RATE", 0.0000001)
    default_buy_stt, default_sell_stt = (0.0, 0.00025) if mode == "intraday" else (0.001, 0.001)
    buy_stt_rate = _rate("PAPER_BUY_STT_RATE", default_buy_stt)
    sell_stt_rate = _rate("PAPER_SELL_STT_RATE", default_sell_stt)
    stamp_rate = _rate("PAPER_STAMP_RATE", 0.00003 if mode == "intraday" else 0.00015)
    gst_rate = _rate("PAPER_GST_RATE", 0.18)
    dp_fee = _rate("PAPER_DP_FEE_PER_SELL", 0.0 if mode == "intraday" else 15.34)

    def brokerage(notional: float) -> float:
        pct = max(0.0, notional * brokerage_rate)
        return min(brokerage_flat, pct) if brokerage_flat and brokerage_rate else max(brokerage_flat, pct)

    buy_brokerage = brokerage(buy_notional)
    sell_brokerage = brokerage(sell_notional)
    buy_exchange = buy_notional * exchange_rate
    sell_exchange = sell_notional * exchange_rate
    buy_sebi = buy_notional * sebi_rate
    sell_sebi = sell_notional * sebi_rate
    buy_stt = buy_notional * buy_stt_rate
    sell_stt = sell_notional * sell_stt_rate
    stamp = buy_notional * stamp_rate
    buy_gst = (buy_brokerage + buy_exchange + buy_sebi) * gst_rate
    sell_gst = (sell_brokerage + sell_exchange + sell_sebi) * gst_rate

    return {
        "buy_brokerage": buy_brokerage,
        "buy_stt": buy_stt,
        "buy_exchange": buy_exchange,
        "buy_sebi": buy_sebi,
        "buy_gst": buy_gst,
        "stamp_duty": stamp,
        "sell_brokerage": sell_brokerage,
        "sell_stt": sell_stt,
        "sell_exchange": sell_exchange,
        "sell_sebi": sell_sebi,
        "sell_gst": sell_gst,
        "dp_fee": dp_fee,
        "buy_total": buy_brokerage + buy_stt + buy_exchange + buy_sebi + buy_gst + stamp,
        "sell_total": sell_brokerage + sell_stt + sell_exchange + sell_sebi + sell_gst + dp_fee,
    }


def round_trip(budget: float, open_price: float, close_price: float) -> dict[str, object]:
    if budget <= 0 or open_price <= 0 or close_price <= 0:
        raise ValueError("Budget and open/close prices must be positive.")
    slippage_rate = _rate("PAPER_SLIPPAGE_BPS_PER_SIDE", 5.0) / 10_000
    notional = budget
    for _ in range(8):
        fees = transaction_costs(notional, notional * close_price / open_price)
        entry_slippage = notional * slippage_rate
        revised = max(0.0, budget - fees["buy_total"] - entry_slippage)
        if abs(revised - notional) < 1e-9:
            break
        notional = revised

    shares = notional / (open_price * (1 + slippage_rate))
    buy_notional = shares * open_price
    sell_notional = shares * close_price
    fees = transaction_costs(buy_notional, sell_notional)
    slippage_cost = (buy_notional + sell_notional) * slippage_rate
    gross_pnl = shares * (close_price - open_price)
    net_pnl = gross_pnl - fees["buy_total"] - fees["sell_total"] - slippage_cost
    return {
        "shares": shares,
        "open_price": open_price,
        "close_price": close_price,
        "gross_pnl": gross_pnl,
        "net_pnl": net_pnl,
        "fees": fees,
        "slippage_cost": slippage_cost,
        "spend": buy_notional + fees["buy_total"] + buy_notional * slippage_rate,
    }
