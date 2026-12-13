"""
engine_backtester_gold.py - Dedicated Backtester for Commodities (Gold & Silver).

Specialized institutional testing rules:
1. Higher Timeframe 1h Execution with Daily Trend Gate (50-EMA on daily candles).
2. Strict Session Filter: Restricts setups to 13:00 to 23:30 IST (London Open to NY Session).
3. Max 1 Trade Per Day rule.
4. Wide Volatility Buffers: 1.5x ATR for Gold, 2.0x ATR for Silver.
5. High RR Requirement: 2.5R minimum target (TP1 at 2.5R, TP2 at 4.0R).
6. Real Commodity Frictions: 0.12% spread/slippage buffer + 0.10% taker fee.

Usage:
    python engine_backtester_gold.py --symbol XAUTUSDT --days 180 --risk 20.0 --rr 2.5
    python engine_backtester_gold.py --symbol PAXGUSDT --days 180 --risk 20.0 --rr 2.5
    python engine_backtester_gold.py --symbol XAGUSDT --days 180 --risk 10.0 --rr 3.0
"""
from __future__ import annotations

import argparse
import json
import os
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import requests
from engine_gold_strategy import is_gold_session, load_gold_config

CACHE_DIR = Path(__file__).resolve().parent / ".cache_backtest"
CACHE_DIR.mkdir(parents=True, exist_ok=True)
IST = timezone(timedelta(hours=5, minutes=30))


def calculate_atr(candles: List[Dict[str, Any]], period: int = 14) -> List[float]:
    """Calculates True Range and Wilder's smoothed ATR."""
    if len(candles) < 2:
        return [0.0] * len(candles)

    trs: List[float] = [candles[0]["high"] - candles[0]["low"]]
    for idx in range(1, len(candles)):
        h = candles[idx]["high"]
        l = candles[idx]["low"]
        cp = candles[idx - 1]["close"]
        tr = max(h - l, abs(h - cp), abs(l - cp))
        trs.append(tr)

    atrs: List[float] = [0.0] * len(candles)
    if len(trs) >= period:
        first_atr = sum(trs[:period]) / period
        atrs[period - 1] = first_atr
        for idx in range(period, len(candles)):
            atrs[idx] = (atrs[idx - 1] * (period - 1) + trs[idx]) / period

    return atrs


def resample_to_daily(candles_1h: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Resamples 1h candles into Daily OHLCV candles."""
    daily_candles: List[Dict[str, Any]] = []
    current_day: Optional[str] = None
    cur_candle: Optional[Dict[str, Any]] = None

    for c in candles_1h:
        dt = datetime.fromtimestamp(c["time"] / 1000, tz=timezone.utc)
        day_str = dt.strftime("%Y-%m-%d")

        if day_str != current_day:
            if cur_candle is not None:
                daily_candles.append(cur_candle)
            current_day = day_str
            cur_candle = {
                "day": day_str,
                "time": c["time"],
                "open": c["open"],
                "high": c["high"],
                "low": c["low"],
                "close": c["close"],
                "volume": c.get("volume", 0.0),
            }
        else:
            cur_candle["high"] = max(cur_candle["high"], c["high"])
            cur_candle["low"] = min(cur_candle["low"], c["low"])
            cur_candle["close"] = c["close"]
            cur_candle["volume"] += c.get("volume", 0.0)

    if cur_candle is not None:
        daily_candles.append(cur_candle)

    return daily_candles


def resample_candles_to_1h(candles_15m: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Resamples 15m candles into 1h OHLCV candles."""
    if not candles_15m:
        return []

    candles_1h: List[Dict[str, Any]] = []
    current_bucket: Optional[int] = None
    cur_candle: Optional[Dict[str, Any]] = None

    for c in candles_15m:
        t = c["time"]
        bucket = (t // 3600000) * 3600000
        if bucket != current_bucket:
            if cur_candle is not None:
                candles_1h.append(cur_candle)
            current_bucket = bucket
            cur_candle = {
                "time": bucket,
                "open": c["open"],
                "high": c["high"],
                "low": c["low"],
                "close": c["close"],
                "volume": c.get("volume", 0.0),
                "close_time": bucket + 3599999,
            }
        else:
            cur_candle["high"] = max(cur_candle["high"], c["high"])
            cur_candle["low"] = min(cur_candle["low"], c["low"])
            cur_candle["close"] = c["close"]
            cur_candle["volume"] += c.get("volume", 0.0)
            cur_candle["close_time"] = c.get("close_time", bucket + 3599999)

    if cur_candle is not None:
        candles_1h.append(cur_candle)

    return candles_1h


def fetch_gold_candles(symbol: str, timeframe: str = "1h", days: int = 180) -> List[Dict[str, Any]]:
    """Fetches historical 1h candles with disk caching and offline resampling."""
    norm_sym = symbol.upper().replace("-", "").replace("/", "")
    cache_file = CACHE_DIR / f"{norm_sym}_{timeframe}_{days}d.json"

    if cache_file.exists():
        try:
            mtime = os.path.getmtime(cache_file)
            if time.time() - mtime < 86400 * 7:  # 7d cache
                with open(cache_file, "r", encoding="utf-8") as f:
                    cached = json.load(f)
                    if cached and len(cached) >= 30:
                        print(f"📦 Loaded {len(cached):,} candles from local cache: {cache_file.name}")
                        return cached
        except Exception:
            pass

    # Attempt fetching from Binance
    print(f"🌐 Fetching {days} days of {timeframe} data for {norm_sym} from Binance API...")
    end_time_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    start_time_ms = end_time_ms - int(days * 86400 * 1000)
    all_candles: List[Dict[str, Any]] = []

    current_start = start_time_ms
    while current_start < end_time_ms:
        url = f"https://api.binance.com/api/v3/klines?symbol={norm_sym}&interval={timeframe}&startTime={current_start}&limit=1000"
        try:
            resp = requests.get(url, timeout=10)
            if resp.status_code != 200:
                break
            raw_klines = resp.json()
            if not raw_klines or not isinstance(raw_klines, list):
                break

            for row in raw_klines:
                all_candles.append({
                    "time": int(row[0]),
                    "open": float(row[1]),
                    "high": float(row[2]),
                    "low": float(row[3]),
                    "close": float(row[4]),
                    "volume": float(row[5]),
                })

            last_open_time = int(raw_klines[-1][0])
            if last_open_time <= current_start:
                break
            current_start = last_open_time + 1
            if len(raw_klines) < 1000:
                break
        except Exception as e:
            print(f"⚠️ Fetch error: {e}")
            break

    if all_candles:
        try:
            with open(cache_file, "w", encoding="utf-8") as f:
                json.dump(all_candles, f)
        except Exception:
            pass

    return all_candles


def run_gold_backtest(
    candles_1h: List[Dict[str, Any]],
    symbol: str = "XAUTUSDT",
    risk_per_trade_usd: float = 20.0,
    target_rr: float = 2.5,
    tp2_rr: float = 4.0,
    session_filter_enabled: bool = True,
    trend_filter_enabled: bool = True,
    max_trades_per_day: int = 1,
    fee_rate: float = 0.0005,  # 0.05% taker
    spread_rate: float = 0.0012,  # 0.12% commodity spread/slippage
    daily_stop_usd: Optional[float] = 50.0,  # $50 daily stop
    weekly_stop_usd: Optional[float] = 150.0,  # $150 weekly stop
) -> Dict[str, Any]:
    """Runs specialized commodity backtest with session, daily trend gating and circuit breakers."""
    if len(candles_1h) < 60:
        return {"error": "Insufficient candle data for gold backtesting"}

    norm_sym = symbol.upper().replace("-", "").replace("/", "")
    is_silver = "XAG" in norm_sym
    atr_mult = 2.0 if is_silver else 1.5

    # 1. Resample to daily for Daily 50-EMA Trend
    daily_candles = resample_to_daily(candles_1h)
    daily_closes = [c["close"] for c in daily_candles]
    daily_ema50 = [daily_closes[0]] * len(daily_closes)
    mult = 2.0 / (50 + 1)
    for idx in range(1, len(daily_closes)):
        daily_ema50[idx] = (daily_closes[idx] - daily_ema50[idx - 1]) * mult + daily_ema50[idx - 1]

    # Map daily timestamp to trend
    daily_trend_map: Dict[str, str] = {}
    for idx, dc in enumerate(daily_candles):
        trend = "BULLISH" if dc["close"] > daily_ema50[idx] else "BEARISH"
        daily_trend_map[dc["day"]] = trend

    atrs = calculate_atr(candles_1h, period=14)
    trades: List[Dict[str, Any]] = []

    session_blocked = 0
    trend_blocked = 0
    daily_limit_blocked = 0
    daily_stop_blocked = 0
    weekly_stop_blocked = 0
    setups_scanned = 0

    daily_trade_counts: Dict[str, int] = {}
    daily_net_loss: Dict[str, float] = {}
    weekly_net_loss: Dict[str, float] = {}
    n = len(candles_1h)
    i = 30

    while i < n - 10:
        c = candles_1h[i]
        c_dt = datetime.fromtimestamp(c["time"] / 1000, tz=timezone.utc)
        day_key = c_dt.strftime("%Y-%m-%d")
        c_week = c_dt.strftime("%Y-W%W")

        # Session Gate Check (London / NY: 13:00 to 23:30 IST)
        if session_filter_enabled and not is_gold_session(c_dt):
            session_blocked += 1
            i += 1
            continue

        # Max 1 trade per day limit
        if daily_trade_counts.get(day_key, 0) >= max_trades_per_day:
            daily_limit_blocked += 1
            i += 1
            continue

        # Daily Stop Loss ($50)
        if daily_stop_usd is not None and daily_net_loss.get(day_key, 0.0) <= -abs(daily_stop_usd):
            daily_stop_blocked += 1
            i += 1
            continue

        # Weekly Stop Loss ($150)
        if weekly_stop_usd is not None and weekly_net_loss.get(c_week, 0.0) <= -abs(weekly_stop_usd):
            weekly_stop_blocked += 1
            i += 1
            continue

        atr = atrs[i] or (c["close"] * 0.005)
        body = abs(c["close"] - c["open"])
        candle_range = max(c["high"] - c["low"], 1e-6)
        body_ratio = body / candle_range

        # Displacement Requirement: Institutional candle with strong body
        displacement_strong = (body >= 1.2 * atr) and (body_ratio >= 0.55)
        if not displacement_strong:
            i += 1
            continue

        daily_trend = daily_trend_map.get(day_key, "NEUTRAL")

        # SMC Liquidity Sweep & MSS on 1h
        # Bullish setup: Sweep of recent low + strong close
        setup_found = False
        direction = ""
        entry = 0.0
        stop_loss = 0.0
        tp1 = 0.0
        tp2 = 0.0

        prev_candles = candles_1h[i - 15 : i]
        lowest_low = min(k["low"] for k in prev_candles)
        highest_high = max(k["high"] for k in prev_candles)

        # Bullish Pullback / Reversal
        if c["low"] < lowest_low and c["close"] > lowest_low and c["close"] > c["open"]:
            setups_scanned += 1
            if trend_filter_enabled and daily_trend == "BEARISH":
                trend_blocked += 1
            else:
                direction = "LONG"
                entry = c["close"]
                sl_dist = max(atr_mult * atr, entry * 0.004)
                stop_loss = round(entry - sl_dist, 4)
                tp1 = round(entry + (target_rr * sl_dist), 4)
                tp2 = round(entry + (tp2_rr * sl_dist), 4)
                setup_found = True

        # Bearish Pullback / Reversal
        elif c["high"] > highest_high and c["close"] < highest_high and c["close"] < c["open"]:
            setups_scanned += 1
            if trend_filter_enabled and daily_trend == "BULLISH":
                trend_blocked += 1
            else:
                direction = "SHORT"
                entry = c["close"]
                sl_dist = max(atr_mult * atr, entry * 0.004)
                stop_loss = round(entry + sl_dist, 4)
                tp1 = round(entry - (target_rr * sl_dist), 4)
                tp2 = round(entry - (tp2_rr * sl_dist), 4)
                setup_found = True

        if not setup_found:
            i += 1
            continue

        daily_trade_counts[day_key] = daily_trade_counts.get(day_key, 0) + 1

        risk_unit = abs(entry - stop_loss)
        qty = round(risk_per_trade_usd / risk_unit, 4)

        # Simulate Trade Forward
        tp1_hit = False
        effective_sl = stop_loss
        exit_price = 0.0
        exit_reason = ""
        exit_time = 0
        rem_qty = qty
        booked_pnl = 0.0

        sim_idx = i + 1
        while sim_idx < n:
            bar = candles_1h[sim_idx]
            if direction == "LONG":
                if bar["low"] <= effective_sl:
                    exit_price = effective_sl
                    exit_reason = "STOP_LOSS" if not tp1_hit else "BREAKEVEN"
                    exit_time = bar["time"]
                    break
                if not tp1_hit and bar["high"] >= tp1:
                    tp1_hit = True
                    booked_pnl = (qty * 0.5) * (tp1 - entry)
                    rem_qty = qty * 0.5
                    effective_sl = entry  # Breakeven SL
                if tp1_hit and bar["high"] >= tp2:
                    exit_price = tp2
                    exit_reason = "TP2_TARGET"
                    exit_time = bar["time"]
                    break
            else:  # SHORT
                if bar["high"] >= effective_sl:
                    exit_price = effective_sl
                    exit_reason = "STOP_LOSS" if not tp1_hit else "BREAKEVEN"
                    exit_time = bar["time"]
                    break
                if not tp1_hit and bar["low"] <= tp1:
                    tp1_hit = True
                    booked_pnl = (qty * 0.5) * (entry - tp1)
                    rem_qty = qty * 0.5
                    effective_sl = entry  # Breakeven SL
                if tp1_hit and bar["low"] <= tp2:
                    exit_price = tp2
                    exit_reason = "TP2_TARGET"
                    exit_time = bar["time"]
                    break
            sim_idx += 1

        if exit_price == 0.0:
            exit_price = candles_1h[-1]["close"]
            exit_reason = "END_OF_DATA"
            exit_time = candles_1h[-1]["time"]

        if direction == "LONG":
            step_pnl = rem_qty * (exit_price - entry)
        else:
            step_pnl = rem_qty * (entry - exit_price)

        gross_pnl = round(booked_pnl + step_pnl, 2)
        notional_entry = qty * entry
        notional_exit = (qty * 0.5 * tp1 + rem_qty * exit_price) if tp1_hit else (qty * exit_price)
        fees = round((notional_entry + notional_exit) * fee_rate, 2)
        slippage = round(notional_entry * spread_rate, 2)
        net_pnl = round(gross_pnl - fees - slippage, 2)

        trades.append({
            "entry_time": datetime.fromtimestamp(c["time"] / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M"),
            "exit_time": datetime.fromtimestamp(exit_time / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M"),
            "direction": direction,
            "entry": entry,
            "exit": exit_price,
            "sl": stop_loss,
            "tp1": tp1,
            "tp2": tp2,
            "outcome": exit_reason,
            "gross_pnl": gross_pnl,
            "fees": fees,
            "slippage": slippage,
            "net_pnl": net_pnl,
        })

        # Record daily & weekly loss for circuit breakers
        daily_net_loss[day_key] = daily_net_loss.get(day_key, 0.0) + net_pnl
        weekly_net_loss[c_week] = weekly_net_loss.get(c_week, 0.0) + net_pnl

        i = sim_idx + 1

    total_trades = len(trades)
    stats_base = {
        "setups_scanned": setups_scanned,
        "session_blocked": session_blocked,
        "trend_blocked": trend_blocked,
        "daily_limit_blocked": daily_limit_blocked,
        "daily_stop_blocked": daily_stop_blocked,
        "weekly_stop_blocked": weekly_stop_blocked,
        "total_trades": total_trades,
    }
    if total_trades == 0:
        return {"total_trades": 0, "message": "No commodity trades passed gates.", **stats_base}

    wins = [t for t in trades if t["net_pnl"] > 0.05]
    losses = [t for t in trades if t["net_pnl"] < -0.05]
    breakevens = [t for t in trades if abs(t["net_pnl"]) <= 0.05]

    long_trades = [t for t in trades if t["direction"] == "LONG"]
    short_trades = [t for t in trades if t["direction"] == "SHORT"]

    long_wins = [t for t in long_trades if t["net_pnl"] > 0]
    short_wins = [t for t in short_trades if t["net_pnl"] > 0]

    gross_profit = sum(t["gross_pnl"] for t in wins)
    gross_loss = abs(sum(t["gross_pnl"] for t in losses)) or 1e-6
    total_fees = sum(t["fees"] + t["slippage"] for t in trades)
    net_profit = sum(t["net_pnl"] for t in trades)

    profit_factor = round(gross_profit / gross_loss, 2)
    win_rate = round((len(wins) / total_trades) * 100.0, 1)

    # Drawdown
    equity = 1000.0
    peak = equity
    max_dd = 0.0
    for t in trades:
        equity += t["net_pnl"]
        if equity > peak:
            peak = equity
        dd = peak - equity
        if dd > max_dd:
            max_dd = dd

    max_dd_pct = round((max_dd / peak) * 100.0, 2) if peak > 0 else 0.0

    return {
        **stats_base,
        "wins": len(wins),
        "losses": len(losses),
        "breakevens": len(breakevens),
        "win_rate_pct": win_rate,
        "profit_factor": profit_factor,
        "long_trades": len(long_trades),
        "long_win_rate_pct": round((len(long_wins) / len(long_trades) * 100.0), 1) if long_trades else 0.0,
        "short_trades": len(short_trades),
        "short_win_rate_pct": round((len(short_wins) / len(short_trades) * 100.0), 1) if short_trades else 0.0,
        "total_fees_paid_usd": round(total_fees, 2),
        "net_pnl_usd": round(net_profit, 2),
        "max_drawdown_usd": round(max_dd, 2),
        "max_drawdown_pct": max_dd_pct,
        "recent_trades": trades[-5:],
    }


def print_gold_report(symbol: str, days: int, stats: Dict[str, Any]) -> None:
    """Prints institutional report for commodity backtesting."""
    print("\n" + "═" * 70)
    print(f" 🪙 INSTITUTIONAL COMMODITY REPORT: {symbol} (1h) - {days} DAYS")
    print("═" * 70)
    print("🔍 --- COMMODITY GATES DIAGNOSTICS ---")
    print(f" • Setups Scanned (1h):     {stats.get('setups_scanned', 0)}")
    print(f" • Asian Session Blocked:   {stats.get('session_blocked', 0)} bars")
    print(f" • Daily Trend Blocked:     {stats.get('trend_blocked', 0)} counter-trend setups")
    print(f" • Daily Limit Blocked:     {stats.get('daily_limit_blocked', 0)} (max 1 trade/day)")
    if stats.get("daily_stop_blocked", 0) > 0:
        print(f" • Daily Stop Blocked:      {stats.get('daily_stop_blocked', 0)} (Hit -$50 limit)")
    if stats.get("weekly_stop_blocked", 0) > 0:
        print(f" • Weekly Stop Blocked:     {stats.get('weekly_stop_blocked', 0)} (Hit -$150 limit)")
    print("─" * 70)

    if stats.get("total_trades", 0) == 0:
        print(" No trades passed strict commodity gates.")
        print("═" * 70)
        return

    net_pnl = stats["net_pnl_usd"]
    pnl_str = f"+${net_pnl:,.2f}" if net_pnl >= 0 else f"-${abs(net_pnl):,.2f}"
    pnl_color = "\033[92m" if net_pnl >= 0 else "\033[91m"
    reset = "\033[0m"

    print(f" • Total Completed Trades:   {stats['total_trades']} (Disciplined Institutional Volume)")
    print(f" • Win / Loss / Breakeven:   {stats['wins']} Wins | {stats['losses']} Losses | {stats['breakevens']} BEs")
    print(f" • Overall Win Rate:         {stats['win_rate_pct']}%")
    print(f" • Profit Factor:            {stats['profit_factor']}")
    print(f" • Net Realized PnL:         {pnl_color}{pnl_str}{reset} (after all fees & slippage)")
    print(f" • Total Fees & Slippage:    ${stats['total_fees_paid_usd']:,.2f}")
    print(f" • Max Drawdown:             ${stats['max_drawdown_usd']:,.2f} ({stats['max_drawdown_pct']}%)")
    print("─" * 70)
    print(f" • Long Trades:              {stats['long_trades']} | Win Rate: {stats['long_win_rate_pct']}%")
    print(f" • Short Trades:             {stats['short_trades']} | Win Rate: {stats['short_win_rate_pct']}%")
    print("═" * 70)

    print("\nRecent Trades:")
    for t in stats.get("recent_trades", []):
        outcome_tag = "✅ WIN " if t["net_pnl"] > 0 else ("🛑 LOSS" if t["net_pnl"] < 0 else "⚖️ BE  ")
        print(f"  [{t['entry_time']}] {t['direction']:5} | Entry: ${t['entry']:<9.2f} | Exit: ${t['exit']:<9.2f} | PnL: ${t['net_pnl']:+6.2f} | {outcome_tag} ({t['outcome']})")
    print("═" * 70 + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description="Commodity SMC Backtester (Gold & Silver)")
    parser.add_argument("--symbol", default="XAUTUSDT", help="Commodity pair (default: XAUTUSDT, PAXGUSDT, XAGUSDT)")
    parser.add_argument("--timeframe", default="1h", help="Timeframe (default: 1h)")
    parser.add_argument("--days", type=int, default=180, help="Days of history (default: 180)")
    parser.add_argument("--risk", type=float, default=20.0, help="Risk per trade in USD (default: 20.0)")
    parser.add_argument("--rr", type=float, default=2.5, help="Target RR for TP1 (default: 2.5)")
    parser.add_argument("--daily-stop", type=float, default=50.0, help="Daily Stop Loss in USD (Default: $50.0)")
    parser.add_argument("--weekly-stop", type=float, default=150.0, help="Weekly Stop Loss in USD (Default: $150.0)")
    parser.add_argument("--no-session-filter", action="store_true", default=False, help="Disable London/NY session filter")
    parser.add_argument("--no-trend-filter", action="store_true", default=False, help="Disable Daily 50-EMA Trend filter")
    args = parser.parse_args()

    requested_tf = args.timeframe if hasattr(args, "timeframe") else "1h"
    if requested_tf != "1h":
        print(f"\n❌ Gold/Commodity engine sirf 1h par chalega, '{requested_tf}' band hai. 1h specify karein.")
        return

    candles = fetch_gold_candles(symbol=args.symbol, timeframe="1h", days=args.days)
    if not candles:
        print(f"❌ Could not obtain 1h historical candle data for {args.symbol}.")
        return

    spread_rate = 0.0015 if "XAG" in args.symbol.upper() else 0.0012
    stats = run_gold_backtest(
        candles_1h=candles,
        symbol=args.symbol,
        risk_per_trade_usd=args.risk,
        target_rr=args.rr,
        tp2_rr=4.0 if "XAG" not in args.symbol.upper() else 4.5,
        session_filter_enabled=not args.no_session_filter,
        trend_filter_enabled=not args.no_trend_filter,
        max_trades_per_day=1,
        spread_rate=spread_rate,
        daily_stop_usd=args.daily_stop,
        weekly_stop_usd=args.weekly_stop,
    )

    print_gold_report(symbol=args.symbol, days=args.days, stats=stats)


if __name__ == "__main__":
    main()
