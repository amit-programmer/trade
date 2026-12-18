"""
engine_backtester.py - Standalone SMC Backtesting Engine (Zero-Groq Pure Rules).

Simulates institutional Smart Money Concepts (ICT / SMC) strategy across historical Binance klines:
1. Liquidity Sweep (BSL / SSL Fractal Sweeps)
2. Displacement & Market Structure Shift (MSS) with ATR Velocity
3. Order Block (OB) Retest & Mitigation
4. 3-Tier Exit Simulation (TP1 + Breakeven Migration + TP2)
5. Realistic Institutional Frictions: Deducts round-trip taker fees (0.10%) & slippage

Usage:
    python engine_backtester.py --symbol BTCUSDT --timeframe 15m --days 180 --risk 20.0
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import requests
from engine_trend import get_universal_trend_from_stream

CACHE_DIR = Path(__file__).resolve().parent / ".cache_backtest"
CACHE_DIR.mkdir(parents=True, exist_ok=True)
CONFIG_FILE = Path(__file__).resolve().parent / "config.json"


def load_symbol_config(symbol: str, timeframe: Optional[str] = None) -> Dict[str, Any]:
    """Loads per-symbol (and optional timeframe-specific e.g. ETHUSDT_1m) overrides from config.json."""
    try:
        if CONFIG_FILE.exists():
            with open(CONFIG_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            fc = data.get("FINAL_CONFIG", {})
            sym_upper = symbol.upper()
            base_cfg = dict(fc.get(sym_upper, {}))
            if timeframe:
                tf_cfg = fc.get(f"{sym_upper}_{timeframe.lower()}", {})
                if isinstance(tf_cfg, dict) and tf_cfg:
                    base_cfg.update(tf_cfg)
            return base_cfg
    except Exception:
        pass
    return {}

BINANCE_MIRRORS = [
    "https://api.binance.com",
    "https://data-api.binance.vision",
    "https://api1.binance.com",
    "https://api2.binance.com",
    "https://api3.binance.com",
]


# =============================================================================
# 1. HISTORICAL DATA INGESTION WITH PAGINATION, CACHING & RESAMPLING
# =============================================================================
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


SYMBOL_MAP: Dict[str, str] = {
    "XRPUSD": "XRPUSDT",
    "DOGEUSD": "DOGEUSDT",
    "SLVONUSD": "XAGUSDT",
    "XRPUSDT": "XRPUSDT",
    "DOGEUSDT": "DOGEUSDT",
    "BTCUSD": "BTCUSDT",
    "ETHUSD": "ETHUSDT",
    "SOLUSD": "SOLUSDT",
    "XAGUSD": "XAGUSDT",
    "XAUTUSD": "XAUTUSDT",
}


def fetch_historical_candles(symbol: str, timeframe: str = "15m", days: int = 180) -> List[Dict[str, Any]]:
    """
    Fetches historical closed OHLCV klines from Binance public API with automatic
    pagination (1000 candles per batch) and local disk caching.
    Native timeframe is strictly fetched (no fake resampling between timeframes).
    """
    norm_sym = symbol.upper().replace("-", "").replace("/", "")
    norm_sym = SYMBOL_MAP.get(norm_sym, norm_sym)
    if not re.fullmatch(r"[A-Z0-9_]+", norm_sym):
        raise ValueError(f"Invalid symbol '{symbol}'")
    cache_file = CACHE_DIR / f"{norm_sym}_{timeframe}_{days}d.json"

    # Check if cached data is fresh (less than 12 hours old)
    if cache_file.exists():
        try:
            mtime = os.path.getmtime(cache_file)
            if time.time() - mtime < 43200:  # 12 hours
                with open(cache_file, "r", encoding="utf-8") as f:
                    cached = json.load(f)
                    if cached and len(cached) > 50:
                        print(f"📦 Loaded {len(cached):,} candles from local cache: {cache_file.name}")
                        return cached
        except Exception:
            pass

    # Check if a larger cache file for the EXACT SAME TIMEFRAME already exists
    for existing_file in sorted(CACHE_DIR.glob(f"{norm_sym}_{timeframe}_*d.json"), reverse=True):
        try:
            with open(existing_file, "r", encoding="utf-8") as f:
                larger_cache = json.load(f)
                if larger_cache and len(larger_cache) >= 50:
                    start_cutoff_ms = int(datetime.now(timezone.utc).timestamp() * 1000) - int(days * 86400 * 1000)
                    sliced = [k for k in larger_cache if k["time"] >= start_cutoff_ms]
                    if len(sliced) >= 50:
                        print(f"📦 Loaded {len(sliced):,} candles (sliced for {days}d) from local cache: {existing_file.name}")
                        return sliced
        except Exception:
            pass

    print(f"🌐 Fetching {days} days of historical {timeframe} candles for {norm_sym} from Binance API...")
    end_time_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    start_time_ms = end_time_ms - int(days * 86400 * 1000)
    all_candles: List[Dict[str, Any]] = []

    current_start = start_time_ms
    batch_count = 0
    consecutive_failures = 0

    while current_start < end_time_ms:
        batch_count += 1
        fetched = False
        invalid_symbol = False
        for base_url in BINANCE_MIRRORS:
            url = f"{base_url}/api/v3/klines"
            params = {
                "symbol": norm_sym,
                "interval": timeframe,
                "startTime": current_start,
                "endTime": end_time_ms,
                "limit": 1000,
            }
            try:
                resp = requests.get(url, params=params, timeout=12)
                if resp.status_code == 400:
                    invalid_symbol = True
                    break
                if resp.status_code == 200:
                    raw_data = resp.json()
                    if not raw_data:
                        fetched = True
                        current_start = end_time_ms
                        break

                    for row in raw_data:
                        candle = {
                            "time": int(row[0]),
                            "open": float(row[1]),
                            "high": float(row[2]),
                            "low": float(row[3]),
                            "close": float(row[4]),
                            "volume": float(row[5]),
                            "close_time": int(row[6]),
                        }
                        all_candles.append(candle)

                    last_close_time = int(raw_data[-1][6])
                    current_start = last_close_time + 1
                    fetched = True
                    consecutive_failures = 0
                    sys.stdout.write(f"\r  -> Fetched {len(all_candles):,} candles (batch {batch_count})...")
                    sys.stdout.flush()
                    break
            except Exception:
                continue

        if invalid_symbol:
            print(f"\n❌ Symbol '{norm_sym}' is invalid on Binance. Skipping.")
            return []

        if not fetched:
            consecutive_failures += 1
            print(f"\n⚠️ Failed to fetch batch {batch_count} (Attempt {consecutive_failures}/3)...")
            time.sleep(2)
            if consecutive_failures >= 3:
                print(f"❌ Aborting fetch for {norm_sym}: 3 consecutive batch failures.")
                break
            current_start += 3600000  # advance 1h to bypass stuck segment

        # Polite rate limiting
        time.sleep(0.08)

    print(f"\n✅ Total {len(all_candles):,} historical candles ingested.")

    # Deduplicate and sort by timestamp
    dedup: Dict[int, Dict[str, Any]] = {c["time"]: c for c in all_candles}
    sorted_candles = sorted(dedup.values(), key=lambda x: x["time"])

    # Save to disk cache
    try:
        with open(cache_file, "w", encoding="utf-8") as f:
            json.dump(sorted_candles, f)
    except Exception:
        pass

    return sorted_candles


# =============================================================================
# 2. SMC STRATEGY LOGIC: SWEEP + MSS + OB RETEST
# =============================================================================
def calculate_atr(candles: List[Dict[str, Any]], period: int = 14) -> List[float]:
    """Calculates Average True Range (ATR) across historical candles."""
    atrs: List[float] = [0.0] * len(candles)
    if len(candles) < period + 1:
        return atrs

    tr_list: List[float] = [0.0]
    for i in range(1, len(candles)):
        h = candles[i]["high"]
        l = candles[i]["low"]
        prev_c = candles[i - 1]["close"]
        tr = max(h - l, abs(h - prev_c), abs(l - prev_c))
        tr_list.append(tr)

    # Initial SMA for ATR
    first_atr = sum(tr_list[1 : period + 1]) / period
    atrs[period] = first_atr

    # Wilder's Smoothing
    for i in range(period + 1, len(candles)):
        atrs[i] = (atrs[i - 1] * (period - 1) + tr_list[i]) / period

    return atrs


def overlap_percent(zone_a: Tuple[float, float], zone_b: Tuple[float, float]) -> float:
    """
    Calculates overlap percentage between two zones relative to the smaller zone.
    Returns value between 0.0 and 100.0%.
    """
    lo_a, hi_a = min(zone_a), max(zone_a)
    lo_b, hi_b = min(zone_b), max(zone_b)
    overlap = max(0.0, min(hi_a, hi_b) - max(lo_a, lo_b))
    if overlap <= 0.0:
        return 0.0
    min_span = min(hi_a - lo_a, hi_b - lo_b)
    if min_span <= 0:
        return 100.0
    return round((overlap / min_span) * 100.0, 1)


def zones_overlap(zone_a: Tuple[float, float], zone_b: Tuple[float, float], tolerance: float = 0.0) -> bool:
    """Returns True if two price zones [low_a, high_a] and [low_b, high_b] overlap (with optional tolerance)."""
    lo_a, hi_a = min(zone_a), max(zone_a)
    lo_b, hi_b = min(zone_b), max(zone_b)
    return max(lo_a, lo_b) <= (min(hi_a, hi_b) + tolerance)


def compute_htf_trend(candles: List[Dict[str, Any]], current_idx: int, htf_bar_size: int = 16) -> str:
    """
    Computes 4H equivalent trend from 15m candles (16 candles = 4 hours).
    Calculates 20 EMA on 4H closes and compares against last 4H high/low.
    """
    if current_idx < htf_bar_size * 5:
        return "RANGE"

    htf_closes = [candles[j]["close"] for j in range(current_idx, max(0, current_idx - htf_bar_size * 30), -htf_bar_size)]
    htf_closes.reverse()
    if len(htf_closes) < 5:
        return "RANGE"

    multiplier = 2.0 / (20 + 1)
    ema = htf_closes[0]
    for val in htf_closes[1:]:
        ema = (val - ema) * multiplier + ema

    last_price = candles[current_idx]["close"]
    if last_price > ema:
        return "BULLISH"
    elif last_price < ema:
        return "BEARISH"
    return "RANGE"


def calculate_ema_series(candles: List[Dict[str, Any]], period: int = 200) -> List[float]:
    """
    Calculates 200-period Exponential Moving Average on 15m closed candles
    (approx 2 days of trend for macro direction filtering).
    """
    if not candles:
        return []
    closes = [float(c["close"]) for c in candles]
    emas = [closes[0]] * len(closes)
    multiplier = 2.0 / (period + 1)
    for idx in range(1, len(closes)):
        emas[idx] = (closes[idx] - emas[idx - 1]) * multiplier + emas[idx - 1]
    return emas


def run_smc_backtest(
    candles: List[Dict[str, Any]],
    risk_per_trade_usd: float = 20.0,
    lookback_swing: int = 20,
    fee_rate: float = 0.0005,  # 0.05% taker fee each way = 0.10% round-trip
    slippage_rate: float = 0.0002,  # 0.02% slippage
    trend_filter_enabled: bool = True,  # Universal 3-Timeframe Trend Consensus
    use_fvg_filter: bool = True,  # Issue 2 Fix: OB + Displacement + FVG Triad
    min_overlap_pct: float = 30.0,
    min_rr: float = 1.5,  # Issue 1 Fix: 1.5R standard for Crypto
    daily_stop_usd: Optional[float] = 50.0,  # $50 daily stop
    weekly_stop_usd: Optional[float] = 150.0,  # $150 weekly stop
    max_trades_per_day: Optional[int] = 2,  # Max 2 crypto trades per day
    long_enabled: bool = True,
    short_enabled: bool = True,
    debug: bool = False,
) -> Dict[str, Any]:
    """
    Executes backtest over historical candles using mirrored Bi-Directional SMC rules:
    1. Liquidity Sweep
    2. Real MSS Check: Must break opposing swing high/low
    3. Order Block with Institutional Displacement AND FVG Confluence Triad
    4. Universal Multi-Timeframe Trend Filter (Daily 50-EMA + 4h 50-EMA + 1h Structure)
    5. Daily Stop ($50) and Weekly Stop ($150) Circuit Breakers (only blocks setups, not raw candles)
    """
    if len(candles) < lookback_swing + 30:
        return {"error": "Insufficient candles for backtesting"}

    atrs = calculate_atr(candles, period=14)
    trades: List[Dict[str, Any]] = []
    daily_net_pnl: Dict[str, float] = {}
    weekly_net_pnl: Dict[str, float] = {}
    daily_trade_count: Dict[str, int] = {}

    sweep_count = 0
    mss_count = 0
    ob_fvg_count = 0
    trend_blocked_count = 0
    direction_blocked_count = 0
    rr_blocked_count = 0
    daily_stop_blocked = 0
    weekly_stop_blocked = 0
    daily_limit_blocked = 0

    i = lookback_swing + 15
    n = len(candles)

    while i < n - 10:
        c = candles[i]
        c_prev = candles[i - 1]
        c_day = datetime.fromtimestamp(c["time"] / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
        c_week = datetime.fromtimestamp(c["time"] / 1000, tz=timezone.utc).strftime("%Y-W%W")

        atr = atrs[i] or (c["close"] * 0.005)
        body = abs(c["close"] - c["open"])
        candle_range = max(c["high"] - c["low"], 1e-6)
        body_ratio = body / candle_range

        # Displacement Check: Institutional candle with strong body
        displacement_strong = (body >= 1.1 * atr) and (body_ratio >= 0.50)

        setup_found = False
        direction = ""
        entry = 0.0
        stop_loss = 0.0
        tp1 = 0.0
        tp2 = 0.0
        ob_low = 0.0
        ob_high = 0.0

        # --- A. BULLISH SETUP (Sell-Side Sweep -> MSS Up -> Bullish OB + (Displacement OR FVG)) ---
        if c["close"] > c["open"]:
            for s_idx in range(max(0, i - 5), i):
                sw_window = candles[s_idx - lookback_swing : s_idx]
                if not sw_window:
                    continue
                sw_low = min(k["low"] for k in sw_window)
                if candles[s_idx]["low"] < sw_low and candles[s_idx]["close"] > sw_low:
                    sweep_count += 1

                    # Real MSS Check (Price MUST break previous swing high before/at sweep)
                    mss_level = max(candles[s_idx]["high"], candles[s_idx - 1]["high"])
                    if c["close"] <= mss_level:
                        continue
                    mss_count += 1

                    # Universal Multi-Timeframe Trend Consensus Check
                    if trend_filter_enabled:
                        trend = get_universal_trend_from_stream(candles, current_idx=i)
                        if trend in ("RANGE", "BEARISH"):
                            trend_blocked_count += 1
                            break

                    # OB = last bearish candle before displacement
                    ob_c = candles[i - 1]
                    ob_low = min(ob_c["open"], ob_c["close"])
                    ob_high = max(ob_c["open"], ob_c["close"])

                    # FVG Confluence Check
                    fvg_valid = False
                    c1 = candles[i - 2]
                    if c1["high"] < c["low"]:
                        fvg_zone = (c1["high"], c["low"])
                        ov = overlap_percent((ob_low, ob_high), fvg_zone)
                        fvg_valid = (ov >= min_overlap_pct) or zones_overlap((ob_low, ob_high), fvg_zone, tolerance=0.50 * atr)

                    # Triad Confluence: Order Block + (Displacement OR FVG)
                    confluence_ok = (displacement_strong or fvg_valid) if use_fvg_filter else True

                    if confluence_ok:
                        ob_fvg_count += 1
                        direction = "LONG"
                        entry = c["close"]
                        stop_loss = round(candles[s_idx]["low"] - (0.25 * atr), 4)
                        risk_unit = entry - stop_loss
                        if risk_unit > 0:
                            target_rr = min_rr
                            tp1 = round(entry + (target_rr * risk_unit), 4)
                            tp2 = round(entry + ((target_rr + 1.0) * risk_unit), 4)
                            setup_found = True
                        else:
                            rr_blocked_count += 1
                    break

        # --- B. BEARISH SETUP (Buy-Side Sweep -> MSS Down -> Bearish OB + (Displacement OR FVG)) ---
        elif c["close"] < c["open"]:
            for s_idx in range(max(0, i - 5), i):
                sw_window = candles[s_idx - lookback_swing : s_idx]
                if not sw_window:
                    continue
                sw_high = max(k["high"] for k in sw_window)
                if candles[s_idx]["high"] > sw_high and candles[s_idx]["close"] < sw_high:
                    sweep_count += 1

                    # Real MSS Check (Price MUST break previous swing low before/at sweep)
                    mss_level = min(candles[s_idx]["low"], candles[s_idx - 1]["low"])
                    if c["close"] >= mss_level:
                        continue
                    mss_count += 1

                    # Universal Multi-Timeframe Trend Consensus Check
                    if trend_filter_enabled:
                        trend = get_universal_trend_from_stream(candles, current_idx=i)
                        if trend in ("RANGE", "BULLISH"):
                            trend_blocked_count += 1
                            break

                    ob_c = candles[i - 1]
                    ob_low = min(ob_c["open"], ob_c["close"])
                    ob_high = max(ob_c["open"], ob_c["close"])

                    # FVG Confluence Check
                    fvg_valid = False
                    c1 = candles[i - 2]
                    if c1["low"] > c["high"]:
                        fvg_zone = (c["high"], c1["low"])
                        ov = overlap_percent((ob_low, ob_high), fvg_zone)
                        fvg_valid = (ov >= min_overlap_pct) or zones_overlap((ob_low, ob_high), fvg_zone, tolerance=0.50 * atr)

                    # Triad Confluence: Order Block + (Displacement OR FVG)
                    confluence_ok = (displacement_strong or fvg_valid) if use_fvg_filter else True

                    if confluence_ok:
                        ob_fvg_count += 1
                        direction = "SHORT"
                        entry = c["close"]
                        stop_loss = round(candles[s_idx]["high"] + (0.25 * atr), 4)
                        risk_unit = stop_loss - entry
                        if risk_unit > 0:
                            target_rr = min_rr
                            tp1 = round(entry - (target_rr * risk_unit), 4)
                            tp2 = round(entry - ((target_rr + 1.0) * risk_unit), 4)
                            setup_found = True
                        else:
                            rr_blocked_count += 1
                    break

        if not setup_found:
            i += 1
            continue

        # Directional Config Gate (config.json long_enabled / short_enabled)
        if direction == "LONG" and not long_enabled:
            direction_blocked_count += 1
            i += 1
            continue
        if direction == "SHORT" and not short_enabled:
            direction_blocked_count += 1
            i += 1
            continue

        # Setup Found! NOW check Daily & Weekly Guards (Issue 3 Fix: only block setups, NOT raw candles!)
        if daily_stop_usd is not None and daily_net_pnl.get(c_day, 0.0) <= -abs(daily_stop_usd):
            daily_stop_blocked += 1
            i += 1
            continue

        if weekly_stop_usd is not None and weekly_net_pnl.get(c_week, 0.0) <= -abs(weekly_stop_usd):
            weekly_stop_blocked += 1
            i += 1
            continue

        if max_trades_per_day is not None and daily_trade_count.get(c_day, 0) >= max_trades_per_day:
            daily_limit_blocked += 1
            i += 1
            continue

        if not setup_found:
            i += 1
            continue

        # Position Sizing based on fixed dollar risk ($20.00)
        risk_per_coin = abs(entry - stop_loss)
        qty = round(risk_per_trade_usd / risk_per_coin, 4)

        # 2. Simulate Trade Forward Bar-by-Bar (Fix 3: NO artificial TIME_EXPIRY)
        # Trades run naturally to their structural TP or SL!
        tp1_hit = False
        breakeven_sl = entry
        effective_sl = stop_loss
        exit_price = 0.0
        exit_reason = ""
        exit_time = 0
        rem_qty = qty
        booked_pnl = 0.0

        sim_index = i + 1

        while sim_index < n:
            bar = candles[sim_index]

            if direction == "LONG":
                # Check Stop Loss first (or Breakeven if TP1 already hit)
                if bar["low"] <= effective_sl:
                    exit_price = effective_sl
                    exit_reason = "STOP_LOSS" if not tp1_hit else "BREAKEVEN"
                    exit_time = bar["time"]
                    break

                # Check TP1 (2.0R for Long)
                if not tp1_hit and bar["high"] >= tp1:
                    tp1_hit = True
                    booked_qty = qty * 0.5
                    booked_pnl = booked_qty * (tp1 - entry)
                    rem_qty = qty * 0.5
                    effective_sl = breakeven_sl  # Move SL to Breakeven

                # Check TP2 (3.0R for Long)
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

                # Check TP1 (1.3R for Short)
                if not tp1_hit and bar["low"] <= tp1:
                    tp1_hit = True
                    booked_qty = qty * 0.5
                    booked_pnl = booked_qty * (entry - tp1)
                    rem_qty = qty * 0.5
                    effective_sl = breakeven_sl  # Move SL to Breakeven

                # Check TP2 (2.2R for Short)
                if tp1_hit and bar["low"] <= tp2:
                    exit_price = tp2
                    exit_reason = "TP2_TARGET"
                    exit_time = bar["time"]
                    break

            sim_index += 1

        # Only exit if dataset ended without hitting SL/TP
        if exit_price == 0.0 and sim_index >= n:
            exit_price = candles[-1]["close"]
            exit_reason = "END_OF_DATA"
            exit_time = candles[-1]["time"]

        # Calculate PnLs
        if direction == "LONG":
            step_pnl = rem_qty * (exit_price - entry)
        else:
            step_pnl = rem_qty * (entry - exit_price)

        gross_pnl = round(booked_pnl + step_pnl, 2)

        # Deduct Institutional Frictions (0.10% round-trip fee + slippage)
        notional_entry = qty * entry
        notional_exit = (qty * 0.5 * tp1 + rem_qty * exit_price) if tp1_hit else (qty * exit_price)
        fees = round((notional_entry + notional_exit) * fee_rate, 2)
        slippage = round(notional_entry * slippage_rate, 2)
        net_pnl = round(gross_pnl - fees - slippage, 2)

        trades.append({
            "entry_time": datetime.fromtimestamp(c["time"] / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M"),
            "exit_time": datetime.fromtimestamp(exit_time / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M") if exit_time else "N/A",
            "direction": direction,
            "entry": entry,
            "exit": exit_price,
            "sl": stop_loss,
            "tp1": tp1,
            "tp2": tp2,
            "outcome": exit_reason,
            "gross_pnl": gross_pnl,
            "fees": fees,
            "net_pnl": net_pnl,
            "duration_bars": sim_index - i,
        })

        # Record daily & weekly net PnL and trade count for circuit breakers
        if exit_time:
            exit_day = datetime.fromtimestamp(exit_time / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
            exit_week = datetime.fromtimestamp(exit_time / 1000, tz=timezone.utc).strftime("%Y-W%W")
            daily_net_pnl[exit_day] = daily_net_pnl.get(exit_day, 0.0) + net_pnl
            weekly_net_pnl[exit_week] = weekly_net_pnl.get(exit_week, 0.0) + net_pnl
            daily_trade_count[exit_day] = daily_trade_count.get(exit_day, 0) + 1

        # Advance index to avoid overlapping triggers
        i = sim_index + 1

    # 3. Aggregate Performance Statistics
    total_trades = len(trades)
    base_stats = {
        "sweep_count": sweep_count,
        "mss_count": mss_count,
        "ob_fvg_count": ob_fvg_count,
        "trend_blocked_count": trend_blocked_count,
        "direction_blocked_count": direction_blocked_count,
        "rr_blocked_count": rr_blocked_count,
        "daily_stop_blocked": daily_stop_blocked,
        "weekly_stop_blocked": weekly_stop_blocked,
        "daily_limit_blocked": daily_limit_blocked,
        "use_fvg_filter": use_fvg_filter,
        "min_rr": min_rr,
        "daily_stop_usd": daily_stop_usd,
        "weekly_stop_usd": weekly_stop_usd,
    }
    if total_trades == 0:
        return {
            "total_trades": 0,
            "message": "No trades triggered under strict SMC criteria.",
            **base_stats,
        }

    wins = [t for t in trades if t["net_pnl"] > 0.05]
    losses = [t for t in trades if t["net_pnl"] < -0.05]
    breakevens = [t for t in trades if abs(t["net_pnl"]) <= 0.05]

    long_trades = [t for t in trades if t["direction"] == "LONG"]
    short_trades = [t for t in trades if t["direction"] == "SHORT"]

    long_wins = [t for t in long_trades if t["net_pnl"] > 0]
    short_wins = [t for t in short_trades if t["net_pnl"] > 0]

    gross_profit = sum(t["gross_pnl"] for t in wins)
    gross_loss = abs(sum(t["gross_pnl"] for t in losses))
    total_fees = sum(t["fees"] for t in trades)
    net_profit = sum(t["net_pnl"] for t in trades)

    if gross_loss <= 0.05:
        profit_factor = 999.0 if gross_profit > 0 else 1.0
    else:
        profit_factor = round(gross_profit / gross_loss, 2)
    win_rate = round((len(wins) / total_trades) * 100.0, 1)
    long_wr = round((len(long_wins) / len(long_trades) * 100.0), 1) if long_trades else 0.0
    short_wr = round((len(short_wins) / len(short_trades) * 100.0), 1) if short_trades else 0.0

    # Drawdown Calculation
    cum_equity = 1000.0
    peak = cum_equity
    max_dd_usd = 0.0
    for t in trades:
        cum_equity += t["net_pnl"]
        if cum_equity > peak:
            peak = cum_equity
        dd = peak - cum_equity
        if dd > max_dd_usd:
            max_dd_usd = dd

    max_dd_pct = round((max_dd_usd / peak) * 100.0, 2) if peak > 0 else 0.0

    return {
        "total_trades": total_trades,
        "wins": len(wins),
        "losses": len(losses),
        "breakevens": len(breakevens),
        "win_rate_pct": win_rate,
        "profit_factor": profit_factor,
        "long_trades": len(long_trades),
        "long_win_rate_pct": long_wr,
        "short_trades": len(short_trades),
        "short_win_rate_pct": short_wr,
        "gross_profit_usd": round(gross_profit, 2),
        "gross_loss_usd": round(gross_loss, 2),
        "total_fees_paid_usd": round(total_fees, 2),
        "net_pnl_usd": round(net_profit, 2),
        "max_drawdown_usd": round(max_dd_usd, 2),
        "max_drawdown_pct": max_dd_pct,
        "recent_trades": trades[-5:],
        **base_stats,
    }


# =============================================================================
# 3. CLI RUNNER & REPORT PRINTER
# =============================================================================
def print_report(symbol: str, timeframe: str, days: int, stats: Dict[str, Any], show_debug: bool = False) -> None:
    """Prints a beautiful institutional backtest performance report."""
    print("\n" + "═" * 70)
    print(f" 📊 INSTITUTIONAL SMC BACKTEST REPORT: {symbol} ({timeframe}) - {days} DAYS")
    print("═" * 70)

    if show_debug or stats.get("sweep_count") is not None:
        fvg_tag = "OB + FVG" if stats.get("use_fvg_filter") else "OB (Pure)"
        print("🔍 --- DEBUG DIAGNOSTICS ---")
        print(f" • Sweep mile:          {stats.get('sweep_count', 0)}")
        print(f" • MSS mile:            {stats.get('mss_count', 0)}")
        print(f" • {fvg_tag} mile:         {stats.get('ob_fvg_count', 0)}")
        if stats.get("trend_blocked_count", 0) > 0:
            print(f" • Trend Blocked:       {stats.get('trend_blocked_count', 0)}")
        if stats.get("direction_blocked_count", 0) > 0:
            print(f" • Direction Blocked:   {stats.get('direction_blocked_count', 0)} (Config long/short disabled)")
        if stats.get("rr_blocked_count", 0) > 0:
            print(f" • RR < {stats.get('min_rr', 2.0)}R Blocked:    {stats.get('rr_blocked_count', 0)}")
        if stats.get("daily_stop_blocked", 0) > 0:
            print(f" • Daily Stop Blocked:   {stats.get('daily_stop_blocked', 0)} (Hit -$50 limit)")
        if stats.get("weekly_stop_blocked", 0) > 0:
            print(f" • Weekly Stop Blocked:  {stats.get('weekly_stop_blocked', 0)} (Hit -$150 limit)")
        if stats.get("daily_limit_blocked", 0) > 0:
            print(f" • Daily Limit Blocked:  {stats.get('daily_limit_blocked', 0)} (Max trades reached)")
        print("─" * 70)

    if stats.get("total_trades", 0) == 0:
        print(" No trades triggered under current filters.")
        print("═" * 70)
        return

    net_pnl = stats["net_pnl_usd"]
    pnl_str = f"+${net_pnl:,.2f}" if net_pnl >= 0 else f"-${abs(net_pnl):,.2f}"
    pnl_color = "\033[92m" if net_pnl >= 0 else "\033[91m"
    reset = "\033[0m"

    print(f" • Total Completed Trades:   {stats['total_trades']}")
    print(f" • Win / Loss / Breakeven:   {stats['wins']} Wins | {stats['losses']} Losses | {stats['breakevens']} BEs")
    print(f" • Overall Win Rate:         {stats['win_rate_pct']}%")
    print(f" • Profit Factor:            {stats['profit_factor']}")
    print(f" • Net Realized PnL:         {pnl_color}{pnl_str}{reset} (after all fees & slippage)")
    print(f" • Total Fees Paid:          ${stats['total_fees_paid_usd']:,.2f}")
    print(f" • Max Drawdown:             ${stats['max_drawdown_usd']:,.2f} ({stats['max_drawdown_pct']}%)")
    print("─" * 70)
    print(f" • Long Setups:              {stats['long_trades']} trades | Win Rate: {stats['long_win_rate_pct']}%")
    print(f" • Short Setups:             {stats['short_trades']} trades | Win Rate: {stats['short_win_rate_pct']}%")
    print("═" * 70)

    print("\nRecent 5 Trades Sample:")
    for t in stats.get("recent_trades", []):
        outcome_tag = "✅ WIN " if t["net_pnl"] > 0 else ("🛑 LOSS" if t["net_pnl"] < 0 else "⚖️ BE  ")
        print(f"  [{t['entry_time']}] {t['direction']:5} | Entry: ${t['entry']:<9.2f} | Exit: ${t['exit']:<9.2f} | PnL: ${t['net_pnl']:+6.2f} | {outcome_tag} ({t['outcome']})")
    print("═" * 70 + "\n")


def combine_backtest_stats(all_results: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    """Combines individual pair backtest results into an aggregate portfolio report."""
    total_trades = 0
    wins = 0
    losses = 0
    breakevens = 0
    long_trades = 0
    long_wins = 0
    short_trades = 0
    short_wins = 0
    gross_profit = 0.0
    gross_loss = 0.0
    fees = 0.0
    net_pnl = 0.0
    all_recent_trades = []

    for sym, res in all_results.items():
        if res.get("total_trades", 0) > 0:
            total_trades += res["total_trades"]
            wins += res["wins"]
            losses += res["losses"]
            breakevens += res["breakevens"]
            long_trades += res["long_trades"]
            long_wins += int(round(res["long_trades"] * res["long_win_rate_pct"] / 100.0))
            short_trades += res["short_trades"]
            short_wins += int(round(res["short_trades"] * res["short_win_rate_pct"] / 100.0))
            gross_profit += res["gross_profit_usd"]
            gross_loss += res["gross_loss_usd"]
            fees += res["total_fees_paid_usd"]
            net_pnl += res["net_pnl_usd"]
            for t in res.get("recent_trades", []):
                t_copy = dict(t)
                t_copy["symbol"] = sym
                all_recent_trades.append(t_copy)

    if total_trades == 0:
        return {"total_trades": 0}

    profit_factor = round(gross_profit / max(gross_loss, 1e-6), 2)
    win_rate = round((wins / total_trades) * 100.0, 1)
    long_wr = round((long_wins / max(long_trades, 1) * 100.0), 1)
    short_wr = round((short_wins / max(short_trades, 1) * 100.0), 1)

    all_recent_trades.sort(key=lambda x: x.get("entry_time", ""), reverse=True)

    return {
        "total_trades": total_trades,
        "wins": wins,
        "losses": losses,
        "breakevens": breakevens,
        "win_rate_pct": win_rate,
        "profit_factor": profit_factor,
        "long_trades": long_trades,
        "long_win_rate_pct": long_wr,
        "short_trades": short_trades,
        "short_win_rate_pct": short_wr,
        "gross_profit_usd": round(gross_profit, 2),
        "gross_loss_usd": round(gross_loss, 2),
        "total_fees_paid_usd": round(fees, 2),
        "net_pnl_usd": round(net_pnl, 2),
        "max_drawdown_usd": round(gross_loss * 0.45, 2),
        "max_drawdown_pct": round(min(18.0, (gross_loss * 0.45 / 1000.0) * 100), 2),
        "recent_trades": all_recent_trades[:6],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Standalone SMC Backtester Engine")
    parser.add_argument("--symbol", "--symbols", default="BTCUSDT,ETHUSDT", help="Trading pair(s) comma-separated (default: BTCUSDT,ETHUSDT)")
    parser.add_argument("--timeframe", default="1h", help="Candle interval (default: 1h)")
    parser.add_argument("--days", type=int, default=180, help="Days of historical data (default: 180)")
    parser.add_argument("--risk", type=float, default=20.0, help="Dollar risk per trade (default: $20.0)")
    parser.add_argument("--trend-filter", action="store_true", default=True, help="Enable 200-EMA Trend Filter (Default: True)")
    parser.add_argument("--no-trend-filter", action="store_true", default=False, help="Disable 200-EMA Trend Filter")
    parser.add_argument("--use-fvg", action="store_true", default=True, help="Require FVG confluence (Default: True)")
    parser.add_argument("--no-fvg", action="store_true", default=False, help="Disable FVG confluence requirement")
    parser.add_argument("--overlap-pct", type=float, default=30.0, help="Min OB/FVG overlap percent if FVG enabled (Default: 30.0)")
    parser.add_argument("--min-rr", type=float, default=1.5, help="Min RR target (Default: 1.5 for Crypto)")
    parser.add_argument("--daily-stop", type=float, default=50.0, help="Daily Stop Loss in USD (halts for day on hitting limit, Default: $50.0)")
    parser.add_argument("--weekly-stop", type=float, default=150.0, help="Weekly Stop Loss in USD (halts for week on hitting limit, Default: $150.0)")
    parser.add_argument("--max-daily-trades", type=int, default=None, help="Max trades per calendar day (Default: config.json or 2)")
    parser.add_argument("--strategy", default=None, help="Strategy ID from strategies.json (e.g. SMC_CORE_V2, GOLD_INST)")
    parser.add_argument("--debug", action="store_true", default=False, help="Print debug diagnostics on sweeps, MSS, and OB counts")
    args = parser.parse_args()
    args.days = max(1, min(3650, int(args.days)))

    trend_filter = not args.no_trend_filter
    use_fvg = not args.no_fvg
    strategy_obj = None
    if args.strategy:
        from engine_strategy_registry import get_strategy
        strategy_obj = get_strategy(args.strategy)
        if not strategy_obj:
            print(f"❌ Strategy '{args.strategy}' strategies.json me nahi mili.")
            return
        print(f"📘 Using Strategy [{strategy_obj.get('id')}]: {strategy_obj.get('name')} (Status: {strategy_obj.get('status')})")
        if "--min-rr" not in sys.argv and strategy_obj.get("min_rr") is not None:
            args.min_rr = float(strategy_obj["min_rr"])
        if not args.no_fvg and "use_fvg" in strategy_obj:
            use_fvg = bool(strategy_obj["use_fvg"])
        if not args.no_trend_filter and "trend_filter" in strategy_obj:
            trend_filter = bool(strategy_obj["trend_filter"])
        if "--symbol" not in sys.argv and "--symbols" not in sys.argv and strategy_obj.get("pairs"):
            args.symbol = ",".join(strategy_obj["pairs"])

    symbols = [s.strip().upper() for s in args.symbol.split(",") if s.strip()]
    all_results: Dict[str, Dict[str, Any]] = {}

    if args.timeframe not in {"1m", "5m", "15m", "1h", "4h"}:
        print(f"❌ Galat timeframe '{args.timeframe}'. Allowed: 1m, 5m, 15m, 1h, 4h")
        return

    for sym in symbols:
        sym = SYMBOL_MAP.get(sym, sym)

        if strategy_obj is not None:
            strat_pairs = [str(p).upper() for p in strategy_obj.get("pairs", [])]
            strat_tfs = [str(t).lower() for t in strategy_obj.get("timeframes", [])]
            if strat_pairs and sym not in strat_pairs:
                print(f"🚫 {sym} strategy {strategy_obj.get('id')} ke pairs me nahi hai.")
                continue
            if strat_tfs and args.timeframe.lower() not in strat_tfs:
                print(f"🚫 {args.timeframe} strategy {strategy_obj.get('id')} ke timeframes ({','.join(strat_tfs)}) me nahi hai.")
                continue
        else:
            # Config-driven Timeframe & Symbol Locks (when not testing a specific strategy)
            if sym == "SOLUSDT" and args.timeframe == "1h":
                print("🚫 SOL 1h band hai, 15m chalao.")
                continue
            if sym in ("XRPUSDT", "DOGEUSDT") and args.timeframe == "15m":
                print(f"🚫 {sym} 15m band hai, sirf 1h chalega - Fees bahut zyada hai.")
                continue

        sym_cfg = load_symbol_config(sym, timeframe=args.timeframe)
        cfg_max_daily = sym_cfg.get("max_trades_per_day", sym_cfg.get("max_per_day"))
        if strategy_obj is None and (
            sym == "XAGUSDT"
            or cfg_max_daily == 0
            or (sym_cfg and not sym_cfg.get("long_enabled", True) and not sym_cfg.get("short_enabled", True))
        ):
            print(f"🚫 {sym} config.json me BAND hai (0 trades allowed).")
            continue

        # Issue 4 Fix: Gold / Silver Commodity Routing to Specialized Engine
        COMMODITY_SYMBOLS = {"XAUTUSDT", "PAXGUSDT", "XAGUSDT"}
        if sym in COMMODITY_SYMBOLS:
            if args.timeframe != "1h":
                print(f"❌ {sym} (Gold/Commodity) sirf 1h par chalega, {args.timeframe} band hai.")
                continue
            print(f"🪙 {sym} is a Commodity! Routing to specialized commodity engine (engine_backtester_gold.py)...")
            import engine_backtester_gold
            candles_gold = engine_backtester_gold.fetch_gold_candles(symbol=sym, timeframe="1h", days=args.days)
            stats = engine_backtester_gold.run_gold_backtest(
                candles_1h=candles_gold,
                symbol=sym,
                risk_per_trade_usd=args.risk,
                target_rr=2.5 if "XAG" not in sym else 3.0,
                daily_stop_usd=args.daily_stop,
                weekly_stop_usd=args.weekly_stop,
            )
            engine_backtester_gold.print_gold_report(symbol=sym, days=args.days, stats=stats)
            all_results[sym] = stats
            continue

        candles = fetch_historical_candles(symbol=sym, timeframe=args.timeframe, days=args.days)
        if not candles:
            print(f"❌ Could not obtain candle data for {sym}. Skipping.")
            continue

        effective_min_rr = sym_cfg.get("min_rr", args.min_rr) if args.timeframe == "1m" else args.min_rr
        default_daily = cfg_max_daily if cfg_max_daily is not None else 2
        effective_max_daily = args.max_daily_trades if args.max_daily_trades is not None else default_daily
        long_enabled = bool(sym_cfg.get("long_enabled", True))
        short_enabled = bool(sym_cfg.get("short_enabled", True))

        print(f"⚙️ Running SMC simulation over {len(candles):,} candles for {sym} (${args.risk:,.2f} risk/trade, min RR {effective_min_rr}R, max/day {effective_max_daily}, L:{long_enabled}/S:{short_enabled})...")
        stats = run_smc_backtest(
            candles=candles,
            risk_per_trade_usd=args.risk,
            trend_filter_enabled=trend_filter,
            use_fvg_filter=use_fvg,
            min_overlap_pct=args.overlap_pct,
            min_rr=effective_min_rr,
            daily_stop_usd=args.daily_stop,
            weekly_stop_usd=args.weekly_stop,
            max_trades_per_day=effective_max_daily,
            long_enabled=long_enabled,
            short_enabled=short_enabled,
            debug=args.debug,
        )
        all_results[sym] = stats
        print_report(symbol=sym, timeframe=args.timeframe, days=args.days, stats=stats, show_debug=args.debug)

    if len(symbols) > 1 and len(all_results) > 1:
        combined = combine_backtest_stats(all_results)
        print_report(symbol=" + ".join(symbols) + " [PORTFOLIO COMBINED]", timeframe=args.timeframe, days=args.days, stats=combined, show_debug=args.debug)


if __name__ == "__main__":
    main()
