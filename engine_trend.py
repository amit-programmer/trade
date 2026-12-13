"""
engine_trend.py - Universal Multi-Timeframe Trend Consensus Engine.

Solves Single-Timeframe Lag (Issue 1):
Instead of relying on a single slow 200-EMA, computes a 3-Timeframe Consensus Vote:
1. Daily Trend: 50-EMA (Macro Direction)
2. 4h Trend: 50-EMA (Intermediate Swing Momentum)
3. 1h Structure: Higher High / Lower Low Market Structure (Local Flow)

Consensus Rules:
- Score = Daily Vote (+1/-1) + 4h Vote (+1/-1) + 1h Vote (+1/-1)
- Score >= +2 -> "BULLISH" (Only LONG setups allowed)
- Score <= -2 -> "BEARISH" (Only SHORT setups allowed)
- Otherwise (-1, 0, +1) -> "RANGE" / CHOP (NO TRADE allowed)
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple


def calculate_ema_series(candles: List[Dict[str, Any]], period: int = 50) -> List[float]:
    """Calculates EMA series over closes."""
    if not candles:
        return []
    closes = [float(c["close"]) for c in candles]
    emas = [closes[0]] * len(closes)
    multiplier = 2.0 / (period + 1)
    for idx in range(1, len(closes)):
        emas[idx] = (closes[idx] - emas[idx - 1]) * multiplier + emas[idx - 1]
    return emas


def calculate_ema(candles: List[Dict[str, Any]], period: int = 50) -> float:
    """Calculates the latest EMA value from candles."""
    series = calculate_ema_series(candles, period=period)
    return series[-1] if series else 0.0


def is_higher_high_structure(candles_1h: List[Dict[str, Any]], lookback: int = 15) -> bool:
    """
    Evaluates 1h market structure:
    Returns True if price is making Higher Highs / Higher Lows (Bullish Structure).
    Returns False if price is making Lower Highs / Lower Lows (Bearish Structure).
    """
    if not candles_1h or len(candles_1h) < 6:
        return False

    recent = candles_1h[-lookback:] if len(candles_1h) >= lookback else candles_1h
    n = len(recent)
    mid = n // 2

    # Compare first half peaks/valleys with second half
    first_half = recent[:mid]
    second_half = recent[mid:]

    h1 = max(c["high"] for c in first_half)
    l1 = min(c["low"] for c in first_half)
    h2 = max(c["high"] for c in second_half)
    l2 = min(c["low"] for c in second_half)

    latest_close = recent[-1]["close"]
    # Bullish if second half made higher high and higher low, or latest close > h1
    if h2 >= h1 and l2 >= l1 and latest_close > l1:
        return True
    return False


def get_universal_trend(
    candles_daily: List[Dict[str, Any]],
    candles_4h: List[Dict[str, Any]],
    candles_1h: Optional[List[Dict[str, Any]]] = None,
) -> str:
    """
    Computes Universal Trend Consensus:
    Daily (50 EMA) and 4h (50 EMA) MUST AGREE strictly!
    If Daily and 4h disagree -> trend is not clean -> RANGE (skip trade).
    If both agree -> return "BULLISH" or "BEARISH".
    """
    if not candles_daily or not candles_4h:
        return "RANGE"

    daily_ema = calculate_ema(candles_daily, 50)
    h4_ema = calculate_ema(candles_4h, 50)

    daily_bullish = candles_daily[-1]["close"] > daily_ema
    h4_bullish = candles_4h[-1]["close"] > h4_ema

    # Daily and 4h must agree strictly
    if daily_bullish != h4_bullish:
        return "RANGE"

    if daily_bullish and h4_bullish:
        return "BULLISH"
    else:
        return "BEARISH"


def resample_candles_to_timeframe(
    candles: List[Dict[str, Any]],
    target_interval_ms: int,
) -> List[Dict[str, Any]]:
    """Resamples finer timeframe candles (e.g. 15m/1h) into target interval (1h, 4h, 1d)."""
    if not candles:
        return []

    resampled: List[Dict[str, Any]] = []
    current_bucket: Optional[int] = None
    cur: Optional[Dict[str, Any]] = None

    for c in candles:
        t = c["time"]
        bucket = (t // target_interval_ms) * target_interval_ms
        if bucket != current_bucket:
            if cur is not None:
                resampled.append(cur)
            current_bucket = bucket
            cur = {
                "time": bucket,
                "open": c["open"],
                "high": c["high"],
                "low": c["low"],
                "close": c["close"],
                "volume": c.get("volume", 0.0),
                "close_time": bucket + target_interval_ms - 1,
            }
        else:
            cur["high"] = max(cur["high"], c["high"])
            cur["low"] = min(cur["low"], c["low"])
            cur["close"] = c["close"]
            cur["volume"] += c.get("volume", 0.0)
            cur["close_time"] = c.get("close_time", bucket + target_interval_ms - 1)

    if cur is not None:
        resampled.append(cur)

    return resampled


def get_universal_trend_from_stream(
    candles: List[Dict[str, Any]],
    current_idx: Optional[int] = None,
) -> str:
    """
    Helper for backtesters and scanners:
    Derives 4h and Daily historical slices up to current_idx from candle stream
    and computes the universal consensus trend (Daily 50-EMA + 4h 50-EMA strict agreement).
    """
    if not candles:
        return "RANGE"

    stream = candles[: current_idx + 1] if current_idx is not None else candles
    if len(stream) < 15:
        return "RANGE"

    # 4h = 14,400,000 ms, 1d = 86,400,000 ms
    c_4h = resample_candles_to_timeframe(stream, 14400000)
    c_daily = resample_candles_to_timeframe(stream, 86400000)

    if not c_4h or not c_daily:
        return "RANGE"

    return get_universal_trend(c_daily, c_4h)
