"""
engine_gold_strategy.py - Institutional Commodity Strategy for Gold (XAUT/PAXG) and Silver (XAG).

Distinct from 24/7 Crypto Strategies:
1. Higher Timeframe Focus: 1h Execution with Daily Trend (50 EMA).
2. Strict Session Filter: Trade strictly in London / NY liquid sessions (13:00 to 23:30 IST).
   Asian session morning hours (low volume chop) are strictly blocked.
3. DXY Macro Inversion Filter:
   Gold trades inversely to the US Dollar Index (DXY).
   If DXY is surging, Gold long breakouts are high-probability fakeouts -> Block Longs.
4. News Event Gate: Pauses trading 30 minutes before high-impact economic releases (NFP, CPI, FOMC).
5. Asymmetric Risk & Volatility Buffers:
   - Gold: 1.5x ATR Stop Loss, 2.5R (TP1) & 4.0R (TP2) targets, $20 risk budget.
   - Silver: 2.0x ATR Stop Loss, 3.0R (TP1) & 4.5R (TP2) targets, $10 risk budget (due to 2x higher beta).
6. Daily Frequency Constraint: Maximum 1 high-conviction trade per day.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
import requests

import engine_macro_filter

IST = timezone(timedelta(hours=5, minutes=30))
CONFIG_FILE = Path(__file__).resolve().parent / "config.json"
FALLBACK_GOLD_CONFIG = Path(__file__).resolve().parent / "config_gold.json"

_DXY_CACHE: Dict[str, Any] = {"rising": False, "last_check": 0}


def dxy_is_rising() -> bool:
    """
    Checks if the US Dollar Index (DXY) is currently rising / strong.
    Uses cached public currency index proxies. If unavailable, safely defaults to False.
    """
    now = datetime.now(timezone.utc).timestamp()
    if (now - _DXY_CACHE.get("last_check", 0)) < 900:  # 15m cache
        return _DXY_CACHE.get("rising", False)

    rising = False
    try:
        # Check USD/EUR or USD/JPY proxy from public rates endpoint
        resp = requests.get("https://api.frankfurter.app/latest?from=USD&to=EUR", timeout=4)
        if resp.status_code == 200:
            rate = resp.json().get("rates", {}).get("EUR", 0.0)
            prev = _DXY_CACHE.get("last_rate", rate)
            if rate > prev:
                rising = True
            _DXY_CACHE["last_rate"] = rate
    except Exception:
        rising = False

    _DXY_CACHE["rising"] = rising
    _DXY_CACHE["last_check"] = now
    return rising


def load_gold_config() -> Dict[str, Any]:
    """Loads commodity configuration parameters."""
    if CONFIG_FILE.exists():
        try:
            with open(CONFIG_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if "ASSET_CONFIG" in data:
                    gold_cfg = data["ASSET_CONFIG"].get("GOLD", {})
                    silver_cfg = data["ASSET_CONFIG"].get("SILVER", {})
                    return {
                        "XAUTUSDT": {**gold_cfg, "asset_type": "GOLD", "risk_per_trade_usd": gold_cfg.get("risk", 20.0), "sl_atr_multiplier": gold_cfg.get("sl_multiplier", 1.5), "tp1_rr": gold_cfg.get("min_rr", 2.5), "tp2_rr": 4.0},
                        "PAXGUSDT": {**gold_cfg, "asset_type": "GOLD", "risk_per_trade_usd": gold_cfg.get("risk", 20.0), "sl_atr_multiplier": gold_cfg.get("sl_multiplier", 1.5), "tp1_rr": gold_cfg.get("min_rr", 2.5), "tp2_rr": 4.0},
                        "XAGUSDT": {**silver_cfg, "asset_type": "SILVER", "risk_per_trade_usd": silver_cfg.get("risk", 10.0), "sl_atr_multiplier": silver_cfg.get("sl_multiplier", 2.0), "tp1_rr": silver_cfg.get("min_rr", 3.0), "tp2_rr": 4.5},
                    }
        except Exception:
            pass

    return {
        "XAUTUSDT": {
            "timeframe": "1h",
            "daily_trend_ema": 50,
            "risk_per_trade_usd": 20.0,
            "sl_atr_multiplier": 1.5,
            "tp1_rr": 2.5,
            "tp2_rr": 4.0,
            "max_trades_per_day": 1,
            "spread_limit_pct": 0.12,
            "session_window_ist": "13:00-23:30",
        },
        "PAXGUSDT": {
            "timeframe": "1h",
            "daily_trend_ema": 50,
            "risk_per_trade_usd": 20.0,
            "sl_atr_multiplier": 1.5,
            "tp1_rr": 2.5,
            "tp2_rr": 4.0,
            "max_trades_per_day": 1,
            "spread_limit_pct": 0.12,
            "session_window_ist": "13:00-23:30",
        },
        "XAGUSDT": {
            "timeframe": "1h",
            "daily_trend_ema": 50,
            "risk_per_trade_usd": 10.0,
            "sl_atr_multiplier": 2.0,
            "tp1_rr": 3.0,
            "tp2_rr": 4.5,
            "max_trades_per_day": 1,
            "spread_limit_pct": 0.15,
            "session_window_ist": "13:00-23:30",
        },
    }


def calculate_ema(values: List[float], period: int = 50) -> float:
    """Calculates the latest EMA value from a series of floats."""
    if not values:
        return 0.0
    if len(values) < period:
        return sum(values) / len(values)
    multiplier = 2.0 / (period + 1)
    ema = values[0]
    for val in values[1:]:
        ema = (val - ema) * multiplier + ema
    return ema


def is_gold_session(dt: Optional[datetime] = None) -> bool:
    """
    Step 2: Strict Session Filter.
    Gold Asian session (morning IST) is low volume / deceptive chop.
    Trading allowed strictly during London open through NY close:
    13:00 IST (1:00 PM) to 23:30 IST (11:30 PM).
    """
    if dt is None:
        dt = datetime.now(timezone.utc)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    ist_time = dt.astimezone(IST)
    hour = ist_time.hour
    minute = ist_time.minute

    # Window: 13:00 to 23:30 IST
    if 13 <= hour < 23:
        return True
    if hour == 23 and minute <= 30:
        return True
    return False


def get_gold_trend(
    candles_daily: List[Dict[str, Any]],
    candles_4h: Optional[List[Dict[str, Any]]] = None,
    current_time: Optional[datetime] = None,
    check_dxy: bool = True,
) -> str:
    """
    Comprehensive Commodity Trend Filter:
    1. Daily Trend - 50 EMA
    2. Session Filter - London 1:30 PM to NY 11:30 PM IST
    3. DXY Check - Dollar upar to Gold neeche
    """
    # 1. Session check
    if not is_gold_session(current_time):
        return "NO_SESSION"

    # 2. Daily 50-EMA Trend
    if not candles_daily or len(candles_daily) < 10:
        return "RANGE"
    closes = [float(c["close"]) for c in candles_daily]
    ema_50 = calculate_ema(closes, period=50)
    current_price = closes[-1]
    trend = "BULLISH" if current_price > ema_50 else "BEARISH"

    # 3. DXY Inversion Check
    if check_dxy and dxy_is_rising() and trend == "BULLISH":
        return "RANGE"  # Don't buy Gold when Dollar is rising strongly

    return trend


def is_high_impact_news_in_30_min() -> Tuple[bool, str]:
    """
    Step 4: News Impact Filter.
    Checks for high impact macro events (NFP, CPI, FOMC) within 30 minutes.
    """
    try:
        check = engine_macro_filter.check_macro_event_block(buffer_pre_min=30, buffer_post_min=15)
        if check.get("is_blocked"):
            return True, check.get("reason", "Macro economic event scheduled")
    except Exception:
        pass
    return False, "Clear"


def validate_gold_trade_preconditions(
    symbol: str,
    direction: str,
    candles_daily: List[Dict[str, Any]],
    candles_4h: Optional[List[Dict[str, Any]]] = None,
    current_time: Optional[datetime] = None,
    trades_taken_today: int = 0,
    current_spread_pct: float = 0.05,
) -> Tuple[bool, str]:
    """
    Validates institutional gate conditions before permitting any Gold / Silver trade.
    """
    clean_sym = symbol.upper().replace("-", "").replace("/", "")
    cfg = load_gold_config().get(clean_sym, {})
    max_trades = cfg.get("max_trades_per_day", 1)

    # Gate 1: Daily Trade Count Limit
    if trades_taken_today >= max_trades:
        return False, f"DAILY_LIMIT_REACHED: Max {max_trades} trade(s) per day allowed for {clean_sym}."

    # Gate 2: Session Filter (London / NY window)
    if not is_gold_session(current_time):
        return False, f"SESSION_CLOSED: {clean_sym} is restricted to 13:00-23:30 IST. Asian chop blocked."

    # Gate 3: High Impact Macro News Filter
    news_blocked, news_reason = is_high_impact_news_in_30_min()
    if news_blocked:
        return False, f"NEWS_GATE_TRIGGERED: {news_reason}"

    # Gate 4: Spread Gate
    spread_limit = cfg.get("spread_limit_pct", 0.12)
    if current_spread_pct > spread_limit:
        return False, f"SPREAD_GATE_TRIGGERED: Spread {current_spread_pct:.3f}% exceeds {spread_limit:.3f}% limit."

    # Gate 5: Daily HTF Trend + DXY Filter
    trend = get_gold_trend(candles_daily, candles_4h, current_time=current_time)
    if trend == "NO_SESSION":
        return False, "SESSION_CLOSED: Gold trading window closed."
    if trend == "RANGE":
        return False, "DXY_RANGE_BLOCK: DXY rising against Gold or trend ambiguous."

    is_long = direction.upper() in ("LONG", "BUY")
    if trend == "BEARISH" and is_long:
        return False, f"TREND_GATE_TRIGGERED: Daily trend is BEARISH. Long setup blocked on {clean_sym}."
    if trend == "BULLISH" and not is_long:
        return False, f"TREND_GATE_TRIGGERED: Daily trend is BULLISH. Short setup blocked on {clean_sym}."

    return True, "ALL_GATES_PASSED"


def calculate_commodity_position(
    symbol: str,
    entry: float,
    direction: str,
    atr_1h: float,
) -> Dict[str, Any]:
    """
    Calculates asymmetric position sizing and target levels for Gold / Silver.
    - Gold: 1.5x ATR stop, 2.5R TP1, 4.0R TP2, $20 risk.
    - Silver: 2.0x ATR stop, 3.0R TP1, 4.5R TP2, $10 risk.
    """
    clean_sym = symbol.upper().replace("-", "").replace("/", "")
    cfg = load_gold_config().get(clean_sym, {})
    risk_usd = cfg.get("risk_per_trade_usd", 20.0)
    sl_mult = cfg.get("sl_atr_multiplier", 1.5)
    tp1_rr = cfg.get("tp1_rr", 2.5)
    tp2_rr = cfg.get("tp2_rr", 4.0)

    is_long = direction.upper() in ("LONG", "BUY")
    sl_distance = max(sl_mult * atr_1h, entry * 0.003)

    if is_long:
        sl = round(entry - sl_distance, 4)
        tp1 = round(entry + (tp1_rr * sl_distance), 4)
        tp2 = round(entry + (tp2_rr * sl_distance), 4)
    else:
        sl = round(entry + sl_distance, 4)
        tp1 = round(entry - (tp1_rr * sl_distance), 4)
        tp2 = round(entry - (tp2_rr * sl_distance), 4)

    qty = round(risk_usd / sl_distance, 4)
    return {
        "symbol": clean_sym,
        "direction": "LONG" if is_long else "SHORT",
        "entry": entry,
        "stop_loss": sl,
        "tp1": tp1,
        "tp2": tp2,
        "sl_distance": sl_distance,
        "risk_usd": risk_usd,
        "quantity": qty,
        "tp1_rr": tp1_rr,
        "tp2_rr": tp2_rr,
    }
