"""
Unified Strategy Registry (engine_strategy_registry.py)
Single source of truth for strategies shared across the live bot (trader_bot.py),
backtester (engine_backtester.py), and Web Dashboard (server.py).
"""
from __future__ import annotations

import json
import os
import re
import tempfile
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from engine_live_health import compute_live_health

STRATEGIES_FILE = Path(__file__).resolve().parent / "strategies.json"
_STRAT_LOCK = threading.RLock()
_VALID_TFS = {"1m", "5m", "15m", "1h", "4h", "1d"}


def load_strategies() -> List[Dict[str, Any]]:
    with _STRAT_LOCK:
        if not STRATEGIES_FILE.exists():
            return []
        try:
            data = json.loads(STRATEGIES_FILE.read_text(encoding="utf-8"))
            return data if isinstance(data, list) else []
        except Exception:
            return []


def save_strategies(strategies: List[Dict[str, Any]]) -> None:
    tmp_path: Optional[Path] = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=STRATEGIES_FILE.parent, prefix=".strat_", suffix=".tmp", delete=False
        ) as fh:
            tmp_path = Path(fh.name)
            fh.write(json.dumps(strategies, indent=2))
            fh.flush()
            try:
                os.fsync(fh.fileno())
            except Exception:
                pass
        os.replace(tmp_path, STRATEGIES_FILE)
    finally:
        if tmp_path and tmp_path.exists():
            try:
                tmp_path.unlink()
            except Exception:
                pass


def get_strategy(strategy_id: str) -> Optional[Dict[str, Any]]:
    sid = str(strategy_id or "").strip().upper()
    for s in load_strategies():
        if str(s.get("id", "")).strip().upper() == sid:
            return s
    return None


def get_active_strategy(strategy_id: str) -> Optional[Dict[str, Any]]:
    s = get_strategy(strategy_id)
    if s and str(s.get("status", "")).strip().upper() == "ACTIVE":
        return s
    return None


def find_active_strategy_for(symbol: str, timeframe: Optional[str] = None) -> Optional[Dict[str, Any]]:
    sym = str(symbol or "").strip().upper()
    tf = str(timeframe or "").strip().lower()
    for s in load_strategies():
        if str(s.get("status", "")).strip().upper() != "ACTIVE":
            continue
        pairs = [str(p).strip().upper() for p in s.get("pairs", [])]
        if sym not in pairs:
            continue
        tfs = [str(t).strip().lower() for t in s.get("timeframes", [])]
        if tf and tfs and tf not in tfs:
            continue
        return s
    return None


def is_symbol_tf_allowed_by_registry(
    symbol: str, timeframe: Optional[str] = None
) -> Tuple[bool, Optional[str], Optional[Dict[str, Any]]]:
    """
    Checks whether a symbol (and optional timeframe) is covered by an ACTIVE strategy.
    If only PAUSED strategies cover the symbol/timeframe, returns (False, reason, paused_strategy).
    If no strategy in strategies.json references the symbol at all, returns (True, None, None).
    """
    sym = str(symbol or "").strip().upper()
    tf = str(timeframe or "").strip().lower()
    if STRATEGIES_FILE.exists():
        try:
            parsed = json.loads(STRATEGIES_FILE.read_text(encoding="utf-8"))
            if not isinstance(parsed, list):
                return False, "STRATEGY_REGISTRY_CORRUPT: strategies.json must be a JSON list", None
        except Exception:
            return False, "STRATEGY_REGISTRY_CORRUPT: failed to parse strategies.json", None
    strategies = load_strategies()
    if not strategies:
        return True, None, None

    active_match = find_active_strategy_for(sym, tf or None)
    if active_match:
        return True, None, active_match

    # Check if symbol exists in any PAUSED strategy
    for s in strategies:
        pairs = [str(p).strip().upper() for p in s.get("pairs", [])]
        if sym not in pairs:
            continue
        tfs = [str(t).strip().lower() for t in s.get("timeframes", [])]
        if tf and tfs and tf not in tfs:
            continue
        if str(s.get("status", "")).strip().upper() != "ACTIVE":
            return False, f"STRATEGY_PAUSED: {s.get('id')} ({s.get('name')}) is PAUSED in strategies.json", s

    # Check if symbol exists in any ACTIVE strategy on a different timeframe
    for s in strategies:
        if str(s.get("status", "")).strip().upper() != "ACTIVE":
            continue
        pairs = [str(p).strip().upper() for p in s.get("pairs", [])]
        tfs = [str(t).strip().lower() for t in s.get("timeframes", [])]
        if sym in pairs and tf and tfs and tf not in tfs:
            return False, f"TIMEFRAME_NOT_IN_STRATEGY: {sym} {tf} not enabled in {s.get('id')} ({','.join(tfs)})", s

    return True, None, None


def _slugify_id(name: str, existing_ids: set[str]) -> str:
    base = re.sub(r"[^A-Z0-9]+", "_", str(name or "CUSTOM_STRAT").upper()).strip("_")
    if not base:
        base = "CUSTOM_STRAT"
    base = base[:24]
    candidate = base
    idx = 2
    while candidate in existing_ids:
        candidate = f"{base[:20]}_{idx}"
        idx += 1
    return candidate


def add_strategy(payload: Dict[str, Any]) -> Dict[str, Any]:
    with _STRAT_LOCK:
        strategies = load_strategies()
        existing_ids = {str(s.get("id", "")).upper() for s in strategies}

        name = str(payload.get("name") or "").strip()
        if not name:
            raise ValueError("Strategy name is required")

        raw_id = str(payload.get("id") or "").strip().upper()
        strat_id = raw_id if (raw_id and re.fullmatch(r"[A-Z0-9_]{2,32}", raw_id) and raw_id not in existing_ids) else _slugify_id(name, existing_ids)

        raw_pairs = payload.get("pairs") or ["ETHUSDT", "BTCUSDT"]
        if isinstance(raw_pairs, str):
            pairs = [p.strip().upper() for p in raw_pairs.split(",") if p.strip()]
        else:
            pairs = [str(p).strip().upper() for p in raw_pairs if str(p).strip()]
        pairs = [p for p in pairs if re.fullmatch(r"[A-Z0-9_]{3,20}", p)]
        if not pairs:
            raise ValueError("At least one valid trading pair (alphanumeric) is required")

        raw_tfs = payload.get("timeframes") or ["1h"]
        if isinstance(raw_tfs, str):
            timeframes = [t.strip().lower() for t in raw_tfs.split(",") if t.strip()]
        else:
            timeframes = [str(t).strip().lower() for t in raw_tfs if str(t).strip()]
        timeframes = [t for t in timeframes if t in _VALID_TFS]
        if not timeframes:
            timeframes = ["1h"]

        new_strat: Dict[str, Any] = {
            "id": strat_id,
            "name": name,
            "description": str(payload.get("description") or "").strip(),
            "market": str(payload.get("market") or "Crypto").strip(),
            "pairs": pairs,
            "timeframes": timeframes,
            "entry": str(payload.get("entry") or "Sweep -> MSS -> OB + FVG").strip(),
            "trend": str(payload.get("trend") or "Daily + 4h 50-EMA Consensus").strip(),
            "exit": str(payload.get("exit") or "TP1 1R, TP2 2R, BE after TP1").strip(),
            "filters": str(payload.get("filters") or "Trend Daily+4h agree, Spread < 0.08%").strip(),
            "risk": str(payload.get("risk") or "20$ per trade, Max 2/day, Daily Stop -50$").strip(),
            "min_rr": max(0.5, min(20.0, float(payload.get("min_rr") or 1.5))),
            "use_fvg": bool(payload.get("use_fvg", True)),
            "trend_filter": bool(payload.get("trend_filter", True)),
            "status": "ACTIVE" if str(payload.get("status") or "PAUSED").strip().upper() == "ACTIVE" else "PAUSED",
            "live_win_rate": 0.0,
            "live_pf": 0.0,
            "hinglish_guide": payload.get("hinglish_guide") or [
                f"1. Trend Check: {str(payload.get('trend') or 'Daily + 4h 50-EMA Consensus').strip()} ke hisaab se market direction decide hoti hai.",
                f"2. Entry Trigger: {str(payload.get('entry') or 'Sweep -> MSS -> OB + FVG').strip()} pattern confirm hone par {', '.join(pairs)} ({', '.join(timeframes)}) me entry li jaati hai.",
                f"3. Exit & Target: {str(payload.get('exit') or 'TP1 1R, TP2 2R, BE after TP1').strip()} (Min RR: {float(payload.get('min_rr') or 1.5)}R).",
                f"4. Risk & Safety: {str(payload.get('risk') or '20$ per trade, Max 2/day, Daily Stop -50$').strip()}. Pehle Backtest verify karke hi Live ON karein."
            ],
        }
        strategies.append(new_strat)
        save_strategies(strategies)
        return new_strat


def set_strategy_status(strategy_id: str, status: str) -> Optional[Dict[str, Any]]:
    sid = str(strategy_id or "").strip().upper()
    norm_status = "ACTIVE" if str(status or "").strip().upper() == "ACTIVE" else "PAUSED"
    with _STRAT_LOCK:
        strategies = load_strategies()
        updated = None
        for s in strategies:
            if str(s.get("id", "")).strip().upper() == sid:
                s["status"] = norm_status
                updated = s
                break
        if updated is not None:
            save_strategies(strategies)
        return updated


def list_strategies_with_live_stats() -> List[Dict[str, Any]]:
    strategies = load_strategies()
    enriched: List[Dict[str, Any]] = []
    for s in strategies:
        item = dict(s)
        health = compute_live_health(strategy_id=s.get("id"), last_n=20)
        if health["trade_count"] > 0:
            item["live_win_rate"] = health["win_rate"]
            item["live_pf"] = health["pf"]
            item["live_trades"] = health["trade_count"]
            item["live_net_pnl"] = health["net_pnl"]
        else:
            item["live_trades"] = 0
            item["live_net_pnl"] = 0.0
        enriched.append(item)
    return enriched
