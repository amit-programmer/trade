"""
Live Health & Auto-Block Engine (engine_live_health.py)
Evaluates recent live/paper closed trades from paper_positions_history.json,
paper_positions.json, and trade_audit.jsonl instead of relying on stale
hard-coded backtest blocks.
"""
from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any, Dict, List, Optional

log = logging.getLogger("engine_live_health")

ROOT_DIR = Path(__file__).resolve().parent
HISTORY_FILE = ROOT_DIR / "paper_positions_history.json"
POSITIONS_FILE = ROOT_DIR / "paper_positions.json"
AUDIT_FILE = ROOT_DIR / "trade_audit.jsonl"


def _extract_pnl(rec: Dict[str, Any]) -> Optional[float]:
    for key in ("net_pnl_usd", "total_pnl_usd", "pnl", "realized_pnl"):
        val = rec.get(key)
        if val is not None:
            try:
                return float(val)
            except (TypeError, ValueError):
                continue
    return None


def _extract_fees(rec: Dict[str, Any]) -> float:
    for key in ("fee_usd", "fees", "fee", "total_fees"):
        val = rec.get(key)
        if val is not None:
            try:
                return abs(float(val))
            except (TypeError, ValueError):
                continue
    return 0.0


def _read_json_list(path: Path) -> List[Dict[str, Any]]:
    if not path.exists():
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, list):
            return [r for r in data if isinstance(r, dict)]
        if isinstance(data, dict):
            closed = data.get("closed")
            if isinstance(closed, list):
                return [r for r in closed if isinstance(r, dict)]
    except Exception as exc:
        log.debug("Failed reading %s: %s", path.name, exc)
    return []


def _read_audit_closed_trades() -> List[Dict[str, Any]]:
    if not AUDIT_FILE.exists():
        return []
    out: List[Dict[str, Any]] = []
    try:
        with AUDIT_FILE.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except Exception:
                    continue
                if isinstance(rec, dict) and _extract_pnl(rec) is not None:
                    out.append(rec)
    except Exception as exc:
        log.debug("Failed reading %s: %s", AUDIT_FILE.name, exc)
    return out


def load_live_trades(
    symbol: Optional[str] = None,
    timeframe: Optional[str] = None,
    last_n: int = 20,
    strategy_id: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """
    Loads closed live/paper trades, filtered by symbol, timeframe, and/or strategy_id.
    Returns up to `last_n` most recent matching trades normalized with `pnl` and `fees`.
    """
    raw_records: List[Dict[str, Any]] = []
    raw_records.extend(_read_json_list(HISTORY_FILE))
    raw_records.extend(_read_json_list(POSITIONS_FILE))
    raw_records.extend(_read_audit_closed_trades())

    sym_upper = symbol.strip().upper() if symbol else None
    tf_lower = timeframe.strip().lower() if timeframe else None
    strat_upper = strategy_id.strip().upper() if strategy_id else None

    seen_ids = set()
    matched: List[Dict[str, Any]] = []
    for rec in raw_records:
        tid = rec.get("trade_id") or rec.get("id")
        if tid:
            if tid in seen_ids:
                continue
            seen_ids.add(tid)

        rec_sym = str(rec.get("symbol") or rec.get("pair") or "").strip().upper()
        if sym_upper and rec_sym != sym_upper:
            continue

        rec_tf = str(rec.get("timeframe") or rec.get("tf") or "").strip().lower()
        if tf_lower and rec_tf and rec_tf != tf_lower:
            continue

        rec_strat = str(rec.get("strategy_id") or "").strip().upper()
        if strat_upper and rec_strat and rec_strat != strat_upper:
            continue

        pnl = _extract_pnl(rec)
        if pnl is None:
            continue

        fees = _extract_fees(rec)
        normalized = dict(rec)
        normalized["symbol"] = rec_sym
        normalized["timeframe"] = rec_tf or (tf_lower or "")
        normalized["pnl"] = pnl
        normalized["fees"] = fees
        matched.append(normalized)

    if last_n > 0 and len(matched) > last_n:
        matched = matched[-last_n:]
    return matched


def compute_live_health(
    symbol: Optional[str] = None,
    timeframe: Optional[str] = None,
    last_n: int = 20,
    strategy_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Computes live win rate, profit factor, fees ratio, and auto-block decision."""
    trades = load_live_trades(
        symbol=symbol,
        timeframe=timeframe,
        last_n=last_n,
        strategy_id=strategy_id,
    )
    count = len(trades)
    if count == 0:
        return {
            "trade_count": 0,
            "win_rate": 0.0,
            "gross_profit": 0.0,
            "gross_loss": 0.0,
            "pf": 0.0,
            "fees": 0.0,
            "net_pnl": 0.0,
            "blocked": False,
            "reason": "No live closed trades yet",
        }

    wins = sum(1 for t in trades if t["pnl"] > 0)
    win_rate = round((wins / count) * 100.0, 1)
    gross_profit = round(sum(t["pnl"] for t in trades if t["pnl"] > 0), 2)
    gross_loss = round(abs(sum(t["pnl"] for t in trades if t["pnl"] < 0)), 2)
    pf = round(gross_profit / gross_loss, 2) if gross_loss > 0 else (99.0 if gross_profit > 0 else 0.0)
    fees = round(sum(t["fees"] for t in trades), 2)
    net_pnl = round(sum(t["pnl"] for t in trades), 2)

    blocked = False
    reason = "Healthy"

    if count < 10:
        blocked = False
        reason = f"Sample < 10 ({count} trades) - allow"
    elif pf < 1.0 and win_rate < 40.0:
        blocked = True
        reason = f"BLOCKED - Live last {count} trades PF {pf:.2f} < 1.0 & Win {win_rate:.1f}% < 40%"
    elif gross_profit > 0 and fees > gross_profit * 0.5:
        blocked = True
        reason = f"BLOCKED - Live fees (${fees:.2f}) > 50% of gross profit (${gross_profit:.2f})"

    return {
        "trade_count": count,
        "win_rate": win_rate,
        "gross_profit": gross_profit,
        "gross_loss": gross_loss,
        "pf": pf,
        "fees": fees,
        "net_pnl": net_pnl,
        "blocked": blocked,
        "reason": reason,
    }


def should_block_live(symbol: str, timeframe: str, last_n: int = 20) -> bool:
    """Returns True if recent live trades indicate edge decay or fee bleed."""
    return bool(compute_live_health(symbol=symbol, timeframe=timeframe, last_n=last_n)["blocked"])


def get_live_block_reason(symbol: str, timeframe: str, last_n: int = 20) -> Optional[str]:
    """Returns block reason string when blocked, otherwise None."""
    res = compute_live_health(symbol=symbol, timeframe=timeframe, last_n=last_n)
    return res["reason"] if res["blocked"] else None
