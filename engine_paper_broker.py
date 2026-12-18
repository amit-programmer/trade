"""
engine_paper_broker.py - Virtual Paper Trading and Position Lifecycle Manager.

Handles interactive Telegram trade approval, manages open virtual positions,
executes dynamic 3-tier profit taking with automatic Breakeven stops, and logs performance.
Fully synchronized across multiple processes (trader_bot.py & server.py) via atomic file operations.
"""
from __future__ import annotations

import contextlib
import json
import logging
import os
import tempfile
import threading
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from engine_exit_manager import check_trade_stage, generate_exit_plan

log = logging.getLogger("trader_bot")
PAPER_FILE = Path(__file__).resolve().parent / "paper_positions.json"
HISTORY_FILE = Path(__file__).resolve().parent / "paper_positions_history.json"
AUDIT_FILE = Path(__file__).resolve().parent / "trade_audit.jsonl"
_LOCK = threading.RLock()
_LOCK_TLS = threading.local()
_INTERPROC_LOCK_FILE = Path(__file__).resolve().parent / ".paper_positions.lock"


@contextlib.contextmanager
def _interprocess_file_lock():
    """Reentrant cross-process exclusive file lock for paper_positions.json read-modify-write safety."""
    depth = getattr(_LOCK_TLS, "depth", 0)
    if depth > 0:
        _LOCK_TLS.depth = depth + 1
        try:
            yield
        finally:
            _LOCK_TLS.depth = depth
        return

    fh = None
    try:
        fh = open(_INTERPROC_LOCK_FILE, "a+", encoding="utf-8")
        if os.name == "nt":
            import msvcrt
            fh.seek(0)
            msvcrt.locking(fh.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        _LOCK_TLS.depth = 1
        yield
    finally:
        _LOCK_TLS.depth = 0
        if fh is not None:
            try:
                if os.name == "nt":
                    import msvcrt
                    fh.seek(0)
                    msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            except Exception:
                pass
            try:
                fh.close()
            except Exception:
                pass


def record_trade_audit(pos: Dict[str, Any]) -> None:
    """Appends an immutable institutional audit trail entry to trade_audit.jsonl."""
    try:
        audit_entry = {
            "trade_id": pos.get("trade_id") or pos.get("id"),
            "pair": pos.get("symbol"),
            "direction": pos.get("direction"),
            "entry_price": float(pos.get("entry_price") or 0.0),
            "stop_loss": float(pos.get("stop_loss") or pos.get("initial_stop_loss") or 0.0),
            "target": float(pos.get("target") or pos.get("tp2") or 0.0),
            "quantity": float(pos.get("quantity") or 0.0),
            "max_loss_usd": float(pos.get("max_loss_usd") or 20.0),
            "groq_grade": pos.get("groq_grade") or pos.get("ai_grade") or (pos.get("ai_data") or {}).get("setup_grade", "A"),
            "groq_reason": pos.get("groq_reason") or pos.get("ai_reason") or (pos.get("ai_data") or {}).get("trade_pick_reason", "Institutional SMC setup validated"),
            "mc_prob": pos.get("mc_prob") or (pos.get("sim_data") or {}).get("target_win_prob", "N/A"),
            "funding": pos.get("funding_rate") or pos.get("funding", 0.0),
            "htf_bias": pos.get("htf_bias", "NEUTRAL"),
            "time_utc": datetime.now(timezone.utc).isoformat(),
        }
        with open(AUDIT_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(audit_entry) + "\n")
        log.info("Audit Trail recorded in trade_audit.jsonl for %s (%s)", pos.get("symbol"), pos.get("direction"))
    except Exception as exc:
        log.warning("Failed to write to trade_audit.jsonl: %s", exc)


class PaperBroker:
    def __init__(
        self,
        filepath: Path = PAPER_FILE,
        history_filepath: Optional[Path] = None,
        max_closed_threshold: int = 100,
        retain_closed: int = 10,
        max_concurrent_trades: int = 3,
        max_daily_loss_usd: float = 50.0,
    ):
        self.filepath = filepath
        self.history_filepath = history_filepath or HISTORY_FILE
        self.max_closed_threshold = int(max_closed_threshold)
        self.retain_closed = int(retain_closed)
        self.max_concurrent_trades = int(os.getenv("MAX_CONCURRENT_TRADES", str(max_concurrent_trades)))
        self.max_daily_loss_usd = float(os.getenv("MAX_DAILY_LOSS_USD", str(max_daily_loss_usd)))
        self.state: Dict[str, Any] = self._load()

    def _load(self) -> Dict[str, Any]:
        """Loads paper positions state from disk with safe defaults."""
        default_state: Dict[str, Any] = {
            "pending": {},      # trade_id -> setup data waiting for user button click
            "open": {},         # trade_id -> active position
            "closed": [],       # completed trade history
            "stats": {
                "total_trades": 0,
                "wins": 0,
                "losses": 0,
                "breakevens": 0,
                "total_pnl_usd": 0.0,
                "total_realized_r": 0.0,
            },
        }
        if self.filepath.exists():
            try:
                raw = self.filepath.read_text(encoding="utf-8").strip()
                if not raw:
                    return default_state
                data = json.loads(raw)
                if isinstance(data, dict):
                    for k, v in default_state.items():
                        data.setdefault(k, v)
                    return data
            except Exception as exc:
                log.warning("Could not read paper positions file %s: %s", self.filepath, exc)
        return default_state

    def _reload(self) -> None:
        """Refreshes state from disk to synchronize with external processes (trader_bot / server)."""
        self.state = self._load()

    def _archive_closed_positions_if_needed(self) -> int:
        """
        State Rollover / Archiving Guard:
        When closed trades count exceeds max_closed_threshold (default 100),
        moves older records into paper_positions_history.json, retaining
        only the most recent retain_closed (default 10) records in the active state.
        Cumulative lifetime statistics in self.state['stats'] remain intact.
        Returns the number of records archived.
        """
        closed_trades = self.state.get("closed", [])
        if len(closed_trades) <= self.max_closed_threshold:
            return 0

        to_archive = closed_trades[:-self.retain_closed]
        to_retain = closed_trades[-self.retain_closed:]

        # Load existing history or initialize fresh list
        history: List[Dict[str, Any]] = []
        if self.history_filepath.exists():
            try:
                with open(self.history_filepath, "r", encoding="utf-8") as f:
                    data = json.load(f)
                    if isinstance(data, list):
                        history = data
            except Exception as exc:
                log.warning("Could not read paper history file %s: %s", self.history_filepath, exc)

        history.extend(to_archive)

        tmp_path: Optional[Path] = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=self.history_filepath.parent, prefix=".hist_", suffix=".tmp", delete=False
            ) as f:
                tmp_path = Path(f.name)
                json.dump(history, f, indent=2, default=str)
                f.flush()
                try:
                    os.fsync(f.fileno())
                except Exception:
                    pass
            os.replace(tmp_path, self.history_filepath)
            self.state["closed"] = to_retain
            log.info(
                "Paper positions rollover: Archived %d closed trades to %s. Active state retained %d latest.",
                len(to_archive), self.history_filepath.name, len(to_retain)
            )
            return len(to_archive)
        except Exception as exc:
            log.warning("Could not archive paper positions: %s", exc)
            return 0
        finally:
            if tmp_path and tmp_path.exists():
                try:
                    tmp_path.unlink()
                except Exception:
                    pass

    def _save(self) -> None:
        """Atomically saves state to disk using a unique temporary file with fsync and cross-process lock."""
        with _interprocess_file_lock():
            self._archive_closed_positions_if_needed()
            tmp_path: Optional[Path] = None
            try:
                with tempfile.NamedTemporaryFile(
                    mode="w", encoding="utf-8", dir=self.filepath.parent, prefix=".paper_", suffix=".tmp", delete=False
                ) as f:
                    tmp_path = Path(f.name)
                    json.dump(self.state, f, indent=2, default=str)
                    f.flush()
                    try:
                        os.fsync(f.fileno())
                    except Exception:
                        pass
                os.replace(tmp_path, self.filepath)
            except Exception as exc:
                log.warning("Could not save paper positions: %s", exc)
            finally:
                if tmp_path and tmp_path.exists():
                    try:
                        tmp_path.unlink()
                    except Exception:
                        pass

    def shutdown(self) -> None:
        """Gracefully flushes state to disk and cleans any lingering .tmp files."""
        with _LOCK:
            self._save()
            temp_file = self.filepath.with_suffix(".tmp")
            if temp_file.exists():
                try:
                    temp_file.unlink()
                except Exception:
                    pass

    @property
    def pending_approvals(self) -> Dict[str, Any]:
        with _LOCK:
            self._reload()
            return dict(self.state.get("pending", {}))

    def get_open_positions(self) -> List[Dict[str, Any]]:
        with _LOCK:
            self._reload()
            res = []
            for tid, p in self.state.get("open", {}).items():
                p.setdefault("id", tid)
                p.setdefault("trade_id", tid)
                res.append(p)
            return res

    def get_closed_positions(self) -> List[Dict[str, Any]]:
        with _LOCK:
            self._reload()
            res = []
            for p in self.state.get("closed", []):
                tid = p.get("trade_id") or p.get("id") or f"closed_{int(time.time())}"
                p.setdefault("id", tid)
                p.setdefault("trade_id", tid)
                res.append(p)
            return res

    def get_all_historical_closed_positions(self) -> List[Dict[str, Any]]:
        """Returns all historical closed positions combined with active state."""
        with _LOCK:
            self._reload()
            history: List[Dict[str, Any]] = []
            if self.history_filepath.exists():
                try:
                    with open(self.history_filepath, "r", encoding="utf-8") as f:
                        data = json.load(f)
                        if isinstance(data, list):
                            for p in data:
                                tid = p.get("trade_id") or p.get("id") or f"hist_{int(time.time())}"
                                p.setdefault("id", tid)
                                p.setdefault("trade_id", tid)
                                history.append(p)
                except Exception:
                    pass
            active_closed = self.get_closed_positions()
            return history + active_closed

    def register_pending_setup(
        self,
        trade_id: str,
        symbol: str,
        direction: str,
        timeframe: str,
        entry_price: float,
        stop_loss: float,
        target: float,
        quantity: float,
        max_loss_usd: float,
        exit_plan: Dict[str, Any],
        ai_grade: str = "A",
        sim_win_prob: str = "50%",
    ) -> bool:
        """Stores setup while waiting for user interactive button click (Approve/Reject) if safety limits permit."""
        with _LOCK, _interprocess_file_lock():
            self._reload()
            can_open, block_reason = self.can_open_new_trade()
            if not can_open:
                log.warning("Pending setup %s registration blocked by risk guard: %s", trade_id, block_reason)
                return False
            self.state["pending"][trade_id] = {
                "id": trade_id,
                "trade_id": trade_id,
                "symbol": symbol,
                "direction": direction.upper(),
                "timeframe": timeframe,
                "entry_price": float(entry_price),
                "stop_loss": float(stop_loss),
                "initial_stop_loss": float(stop_loss),
                "target": float(target),
                "tp1": float(exit_plan["tp1"]["price"]),
                "tp2": float(exit_plan["tp2"]["price"]),
                "tp3": float(exit_plan["tp3"]["price"]),
                "quantity": float(quantity),
                "max_loss_usd": float(max_loss_usd),
                "ai_grade": ai_grade,
                "sim_win_prob": sim_win_prob,
                "created_at": time.time(),
                "created_ts": datetime.now(timezone.utc).isoformat(),
            }
            self._save()
        log.info("Registered pending paper setup %s (%s %s)", trade_id, symbol, direction)
        return True

    def get_today_realized_loss_usd(self) -> float:
        """Calculates today's net realized loss (in USD) since 00:00 UTC across active and archived closed trades."""
        today_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        net_pnl = 0.0
        has_trades = False
        all_closed = self.get_all_historical_closed_positions()
        for t in all_closed:
            c_ts = t.get("closed_ts", "")
            if c_ts.startswith(today_utc):
                has_trades = True
                pnl = float(t.get("total_pnl_usd", 0.0))
                net_pnl += pnl
        if not has_trades or net_pnl >= 0:
            return 0.0
        return round(abs(net_pnl), 2)

    def get_weekly_realized_loss_usd(self) -> float:
        """Calculates this week's net realized loss (in USD) since Monday 00:00 UTC."""
        now_utc = datetime.now(timezone.utc)
        start_of_week = (now_utc - timedelta(days=now_utc.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
        start_iso = start_of_week.isoformat()
        net_pnl = 0.0
        has_trades = False
        all_closed = self.get_all_historical_closed_positions()
        for t in all_closed:
            c_ts = t.get("closed_ts", "")
            if c_ts >= start_iso:
                has_trades = True
                pnl = float(t.get("total_pnl_usd", 0.0))
                net_pnl += pnl
        if not has_trades or net_pnl >= 0:
            return 0.0
        return round(abs(net_pnl), 2)

    def can_open_new_trade(self) -> tuple[bool, str]:
        """
        Risk Governance Check:
        1. Max Concurrent Open Trades Guard (default: 3, env: MAX_CONCURRENT_TRADES)
        2. Daily Max Drawdown Hard-Stop Guard (default: $50, env: MAX_DAILY_LOSS_USD)
        3. Weekly Max Drawdown Circuit Breaker (default: $150, env: MAX_WEEKLY_LOSS_USD)
        """
        self.max_concurrent_trades = int(os.getenv("MAX_CONCURRENT_TRADES", str(self.max_concurrent_trades)))
        self.max_daily_loss_usd = float(os.getenv("MAX_DAILY_LOSS_USD", str(self.max_daily_loss_usd)))
        max_weekly_loss_usd = float(os.getenv("MAX_WEEKLY_LOSS_USD", "150.0"))

        open_count = len(self.state.get("open", {}))
        if open_count >= self.max_concurrent_trades:
            return False, f"BLOCKED: MAX_CONCURRENT_TRADES_REACHED ({open_count}/{self.max_concurrent_trades} active)"

        today_loss = self.get_today_realized_loss_usd()
        if today_loss >= self.max_daily_loss_usd:
            return False, f"STATUS: DAILY_LOSS_LIMIT_REACHED (${today_loss:,.2f} >= max ${self.max_daily_loss_usd:,.2f})"

        weekly_loss = self.get_weekly_realized_loss_usd()
        if weekly_loss >= max_weekly_loss_usd:
            return False, f"STATUS: WEEKLY_LOSS_LIMIT_REACHED (${weekly_loss:,.2f} >= max ${max_weekly_loss_usd:,.2f})"

        return True, "OK"

    def approve_trade(self, trade_id: str) -> Optional[Dict[str, Any]]:
        """Moves a trade from pending to open (1-click approval) if capital safety limits permit."""
        with _LOCK, _interprocess_file_lock():
            self._reload()
            # If already open, return it
            if trade_id in self.state.get("open", {}):
                return self.state["open"][trade_id]

            trade = self.state["pending"].get(trade_id)
            if not trade:
                return None

            # Risk Governance Check
            can_open, block_reason = self.can_open_new_trade()
            if not can_open:
                log.warning("Trade %s approval blocked by risk guard: %s", trade_id, block_reason)
                blocked_trade = dict(trade)
                blocked_trade["status"] = "BLOCKED"
                blocked_trade["blocked_reason"] = block_reason
                blocked_trade["detail"] = block_reason
                return blocked_trade

            trade = self.state["pending"].pop(trade_id)
            trade["status"] = "OPEN"
            trade["stage"] = "OPEN"
            trade["opened_at"] = time.time()
            trade["opened_ts"] = datetime.now(timezone.utc).isoformat()
            trade["booked_pnl_usd"] = 0.0
            trade["booked_r"] = 0.0
            trade["remaining_qty"] = trade["quantity"]
            trade["current_price"] = trade["entry_price"]
            trade["current_pnl_usd"] = 0.0
            trade["current_r"] = 0.0
            self.state["open"][trade_id] = trade
            self._save()

        # Institutional Audit Trail recording
        record_trade_audit(trade)
        log.info("Paper trade %s APPROVED: %s %s @ %s", trade_id, trade["symbol"], trade["direction"], trade["entry_price"])
        return trade

    def reject_trade(self, trade_id: str) -> bool:
        """Removes a setup from pending."""
        with _LOCK:
            self._reload()
            trade = self.state["pending"].pop(trade_id, None)
            if trade:
                self._save()
                log.info("Paper trade %s REJECTED: %s", trade_id, trade.get("symbol"))
                return True
        return False

    def update_entry_price_with_fill(self, trade_id: str, actual_fill_price: float) -> Optional[Dict[str, Any]]:
        """
        Slippage Guard: Updates the entry price of an open or pending trade
        with the actual average fill price from exchange execution,
        and recalculates TP1, TP2, TP3 and Breakeven levels.
        """
        actual_fill_price = float(actual_fill_price)
        with _LOCK:
            self._reload()
            pos = self.state.get("open", {}).get(trade_id)
            if not pos:
                pos = self.state.get("pending", {}).get(trade_id)
            if not pos:
                return None

            old_entry = float(pos.get("entry_price", actual_fill_price))
            pos["original_entry_price"] = old_entry
            pos["entry_price"] = actual_fill_price
            pos["slippage_usd"] = round(actual_fill_price - old_entry, 6)

            # Recalculate dynamic brackets from new fill price
            plan = generate_exit_plan(
                entry=actual_fill_price,
                stop_loss=float(pos.get("initial_stop_loss", pos.get("stop_loss", 0.0))),
                direction=pos.get("direction", "LONG"),
                target=float(pos.get("target", 0.0)),
            )
            pos["tp1"] = plan["tp1"]["price"]
            pos["tp2"] = plan["tp2"]["price"]
            pos["tp3"] = plan["tp3"]["price"]
            pos["breakeven_price"] = actual_fill_price
            if pos.get("stage") == "OPEN":
                pos["current_price"] = actual_fill_price

            self._save()
            log.info("Slippage Guard: Trade %s entry updated to %s (old: %s, new TP1: %s, TP2: %s)",
                     trade_id, actual_fill_price, old_entry, pos["tp1"], pos["tp2"])
            return pos

    def update_quantity_with_downscale(self, trade_id: str, new_quantity: float) -> Optional[Dict[str, Any]]:
        """
        Margin Guard: Updates trade quantity and recalculates risk/loss USD
        when exchange margin auto-downscaling reduces the position size.
        """
        new_quantity = float(new_quantity)
        with _LOCK:
            self._reload()
            pos = self.state.get("open", {}).get(trade_id)
            if not pos:
                pos = self.state.get("pending", {}).get(trade_id)
            if not pos:
                return None

            old_qty = float(pos.get("quantity", new_quantity))
            pos["quantity"] = new_quantity
            pos["remaining_qty"] = new_quantity
            entry = float(pos.get("entry_price", 0.0))
            sl = float(pos.get("initial_stop_loss", pos.get("stop_loss", 0.0)))
            if entry > 0 and sl > 0:
                pos["max_loss_usd"] = round(abs(entry - sl) * new_quantity, 2)
            self._save()
            log.info("Margin Guard: Trade %s quantity downscaled from %s to %s (max_loss_usd: $%s)",
                     trade_id, old_qty, new_quantity, pos.get("max_loss_usd"))
            return pos

    def close_position_early(self, trade_id: str, exit_price: float, reason: str = "AI_EARLY_EXIT") -> Optional[Dict[str, Any]]:
        """
        Closes an open position immediately at exit_price (e.g. on AI regime shift or manual UI tap).
        Calculates final realized PnL, updates stats, archives trade, and returns the closed event.
        """
        exit_price = float(exit_price)
        with _LOCK, _interprocess_file_lock():
            self._reload()
            pos = self.state.get("open", {}).pop(trade_id, None)
            if not pos:
                return None

            entry = float(pos.get("entry_price", exit_price))
            total_qty = float(pos.get("quantity", 1.0))
            rem_qty = float(pos.get("remaining_qty", total_qty))
            is_long = pos.get("direction", "LONG").upper() == "LONG"

            pnl_final_step = rem_qty * (exit_price - entry if is_long else entry - exit_price)
            gross_pnl = round(float(pos.get("booked_pnl_usd", 0.0)) + pnl_final_step, 2)
            # 0.05% taker fee round-trip (entry + exit = 0.10%)
            fee = round(total_qty * entry * 0.0005 * 2, 4)
            slippage = round(abs(float(pos.get("slippage_usd", 0.0))) * total_qty, 4) if pos.get("slippage_usd") else round(total_qty * entry * 0.0002, 4)
            net_pnl = round(gross_pnl - fee - slippage, 2)
            _max_loss = float(pos.get("max_loss_usd") or 0.0)
            total_r = round(net_pnl / _max_loss, 2) if _max_loss > 0 else 0.0

            pos["closed_price"] = exit_price
            pos["closed_at"] = time.time()
            pos["closed_ts"] = datetime.now(timezone.utc).isoformat()
            pos["gross_pnl_usd"] = gross_pnl
            pos["fee_usd"] = fee
            pos["net_pnl_usd"] = net_pnl
            pos["total_pnl_usd"] = net_pnl
            pos["realized_r"] = total_r
            pos["exit_reason"] = reason

            self.state["closed"].append(pos)
            self.state["stats"]["total_trades"] += 1
            self.state["stats"]["total_pnl_usd"] = round(self.state["stats"]["total_pnl_usd"] + net_pnl, 2)
            self.state["stats"]["total_realized_r"] = round(self.state["stats"]["total_realized_r"] + total_r, 2)
            if net_pnl > 0.05:
                self.state["stats"]["wins"] += 1
            elif net_pnl < -0.05:
                self.state["stats"]["losses"] += 1
            else:
                self.state["stats"]["breakevens"] += 1

            self._save()

        elapsed = time.time() - float(pos.get("opened_at", time.time()))
        icon = "🏆" if net_pnl > 0 else ("⚖️" if net_pnl == 0 else "🛑")
        event = {
            "type": "EARLY_EXIT",
            "trade_id": trade_id,
            "symbol": pos.get("symbol"),
            "direction": pos.get("direction"),
            "exit_price": exit_price,
            "gross_pnl_usd": gross_pnl,
            "fee_usd": fee,
            "net_pnl_usd": net_pnl,
            "total_pnl_usd": net_pnl,
            "realized_r": total_r,
            "exit_reason": reason,
            "trade_data": dict(pos),
            "message": (
                f"{icon} *PAPER TRADE CLOSED EARLY: {pos.get('symbol')} ({pos.get('direction')})*\n"
                f"• Outcome / Reason: *{reason}*\n"
                f"• Exit Price: `${exit_price:,.4f}` (Entry: `${entry:,.4f}`)\n"
                f"• Net Realized P&L: `{'+$' if net_pnl>=0 else '-$'}{abs(net_pnl):,.2f}` (Gross: `${gross_pnl:+,.2f}` | Fee: `${fee:.2f}`) ({total_r:+.2f}R)\n"
                f"• Duration: `{int(elapsed // 60)} mins`"
            ),
        }
        log.info("Paper position %s closed early @ %s. Reason: %s | PnL: %s", trade_id, exit_price, reason, net_pnl)
        return event

    def update_position_stop(self, trade_id: str, new_stop: float, stage: str = "AI_BE_SHIFT") -> Optional[Dict[str, Any]]:
        """
        Updates the active stop-loss level of an open trade (e.g. moving to breakeven).
        """
        new_stop = float(new_stop)
        with _LOCK:
            self._reload()
            pos = self.state.get("open", {}).get(trade_id)
            if not pos:
                return None
            old_sl = float(pos.get("stop_loss", new_stop))
            pos["stop_loss"] = new_stop
            pos["stage"] = stage
            self._save()
        log.info("Trade %s stop updated to %s (old: %s, stage: %s)", trade_id, new_stop, old_sl, stage)
        return pos

    def update_positions(self, current_prices: Dict[str, float]) -> List[Dict[str, Any]]:
        """
        Evaluates all open positions against latest market prices.
        Returns a list of milestone alert events (TP1, TP2, TP3, STOP, BE, STALE) to notify via Telegram.
        """
        events: List[Dict[str, Any]] = []
        to_close: List[Tuple[str, Dict[str, Any]]] = []

        with _LOCK, _interprocess_file_lock():
            self._reload()
            open_positions = list(self.state.get("open", {}).items())

            for trade_id, pos in open_positions:
                sym = pos["symbol"]
                price = current_prices.get(sym)
                if price is None or price <= 0:
                    continue

                pos["current_price"] = price
                entry = float(pos["entry_price"])
                initial_sl = float(pos["initial_stop_loss"])
                risk_unit = abs(entry - initial_sl) or 1.0
                total_qty = float(pos["quantity"])
                is_long = pos["direction"] == "LONG"

                # Update current floating PnL
                rem_qty = float(pos.get("remaining_qty", total_qty))
                floating_pnl = rem_qty * (price - entry if is_long else entry - price)
                pos["current_pnl_usd"] = round(float(pos.get("booked_pnl_usd", 0.0)) + floating_pnl, 2)
                _max_loss = float(pos.get("max_loss_usd") or 0.0)
                pos["current_r"] = round(pos["current_pnl_usd"] / _max_loss, 2) if _max_loss > 0 else 0.0

                elapsed = time.time() - float(pos.get("opened_at", time.time()))
                check = check_trade_stage(pos, price, elapsed_seconds=elapsed)
                event_type = check.get("event")

                if event_type == "HOLD":
                    continue

                if event_type == "TP1_HIT":
                    # Book 50% profit, move Stop to Breakeven
                    booked_qty = total_qty * 0.5
                    pnl_step = booked_qty * (price - entry if is_long else entry - price)
                    pos["booked_pnl_usd"] = round(pos.get("booked_pnl_usd", 0.0) + pnl_step, 2)
                    pos["booked_r"] = round(pos.get("booked_r", 0.0) + 0.75, 2)  # 50% * 1.5R
                    pos["remaining_qty"] = round(total_qty * 0.5, 4)
                    new_be = float(check.get("new_stop_loss", entry))
                    pos["stop_loss"] = new_be  # Moved to Fee-Adjusted Breakeven
                    pos["stage"] = "TP1_HIT"
                    events.append({
                        "type": "TP1_HIT",
                        "trade_id": trade_id,
                        "symbol": sym,
                        "direction": pos["direction"],
                        "exit_price": price,
                        "new_stop": new_be,
                        "remaining_qty": pos["remaining_qty"],
                        "booked_pnl_usd": pos["booked_pnl_usd"],
                        "trade_data": dict(pos),
                        "message": (
                            f"🎯 *PAPER TRADE TP1 HIT: {sym} ({pos['direction']})*\n"
                            f"• Price: `${price:,.4f}`\n"
                            f"• 50% Locked: `+${pnl_step:,.2f}` (+1.5R)\n"
                            f"• 🛡️ *Stop-Loss moved to Fee-Adjusted Breakeven:* `${new_be:,.4f}` (Net Profit Guaranteed!)"
                        ),
                    })

                elif event_type == "TP2_HIT":
                    # Book 30% profit
                    booked_qty = total_qty * 0.3
                    pnl_step = booked_qty * (price - entry if is_long else entry - price)
                    pos["booked_pnl_usd"] = round(pos.get("booked_pnl_usd", 0.0) + pnl_step, 2)
                    r_step = 0.3 * (abs(price - entry) / risk_unit)
                    pos["booked_r"] = round(pos.get("booked_r", 0.0) + r_step, 2)
                    pos["remaining_qty"] = round(total_qty * 0.2, 4)
                    pos["stage"] = "TP2_HIT"
                    events.append({
                        "type": "TP2_HIT",
                        "trade_id": trade_id,
                        "symbol": sym,
                        "direction": pos["direction"],
                        "exit_price": price,
                        "remaining_qty": pos["remaining_qty"],
                        "booked_pnl_usd": pos["booked_pnl_usd"],
                        "trade_data": dict(pos),
                        "message": (
                            f"🎯 *PAPER TRADE TP2 HIT: {sym} ({pos['direction']})*\n"
                            f"• Price: `${price:,.4f}`\n"
                            f"• 30% Locked: `+${pnl_step:,.2f}`\n"
                            f"• Total Secured: `+${pos['booked_pnl_usd']:,.2f}`\n"
                            f"• 🏃 20% Runner remaining with trailing stop"
                        ),
                    })

                elif event_type in ("TP3_HIT", "STOP_HIT", "BE_HIT", "STALE_ALERT"):
                    # Complete trade closure
                    rem_qty = float(pos.get("remaining_qty", total_qty))
                    pnl_final_step = rem_qty * (price - entry if is_long else entry - price)
                    gross_pnl = round(float(pos.get("booked_pnl_usd", 0.0)) + pnl_final_step, 2)
                    # 0.05% round-trip fee
                    fee = round(total_qty * entry * 0.0005 * 2, 4)
                    slippage = round(abs(float(pos.get("slippage_usd", 0.0))) * total_qty, 4) if pos.get("slippage_usd") else round(total_qty * entry * 0.0002, 4)
                    net_pnl = round(gross_pnl - fee - slippage, 2)
                    _max_loss = float(pos.get("max_loss_usd") or 0.0)
                    total_r = round(net_pnl / _max_loss, 2) if _max_loss > 0 else 0.0

                    pos["closed_price"] = price
                    pos["closed_at"] = time.time()
                    pos["closed_ts"] = datetime.now(timezone.utc).isoformat()
                    pos["gross_pnl_usd"] = gross_pnl
                    pos["fee_usd"] = fee
                    pos["net_pnl_usd"] = net_pnl
                    pos["total_pnl_usd"] = net_pnl
                    pos["realized_r"] = total_r
                    pos["exit_reason"] = check.get("description", event_type)

                    to_close.append((trade_id, pos))

                    icon = "🏆" if net_pnl > 0 else ("⚖️" if net_pnl == 0 else "🛑")
                    events.append({
                        "type": event_type,
                        "trade_id": trade_id,
                        "symbol": sym,
                        "direction": pos["direction"],
                        "exit_price": price,
                        "gross_pnl_usd": gross_pnl,
                        "fee_usd": fee,
                        "net_pnl_usd": net_pnl,
                        "total_pnl_usd": net_pnl,
                        "realized_r": total_r,
                        "exit_reason": pos["exit_reason"],
                        "trade_data": dict(pos),
                        "message": (
                            f"{icon} *PAPER TRADE CLOSED: {sym} ({pos['direction']})*\n"
                            f"• Outcome: *{pos['exit_reason']}*\n"
                            f"• Exit Price: `${price:,.4f}` (Entry: `${entry:,.4f}`)\n"
                            f"• Net Realized P&L: `{'+$' if net_pnl>=0 else '-$'}{abs(net_pnl):,.2f}` (Gross: `${gross_pnl:+,.2f}` | Fee: `${fee:.2f}`) ({total_r:+.2f}R)\n"
                            f"• Duration: `{int(elapsed // 60)} mins`"
                        ),
                    })

            # Finalize closures
            for tid, closed_pos in to_close:
                self.state["open"].pop(tid, None)
                self.state["closed"].append(closed_pos)
                self.state["stats"]["total_trades"] += 1
                pnl = closed_pos.get("total_pnl_usd", 0.0)
                self.state["stats"]["total_pnl_usd"] = round(self.state["stats"]["total_pnl_usd"] + pnl, 2)
                self.state["stats"]["total_realized_r"] = round(self.state["stats"]["total_realized_r"] + closed_pos.get("realized_r", 0.0), 2)
                if pnl > 0.05:
                    self.state["stats"]["wins"] += 1
                elif pnl < -0.05:
                    self.state["stats"]["losses"] += 1
                else:
                    self.state["stats"]["breakevens"] += 1

            self._save()

        return events

    def get_summary_text(self) -> str:
        """Returns clean markdown summary of paper trading performance & open positions."""
        with _LOCK:
            self._reload()
            st = self.state["stats"]
            open_p = list(self.state["open"].values())
            pending_p = list(self.state["pending"].values())

        total = st.get("total_trades", 0)
        wins = st.get("wins", 0)
        losses = st.get("losses", 0)
        be = st.get("breakevens", 0)
        win_rate = round((wins / total) * 100, 1) if total > 0 else 0.0
        pnl = st.get("total_pnl_usd", 0.0)
        pnl_sign = "+$" if pnl >= 0 else "-$"
        pnl_r = st.get("total_realized_r", 0.0)

        lines = [
            "📑 *PAPER TRADING PORTFOLIO REPORT*",
            "━━━━━━━━━━━━━━━━━━━━",
            f"• *Closed Trades:* {total} (Wins: {wins} | Losses: {losses} | BE: {be})",
            f"• *Win Rate:* `{win_rate}%`",
            f"• *Realized P&L:* `{pnl_sign}{abs(pnl):,.2f}` (`{pnl_r:+.2f}R`)",
            "",
            f"⚡ *Active Open Positions:* {len(open_p)}",
        ]

        if not open_p:
            lines.append("  _No active virtual positions at the moment._")
        else:
            for p in open_p:
                cur_p = p.get("current_price", p["entry_price"])
                pnl_u = p.get("current_pnl_usd", 0.0)
                pnl_s = "+" if pnl_u >= 0 else ""
                lines.append(
                    f"  • *{p['symbol']} ({p['direction']})* | Entry: `${p['entry_price']:,.4f}` | "
                    f"Price: `${cur_p:,.4f}` | PnL: `{pnl_s}${pnl_u:.2f}` ({p.get('current_r', 0):+.2f}R) | "
                    f"Stop: `${p['stop_loss']:,.4f}` | Stage: `{p.get('stage', 'OPEN')}`"
                )

        if pending_p:
            lines.append(f"\n⏳ *Awaiting Approval:* {len(pending_p)} setup(s)")

        return "\n".join(lines)


# Singleton instance used by trader_bot and server
PAPER_BROKER = PaperBroker()
