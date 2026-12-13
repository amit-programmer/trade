"""
engine_risk_budget.py - Dynamic Risk and Position Budget Calculator.

Calculates exact coin quantities and capital allocation based on strict
account risk limits (e.g. $20 max loss per trade) and minimum Risk-to-Reward rules.
"""
from __future__ import annotations

import logging
import os
from typing import Any, Dict, List, Optional, Union
from engine_delta_broker import calculate_delta_quantity

log = logging.getLogger("risk_budget")

# Institutional Asset Correlation Groups
CRYPTO_GROUP = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT"]
GOLD_GROUP = ["PAXGUSDT", "XAUTUSDT"]


class RiskBudgetManager:
    def __init__(
        self,
        account_balance: float = 1000.0,
        max_loss_per_trade_usd: float = 20.0,
        max_daily_trades: int = 5,
        max_concurrent_trades: int = 3,
        max_daily_loss_usd: float = 50.0,
        max_weekly_loss_usd: float = 150.0,
    ):
        self.account_balance = float(account_balance)
        self.max_loss_usd = float(max_loss_per_trade_usd)
        self.max_loss_per_trade_usd = self.max_loss_usd
        self.max_daily_trades = int(max_daily_trades)
        self.max_concurrent_trades = int(max_concurrent_trades)
        self.max_daily_loss_usd = float(max_daily_loss_usd)
        self.max_weekly_loss_usd = float(max_weekly_loss_usd)
        self.trades_today = 0

    @classmethod
    def from_env(cls) -> "RiskBudgetManager":
        """Instantiate RiskBudgetManager from environment variables or defaults."""
        bal = float(os.getenv("ACCOUNT_BALANCE", "1000.0"))
        max_loss = float(os.getenv("MAX_LOSS_PER_TRADE_USD", "20.0"))
        daily_limit = int(os.getenv("MAX_DAILY_TRADES", "5"))
        max_concurrent = int(os.getenv("MAX_CONCURRENT_TRADES", "3"))
        max_daily_loss = float(os.getenv("MAX_DAILY_LOSS_USD", "50.0"))
        max_weekly_loss = float(os.getenv("MAX_WEEKLY_LOSS_USD", "150.0"))
        return cls(
            account_balance=bal,
            max_loss_per_trade_usd=max_loss,
            max_daily_trades=daily_limit,
            max_concurrent_trades=max_concurrent,
            max_daily_loss_usd=max_daily_loss,
            max_weekly_loss_usd=max_weekly_loss,
        )

    def can_open_trade(
        self,
        current_open_count: int,
        today_realized_loss: float = 0.0,
        pair: str = "",
        open_positions: Optional[Union[Dict[str, Any], List[Dict[str, Any]]]] = None,
        weekly_realized_loss: float = 0.0,
        trend: str = "RANGE",
        direction: str = "",
    ) -> tuple[bool, str]:
        """
        Validates risk governance limits before opening or approving a trade:
        0. HTF Trend Gate (Defense-in-depth): Blocks counter-trend entries
        1. Correlation Guard: Crypto cluster <= 2 open trades, Gold cluster <= 1 open trade
        2. Weekly Circuit Breaker: Max weekly drawdown hard-stop ($150 limit)
        3. Daily Max Drawdown Hard-Stop Guard (default: $50 limit)
        4. Max Concurrent Open Trades Guard (default: 3 limit)
        5. Daily Trade Count limit (default: 5)
        """
        self.max_concurrent_trades = int(os.getenv("MAX_CONCURRENT_TRADES", str(self.max_concurrent_trades)))
        self.max_daily_loss_usd = float(os.getenv("MAX_DAILY_LOSS_USD", str(self.max_daily_loss_usd)))
        self.max_weekly_loss_usd = float(os.getenv("MAX_WEEKLY_LOSS_USD", str(self.max_weekly_loss_usd)))

        # 0. HTF Trend Gate (Defense-in-Depth)
        if os.getenv("TREND_FILTER_ENABLED", "true").lower() == "true" and trend in ("BULLISH", "BEARISH"):
            norm_dir = str(direction).upper()
            if trend == "BULLISH" and norm_dir in ("SHORT", "SELL"):
                log.warning("🚫 TREND_BLOCK_TRIGGERED: Counter-trend SHORT blocked - Trend is BULLISH")
                return False, "BLOCKED: TREND_BLOCK_TRIGGERED (HTF Trend is BULLISH, SELL trades forbidden)"
            if trend == "BEARISH" and norm_dir in ("LONG", "BUY"):
                log.warning("🚫 TREND_BLOCK_TRIGGERED: Counter-trend LONG blocked - Trend is BEARISH")
                return False, "BLOCKED: TREND_BLOCK_TRIGGERED (HTF Trend is BEARISH, BUY trades forbidden)"

        # 1. Correlation Guard
        if pair and open_positions is not None:
            norm_pair = pair.upper().replace("-", "").replace("/", "")
            pos_list = list(open_positions.values()) if isinstance(open_positions, dict) else open_positions
            open_symbols = [
                str(p.get("symbol", "")).upper().replace("-", "").replace("/", "")
                for p in pos_list
                if isinstance(p, dict)
            ]

            open_crypto = sum(1 for s in open_symbols if s in CRYPTO_GROUP)
            if norm_pair in CRYPTO_GROUP and open_crypto >= 2:
                log.warning("🛡️ CORRELATION_GUARD_TRIGGERED: %s blocked - Crypto cluster at limit (%d/2)", norm_pair, open_crypto)
                return False, f"BLOCKED: CORRELATION_LIMIT (CORRELATION_GUARD_TRIGGERED: Crypto group me 2 trade already open hai: {open_crypto}/2)"

            open_gold = sum(1 for s in open_symbols if s in GOLD_GROUP)
            if norm_pair in GOLD_GROUP and open_gold >= 1:
                log.warning("🛡️ CORRELATION_GUARD_TRIGGERED: %s blocked - Gold cluster at limit (%d/1)", norm_pair, open_gold)
                return False, f"BLOCKED: CORRELATION_LIMIT (CORRELATION_GUARD_TRIGGERED: Gold group me 1 trade already open hai: {open_gold}/1)"

        # 2. Weekly Loss Circuit Breaker
        if weekly_realized_loss >= self.max_weekly_loss_usd:
            log.warning("🛑 WEEKLY_STOP_TRIGGERED: Weekly realized loss $%.2f >= max $%.2f - Trading HALTED", weekly_realized_loss, self.max_weekly_loss_usd)
            return False, f"STATUS: WEEKLY_LOSS_LIMIT_REACHED (WEEKLY_STOP_TRIGGERED: ${weekly_realized_loss:,.2f} >= max ${self.max_weekly_loss_usd:,.2f})"

        # 3. Daily Loss Circuit Breaker
        if today_realized_loss >= self.max_daily_loss_usd:
            log.warning("🛑 DAILY_STOP_TRIGGERED: Today realized loss $%.2f >= max $%.2f - Trading HALTED", today_realized_loss, self.max_daily_loss_usd)
            return False, f"STATUS: DAILY_LOSS_LIMIT_REACHED (DAILY_STOP_TRIGGERED: ${today_realized_loss:,.2f} >= max ${self.max_daily_loss_usd:,.2f})"

        # 4. Max Concurrent Trades Limit
        if current_open_count >= self.max_concurrent_trades:
            log.warning("🛡️ CONCURRENT_LIMIT_TRIGGERED: Active trades %d >= max %d", current_open_count, self.max_concurrent_trades)
            return False, f"BLOCKED: MAX_CONCURRENT_TRADES_REACHED (CONCURRENT_LIMIT_TRIGGERED: {current_open_count}/{self.max_concurrent_trades} active)"

        # 5. Daily Trade Count Limit
        if self.trades_today >= self.max_daily_trades:
            log.warning("🛡️ DAILY_TRADE_COUNT_TRIGGERED: %d/%d trades taken today", self.trades_today, self.max_daily_trades)
            return False, f"BLOCKED: MAX_DAILY_TRADES_REACHED (DAILY_TRADE_COUNT_TRIGGERED: {self.trades_today}/{self.max_daily_trades} today)"

        return True, "OK"

    def calculate_position(
        self,
        entry: float,
        stop_loss: float,
        target: float,
        symbol: str = "",
        current_open_count: Optional[int] = None,
        today_realized_loss: Optional[float] = None,
        risk_multiplier: float = 1.0,
        leverage: float = 10.0,
        available_margin: Optional[float] = None,
    ) -> Dict[str, Any]:
        """
        Calculates position size based on dollar risk budget.
        Quantity = Max Loss ($) / Risk Per Coin ($)
        """
        self.max_concurrent_trades = int(os.getenv("MAX_CONCURRENT_TRADES", str(self.max_concurrent_trades)))
        self.max_daily_loss_usd = float(os.getenv("MAX_DAILY_LOSS_USD", str(self.max_daily_loss_usd)))

        if current_open_count is not None and current_open_count >= self.max_concurrent_trades:
            return {
                "status": "BLOCK",
                "reason": f"BLOCKED: MAX_CONCURRENT_TRADES_REACHED ({current_open_count}/{self.max_concurrent_trades} active)",
            }

        if today_realized_loss is not None and today_realized_loss >= self.max_daily_loss_usd:
            return {
                "status": "BLOCK",
                "reason": f"STATUS: DAILY_LOSS_LIMIT_REACHED (${today_realized_loss:,.2f} >= max ${self.max_daily_loss_usd:,.2f})",
            }

        entry = float(entry)
        stop_loss = float(stop_loss)
        target = float(target)

        risk_per_unit = abs(entry - stop_loss)
        reward_per_unit = abs(target - entry)

        if risk_per_unit <= 0:
            return {"status": "BLOCK", "reason": "Invalid Stop Loss (equal to Entry)"}

        # Size = Risk Amount / Risk Per Share or Coin (with optional institutional weekend/volatility risk multiplier)
        effective_loss_usd = round(self.max_loss_usd * max(0.1, min(1.0, float(risk_multiplier))), 2)
        if symbol and available_margin is not None:
            quantity = calculate_delta_quantity(
                symbol=symbol,
                entry=entry,
                sl=stop_loss,
                risk=effective_loss_usd,
                leverage=leverage,
                available_margin=available_margin,
            )
            if quantity <= 0:
                return {"status": "BLOCK", "reason": "Insufficient Delta margin for minimum lot size"}
        else:
            quantity = effective_loss_usd / risk_per_unit
        total_trade_capital = quantity * entry

        # Capital Purchasing Power Cap:
        # Prevents micro-stop loss setups from generating huge notionals that exchange margin rejects.
        # Max notional per trade = account_balance * max_leverage_multiplier (default: 5.0x account balance)
        max_notional_cap = self.account_balance * float(os.getenv("MAX_POSITION_LEVERAGE_NOTIONAL", "5.0"))
        if max_notional_cap > 0 and total_trade_capital > max_notional_cap:
            quantity = max_notional_cap / entry
            total_trade_capital = max_notional_cap
            effective_loss_usd = round(quantity * risk_per_unit, 2)

        risk_reward_ratio = round(reward_per_unit / risk_per_unit, 2)

        # Risk validation rules
        if risk_reward_ratio < 1.4:
            return {
                "status": "BLOCK",
                "reason": f"Risk-Reward ({risk_reward_ratio}R) is below minimum 1.4R",
                "risk_reward_ratio": f"1:{risk_reward_ratio}",
            }

        if self.trades_today >= self.max_daily_trades:
            return {
                "status": "BLOCK",
                "reason": f"Max daily trade limit reached ({self.max_daily_trades} trades)",
                "risk_reward_ratio": f"1:{risk_reward_ratio}",
            }

        # Format coin quantity appropriately based on price scale
        if entry > 10000:       # e.g. BTC
            qty_rounded = round(quantity, 4)
        elif entry > 100:       # e.g. ETH, SOL
            qty_rounded = round(quantity, 3)
        elif entry > 1:         # e.g. XRP
            qty_rounded = round(quantity, 2)
        else:                   # e.g. DOGE
            qty_rounded = round(quantity, 1)

        if qty_rounded == 0:
            qty_rounded = round(quantity, 6)

        return {
            "status": "PASS",
            "quantity": qty_rounded,
            "quantity_str": f"{qty_rounded:g}",
            "capital_required_usd": round(total_trade_capital, 2),
            "max_loss_usd": effective_loss_usd,
            "risk_multiplier": float(risk_multiplier),
            "risk_per_unit": round(risk_per_unit, 4),
            "reward_per_unit": round(reward_per_unit, 4),
            "risk_reward_ratio": f"1:{risk_reward_ratio}",
            "rr_num": risk_reward_ratio,
            "bracket": {
                "entry": entry,
                "stop_loss": stop_loss,
                "take_profit": target,
            },
        }

    def record_trade(self) -> None:
        self.trades_today += 1

    def reset_daily_trades(self) -> None:
        self.trades_today = 0
