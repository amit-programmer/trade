#!/usr/bin/env python3
"""
trader_bot.py - 24/7 Liquidity Sweep + Order Block (MSS) scanner for Binance spot pairs.

What it does
------------
1. Pulls closed OHLCV candles from Binance's PUBLIC REST API (no API key needed).
2. Looks for the setup:  Liquidity Sweep  ->  Displacement / MSS  ->  Order Block retest.
3. Sends an instant Telegram alert when a (new) setup is live.
4. Logs to Google Sheets (via a service account):
      - "Alerts"        : one row per triggered setup (immediately)
      - "Daily Summary" : one row per day (written at day rollover)
      - "Scan Log"      : one row per scan cycle (optional, LOG_EVERY_CYCLE=true)
5. Runs forever. Every network/API call is wrapped so the loop never dies.

Configuration is read from environment variables (or a .env file next to this
script if python-dotenv is installed). See .env.example.

DISCLAIMER: This is a signal/alert tool, not financial advice. Nothing here
guarantees profit. Paper-trade / backtest before risking money.
"""
from __future__ import annotations

import argparse
import collections
import io
import json
import logging
import os
import re
import signal
import sys
import threading
import time
import urllib.request

# Windows console UTF-8 resilience
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass
from dataclasses import dataclass
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Dict, List, Optional

import numpy as np
import pandas as pd
import requests

# --- optional dependencies ---------------------------------------------------
try:  # .env support (optional)
    from dotenv import load_dotenv

    load_dotenv(Path(__file__).resolve().parent / ".env")
except ImportError:
    pass

try:
    import gspread
except ImportError:  # Sheets logging will simply be disabled
    gspread = None

try:
    from zoneinfo import ZoneInfo
except ImportError:  # very old Python
    ZoneInfo = None

try:
    import matplotlib
    matplotlib.use("Agg")  # Non-interactive backend safe for daemon / background threads
    import matplotlib.pyplot as plt
    import mplfinance as mpf
except ImportError:
    mpf = None
    plt = None

try:
    import cloudinary
    import cloudinary.uploader
    import cloudinary.api
except ImportError:
    cloudinary = None

# --- Day Trader Skill Quantitative Engines ---
from engine_timemachine import run_monte_carlo_simulation
from engine_risk_budget import RiskBudgetManager
from engine_exit_manager import generate_exit_plan, check_trade_stage
from engine_entry_watcher import check_micro_entry
from engine_macro_filter import get_crypto_sentiment, check_macro_event_block
from engine_trend import get_universal_trend, get_universal_trend_from_stream
from engine_gold_strategy import validate_gold_trade_preconditions
from engine_live_health import should_block_live, get_live_block_reason
from engine_strategy_registry import get_active_strategy, is_symbol_tf_allowed_by_registry
from engine_whale_tracker import get_whale_derivatives_data
from engine_paper_broker import PAPER_BROKER, PaperBroker, record_trade_audit
from engine_delta_broker import DELTA_BROKER, DeltaTestnetBroker
from engine_adaptive_tuner import (
    load_adaptive_config,
    save_adaptive_config,
    apply_adaptive_config_to_strategy,
    run_adaptive_self_tuning,
)
from engine_institutional_guards import (
    check_market_spread,
    check_correlation_risk,
    check_anti_tilt_lockout,
    get_weekend_risk_multiplier,
    calculate_fee_adjusted_breakeven,
    check_stale_trade_ttl,
    check_funding_rate_gate,
    check_flash_crash_circuit_breaker,
)


# =============================================================================
# CONFIGURATION
# =============================================================================
BASE_DIR = Path(__file__).resolve().parent
RISK_MGR = RiskBudgetManager.from_env()



def env_str(name: str, default: str = "") -> str:
    return os.getenv(name, default).strip()


def env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, default))
    except ValueError:
        return default


def env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, default))
    except ValueError:
        return default


def env_bool(name: str, default: bool) -> bool:
    val = os.getenv(name)
    if val is None:
        return default
    return val.strip().lower() in ("1", "true", "yes", "y", "on")


SYMBOLS: List[str] = [
    s.strip().upper()
    for s in env_str("SYMBOLS", "ETHUSDT,SOLUSDT,XRPUSDT,BTCUSDT,DOGEUSDT,PAXGUSDT,XAUTUSDT").split(",")
    if s.strip()
]
VALID_INTERVALS = {
    "1s", "1m", "3m", "5m", "15m", "30m",
    "1h", "2h", "4h", "6h", "8h", "12h",
    "1d", "3d", "1w", "1M"
}
_raw_env_tf = env_str("TIMEFRAMES") or env_str("TIMEFRAME", "15m, 5m, 1h, 4h, 1m")
_clean_env_tf = _raw_env_tf.split("#")[0].strip()
_raw_tfs = [t.strip().lower() for t in _clean_env_tf.split(",") if t.strip()]
TIMEFRAMES: List[str] = [t for t in _raw_tfs if t in VALID_INTERVALS] or ["15m", "5m", "1h", "4h", "1m"]
TIMEFRAME = ", ".join(TIMEFRAMES)            # display string of active timeframes
SCAN_INTERVAL = env_int("SCAN_INTERVAL_SECONDS", 60)  # seconds between scans
KLINE_LIMIT = env_int("KLINE_LIMIT", 300)
REQUEST_TIMEOUT = env_int("REQUEST_TIMEOUT", 15)

# --- Telegram Bot ---
TELEGRAM_TOKEN = env_str("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = env_str("TELEGRAM_CHAT_ID")
SEND_STARTUP_MESSAGE = env_bool("SEND_STARTUP_MESSAGE", True)

# --- Cloudinary (Chart Image Hosting) ---
CLOUDINARY_CLOUD_NAME = env_str("CLOUDINARY_CLOUD_NAME")
CLOUDINARY_API_KEY = env_str("CLOUDINARY_API_KEY")
CLOUDINARY_API_SECRET = env_str("CLOUDINARY_API_SECRET")


def cloudinary_configured() -> bool:
    return bool(cloudinary and CLOUDINARY_CLOUD_NAME and CLOUDINARY_API_KEY and CLOUDINARY_API_SECRET)


if cloudinary_configured():
    try:
        cloudinary.config(
            cloud_name=CLOUDINARY_CLOUD_NAME,
            api_key=CLOUDINARY_API_KEY,
            api_secret=CLOUDINARY_API_SECRET,
            secure=True,
        )
    except Exception as _c_exc:
        logging.getLogger("trader_bot").warning("Cloudinary initialization failed: %s", _c_exc)

# --- Groq AI (qwen/qwen3.8-27b) ---
GROQ_API_KEY = env_str("GROQ_API_KEY")
GROQ_MODEL = env_str("GROQ_MODEL", "qwen/qwen3.8-27b")

# --- Google Sheets (Cloud JSON string or local credentials.json fallback) ---
GOOGLE_CREDENTIALS_JSON = env_str("GOOGLE_CREDENTIALS_JSON")
GOOGLE_CREDENTIALS_FILE = env_str("GOOGLE_CREDENTIALS_FILE", str(BASE_DIR / "credentials.json"))
GOOGLE_SHEET_ID = env_str("GOOGLE_SHEET_ID")       # preferred (from the sheet URL)
GOOGLE_SHEET_NAME = env_str("GOOGLE_SHEET_NAME")   # alternative: open by title
LOG_EVERY_CYCLE = env_bool("LOG_EVERY_CYCLE", True) # true = append a row every scan cycle
SHEET_QUEUE_MAX = 2000

STATE_FILE = Path(env_str("STATE_FILE", str(BASE_DIR / "bot_state.json")))
EXECUTION_MODE_FILE = Path(env_str("EXECUTION_MODE_FILE", str(BASE_DIR / "execution_mode.json")))
LOG_FILE = Path(env_str("LOG_FILE", str(BASE_DIR / "trader_bot.log")))
HEARTBEAT_FILE = Path(env_str("HEARTBEAT_FILE", str(BASE_DIR / "heartbeat.json")))
CRASH_DUMP_FILE = Path(env_str("CRASH_DUMP_FILE", str(BASE_DIR / "crash_dump.json")))
BOT_PID_FILE = Path(env_str("BOT_PID_FILE", str(BASE_DIR / ".trader_bot.pid")))


def acquire_bot_pid_lock(force_kill_stale: bool = True) -> bool:
    """
    Guarantees strict single-instance execution for trader_bot.
    If another local trader_bot is detected, terminates it to prevent Telegram 409 Conflict.
    """
    my_pid = os.getpid()
    if BOT_PID_FILE.exists():
        try:
            content = BOT_PID_FILE.read_text(encoding="utf-8").strip()
            if content.isdigit():
                old_pid = int(content)
                if old_pid != my_pid and _is_pid_running(old_pid):
                    if force_kill_stale:
                        logging.getLogger("trader_bot").warning(
                            "⚠️ Found stale trader_bot process (PID %d). Terminating to prevent Telegram 409 Conflict...",
                            old_pid,
                        )
                        _kill_pid(old_pid)
                        time.sleep(1.0)
                    else:
                        logging.getLogger("trader_bot").warning(
                            "Another trader_bot process (PID %d) is already running.", old_pid
                        )
                        return False
        except Exception:
            pass

    try:
        BOT_PID_FILE.write_text(str(my_pid), encoding="utf-8")
        import atexit
        def _cleanup():
            try:
                if BOT_PID_FILE.exists() and BOT_PID_FILE.read_text(encoding="utf-8").strip() == str(my_pid):
                    BOT_PID_FILE.unlink(missing_ok=True)
            except Exception:
                pass
        atexit.register(_cleanup)
        return True
    except Exception as exc:
        logging.getLogger("trader_bot").warning("Could not write PID lock: %s", exc)
        return True


def _is_pid_running(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except (OSError, PermissionError):
        return sys.platform == "win32" and isinstance(sys.exc_info()[1], PermissionError)
    except Exception:
        return False


def _kill_pid(pid: int) -> None:
    try:
        if sys.platform == "win32":
            import subprocess
            subprocess.run(["taskkill", "/F", "/PID", str(pid)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5)
        else:
            os.kill(pid, signal.SIGTERM)
            time.sleep(0.5)
            if _is_pid_running(pid):
                os.kill(pid, signal.SIGKILL)
    except Exception:
        pass

# Day boundaries / timestamps use this timezone (IANA name), default UTC.
TZ_NAME = env_str("TIMEZONE", "UTC")
try:
    LOCAL_TZ = ZoneInfo(TZ_NAME) if ZoneInfo else timezone.utc
except Exception:
    LOCAL_TZ = timezone.utc

# Binance endpoints. data-api.binance.vision is Binance's public market-data-only
# mirror and is used as a fallback (helps when api.binance.com returns HTTP 451).
_custom_base = env_str("BINANCE_BASE_URL")
BINANCE_BASES = ([_custom_base] if _custom_base else []) + [
    "https://api.binance.com",
    "https://data-api.binance.vision",
    "https://api1.binance.com",
    "https://api2.binance.com",
    "https://api3.binance.com",
]


@dataclass
class StrategyConfig:
    swing_k: int = 3               # candles each side that define a swing high/low (fractal)
    lookback: int = 50             # N candles back to look for liquidity pools (swings)
    reclaim_candles: int = 2       # sweep candle (or next) must close back inside the level
    min_sweep_atr: float = 0.10    # min wick depth beyond the level, in ATRs (filters noise)
    disp_window: int = 6           # displacement must appear within N candles of the sweep
    disp_atr_mult: float = 1.2     # displacement body >= mult * ATR(14)
    require_mss: bool = True       # displacement must close beyond last opposing swing (MSS)
    ob_back: int = 3               # OB may sit up to N candles before the sweep candle
    ob_use_body: bool = False      # False: OB = full candle range, True: candle body only
    max_setup_age: int = 12        # displacement must be within the last N closed candles
    tap_tolerance_atr: float = 1.0 # if only the last candle tapped the OB, price must still be near
    stop_buffer_atr: float = 0.25  # reference stop = sweep extreme -/+ buffer * ATR
    rr: float = 2.0                # reference take-profit in R multiples
    require_fvg: bool = True       # requires Fair Value Gap (FVG) overlap with OB
    min_rr: float = 2.0            # minimum reward-to-risk ratio (filters sub-2.0R setups)


CFG = StrategyConfig(
    swing_k=env_int("SWING_K", 3),
    lookback=env_int("SWING_LOOKBACK", 50),
    reclaim_candles=env_int("RECLAIM_CANDLES", 2),
    min_sweep_atr=env_float("MIN_SWEEP_ATR", 0.10),
    disp_window=env_int("DISP_WINDOW", 6),
    disp_atr_mult=env_float("DISP_ATR_MULT", 1.2),
    require_mss=env_bool("REQUIRE_MSS", True),
    ob_back=env_int("OB_BACK", 3),
    ob_use_body=env_bool("OB_USE_BODY", False),
    max_setup_age=env_int("MAX_SETUP_AGE", 12),
    tap_tolerance_atr=env_float("TAP_TOLERANCE_ATR", 1.0),
    stop_buffer_atr=env_float("STOP_BUFFER_ATR", 0.25),
    rr=env_float("RR", 2.0),
    require_fvg=env_bool("REQUIRE_FVG_CONFLUENCE", True),
    min_rr=env_float("MIN_RR", 2.0),
)

# Apply dynamic / learned parameters from adaptive_config.json if present
apply_adaptive_config_to_strategy(CFG)

# =============================================================================
# LOGGING / SHUTDOWN / EXCEPTION HOOKS
# =============================================================================
log = logging.getLogger("trader_bot")
STOP = threading.Event()
SCANNING_ACTIVE = threading.Event()
SCANNING_ACTIVE.set()


def record_critical_crash(exc_type, exc_value, exc_traceback, thread_name: str = "MainThread") -> None:
    """
    Unhandled Thread Exception Shield & Crash Alert:
    Captures unhandled exceptions across main and background threads, dumps detailed stack trace
    to crash_dump.json, and dispatches an emergency Telegram alert before exiting.
    """
    import traceback
    ts_iso = datetime.now(timezone.utc).isoformat()
    tb_str = "".join(traceback.format_exception(exc_type, exc_value, exc_traceback))

    crash_data = {
        "timestamp": ts_iso,
        "thread_name": thread_name,
        "exception_type": getattr(exc_type, "__name__", str(exc_type)),
        "exception_message": scrub(str(exc_value)),
        "traceback": scrub(tb_str),
    }

    try:
        temp_file = CRASH_DUMP_FILE.with_suffix(".tmp")
        with open(temp_file, "w", encoding="utf-8") as f:
            json.dump(crash_data, f, indent=2)
            f.flush()
            try:
                os.fsync(f.fileno())
            except Exception:
                pass
        os.replace(temp_file, CRASH_DUMP_FILE)
    except Exception as d_exc:
        sys.stderr.write(f"Could not write crash_dump.json: {d_exc}\n")

    log.critical("UNHANDLED CRITICAL CRASH in [%s]: %s\n%s", thread_name, scrub(str(exc_value)), scrub(tb_str))

    try:
        if telegram_configured():
            alert_text = (
                f"🚨 *CRITICAL BOT CRASH ALERT*\n\n"
                f"• *Thread:* `{thread_name}`\n"
                f"• *Type:* `{crash_data['exception_type']}`\n"
                f"• *Error:* `{crash_data['exception_message']}`\n"
                f"• *Time:* `{ts_iso}`\n\n"
                f"Traceback dumped to `crash_dump.json`. Bot will exit for supervisor restart."
            )
            send_telegram(alert_text, parse_mode="Markdown")
    except Exception:
        pass


def setup_exception_hooks() -> None:
    """Binds unhandled exception handlers to sys.excepthook and threading.excepthook."""
    def _sys_excepthook(exc_type, exc_value, exc_traceback):
        if issubclass(exc_type, KeyboardInterrupt):
            sys.__excepthook__(exc_type, exc_value, exc_traceback)
            return
        record_critical_crash(exc_type, exc_value, exc_traceback, thread_name="MainThread")

    def _threading_excepthook(args):
        if issubclass(args.exc_type, KeyboardInterrupt):
            return
        thread_name = getattr(args.thread, "name", "BackgroundThread")
        record_critical_crash(args.exc_type, args.exc_value, args.exc_traceback, thread_name=thread_name)

    sys.excepthook = _sys_excepthook
    if hasattr(threading, "excepthook"):
        threading.excepthook = _threading_excepthook


def setup_logging() -> None:
    setup_exception_hooks()
    if sys.platform == "win32":
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass
    log.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s")
    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(fmt)
    log.addHandler(console)
    try:
        # Rotating File Handler: Max 10MB per file with 3 backup rotations to preserve disk space
        fileh = RotatingFileHandler(LOG_FILE, maxBytes=10_000_000, backupCount=3, encoding="utf-8")
        fileh.setFormatter(fmt)
        log.addHandler(fileh)
    except OSError as exc:  # read-only FS etc. - console logging still works
        log.warning("Could not open log file %s: %s", LOG_FILE, exc)


def update_daemon_heartbeat(status: str = "ACTIVE") -> None:
    """
    Atomically updates heartbeat.json with ISO UTC timestamp, active open trade count,
    and today's net realized loss for systemd watchdog or external health monitoring.
    """
    try:
        open_count = len(PAPER_BROKER.get_open_positions())
        daily_loss = PAPER_BROKER.get_today_realized_loss_usd()
        payload = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "status": status,
            "open_trades": open_count,
            "daily_loss": daily_loss,
        }
        temp_file = HEARTBEAT_FILE.with_suffix(".tmp")
        with open(temp_file, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)
            f.flush()
            try:
                os.fsync(f.fileno())
            except Exception:
                pass
        os.replace(temp_file, HEARTBEAT_FILE)
    except Exception as exc:
        log.warning("Could not update daemon heartbeat: %s", exc)


def run_health_check(max_age_seconds: int = 120) -> int:
    """
    Standalone Health Check CLI for Docker HEALTHCHECK & Systemd Watchdog:
    Inspects heartbeat.json.
    - If heartbeat timestamp <= 120s and status == 'ACTIVE': prints HEALTHY and returns 0.
    - If heartbeat is stale, missing, corrupt, or status != 'ACTIVE': prints UNHEALTHY and returns 1.
    """
    if not HEARTBEAT_FILE.exists():
        sys.stderr.write("UNHEALTHY: heartbeat.json not found (daemon may not be running)\n")
        return 1

    try:
        with open(HEARTBEAT_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)

        ts_str = data.get("timestamp")
        status = data.get("status")
        open_trades = data.get("open_trades", 0)
        daily_loss = data.get("daily_loss", 0.0)

        if not ts_str:
            sys.stderr.write("UNHEALTHY: heartbeat.json missing timestamp\n")
            return 1

        ts_str_clean = ts_str.replace("Z", "+00:00")
        beat_time = datetime.fromisoformat(ts_str_clean)
        now_utc = datetime.now(timezone.utc)
        age = (now_utc - beat_time).total_seconds()

        if status != "ACTIVE":
            sys.stderr.write(f"UNHEALTHY: Daemon status is '{status}' (expected 'ACTIVE')\n")
            return 1

        if age > max_age_seconds:
            sys.stderr.write(f"UNHEALTHY: Stale heartbeat (last beat was {age:.1f}s ago > {max_age_seconds}s limit)\n")
            return 1

        print(f"HEALTHY: Daemon ACTIVE (last beat: {age:.1f}s ago | open: {open_trades} | daily loss: ${daily_loss:,.2f})")
        return 0
    except Exception as exc:
        sys.stderr.write(f"UNHEALTHY: Failed to parse heartbeat.json: {exc}\n")
        return 1


def validate_system_prerequisites() -> bool:
    """
    Pre-Flight Configuration & System Prerequisite Validator:
    Verifies write permissions on critical disk files and numeric sanity of .env variables before bot startup.
    Returns True if healthy; otherwise prints descriptive errors and returns False.
    """
    errors: List[str] = []

    # 1. Verify Disk Write Permissions
    critical_paths = [
        BASE_DIR / "bot_state.json",
        BASE_DIR / "paper_positions.json",
        HEARTBEAT_FILE,
        LOG_FILE,
    ]
    for p in critical_paths:
        target_dir = p.parent
        if not os.access(target_dir, os.W_OK):
            errors.append(f"Write permission denied for directory: {target_dir}")
        else:
            test_tmp = target_dir / f".write_test_{int(time.time()*1000)}.tmp"
            try:
                with open(test_tmp, "w", encoding="utf-8") as f:
                    f.write("test")
                test_tmp.unlink(missing_ok=True)
            except Exception as w_exc:
                errors.append(f"Cannot write file in {target_dir}: {w_exc}")

    # 2. Check Numeric Environment Variables
    env_checks = [
        ("MAX_CONCURRENT_TRADES", os.getenv("MAX_CONCURRENT_TRADES", "3"), int, lambda v: v > 0, "must be a positive integer > 0"),
        ("MAX_DAILY_LOSS_USD", os.getenv("MAX_DAILY_LOSS_USD", "50.0"), float, lambda v: v > 0, "must be a positive number > 0"),
        ("SCAN_INTERVAL_SECONDS", os.getenv("SCAN_INTERVAL_SECONDS", "60"), int, lambda v: v >= 5, "must be an integer >= 5 seconds"),
        ("ACCOUNT_BALANCE", os.getenv("ACCOUNT_BALANCE", "1000.0"), float, lambda v: v > 0, "must be a positive number > 0"),
        ("MAX_LOSS_PER_TRADE_USD", os.getenv("MAX_LOSS_PER_TRADE_USD", "20.0"), float, lambda v: v > 0, "must be a positive number > 0"),
        ("MAX_DAILY_TRADES", os.getenv("MAX_DAILY_TRADES", "5"), int, lambda v: v > 0, "must be a positive integer > 0"),
    ]
    for name, raw_val, val_type, validator, rule in env_checks:
        try:
            parsed = val_type(raw_val)
            if not validator(parsed):
                errors.append(f"Invalid value for {name}='{raw_val}': {rule}")
        except (ValueError, TypeError):
            errors.append(f"Failed to parse {name}='{raw_val}': must be valid {val_type.__name__}")

    # 3. Check Symbols and Timeframes
    if not SYMBOLS:
        errors.append("SYMBOLS list is empty. Provide at least one valid trading pair (e.g. BTCUSDT)")
    if not TIMEFRAMES:
        errors.append("TIMEFRAMES list is empty. Provide valid intervals (e.g. 15m, 5m, 1h)")

    # 4. Check Delta Testnet Broker Credentials if enabled
    if os.getenv("DELTA_TESTNET_ENABLED", "false").lower() in ("true", "1", "yes"):
        d_key = os.getenv("DELTA_API_KEY", "").strip()
        d_sec = os.getenv("DELTA_API_SECRET", "").strip()
        d_url = os.getenv("DELTA_BASE_URL", "").strip()
        if not d_key or not d_sec:
            log.warning("⚠️ DELTA_TESTNET_ENABLED=true but DELTA_API_KEY or DELTA_API_SECRET is missing. Live orders will be disabled; paper trading remains active.")
        elif "testnet" not in d_url and "api.delta.exchange" in d_url and "india" not in d_url:
            log.warning("⚠️ DELTA_TESTNET_ENABLED=true but DELTA_BASE_URL is pointing to production (%s). Verify URL in .env!", d_url)

    # 5. Check Telegram Chat ID formatting warning
    if TELEGRAM_CHAT_ID and not (TELEGRAM_CHAT_ID.lstrip("-").isdigit() or TELEGRAM_CHAT_ID.startswith("@")):
        log.warning("⚠️ TELEGRAM_CHAT_ID '%s' appears malformed (expected numeric ID like 6459170074 or -100... or @channel).", TELEGRAM_CHAT_ID)

    if errors:
        sys.stderr.write("=" * 68 + "\n")
        sys.stderr.write("PRE-FLIGHT CONFIGURATION VALIDATION FAILED:\n")
        for err in errors:
            sys.stderr.write(f"  ❌ {err}\n")
        sys.stderr.write("=" * 68 + "\n")
        log.error("Pre-flight system validation failed with %d errors.", len(errors))
        return False

    log.info("Pre-flight validation passed: Disk write permissions and numeric environment verified.")
    return True


def _handle_signal(signum, _frame) -> None:
    log.info("Signal %s received - shutting down gracefully...", signum)
    STOP.set()
    try:
        update_daemon_heartbeat(status="SHUTDOWN")
    except Exception:
        pass
    try:
        PAPER_BROKER.shutdown()
    except Exception:
        pass


def scrub(text: Any) -> str:
    """Remove secrets (Telegram token, Groq key, Google credentials, Cloudinary keys) from any text before logging it."""
    s = str(text)
    if TELEGRAM_TOKEN:
        s = s.replace(TELEGRAM_TOKEN, "<TELEGRAM_TOKEN>")
    if GROQ_API_KEY:
        s = s.replace(GROQ_API_KEY, "<GROQ_API_KEY>")
    if CLOUDINARY_API_KEY:
        s = s.replace(CLOUDINARY_API_KEY, "<CLOUDINARY_API_KEY>")
    if CLOUDINARY_API_SECRET:
        s = s.replace(CLOUDINARY_API_SECRET, "<CLOUDINARY_API_SECRET>")
    return s


def fmt_price(p: float) -> str:
    if p >= 1000:
        return f"{p:,.2f}"
    if p >= 10:
        return f"{p:.3f}"
    if p >= 1:
        return f"{p:.4f}"
    return f"{p:.6f}"


def fmt_ts(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%S %Z")


# =============================================================================
# NETWORK CIRCUIT BREAKER (AUTO-RECOVERY & BACKOFF)
# =============================================================================
class NetworkCircuitBreaker:
    """
    Lightweight Network Outage Circuit Breaker & Auto-Recovery.
    Prevents thread freezes and rapid-fire retry storms during exchange maintenance,
    DNS drops, or connection drops.
    Applies incremental exponential backoff: 5s -> 15s -> 30s -> 60s (capped).
    Resets backoff timer to 0 immediately upon connection recovery.
    """
    def __init__(self, name: str = "Feed", max_backoff: float = 60.0):
        self.name = name
        self.consecutive_failures = 0
        self.max_backoff = float(max_backoff)
        self.last_failure_time = 0.0

    def record_failure(self, error: Any = None) -> float:
        self.consecutive_failures += 1
        self.last_failure_time = time.time()
        if self.consecutive_failures == 1:
            backoff = 5.0
        elif self.consecutive_failures == 2:
            backoff = 15.0
        elif self.consecutive_failures == 3:
            backoff = 30.0
        else:
            backoff = min(self.max_backoff, 60.0)
        log.warning(
            "[%s Circuit Breaker] Outage/failure #%d (%s). Backing off for %.1fs...",
            self.name, self.consecutive_failures, error, backoff
        )
        return backoff

    def record_success(self) -> None:
        if self.consecutive_failures > 0:
            log.info(
                "[%s Circuit Breaker] Connection restored after %d failures. Resuming normal cadence.",
                self.name, self.consecutive_failures
            )
            self.consecutive_failures = 0

    def get_sleep_duration(self, base_interval: float = 10.0) -> float:
        base = max(1.0, float(base_interval))
        if self.consecutive_failures == 0:
            return base
        elif self.consecutive_failures == 1:
            return max(base, 5.0)
        elif self.consecutive_failures == 2:
            return max(base, 15.0)
        elif self.consecutive_failures == 3:
            return max(base, 30.0)
        else:
            return max(base, self.max_backoff)


# =============================================================================
# BINANCE PUBLIC API CLIENT
# =============================================================================
class BinanceError(Exception):
    pass


class BinanceClient:
    """Tiny public-endpoint client with retries, rate-limit and base-URL failover."""

    def __init__(self) -> None:
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": "trader-bot/1.0"})
        self.idx = 0
        self.last_fetch_times: Dict[str, float] = {}

    def _get(self, path: str, params: Optional[dict] = None) -> Any:
        last_err: Optional[Exception] = None
        attempts = len(BINANCE_BASES) * 2
        for attempt in range(attempts):
            base = BINANCE_BASES[self.idx % len(BINANCE_BASES)]
            try:
                resp = self.session.get(base + path, params=params, timeout=REQUEST_TIMEOUT)
                if resp.status_code == 400:
                    err_msg = resp.text
                    try:
                        err_msg = resp.json().get("msg", resp.text)
                    except Exception:
                        pass
                    raise BinanceError(f"Bad Request (400) on {path}: {err_msg}")
                if resp.status_code in (429, 418):  # rate limited / temporarily banned
                    try:
                        wait = min(int(resp.headers.get("Retry-After", 30)), 120)
                    except ValueError:
                        wait = 30
                    log.warning("Binance rate limit (%s). Sleeping %ss", resp.status_code, wait)
                    last_err = BinanceError(f"rate limited ({resp.status_code})")
                    if STOP.wait(wait):
                        break
                    continue
                if resp.status_code in (403, 451):  # geo / WAF block -> try another host
                    log.warning("%s returned %s (blocked). Switching endpoint.", base, resp.status_code)
                    last_err = BinanceError(f"blocked ({resp.status_code}) on {base}")
                    self.idx += 1
                    continue
                resp.raise_for_status()
                return resp.json()
            except (requests.RequestException, ValueError) as exc:
                last_err = exc
                log.warning("Binance request failed on %s: %s", base, exc)
                self.idx += 1
                if STOP.wait(min(2 ** (attempt // 2), 10)):
                    break
        raise BinanceError(f"All Binance endpoints failed for {path}: {last_err}")

    def klines(self, symbol: str, interval: str, limit: int) -> pd.DataFrame:
        raw = self._get("/api/v3/klines", {"symbol": symbol, "interval": interval, "limit": limit})
        if not isinstance(raw, list) or not raw:
            raise BinanceError(f"Unexpected klines payload for {symbol}")
        df = pd.DataFrame(
            raw,
            columns=["open_time", "open", "high", "low", "close", "volume", "close_time",
                     "qav", "trades", "tbbav", "tbqav", "ignore"],
        )
        for col in ("open", "high", "low", "close", "volume"):
            df[col] = df[col].astype(float)
        now_ms = int(time.time() * 1000)
        df = df[df["close_time"].astype("int64") < now_ms].copy()  # keep CLOSED candles only
        df["open_time"] = pd.to_datetime(df["open_time"], unit="ms", utc=True)
        now_s = time.time()
        df.attrs["fetched_at"] = now_s
        df.attrs["timeframe"] = interval
        if not df.empty and "close_time" in df.columns:
            df.attrs["last_close_time_ms"] = int(df.iloc[-1]["close_time"])
        self.last_fetch_times[symbol] = now_s
        self.last_fetch_times[f"{symbol}_{interval}"] = now_s
        return df.reset_index(drop=True)

    def price(self, symbol: str) -> float:
        data = self._get("/api/v3/ticker/price", {"symbol": symbol})
        p = float(data["price"])
        self.last_fetch_times[symbol] = time.time()
        return p


def verify_market_data_freshness(
    symbol: str,
    df: Optional[pd.DataFrame] = None,
    client: Optional[Any] = None,
    max_age_seconds: float = 180.0,
    data_timestamp: Optional[float] = None,
) -> tuple[bool, str]:
    """
    Stale Data & Timestamp Sanity Guard:
    Verifies that the candle or ticker timestamp is not older than max_age_seconds (default 180s = 3 minutes).
    If public data feed lag is detected, skips execution with 'SKIPPED: STALE_MARKET_DATA' to prevent ghost trades.
    """
    now = time.time()

    # 1. Direct explicit data timestamp check (ticker or candle timestamp)
    if data_timestamp is not None:
        age = now - float(data_timestamp)
        if age > max_age_seconds:
            return False, f"SKIPPED: STALE_MARKET_DATA ({symbol} data age {age:.1f}s > {max_age_seconds:g}s limit)"

    # 2. DataFrame candle timestamp / fetch metadata check
    if df is not None and not df.empty:
        fetched_at = getattr(df, "attrs", {}).get("fetched_at")
        if fetched_at is not None:
            age = now - float(fetched_at)
            if age > max_age_seconds:
                log.warning("🚫 STALE_GUARD_TRIGGERED: %s candle fetch age %.1fs > %.0fs limit", symbol, age, max_age_seconds)
                return False, f"STALE_GUARD_TRIGGERED: SKIPPED: STALE_MARKET_DATA ({symbol} candle fetch age {age:.1f}s > {max_age_seconds:g}s limit)"

        # Check last closed candle timestamp for sub-5m intervals
        if "close_time" in df.columns:
            try:
                last_close_val = df.iloc[-1]["close_time"]
                last_close_ms = int(last_close_val)
                last_close_s = last_close_ms / 1000.0 if last_close_ms > 1e11 else float(last_close_ms)
                tf = getattr(df, "attrs", {}).get("timeframe", "")
                if tf in ("1s", "1m", "3m"):
                    candle_age = now - last_close_s
                    if candle_age > (max_age_seconds + 60.0):
                        log.warning("🚫 STALE_GUARD_TRIGGERED: %s candle close age %.1fs > %.0fs limit", symbol, candle_age, max_age_seconds)
                        return False, f"STALE_GUARD_TRIGGERED: SKIPPED: STALE_MARKET_DATA ({symbol} candle close age {candle_age:.1f}s > {max_age_seconds:g}s limit)"
            except Exception:
                pass

    # 3. Client fetch time check
    if client is not None and hasattr(client, "last_fetch_times"):
        last_ts = client.last_fetch_times.get(symbol)
        if last_ts is not None:
            age = now - float(last_ts)
            if age > max_age_seconds:
                log.warning("🚫 STALE_GUARD_TRIGGERED: %s ticker price age %.1fs > %.0fs limit", symbol, age, max_age_seconds)
                return False, f"STALE_GUARD_TRIGGERED: SKIPPED: STALE_MARKET_DATA ({symbol} ticker price age {age:.1f}s > {max_age_seconds:g}s limit)"

    return True, "OK"


# =============================================================================
# STRATEGY: LIQUIDITY SWEEP + DISPLACEMENT/MSS + ORDER BLOCK RETEST
# =============================================================================
@dataclass
class Setup:
    symbol: str
    timeframe: str
    direction: str            # "LONG" or "SHORT"
    sweep_time: pd.Timestamp
    disp_time: pd.Timestamp
    sweep_level: float        # the swing high/low (liquidity pool) that was swept
    sweep_extreme: float      # the wick extreme of the sweep
    ob_low: float
    ob_high: float
    entry: float              # reference only (OB midpoint)
    stop: float               # reference only
    target: float             # reference only
    retest: str               # "live" or "wick"
    price: float
    atr: float = 0.0          # 14-period ATR for dynamic risk calculations
    htf_bias: Optional[str] = None
    confluence: Optional[str] = None
    ai_insight: Optional[str] = None
    ai_data: Optional[Dict[str, Any]] = None  # Full structured JSON from Groq
    chart_url: Optional[str] = None           # Cloudinary uploaded chart URL
    sim_data: Optional[Dict[str, Any]] = None   # Monte Carlo simulation stats
    risk_data: Optional[Dict[str, Any]] = None  # Position sizing & budget calculations
    exit_plan: Optional[Dict[str, Any]] = None  # 3-tier dynamic exit plan
    macro_data: Optional[Dict[str, Any]] = None # Crypto Fear & Greed sentiment
    whale_data: Optional[Dict[str, Any]] = None # Derivatives OI & Top Trader Ratio
    micro_entry: Optional[Dict[str, Any]] = None # 1m micro-timeframe rejection check
    fvg_lo: Optional[float] = None              # Fair Value Gap lower bound
    fvg_hi: Optional[float] = None              # Fair Value Gap upper bound

    @property
    def key(self) -> str:
        return f"{self.symbol}|{self.timeframe}|{self.direction}|{int(self.sweep_time.timestamp())}"


def zones_overlap(zone_a: Tuple[float, float], zone_b: Tuple[float, float], tolerance: float = 0.0) -> bool:
    """Returns True if two price zones [low_a, high_a] and [low_b, high_b] overlap (with optional tolerance)."""
    lo_a, hi_a = min(zone_a), max(zone_a)
    lo_b, hi_b = min(zone_b), max(zone_b)
    return max(lo_a, lo_b) <= (min(hi_a, hi_b) + tolerance)


def _swing_idx(arr: np.ndarray, k: int, kind: str) -> List[int]:
    """Indices of fractal swing lows/highs (arr[i] is the min/max of arr[i-k : i+k+1])."""
    fn = np.min if kind == "low" else np.max
    return [i for i in range(k, len(arr) - k) if arr[i] == fn(arr[i - k: i + k + 1])]


def _detect_long(o, h, l, c, atr, price, cfg: StrategyConfig) -> Optional[dict]:
    """
    Bullish version:
      1. A swing LOW (sell-side liquidity) exists in the last `lookback` candles.
      2. A candle wicks BELOW it and price closes back ABOVE it (sweep + reclaim).
      3. A strong bullish displacement candle follows (and breaks the last lower-high = MSS).
      4. The last bearish candle before the displacement is the Order Block.
      5. Current price (or the last closed candle) retraces into the OB zone.
    The bearish setup is detected by running this on sign-flipped price arrays.
    """
    n, k = len(c), cfg.swing_k
    sw_lows = _swing_idx(l, k, "low")
    sw_highs = _swing_idx(h, k, "high")
    first_d = max(n - cfg.max_setup_age, k + 2)

    for d in range(n - 1, first_d - 1, -1):          # newest displacement first
        if c[d] <= o[d]:
            continue
        if (c[d] - o[d]) < cfg.disp_atr_mult * atr[d - 1]:
            continue

        for s in range(d, max(d - cfg.disp_window, k + 1) - 1, -1):   # candidate sweep candle
            # --- Step 1+2: swept liquidity pool ---------------------------------
            level = None
            for i in reversed(sw_lows):
                if i > s - k - 1:        # swing must be confirmed before the sweep candle
                    continue
                if i < s - cfg.lookback:
                    break
                lvl = l[i]
                if l[s] >= lvl:          # no wick beyond this level
                    continue
                if l[i + 1: s].min() < lvl:   # level already taken out earlier
                    continue
                level = lvl
                break
            if level is None:
                continue

            r = None                     # reclaim candle: closes back above the level
            for x in range(s, min(s + cfg.reclaim_candles - 1, d) + 1):
                if c[x] > level:
                    r = x
                    break
            if r is None:
                continue

            extreme = l[s: d + 1].min()
            if (level - l[s: r + 1].min()) < cfg.min_sweep_atr * atr[s]:
                continue                 # sweep too shallow = noise

            # --- Step 3: market structure shift -----------------------------------
            mss = None
            for j in reversed(sw_highs):
                if j < s:
                    mss = h[j]
                    break
            if mss is None:
                mss = h[max(0, s - 5): s].max() if s > 0 else h[s]
            if cfg.require_mss and c[d] <= mss:
                continue

            # --- Step 3b: order block = last bearish candle before displacement ----
            ob = None
            for j in range(d - 1, max(s - cfg.ob_back, 0) - 1, -1):
                if c[j] < o[j]:
                    ob = j
                    break
            if ob is None:
                continue
            ob_lo, ob_hi = (c[ob], o[ob]) if cfg.ob_use_body else (l[ob], h[ob])

            # --- Step 3c: Fair Value Gap (FVG) Confluence --------------------------
            # Rule: 3-candle imbalance (Bullish FVG: Candle 1 High < Candle 3 Low)
            # Both OB and FVG must overlap or be contiguous for high-conviction SMC entry.
            fvg_lo, fvg_hi = 0.0, 0.0
            if getattr(cfg, "require_fvg", True):
                fvg_found = False
                tol = (cfg.tap_tolerance_atr * atr[d]) if d < len(atr) else 0.0
                for j in range(max(1, s), min(n - 1, d + 3)):
                    if h[j - 1] < l[j + 1]:
                        gap = (h[j - 1], l[j + 1])
                        if zones_overlap((ob_lo, ob_hi), gap, tolerance=tol):
                            fvg_found = True
                            fvg_lo, fvg_hi = gap
                            break
                if not fvg_found:
                    continue

            # --- invalidation ------------------------------------------------------
            if d + 1 < n and c[d + 1:].min() < ob_lo:   # a close below the OB kills it
                continue
            if price < ob_lo or price <= extreme:
                continue

            # --- Step 4: retrace into the OB --------------------------------------
            live_in = ob_lo <= price <= ob_hi
            tapped = (
                d < n - 1
                and l[n - 1] <= ob_hi and h[n - 1] >= ob_lo and c[n - 1] >= ob_lo
                and price <= ob_hi + cfg.tap_tolerance_atr * atr[n - 1]
            )
            if not (live_in or tapped):
                continue

            return dict(s=s, d=d, level=level, extreme=extreme, ob_lo=ob_lo, ob_hi=ob_hi,
                        fvg_lo=fvg_lo, fvg_hi=fvg_hi, retest="live" if live_in else "wick")
    return None


def compute_trend(df: pd.DataFrame) -> str:
    """Calculates trend using price vs EMA20 & EMA50 on closed candles."""
    try:
        c = df["close"].to_numpy(dtype=float)
        if len(c) < 30:
            return "NEUTRAL"
        s = pd.Series(c)
        ema20 = s.ewm(span=20, adjust=False).mean().iloc[-1]
        ema50 = s.ewm(span=50, adjust=False).mean().iloc[-1]
        last = c[-1]
        if last > ema50 and ema20 >= ema50:
            return "BULLISH"
        elif last < ema50 and ema20 <= ema50:
            return "BEARISH"
        elif last > ema50:
            return "MILD BULLISH"
        elif last < ema50:
            return "MILD BEARISH"
        return "NEUTRAL"
    except Exception:
        return "NEUTRAL"


def _df_to_trend_candles(df: Optional[pd.DataFrame]) -> List[Dict[str, Any]]:
    """Converts an OHLCV DataFrame into candle dicts expected by engine_trend."""
    if df is None or not isinstance(df, pd.DataFrame) or df.empty:
        return []
    candles: List[Dict[str, Any]] = []
    for idx, row in df.iterrows():
        t_val = row.get("open_time", row.get("time", row.get("close_time", idx)))
        if hasattr(t_val, "timestamp"):
            t_ms = int(t_val.timestamp() * 1000)
        else:
            t_ms = int(t_val) if isinstance(t_val, (int, float)) else 0
        candles.append({
            "time": t_ms,
            "open": float(row["open"]),
            "high": float(row["high"]),
            "low": float(row["low"]),
            "close": float(row["close"]),
            "volume": float(row.get("volume", 0.0)),
        })
    return candles


def get_htf_trend(
    symbol: str,
    timeframe: str = "4h",
    df: Optional[pd.DataFrame] = None,
    client: Optional[Any] = None,
) -> str:
    """
    Computes Universal Multi-Timeframe Trend Consensus via engine_trend:
      - Daily (50-EMA) and 4h (50-EMA) MUST agree strictly.
      - Both bullish -> BULLISH
      - Both bearish -> BEARISH
      - Disagree / insufficient data -> RANGE
    """
    try:
        if client is not None:
            df_daily = client.klines(symbol, "1d", 100)
            df_4h = df if (df is not None and isinstance(df, pd.DataFrame) and len(df) >= 50 and timeframe == "4h") else client.klines(symbol, "4h", 100)
            c_daily = _df_to_trend_candles(df_daily)
            c_4h = _df_to_trend_candles(df_4h)
            if c_daily and c_4h:
                return get_universal_trend(c_daily, c_4h)

        if df is not None and isinstance(df, pd.DataFrame) and len(df) >= 15:
            candles = _df_to_trend_candles(df)
            if candles:
                return get_universal_trend_from_stream(candles)

        return "RANGE"
    except Exception as exc:
        log.debug("get_htf_trend error for %s (%s): %s", symbol, timeframe, exc)
        return "RANGE"


def detect_setup(df: pd.DataFrame, symbol: str, price: float, cfg: StrategyConfig, tf: str = "15m") -> List[Setup]:
    if len(df) < cfg.lookback + 2 * cfg.swing_k + 20:
        raise BinanceError(f"{symbol} ({tf}): not enough candles ({len(df)})")

    o, h, l, c = (df[x].to_numpy(dtype=float) for x in ("open", "high", "low", "close"))
    prev_c = np.concatenate(([c[0]], c[:-1]))
    tr = np.maximum.reduce([h - l, np.abs(h - prev_c), np.abs(l - prev_c)])
    atr = pd.Series(tr).rolling(14).mean().bfill().to_numpy()

    times = df["open_time"]
    out: List[Setup] = []

    # LONG
    hit = _detect_long(o, h, l, c, atr, price, cfg)
    if hit:
        cur_atr = float(atr[hit["d"]]) if hit["d"] < len(atr) else float(atr[-1])
        entry = (hit["ob_lo"] + hit["ob_hi"]) / 2
        stop = hit["extreme"] - cfg.stop_buffer_atr * cur_atr
        risk_r = abs(entry - stop)
        target = entry + cfg.rr * risk_r
        # Kami 3: Check min RR >= 2.0
        if risk_r > 0 and (abs(target - entry) / risk_r) >= getattr(cfg, "min_rr", 2.0):
            out.append(Setup(symbol, tf, "LONG", times[hit["s"]], times[hit["d"]],
                             hit["level"], hit["extreme"], hit["ob_lo"], hit["ob_hi"],
                             entry, stop, target, hit["retest"], price, atr=cur_atr,
                             fvg_lo=hit.get("fvg_lo"), fvg_hi=hit.get("fvg_hi")))

    # SHORT = mirror image (flip signs; highs become lows and vice-versa)
    hit = _detect_long(-o, -l, -h, -c, atr, -price, cfg)
    if hit:
        cur_atr = float(atr[hit["d"]]) if hit["d"] < len(atr) else float(atr[-1])
        ob_lo, ob_hi = -hit["ob_hi"], -hit["ob_lo"]
        level, extreme = -hit["level"], -hit["extreme"]
        entry = (ob_lo + ob_hi) / 2
        stop = extreme + cfg.stop_buffer_atr * cur_atr
        risk_r = abs(stop - entry)
        target = entry - cfg.rr * risk_r
        # Kami 3: Check min RR >= 2.0
        if risk_r > 0 and (abs(entry - target) / risk_r) >= getattr(cfg, "min_rr", 2.0):
            f_lo = -hit.get("fvg_hi") if hit.get("fvg_hi") else 0.0
            f_hi = -hit.get("fvg_lo") if hit.get("fvg_lo") else 0.0
            out.append(Setup(symbol, tf, "SHORT", times[hit["s"]], times[hit["d"]],
                             level, extreme, ob_lo, ob_hi, entry, stop, target, hit["retest"], price, atr=cur_atr,
                             fvg_lo=f_lo, fvg_hi=f_hi))
    return out


# =============================================================================
# TELEGRAM
# =============================================================================
# Thread-safe global registries for Telegram message deduplication & self-echo suppression
PROCESSED_TELEGRAM_KEYS: collections.deque = collections.deque(maxlen=5000)
PROCESSED_KEYS_LOCK = threading.Lock()
SENT_BOT_TEXTS: collections.deque = collections.deque(maxlen=1000)


def telegram_configured() -> bool:
    return bool(TELEGRAM_TOKEN and TELEGRAM_CHAT_ID)


def send_telegram_msg(
    text: str,
    chat_id: Optional[str] = None,
    parse_mode: Optional[str] = None,
    reply_to_message_id: Optional[int] = None,
    reply_markup: Optional[Dict[str, Any]] = None,
) -> Optional[dict]:
    target_chat = chat_id or TELEGRAM_CHAT_ID
    if not (TELEGRAM_TOKEN and target_chat):
        log.warning("Telegram not configured (missing TELEGRAM_BOT_TOKEN or chat_id).")
        return None
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    payload: Dict[str, Any] = {"chat_id": target_chat, "text": text, "disable_web_page_preview": True}
    if parse_mode:
        payload["parse_mode"] = parse_mode
    if reply_to_message_id:
        payload["reply_to_message_id"] = reply_to_message_id
        payload["allow_sending_without_reply"] = True
    if reply_markup:
        payload["reply_markup"] = reply_markup

    for attempt in range(3):
        try:
            resp = requests.post(url, json=payload, timeout=REQUEST_TIMEOUT)
            if resp.status_code == 429:
                try:
                    wait = int(resp.json().get("parameters", {}).get("retry_after", 5))
                except Exception:
                    wait = 5
                STOP.wait(min(wait, 60))
                continue

            if resp.status_code == 400:
                err_text = resp.text.lower()
                clean_payload = dict(payload)
                retry_needed = False
                if "entity" in err_text or "entities" in err_text or "parse_mode" in err_text:
                    clean_payload.pop("parse_mode", None)
                    retry_needed = True
                if "reply" in err_text:
                    clean_payload.pop("reply_to_message_id", None)
                    clean_payload.pop("allow_sending_without_reply", None)
                    retry_needed = True
                if retry_needed:
                    log.warning("Telegram send 400 recovery: retrying with safe fallback (err: %s)", resp.text[:120])
                    resp = requests.post(url, json=clean_payload, timeout=REQUEST_TIMEOUT)

            resp.raise_for_status()
            res = resp.json()
            if res.get("ok"):
                result_data = res.get("result", {})
                mid = result_data.get("message_id")
                cid = str(result_data.get("chat", {}).get("id") or target_chat)
                if mid:
                    with PROCESSED_KEYS_LOCK:
                        PROCESSED_TELEGRAM_KEYS.append(f"{cid}_{mid}")
                        SENT_BOT_TEXTS.append((cid, text.lower().strip(), time.time()))
                preview = text[:70].replace("\n", " ")
                log.info("Telegram SENT to %s: '%s' (msg_id: %s)", cid, preview, mid)
                return result_data
            return None
        except requests.RequestException as exc:
            log.warning("Telegram send failed (attempt %d/3): %s", attempt + 1, scrub(exc))
            STOP.wait(2 ** attempt)
    return None


def send_telegram(
    text: str,
    chat_id: Optional[str] = None,
    parse_mode: Optional[str] = None,
    reply_to_message_id: Optional[int] = None,
    reply_markup: Optional[Dict[str, Any]] = None,
) -> bool:
    return bool(send_telegram_msg(text, chat_id=chat_id, parse_mode=parse_mode, reply_to_message_id=reply_to_message_id, reply_markup=reply_markup))


def telegram_edit_reply_markup(chat_id: str, message_id: int, reply_markup: Optional[Dict[str, Any]] = None) -> bool:
    """Updates the inline keyboard of an existing Telegram message (e.g. after button click)."""
    if not TELEGRAM_TOKEN:
        return False
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/editMessageReplyMarkup"
    payload = {"chat_id": chat_id, "message_id": message_id, "reply_markup": reply_markup or {"inline_keyboard": []}}
    try:
        r = requests.post(url, json=payload, timeout=REQUEST_TIMEOUT)
        return bool(r.status_code == 200 and r.json().get("ok"))
    except Exception as exc:
        log.warning("editMessageReplyMarkup error: %s", scrub(exc))
        return False


def send_telegram_chat_action(chat_id: Optional[str] = None, action: str = "typing") -> None:
    """Send typing or other chat action to Telegram."""
    target_chat = chat_id or TELEGRAM_CHAT_ID
    if not (TELEGRAM_TOKEN and target_chat):
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendChatAction"
    try:
        requests.post(url, json={"chat_id": target_chat, "action": action}, timeout=REQUEST_TIMEOUT)
    except Exception:
        pass


def send_telegram_chart_alert(
    caption: str,
    photo_url: Optional[str] = None,
    chat_id: Optional[str] = None,
    parse_mode: Optional[str] = "Markdown",
    reply_to_message_id: Optional[int] = None,
    reply_markup: Optional[Dict[str, Any]] = None,
) -> bool:
    """
    Sends a photo alert via Telegram sendPhoto using the Cloudinary image URL.
    Includes robust fallback:
      - If photo_url is missing or sendPhoto fails, falls back to text-only send_telegram().
      - Safely handles Telegram's 1024-character caption limit by sending main summary on photo
        and full breakdown in a follow-up message with the interactive buttons.
      - Supports reply_to_message_id to quote the requesting user's message in groups.
      - Supports interactive inline keyboards via reply_markup.
    """
    target_chat = chat_id or TELEGRAM_CHAT_ID
    if not (TELEGRAM_TOKEN and target_chat):
        log.warning("Telegram not configured (missing TELEGRAM_BOT_TOKEN or chat_id).")
        return False

    if not photo_url:
        return send_telegram(caption, chat_id=target_chat, parse_mode=parse_mode, reply_to_message_id=reply_to_message_id, reply_markup=reply_markup)

    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendPhoto"
    is_local_file = bool(photo_url and not photo_url.startswith(("http://", "https://")) and Path(photo_url).is_file())

    # Telegram sendPhoto caption maximum length is 1024 characters
    if len(caption) > 1020:
        cutoff = caption.rfind("\n", 0, 950)
        if cutoff == -1:
            cutoff = 950
        photo_caption = caption[:cutoff] + "\n\n_...Full AI institutional details & trade buttons below 👇_"
        followup_text = caption[cutoff:].strip()
        photo_buttons = None
        followup_buttons = reply_markup
    else:
        photo_caption = caption
        followup_text = None
        photo_buttons = reply_markup
        followup_buttons = None

    for attempt in range(3):
        try:
            if is_local_file:
                with open(photo_url, "rb") as f_img:
                    data_dict: Dict[str, Any] = {
                        "chat_id": target_chat,
                        "caption": photo_caption,
                    }
                    if parse_mode:
                        data_dict["parse_mode"] = parse_mode
                    if reply_to_message_id:
                        data_dict["reply_to_message_id"] = reply_to_message_id
                        data_dict["allow_sending_without_reply"] = True
                    if photo_buttons:
                        data_dict["reply_markup"] = json.dumps(photo_buttons)
                    resp = requests.post(
                        url,
                        data=data_dict,
                        files={"photo": (Path(photo_url).name, f_img, "image/png")},
                        timeout=REQUEST_TIMEOUT,
                    )
            else:
                payload: Dict[str, Any] = {
                    "chat_id": target_chat,
                    "photo": photo_url,
                    "caption": photo_caption,
                }
                if parse_mode:
                    payload["parse_mode"] = parse_mode
                if reply_to_message_id:
                    payload["reply_to_message_id"] = reply_to_message_id
                    payload["allow_sending_without_reply"] = True
                if photo_buttons:
                    payload["reply_markup"] = photo_buttons
                resp = requests.post(url, json=payload, timeout=REQUEST_TIMEOUT)

            if resp.status_code == 429:
                try:
                    wait = int(resp.json().get("parameters", {}).get("retry_after", 5))
                except Exception:
                    wait = 5
                STOP.wait(min(wait, 60))
                continue
            if resp.status_code == 200:
                try:
                    res_p = resp.json().get("result", {})
                    p_mid = res_p.get("message_id")
                    if p_mid:
                        with PROCESSED_KEYS_LOCK:
                            PROCESSED_TELEGRAM_KEYS.append(f"{target_chat}_{p_mid}")
                except Exception:
                    pass
                if followup_text:
                    sent_f = send_telegram(followup_text, chat_id=target_chat, parse_mode=parse_mode, reply_to_message_id=reply_to_message_id, reply_markup=followup_buttons)
                    if not sent_f and parse_mode:
                        send_telegram(followup_text, chat_id=target_chat, reply_to_message_id=reply_to_message_id, reply_markup=followup_buttons)
                return True
            elif resp.status_code == 400 and parse_mode:
                log.info("sendPhoto 400 with parse_mode=%s; retrying photo with plain text caption...", parse_mode)
                if not is_local_file:
                    plain_payload = dict(payload)
                    plain_payload.pop("parse_mode", None)
                    try:
                        retry_resp = requests.post(url, json=plain_payload, timeout=REQUEST_TIMEOUT)
                        if retry_resp.status_code == 200:
                            if followup_text:
                                send_telegram(followup_text, chat_id=target_chat, reply_to_message_id=reply_to_message_id, reply_markup=followup_buttons)
                            return True
                    except Exception as exc:
                        log.warning("Retry sendPhoto without parse_mode failed: %s", scrub(exc))
            else:
                log.warning("Telegram sendPhoto returned HTTP %d: %s (attempt %d/3)", resp.status_code, scrub(resp.text), attempt + 1)
        except requests.RequestException as exc:
            log.warning("Telegram sendPhoto failed (attempt %d/3): %s", attempt + 1, scrub(exc))
            STOP.wait(2 ** attempt)

    # Fallback mechanism: send standard text alert so alerts are NEVER missed
    log.info("sendPhoto failed; falling back to standard text alert.")
    sent = send_telegram(caption, chat_id=target_chat, parse_mode=parse_mode, reply_to_message_id=reply_to_message_id, reply_markup=reply_markup)
    if not sent and parse_mode:
        sent = send_telegram(caption, chat_id=target_chat, reply_to_message_id=reply_to_message_id, reply_markup=reply_markup)
    return sent



# =============================================================================
# TELEGRAM GROUP MANAGEMENT, ANTI-SPAM & MODERATION
# =============================================================================
BOT_INFO_CACHE: Dict[str, Any] = {}


def get_bot_info() -> Dict[str, Any]:
    """Fetches and caches the bot's user info (ID, username, first_name)."""
    global BOT_INFO_CACHE
    if BOT_INFO_CACHE:
        return BOT_INFO_CACHE
    if not TELEGRAM_TOKEN:
        return {}
    try:
        r = requests.get(f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/getMe", timeout=10)
        if r.status_code == 200 and r.json().get("ok"):
            BOT_INFO_CACHE = r.json()["result"]
            return BOT_INFO_CACHE
    except Exception as exc:
        log.warning("getMe failed: %s", scrub(exc))
    return {}


def telegram_delete_message(chat_id: str, message_id: int) -> bool:
    """Deletes a message from a chat (requires manage messages / delete permission)."""
    if not (TELEGRAM_TOKEN and chat_id and message_id):
        return False
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/deleteMessage"
        resp = requests.post(url, json={"chat_id": chat_id, "message_id": message_id}, timeout=10)
        return bool(resp.status_code == 200 and resp.json().get("ok"))
    except Exception as exc:
        log.warning("deleteMessage error: %s", scrub(exc))
        return False


def telegram_ban_member(chat_id: str, user_id: int) -> bool:
    """Bans a user from the group (requires ban users permission)."""
    if not (TELEGRAM_TOKEN and chat_id and user_id):
        return False
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/banChatMember"
        resp = requests.post(url, json={"chat_id": chat_id, "user_id": user_id}, timeout=10)
        return bool(resp.status_code == 200 and resp.json().get("ok"))
    except Exception as exc:
        log.warning("banChatMember error: %s", scrub(exc))
        return False


def telegram_unban_member(chat_id: str, user_id: int) -> bool:
    """Unbans a user from the group."""
    if not (TELEGRAM_TOKEN and chat_id and user_id):
        return False
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/unbanChatMember"
        resp = requests.post(url, json={"chat_id": chat_id, "user_id": user_id, "only_if_banned": True}, timeout=10)
        return bool(resp.status_code == 200 and resp.json().get("ok"))
    except Exception as exc:
        log.warning("unbanChatMember error: %s", scrub(exc))
        return False


def telegram_mute_member(chat_id: str, user_id: int, duration_sec: int = 3600) -> bool:
    """Restricts a user from sending messages for duration_sec seconds."""
    if not (TELEGRAM_TOKEN and chat_id and user_id):
        return False
    try:
        until_date = int(time.time()) + max(60, duration_sec)
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/restrictChatMember"
        payload = {
            "chat_id": chat_id,
            "user_id": user_id,
            "permissions": {
                "can_send_messages": False,
                "can_send_media_messages": False,
                "can_send_other_messages": False,
                "can_add_web_page_previews": False,
            },
            "until_date": until_date,
        }
        resp = requests.post(url, json=payload, timeout=10)
        return bool(resp.status_code == 200 and resp.json().get("ok"))
    except Exception as exc:
        log.warning("restrictChatMember error: %s", scrub(exc))
        return False


def telegram_pin_message(chat_id: str, message_id: int, notify: bool = False) -> bool:
    """Pins a message in the chat."""
    if not (TELEGRAM_TOKEN and chat_id and message_id):
        return False
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/pinChatMessage"
        resp = requests.post(url, json={"chat_id": chat_id, "message_id": message_id, "disable_notification": not notify}, timeout=10)
        return bool(resp.status_code == 200 and resp.json().get("ok"))
    except Exception as exc:
        log.warning("pinChatMessage error: %s", scrub(exc))
        return False


def telegram_unpin_message(chat_id: str, message_id: Optional[int] = None) -> bool:
    """Unpins a message in the chat."""
    if not (TELEGRAM_TOKEN and chat_id):
        return False
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/unpinChatMessage"
        payload: Dict[str, Any] = {"chat_id": chat_id}
        if message_id:
            payload["message_id"] = message_id
        resp = requests.post(url, json=payload, timeout=10)
        return bool(resp.status_code == 200 and resp.json().get("ok"))
    except Exception as exc:
        log.warning("unpinChatMessage error: %s", scrub(exc))
        return False


def telegram_set_title(chat_id: str, title: str) -> bool:
    """Sets group/channel title (requires change channel info permission)."""
    if not (TELEGRAM_TOKEN and chat_id and title):
        return False
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/setChatTitle"
        resp = requests.post(url, json={"chat_id": chat_id, "title": title[:128]}, timeout=10)
        return bool(resp.status_code == 200 and resp.json().get("ok"))
    except Exception as exc:
        log.warning("setChatTitle error: %s", scrub(exc))
        return False


def telegram_set_description(chat_id: str, description: str) -> bool:
    """Sets group/channel description (requires change channel info permission)."""
    if not (TELEGRAM_TOKEN and chat_id):
        return False
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/setChatDescription"
        resp = requests.post(url, json={"chat_id": chat_id, "description": description[:255]}, timeout=10)
        return bool(resp.status_code == 200 and resp.json().get("ok"))
    except Exception as exc:
        log.warning("setChatDescription error: %s", scrub(exc))
        return False


def telegram_edit_message(chat_id: str, message_id: int, text: str, parse_mode: Optional[str] = "Markdown") -> bool:
    """Edits a previously posted message (requires edit message permission)."""
    if not (TELEGRAM_TOKEN and chat_id and message_id and text):
        return False
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/editMessageText"
        payload: Dict[str, Any] = {
            "chat_id": chat_id,
            "message_id": message_id,
            "text": text,
            "disable_web_page_preview": True,
        }
        if parse_mode:
            payload["parse_mode"] = parse_mode
        resp = requests.post(url, json=payload, timeout=10)
        return bool(resp.status_code == 200 and resp.json().get("ok"))
    except Exception as exc:
        log.warning("editMessage error: %s", scrub(exc))
        return False


def telegram_delete_messages(chat_id: str, message_ids: List[int]) -> bool:
    """Deletes multiple messages in bulk (requires delete message permission)."""
    if not (TELEGRAM_TOKEN and chat_id and message_ids):
        return False
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/deleteMessages"
        resp = requests.post(url, json={"chat_id": chat_id, "message_ids": message_ids}, timeout=10)
        return bool(resp.status_code == 200 and resp.json().get("ok"))
    except Exception as exc:
        log.warning("deleteMessages error: %s", scrub(exc))
        return False


def telegram_unmute_member(chat_id: str, user_id: int) -> bool:
    """Unmutes a restricted user in the group."""
    if not (TELEGRAM_TOKEN and chat_id and user_id):
        return False
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/restrictChatMember"
        payload = {
            "chat_id": chat_id,
            "user_id": user_id,
            "permissions": {
                "can_send_messages": True,
                "can_send_media_messages": True,
                "can_send_other_messages": True,
                "can_add_web_page_previews": True,
            },
        }
        resp = requests.post(url, json=payload, timeout=10)
        return bool(resp.status_code == 200 and resp.json().get("ok"))
    except Exception as exc:
        log.warning("unmute member error: %s", scrub(exc))
        return False


def telegram_send_dm(user_id: int, text: str, parse_mode: Optional[str] = "Markdown") -> bool:
    """Sends a direct private message to a specific user (requires direct messages capability)."""
    return send_telegram(text, chat_id=str(user_id), parse_mode=parse_mode)


def telegram_delete_chat_photo(chat_id: str) -> bool:
    """Deletes the group/channel avatar (requires change channel info permission)."""
    if not (TELEGRAM_TOKEN and chat_id):
        return False
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/deleteChatPhoto"
        resp = requests.post(url, json={"chat_id": chat_id}, timeout=10)
        return bool(resp.status_code == 200 and resp.json().get("ok"))
    except Exception as exc:
        log.warning("deleteChatPhoto error: %s", scrub(exc))
        return False


def telegram_kick_member(chat_id: str, user_id: int) -> bool:
    """Kicks a user from the group (bans and immediately unbans)."""
    if not (TELEGRAM_TOKEN and chat_id and user_id):
        return False
    ok_ban = telegram_ban_member(chat_id, user_id)
    if ok_ban:
        telegram_unban_member(chat_id, user_id)
        return True
    return False


def telegram_get_chat(chat_id: str) -> Optional[dict]:
    """Fetches chat information from Telegram API."""
    if not (TELEGRAM_TOKEN and chat_id):
        return None
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/getChat"
        resp = requests.get(url, params={"chat_id": chat_id}, timeout=10)
        if resp.status_code == 200 and resp.json().get("ok"):
            return resp.json().get("result")
    except Exception as exc:
        log.warning("getChat error: %s", scrub(exc))
    return None


def telegram_get_member_count(chat_id: str) -> Optional[int]:
    """Gets total member count of the chat."""
    if not (TELEGRAM_TOKEN and chat_id):
        return None
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/getChatMemberCount"
        resp = requests.get(url, params={"chat_id": chat_id}, timeout=10)
        if resp.status_code == 200 and resp.json().get("ok"):
            return resp.json().get("result")
    except Exception as exc:
        log.warning("getChatMemberCount error: %s", scrub(exc))
    return None


def parse_duration_sec(arg: str, default_sec: int = 3600) -> int:
    """Parses human-friendly durations like 30m, 2h, 1d into seconds."""
    arg = (arg or "").strip().lower()
    if not arg:
        return default_sec
    try:
        if arg.endswith("m"):
            return max(60, int(float(arg[:-1]) * 60))
        elif arg.endswith("h"):
            return max(60, int(float(arg[:-1]) * 3600))
        elif arg.endswith("d"):
            return max(60, int(float(arg[:-1]) * 86400))
        elif arg.isdigit():
            return max(60, int(arg))
    except Exception:
        pass
    return default_sec


def is_telegram_admin(chat_id: str, user_id: Optional[int]) -> bool:
    """Verifies whether a user is a group administrator or creator, or the configured bot owner."""
    if not user_id:
        return False
    if TELEGRAM_CHAT_ID and str(user_id) == str(TELEGRAM_CHAT_ID):
        return True
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/getChatMember"
        resp = requests.get(url, params={"chat_id": chat_id, "user_id": user_id}, timeout=10)
        if resp.status_code == 200 and resp.json().get("ok"):
            status = resp.json()["result"].get("status")
            return status in ("creator", "administrator")
    except Exception as exc:
        log.warning("is_telegram_admin check failed: %s", scrub(exc))
    return False


def is_spam_message(text: str) -> bool:
    """Detects unsolicited promotion, spam invite links, and scam phrases."""
    t_lower = text.lower()
    spam_patterns = [
        "t.me/+",
        "t.me/joinchat",
        "whatsapp.com",
        "wa.me/",
        "free crypto signals",
        "guaranteed profit",
        "100x pump",
        "inbox me for investment",
        "dm me to earn",
        "earn 1000$ daily",
        "investment plan",
        "doubled in 24 hours",
        "giveaway crypto",
        "whatsapp me",
    ]
    return any(p in t_lower for p in spam_patterns)


DAILY_LEVELS_CACHE: Dict[str, Tuple[float, float, float, float, float]] = {}  # sym -> (timestamp, pdo, pdh, pdl, pdc)


def get_daily_levels(client: Optional[BinanceClient], symbol: str) -> Tuple[Optional[float], Optional[float], Optional[float], Optional[float]]:
    """Fetches and caches Previous Day Candle OHLC (PDO, PDH, PDL, PDC) for 1 hour."""
    if not client or not symbol:
        return None, None, None, None
    now_ts = time.time()
    cached = DAILY_LEVELS_CACHE.get(symbol)
    if cached and (now_ts - cached[0] < 3600):
        return cached[1], cached[2], cached[3], cached[4]
    try:
        df_1d = client.klines(symbol, "1d", 3)
        if df_1d is not None and len(df_1d) >= 1:
            prev_day = df_1d.iloc[-1]
            pdo = float(prev_day["open"])
            pdh = float(prev_day["high"])
            pdl = float(prev_day["low"])
            pdc = float(prev_day["close"])
            DAILY_LEVELS_CACHE[symbol] = (now_ts, pdo, pdh, pdl, pdc)
            return pdo, pdh, pdl, pdc
    except Exception as exc:
        log.warning("Could not fetch daily levels (PDO/PDH/PDL/PDC) for %s: %s", symbol, exc)
    return None, None, None, None


def generate_and_upload_chart(
    df: pd.DataFrame,
    setup: Optional[Setup] = None,
    symbol: Optional[str] = None,
    timeframe: Optional[str] = None,
    support: Optional[float] = None,
    resistance: Optional[float] = None,
    pdo: Optional[float] = None,
    pdh: Optional[float] = None,
    pdl: Optional[float] = None,
    pdc: Optional[float] = None,
) -> Optional[str]:
    """
    Renders a high-precision, institutional dark-themed candlestick chart using mplfinance & matplotlib.
    Includes:
      - 65-candle framing with clear wicks and volume bars
      - Professional TradingView dark institutional theme (#089981 teal green / #f23645 crisp red)
      - Dynamic EMA 20 & EMA 50 ribbons
      - Full Previous 1-Day Candle OHLC levels:
          * PDH (Previous Day High - Orange)
          * PDL (Previous Day Low - Blue)
          * PDO (Previous Day Open - Purple)
          * PDC (Previous Day Close - Gold)
      - Shaded ICT Order Block rectangular zone (cyan translucent span with border markers)
      - Precision price callout tags on right axis (Sweep level, Entry, Dynamic SL, Dynamic TP)
      - Live Current Price dotted line and badge
      - Top HUD Header (Asset, Timeframe, Live Price, Strategy, Confluence, PD-OHLC summary)
      - Saves to high-res 180 DPI PNG buffer and uploads to Cloudinary inside 'crypto_trading_charts'.
    Returns secure_url or None.
    """
    if not mpf:
        log.warning("mplfinance not installed; skipping chart generation.")
        return None

    try:
        # Take the last 65 candles for clear structural context
        candles = df.tail(65).copy()
        if len(candles) < 10:
            log.warning("Not enough candles to generate chart (%d)", len(candles))
            return None

        # Build clean DataFrame for mplfinance
        chart_df = pd.DataFrame({
            "Open": candles["open"].astype(float),
            "High": candles["high"].astype(float),
            "Low": candles["low"].astype(float),
            "Close": candles["close"].astype(float),
            "Volume": candles["volume"].astype(float),
        })
        if "open_time" in candles.columns:
            chart_df.index = pd.to_datetime(candles["open_time"])
        else:
            chart_df.index = pd.to_datetime(candles.index)

        # Build custom institutional dark theme (TradingView dark palette)
        mc = mpf.make_marketcolors(
            up="#089981",         # Clean TradingView teal green
            down="#f23645",       # Crisp TradingView red
            edge="inherit",
            wick="inherit",
            volume={"up": "#089981", "down": "#f23645"},
            ohlc="inherit",
        )
        style = mpf.make_mpf_style(
            base_mpf_style="nightclouds",
            marketcolors=mc,
            facecolor="#131722",
            edgecolor="#1e222d",
            figcolor="#131722",
            gridcolor="#1e222d",
            gridstyle="--",
            y_on_right=True,
            rc={
                "font.size": 8.5,
                "text.color": "#d1d4dc",
                "axes.labelcolor": "#d1d4dc",
                "xtick.color": "#787b86",
                "ytick.color": "#787b86",
            },
        )

        # Target symbol & timeframe
        chart_sym = setup.symbol if setup else (symbol or (SYMBOLS[0] if SYMBOLS else "ETHUSDT"))
        chart_tf = setup.timeframe if setup else (timeframe or "15m")
        last_price = chart_df["Close"].iloc[-1]

        # Add EMA 20 & 50 overlays
        addplots = []
        try:
            if len(chart_df) >= 20:
                ema20 = chart_df["Close"].ewm(span=20, adjust=False).mean()
                addplots.append(mpf.make_addplot(ema20, color="#2962ff", width=1.2))
            if len(chart_df) >= 50:
                ema50 = chart_df["Close"].ewm(span=50, adjust=False).mean()
                addplots.append(mpf.make_addplot(ema50, color="#ff9800", width=1.2))
        except Exception:
            pass

        # Render figure with mplfinance returnfig=True for precision visual customization
        fig, axlist = mpf.plot(
            chart_df,
            type="candle",
            volume=True,
            style=style,
            addplot=addplots if addplots else None,
            figsize=(12.8, 7.2),
            returnfig=True,
        )

        ax = axlist[0]
        xlim = ax.get_xlim()
        width = xlim[1] - xlim[0]
        x_badge1 = xlim[1] - width * 0.22
        x_badge2 = xlim[1] - width * 0.40

        # Mark Previous 1-Day Candle OHLC (PDH, PDL, PDO, PDC)
        pd_parts = []
        if pdh:
            ax.axhline(pdh, color="#ff7043", linestyle="--", linewidth=1.25, alpha=0.9)
            ax.text(
                xlim[0] + width * 0.015, pdh,
                "PDH (1D High)",
                color="#ff7043", fontsize=7.2, weight="bold", verticalalignment="bottom"
            )
            ax.text(
                x_badge1, pdh,
                f" [PDH - High] {fmt_price(pdh)} ",
                color="#ffffff", fontsize=7.5, weight="bold", verticalalignment="center",
                bbox=dict(boxstyle="square,pad=0.2", facecolor="#d84315", edgecolor="none")
            )
            pd_parts.append(f"High: {fmt_price(pdh)}")
        if pdl:
            ax.axhline(pdl, color="#42a5f5", linestyle="--", linewidth=1.25, alpha=0.9)
            ax.text(
                xlim[0] + width * 0.015, pdl,
                "PDL (1D Low)",
                color="#42a5f5", fontsize=7.2, weight="bold", verticalalignment="top"
            )
            ax.text(
                x_badge1, pdl,
                f" [PDL - Low] {fmt_price(pdl)} ",
                color="#ffffff", fontsize=7.5, weight="bold", verticalalignment="center",
                bbox=dict(boxstyle="square,pad=0.2", facecolor="#1565c0", edgecolor="none")
            )
            pd_parts.append(f"Low: {fmt_price(pdl)}")
        if pdo:
            ax.axhline(pdo, color="#ba68c8", linestyle="--", linewidth=1.1, alpha=0.85)
            ax.text(
                xlim[0] + width * 0.015, pdo,
                "PDO (1D Open)",
                color="#ba68c8", fontsize=7.2, weight="bold", verticalalignment="bottom"
            )
            ax.text(
                x_badge2, pdo,
                f" [PDO - Open] {fmt_price(pdo)} ",
                color="#ffffff", fontsize=7.5, weight="bold", verticalalignment="center",
                bbox=dict(boxstyle="square,pad=0.2", facecolor="#6a1b9a", edgecolor="none")
            )
            pd_parts.append(f"Open: {fmt_price(pdo)}")
        if pdc:
            ax.axhline(pdc, color="#ffd54f", linestyle="--", linewidth=1.1, alpha=0.85)
            ax.text(
                xlim[0] + width * 0.015, pdc,
                "PDC (1D Close)",
                color="#ffd54f", fontsize=7.2, weight="bold", verticalalignment="bottom"
            )
            ax.text(
                x_badge2, pdc,
                f" [PDC - Close] {fmt_price(pdc)} ",
                color="#000000", fontsize=7.5, weight="bold", verticalalignment="center",
                bbox=dict(boxstyle="square,pad=0.2", facecolor="#ffd54f", edgecolor="none")
            )
            pd_parts.append(f"Close: {fmt_price(pdc)}")
        pd_ohlc_str = f" • PD-OHLC: {' | '.join(pd_parts)}" if pd_parts else ""

        if setup:
            # 1. Shaded Order Block Zone
            ax.axhspan(setup.ob_low, setup.ob_high, color="#00e5ff", alpha=0.18, zorder=1)
            ax.axhline(setup.ob_high, color="#00e5ff", linestyle=":", linewidth=0.8, alpha=0.6)
            ax.axhline(setup.ob_low, color="#00e5ff", linestyle=":", linewidth=0.8, alpha=0.6)
            ob_mid = (setup.ob_low + setup.ob_high) / 2
            ax.text(
                x_badge1, ob_mid,
                f" [OB ZONE] {fmt_price(setup.ob_low)} - {fmt_price(setup.ob_high)} ",
                color="#00e5ff", fontsize=7.5, weight="bold", verticalalignment="center",
                bbox=dict(boxstyle="square,pad=0.2", facecolor="#131722", edgecolor="#00e5ff", linewidth=0.8)
            )

            # 2. Swept Liquidity Pool Line & Tag
            if setup.sweep_level:
                ax.axhline(setup.sweep_level, color="#ffd700", linestyle="--", linewidth=1.4)
                ax.text(
                    x_badge1, setup.sweep_level,
                    f" [SWEPT LIQUIDITY] {fmt_price(setup.sweep_level)} ",
                    color="#000000", fontsize=7.5, weight="bold", verticalalignment="center",
                    bbox=dict(boxstyle="square,pad=0.2", facecolor="#ffd700", edgecolor="none")
                )

            # 3. Model Entry Line & Tag
            if setup.entry:
                ax.axhline(setup.entry, color="#00e5ff", linestyle="-", linewidth=1.2)
                ax.text(
                    x_badge1, setup.entry,
                    f" [ENTRY] {fmt_price(setup.entry)} ",
                    color="#ffffff", fontsize=7.5, weight="bold", verticalalignment="center",
                    bbox=dict(boxstyle="square,pad=0.2", facecolor="#00838f", edgecolor="none")
                )

            # 4. Stop Loss Line & Tag
            if setup.stop:
                ax.axhline(setup.stop, color="#f23645", linestyle="--", linewidth=1.3)
                ax.text(
                    x_badge1, setup.stop,
                    f" [STOP LOSS] {fmt_price(setup.stop)} ",
                    color="#ffffff", fontsize=7.5, weight="bold", verticalalignment="center",
                    bbox=dict(boxstyle="square,pad=0.2", facecolor="#b71c1c", edgecolor="none")
                )

            # 5. Take Profit Line & Tag
            if setup.target:
                ax.axhline(setup.target, color="#089981", linestyle="--", linewidth=1.3)
                ax.text(
                    x_badge1, setup.target,
                    f" [TAKE PROFIT] {fmt_price(setup.target)} ({CFG.rr:g}R) ",
                    color="#ffffff", fontsize=7.5, weight="bold", verticalalignment="center",
                    bbox=dict(boxstyle="square,pad=0.2", facecolor="#089981", edgecolor="none")
                )

            # 6. Live Current Price Marker
            ax.axhline(last_price, color="#ffffff", linestyle=":", linewidth=1.1, alpha=0.9)
            ax.text(
                x_badge1, last_price,
                f" [LIVE PRICE] {fmt_price(last_price)} ",
                color="#ffffff", fontsize=7.5, weight="bold", verticalalignment="center",
                bbox=dict(boxstyle="square,pad=0.2", facecolor="#37474f", edgecolor="#90a4ae", linewidth=0.8)
            )

            # Header Titles
            fig.text(0.06, 0.958, f"{chart_sym} [{chart_tf}] • {setup.direction} Setup • Live: {fmt_price(last_price)}", fontsize=12, weight="bold", color="#ffffff")
            fig.text(0.06, 0.922, f"Strategy: Liquidity Sweep + Order Block Retest{pd_ohlc_str} • EMA 20/50", fontsize=8.5, color="#00e5ff")
        else:
            # Market Overview (No Active Setup Triggered)
            if support:
                ax.axhline(support, color="#089981", linestyle="--", linewidth=1.3)
                ax.text(
                    x_badge1, support,
                    f" [24H SUPPORT] {fmt_price(support)} ",
                    color="#089981", fontsize=7.5, weight="bold", verticalalignment="center",
                    bbox=dict(boxstyle="square,pad=0.2", facecolor="#1e222d", edgecolor="#089981", linewidth=0.8)
                )
            if resistance:
                ax.axhline(resistance, color="#f23645", linestyle="--", linewidth=1.3)
                ax.text(
                    x_badge1, resistance,
                    f" [24H RESISTANCE] {fmt_price(resistance)} ",
                    color="#f23645", fontsize=7.5, weight="bold", verticalalignment="center",
                    bbox=dict(boxstyle="square,pad=0.2", facecolor="#1e222d", edgecolor="#f23645", linewidth=0.8)
                )

            # Live Price Marker
            ax.axhline(last_price, color="#2962ff", linestyle=":", linewidth=1.3, alpha=0.9)
            ax.text(
                x_badge1, last_price,
                f" [LIVE PRICE] {fmt_price(last_price)} ",
                color="#ffffff", fontsize=7.5, weight="bold", verticalalignment="center",
                bbox=dict(boxstyle="square,pad=0.2", facecolor="#2962ff", edgecolor="none")
            )

            fig.text(0.06, 0.958, f"{chart_sym} [{chart_tf}] • Binance Real-Time Structure • Live: {fmt_price(last_price)}", fontsize=12, weight="bold", color="#ffffff")
            fig.text(0.06, 0.922, f"Multi-Timeframe Structure{pd_ohlc_str} • EMA 20 (Blue) | EMA 50 (Orange)", fontsize=8.5, color="#90a4ae")

        buf = io.BytesIO()
        fig.savefig(buf, format="png", bbox_inches="tight", dpi=180, facecolor="#131722")
        plt.close(fig)
        buf.seek(0)

        # Upload directly to Cloudinary if configured; otherwise save local file for Telegram upload
        local_chart_path = BASE_DIR / f"chart_{chart_sym}_{chart_tf}.png"
        if cloudinary_configured():
            try:
                public_id = f"{chart_sym}_{chart_tf}_{int(time.time())}"
                upload_result = cloudinary.uploader.upload(
                    buf,
                    folder="crypto_trading_charts",
                    public_id=public_id,
                    resource_type="image",
                    overwrite=True,
                )
                secure_url = upload_result.get("secure_url")
                if secure_url:
                    log.info("High-precision chart generated and uploaded to Cloudinary: %s", secure_url)
                    return secure_url
            except Exception as c_err:
                log.warning("Cloudinary upload failed (%s). Saving locally for direct Telegram upload.", scrub(c_err))

        # Local PNG buffer save (direct Telegram multipart photo upload fallback)
        buf.seek(0)
        with open(local_chart_path, "wb") as f_img:
            f_img.write(buf.read())
        log.info("Chart saved locally: %s (direct Telegram upload active)", local_chart_path.name)
        return str(local_chart_path)
    except Exception as exc:
        log.warning("Chart generation failed: %s", scrub(exc))
        return None


def generate_ai_insight(setup: Setup, now: datetime) -> Optional[Dict[str, Any]]:
    """
    Sends detected setup to Groq API using 'qwen/qwen3.8-27b' in JSON mode.
    Strictly enforces:
      1. AI Trade Decision (trade_pick: YES/NO, trade_pick_reason, ai_suggestion_for_trade).
      2. Market Regime Check (TRENDING_BULLISH, TRENDING_BEARISH, RANGING, CHOPPY).
      3. Dynamic Risk Parameters (suggested Entry, Stop Loss based on ATR/swing buffer, Take Profit, R:R).
      4. Setup Grading ('A+', 'A', 'B+', 'B', 'C', 'D') and Confidence Score (0-100).
    Never raises an exception (falls back gracefully so the bot loop continues).
    """
    if not GROQ_API_KEY:
        log.warning("Groq API key not configured (GROQ_API_KEY). Skipping AI commentary.")
        return None

    system_prompt = (
        "You are an elite quantitative crypto trader and Smart Money Concepts (ICT/SMC) risk manager.\n"
        "Analyze the provided Liquidity Sweep + Order Block trading setup.\n"
        "You MUST explicitly decide whether a trader should PICK THIS TRADE or NOT:\n"
        '- trade_pick: "YES - TAKE TRADE" or "NO - SKIP TRADE"\n'
        "- trade_pick_reason: 1 clear institutional sentence explaining why to pick or skip this trade.\n"
        "- ai_suggestion_for_trade: detailed institutional advice on exact entry trigger, trade management (e.g. breakeven rule, partial TP), or reasons to avoid/protect capital.\n\n"
        "You MUST evaluate the market regime before validating the setup:\n"
        "- Market Regime must be one of: TRENDING_BULLISH, TRENDING_BEARISH, RANGING, CHOPPY.\n"
        "- In a RANGING regime: Sweeps of range highs/lows into opposing order blocks are prime setups.\n"
        "You MUST integrate the Time Machine (Monte Carlo 10,000 permutations) empirical odds into your decision:\n"
        "- DIRECTIONAL RIGOR:\n"
        "  * For LONG setups: Longs must be extremely strict! Win Probability MUST be >= 62% with Positive Edge. Only assign 'A' or 'A+' grade to Long. Do NOT approve Grade B for Long setups.\n"
        "  * For SHORT setups: Win Probability MUST be >= 57% with Positive Edge. Grade 'B' or 'A' is acceptable for Shorts.\n"
        "- If empirical Win Probability < 50% or Negative Edge: downgrade to 'C' or 'D' and verdict REJECT with trade_pick 'NO - SKIP TRADE' because mathematical edge is absent.\n"
        "- If in any doubt, especially on Longs: assign Grade C. Missed trade is better than a losing trade.\n"
        "- If Whale Derivatives show heavy opposing positioning (e.g. >70% opposite flow), factor exhaustion liquidation risk.\n\n"
        "You MUST calculate dynamic risk parameters:\n"
        "- suggested_entry: exact optimal entry level inside or at the Order Block.\n"
        "- suggested_sl: dynamic Stop Loss placed beyond the sweep wick extreme using 1.0x to 1.5x ATR buffer.\n"
        "- suggested_tp: dynamic Take Profit targeting the next major opposing liquidity pool, maintaining at least 2.0+ R:R.\n"
        "- risk_reward_ratio: calculated R:R based on suggested entry, SL, and TP.\n\n"
        "Respond ONLY with a valid JSON object matching this schema:\n"
        "{\n"
        '  "trade_pick": "YES - TAKE TRADE" | "NO - SKIP TRADE",\n'
        '  "trade_pick_reason": "clear institutional reason why to pick or skip",\n'
        '  "setup_grade": "A+" | "A" | "B+" | "B" | "C" | "D",\n'
        '  "confidence_score": integer (0-100),\n'
        '  "verdict": "APPROVE" | "REJECT",\n'
        '  "market_regime": "TRENDING_BULLISH" | "TRENDING_BEARISH" | "RANGING" | "CHOPPY",\n'
        '  "regime_analysis": "concise technical evaluation of trending vs ranging price action",\n'
        '  "dynamic_risk": {\n'
        '    "suggested_entry": float,\n'
        '    "suggested_sl": float,\n'
        '    "suggested_tp": float,\n'
        '    "risk_reward_ratio": float,\n'
        '    "sl_tp_rationale": "brief ATR and swing structure risk rationale"\n'
        "  },\n"
        '  "liquidity_target": "brief description of next opposing liquidity pool",\n'
        '  "actionable_bias": "concise execution trigger and invalidation rule",\n'
        '  "ai_suggestion_for_trade": "exact institutional advice on how to trade this setup or why to avoid it",\n'
        '  "summary_rationale": "1-2 sentence institutional breakdown"\n'
        "}"
    )

    atr_pct = (setup.atr / setup.price * 100) if setup.price else 0.0
    user_prompt_parts = [
        f"Asset: {setup.symbol}",
        f"Direction: {setup.direction}",
        f"Timeframe: {setup.timeframe}",
        f"Current Price: {fmt_price(setup.price)}",
        f"Swept Level: {fmt_price(setup.sweep_level)} (Wick Extreme: {fmt_price(setup.sweep_extreme)})",
        f"Order Block Zone: {fmt_price(setup.ob_low)} - {fmt_price(setup.ob_high)}",
        f"ATR(14): {fmt_price(setup.atr)} ({atr_pct:.2f}%)",
        f"HTF Structure (4h/1h): {setup.htf_bias or 'Not available'}",
        f"Confluence: {setup.confluence or 'Standard Setup'}",
        f"Retest Status: {'Price currently inside OB zone' if setup.retest == 'live' else 'Last closed candle wicked into OB'}",
        f"Proposed Ref Entry: {fmt_price(setup.entry)} | SL: {fmt_price(setup.stop)} | TP: {fmt_price(setup.target)} (R:R {CFG.rr:g})",
    ]

    if setup.sim_data and setup.sim_data.get("simulations", 0) > 0:
        sim = setup.sim_data
        user_prompt_parts.append(
            f"Time Machine Monte Carlo Simulation (10,000 runs):\n"
            f"- Target Win Probability: {sim.get('target_win_prob')}\n"
            f"- Stop Loss Probability: {sim.get('stop_loss_prob')}\n"
            f"- Historical Edge: {sim.get('edge')} ({sim.get('verdict')})"
        )

    if setup.risk_data and setup.risk_data.get("status") == "PASS":
        r = setup.risk_data
        user_prompt_parts.append(
            f"Dynamic Risk & Budget Sizing:\n"
            f"- Risk-Reward: {r.get('risk_reward_ratio')}\n"
            f"- Position Sizing: {r.get('quantity_str')} units (~${r.get('max_loss_usd')} max risk)\n"
            f"- Capital Required: ${r.get('capital_required_usd'):,.2f}"
        )

    if setup.whale_data:
        w = setup.whale_data
        user_prompt_parts.append(
            f"Whale & Derivatives Flow:\n"
            f"- Top Trader Positioning: {w.get('top_traders_long_pct')} Long / {w.get('top_traders_short_pct')} Short\n"
            f"- Derivatives Assessment: {w.get('flow_summary')}"
        )

    if setup.macro_data and setup.macro_data.get("status") == "OK":
        m = setup.macro_data
        user_prompt_parts.append(
            f"Macro Sentiment:\n"
            f"- Fear & Greed Score: {m.get('score')}/100 ({m.get('classification')})"
        )

    user_prompt_parts.append(f"Timestamp: {fmt_ts(now)}")
    user_prompt = "\n".join(user_prompt_parts)

    url = "https://api.groq.com/openai/v1/chat/completions"
    headers = {
        "Authorization": f"Bearer {GROQ_API_KEY}",
        "Content-Type": "application/json",
    }
    payload = {
        "model": GROQ_MODEL,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ],
        "response_format": {"type": "json_object"},
        "temperature": 0.2,
        "max_tokens": 700,
    }

    for attempt in range(2):
        try:
            resp = requests.post(url, headers=headers, json=payload, timeout=REQUEST_TIMEOUT)
            if resp.status_code == 200:
                raw_content = resp.json()["choices"][0]["message"]["content"].strip()
                parsed = json.loads(raw_content)
                log.info("Groq AI response for %s %s (%s) | Pick: %s | Grade: %s | Score: %s | Regime: %s",
                         setup.symbol, setup.direction, setup.timeframe,
                         parsed.get("trade_pick"), parsed.get("setup_grade"), parsed.get("confidence_score"), parsed.get("market_regime"))
                return parsed
            elif resp.status_code in (429, 503):
                log.warning("Groq rate limit/service unavailable (HTTP %s). Switching model to 'llama-3.1-8b-instant' for fast retry (attempt %d/2)...", resp.status_code, attempt + 1)
                payload["model"] = "llama-3.1-8b-instant"
                time.sleep(2)
                continue
            else:
                log.warning("Groq API error HTTP %s: %s", resp.status_code, scrub(resp.text))
                break
        except Exception as exc:
            log.warning("Groq API request failed (attempt %d/2): %s", attempt + 1, scrub(exc))
            payload["model"] = "llama-3.1-8b-instant"
            time.sleep(2)

    # Groq Down Rule: When Groq is down/unreachable, do NOT take blind trades.
    # Only manage existing open trades and alert via Telegram.
    global _LAST_GROQ_DOWN_ALERT_TIME
    log.warning("Groq Down - New entries paused, only managing open trades")
    now_t = time.time()
    if "_LAST_GROQ_DOWN_ALERT_TIME" not in globals():
        _LAST_GROQ_DOWN_ALERT_TIME = 0.0
    if now_t - _LAST_GROQ_DOWN_ALERT_TIME > 900.0:  # 15 minutes notification throttle
        _LAST_GROQ_DOWN_ALERT_TIME = now_t
        # Dispatch alert if Telegram is configured and not running a test suite
        is_testing = any("test" in arg.lower() for arg in sys.argv)
        if telegram_configured() and not is_testing:
            try:
                send_telegram(
                    "⚠️ *AI ENGINE OFFLINE / RATE-LIMITED*\n"
                    "━━━━━━━━━━━━━━━━━━━━\n"
                    "• *Status:* Groq API unreachable or rate-limited.\n"
                    "• *Action:* New trade entries **PAUSED**.\n"
                    "• *Policy:* Managing existing open positions only (Zero blind entries).\n"
                    "━━━━━━━━━━━━━━━━━━━━",
                    parse_mode="Markdown",
                )
            except Exception:
                pass

    return {
        "trade_pick": "NO - SKIP TRADE",
        "trade_pick_reason": "AI evaluation bypassed due to Groq rate limit / service outage (GROQ_RATE_LIMITED_SKIPPED / GROQ_DOWN_RULE_ACTIVE).",
        "setup_grade": "C",
        "confidence_score": 30,
        "verdict": "REJECT",
        "market_regime": "CHOPPY",
        "regime_analysis": "Automated safe fallback active: Groq Down Rule prevents blind entries.",
        "dynamic_risk": {
            "suggested_entry": setup.entry,
            "suggested_sl": setup.stop,
            "suggested_tp": setup.target,
            "risk_reward_ratio": round(abs(setup.target - setup.entry) / max(abs(setup.entry - setup.stop), 1e-6), 2),
            "sl_tp_rationale": "Default technical bounds (Groq Down protection active)",
        },
        "liquidity_target": "N/A",
        "actionable_bias": "SKIP TRADE",
        "ai_suggestion_for_trade": "GROQ_RATE_LIMITED_SKIPPED: Groq Down Rule active. New entries paused while Groq is unreachable. Managing open trades only.",
        "summary_rationale": "Fallback triggered by Groq Down Rule to protect capital against blind unvalidated trades.",
    }


def is_high_confidence_setup(ai_data: Optional[Dict[str, Any]], direction: str = "LONG", sim_data: Optional[Dict[str, Any]] = None) -> bool:
    """
    Evaluates whether setup meets strict institutional quality criteria:
    - Long is strict: Must be Grade A+ or Grade A (Grade B Long strictly REJECTED).
             Requires Confidence >= 70, verdict == 'APPROVE', trade_pick 'YES',
             and Monte Carlo calibrated win probability >= 60%.
    - Short: Grade A+, A, B+, B accepted. Requires Confidence >= 65, verdict == 'APPROVE',
             trade_pick 'YES', and Monte Carlo calibrated win probability >= 50%.
    """
    if not ai_data:
        return True
    grade = str(ai_data.get("setup_grade", "")).strip().upper()
    confidence = int(ai_data.get("confidence_score", 0))
    verdict = str(ai_data.get("verdict", "")).strip().upper()
    pick = str(ai_data.get("trade_pick", "")).strip().upper()
    is_long = str(direction).upper() in ("LONG", "BUY")

    # Monte Carlo probability calibration check (Threshold 60% for Long, 55% for Short)
    if sim_data:
        sim_win_prob = float(sim_data.get("target_pct_raw", 50.0))
        if is_long and sim_win_prob < 60.0:
            return False
        elif not is_long and sim_win_prob < 55.0:
            return False

    if is_long:
        # Long MUST be Grade A or A+ (Grade B Long rejected)
        if grade not in ("A+", "A"):
            return False
        if confidence < 70 or verdict != "APPROVE" or "YES" not in pick:
            return False
    else:
        # Short allows Grade B as well
        if grade not in ("A+", "A", "B+", "B"):
            return False
        if confidence < 65 or verdict != "APPROVE" or "YES" not in pick:
            return False

    return True


def format_ai_insight_text(data: Dict[str, Any]) -> str:
    """Formats structured Groq JSON into a clean, professional institutional summary for Telegram & logging."""
    pick = data.get("trade_pick", "YES - TAKE TRADE" if data.get("verdict") == "APPROVE" else "NO - SKIP TRADE")
    pick_icon = "✅" if "YES" in str(pick).upper() else "❌"
    pick_reason = data.get("trade_pick_reason", "")
    grade = data.get("setup_grade", "N/A")
    score = data.get("confidence_score", "N/A")
    verdict = data.get("verdict", "N/A")
    regime = data.get("market_regime", "N/A")
    regime_desc = data.get("regime_analysis", "")
    risk = data.get("dynamic_risk", {}) or {}
    s_entry = risk.get("suggested_entry")
    s_sl = risk.get("suggested_sl")
    s_tp = risk.get("suggested_tp")
    rr = risk.get("risk_reward_ratio")
    rationale = risk.get("sl_tp_rationale", "")
    target = data.get("liquidity_target", "")
    action = data.get("actionable_bias", "")
    suggestion = data.get("ai_suggestion_for_trade", "")

    lines = [
        f"🤖 *AI Trade Decision:* {pick_icon} *{pick}* (Grade `{grade}` | {score}/100)",
    ]
    if pick_reason:
        lines.append(f"💬 *AI Decision Reason:* _{pick_reason}_")

    lines.append(f"🌐 *Market Regime:* `{regime}`")
    if regime_desc:
        lines.append(f"   _{regime_desc}_")

    if s_entry is not None and s_sl is not None and s_tp is not None:
        rr_str = f"{rr:g}R" if isinstance(rr, (int, float)) else f"{rr}"
        lines.append(f"🛡️ *Dynamic Risk (ATR/Structure):* Entry `{fmt_price(float(s_entry))}` | SL `{fmt_price(float(s_sl))}` | TP `{fmt_price(float(s_tp))}` ({rr_str})")
        if rationale:
            lines.append(f"   _{rationale}_")

    if target:
        lines.append(f"🎯 *Liquidity Target:* {target}")
    if suggestion:
        lines.append(f"💡 *AI Suggestion for Trade:* {suggestion}")
    elif action:
        lines.append(f"💡 *AI Suggestion for Trade:* {action}")

    return "\n".join(lines)


def generate_market_ai_suggestions_batch(assets_data: List[Dict[str, Any]]) -> Dict[str, Dict[str, str]]:
    """
    Sends all monitored assets to Groq API using 'qwen/qwen3.8-27b' in a single fast batch request
    to generate real institutional AI Trade Picks & Trade Suggestions for each crypto asset.
    Returns: Dict[symbol, {"trade_pick": str, "ai_suggestion": str}]
    """
    if not GROQ_API_KEY or not assets_data:
        return {}

    system_prompt = (
        "You are an elite quantitative crypto trader and portfolio risk manager.\n"
        "Analyze the live market data for each crypto asset.\n"
        "For EACH asset, you MUST provide:\n"
        '1. trade_pick: A short, decisive recommendation, e.g. "BUY ON DIP (LONG)", "SELL ON RALLY (SHORT)", "WAIT / NEUTRAL", "BREAKOUT WATCH", or "AVOID / CHOPPY".\n'
        "2. ai_suggestion: 1-2 punchy, institutional sentences with exact actionable price advice (key support/resistance levels, entry zones, risk warnings).\n\n"
        "Respond ONLY with a valid JSON object mapping each symbol to its analysis:\n"
        "{\n"
        '  "ETHUSDT": {\n'
        '    "trade_pick": "...",\n'
        '    "ai_suggestion": "..."\n'
        "  },\n"
        "  ...\n"
        "}"
    )

    lines = ["Live crypto assets data:"]
    for item in assets_data:
        sym = item.get("symbol")
        price = item.get("price", 0.0)
        chg = item.get("chg", 0.0)
        h = item.get("high", 0.0)
        l = item.get("low", 0.0)
        trend = item.get("trend") or "RANGING"
        pd_info = ""
        if "pdh" in item and item["pdh"]:
            pd_info = f" | PrevDay: H {fmt_price(item['pdh'])}, L {fmt_price(item['pdl'])}, O {fmt_price(item['pdo'])}, C {fmt_price(item['pdc'])}"
        lines.append(f"- {sym}: Price ${price:,.2f} | 24h: {chg:+.2f}% (Range: ${l:,.2f} - ${h:,.2f}) | Structure: {trend}{pd_info}")
    user_prompt = "\n".join(lines)

    url = "https://api.groq.com/openai/v1/chat/completions"
    headers = {"Authorization": f"Bearer {GROQ_API_KEY}", "Content-Type": "application/json"}
    payload = {
        "model": GROQ_MODEL,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt}
        ],
        "response_format": {"type": "json_object"},
        "temperature": 0.2,
        "max_tokens": 800
    }

    try:
        resp = requests.post(url, headers=headers, json=payload, timeout=REQUEST_TIMEOUT)
        if resp.status_code == 200:
            raw = resp.json()["choices"][0]["message"]["content"].strip()
            parsed = json.loads(raw)
            log.info("Batch Groq AI trade suggestions generated for %d assets.", len(parsed))
            return parsed
        else:
            log.warning("Batch Groq AI suggestion error HTTP %s: %s", resp.status_code, scrub(resp.text))
    except Exception as exc:
        log.warning("Batch Groq AI suggestion failed: %s", scrub(exc))
    return {}


def format_alert(s: Setup, now: datetime, is_high_conf: bool = True) -> str:
    icon = "🟢" if s.direction == "LONG" else "🔴"
    retest = "Price is inside the OB zone" if s.retest == "live" else "Last closed candle wicked into the OB"
    header_tag = "🚨 *HIGH-PROBABILITY ENTRY ALERT*" if is_high_conf else "⚠️ *TRADE SETUP DETECTED (AI CAUTION)*"

    lines = [
        f"{header_tag}: *{s.symbol} ({s.timeframe})*",
        f"Setup: *Liquidity Sweep + OB Retest* | Price: `{fmt_price(s.price)}`",
        f"Time: `{fmt_ts(now)}`",
        "",
        f"{icon} *Direction:* {s.direction}   |   *Timeframe:* {s.timeframe}",
        f"💧 *Swept Liquidity:* `{fmt_price(s.sweep_level)}` (Wick to `{fmt_price(s.sweep_extreme)}`)",
        f"🧱 *Order Block Zone:* `{fmt_price(s.ob_low)} - {fmt_price(s.ob_high)}`",
        f"🔄 *Retest Status:* {retest}",
        f"🎯 *Reference Model Levels ({CFG.rr:g}R):* Entry `{fmt_price(s.entry)}` | SL `{fmt_price(s.stop)}` | TP `{fmt_price(s.target)}`",
    ]

    if s.htf_bias:
        lines.append(f"🌐 *HTF Structure (4h/1h):* {s.htf_bias}")
    if s.confluence:
        lines.append(f"📊 *Confluence:* {s.confluence}")

    if s.sim_data and s.sim_data.get("simulations", 0) > 0:
        sim = s.sim_data
        lines.append("")
        lines.append("⏳ *Time Machine Simulation (10,000 Replays):*")
        lines.append(f"• Win Odds: `{sim.get('target_win_prob')}` | Stop Odds: `{sim.get('stop_loss_prob')}` | Open: `{sim.get('unresolved_prob')}`")
        lines.append(f"• Regime Edge: *{sim.get('edge')}* (`{sim.get('verdict')}`)")

    if s.risk_data and s.risk_data.get("status") == "PASS":
        r = s.risk_data
        lines.append("")
        lines.append("💰 *Dynamic Risk & Position Sizing:*")
        lines.append(f"• Sizing: `{r.get('quantity_str')} {s.symbol.replace('USDT', '')}` (~${r.get('max_loss_usd'):g} Max Risk)")
        lines.append(f"• Capital Required: `${r.get('capital_required_usd'):,.2f}` | RR: `{r.get('risk_reward_ratio')}`")

    if s.exit_plan:
        ep = s.exit_plan
        lines.append("")
        lines.append("🎯 *3-Tier Dynamic Exit Strategy:*")
        lines.append(f"• TP1 (1.5R): `${ep['tp1']['price']:,.4f}` (50% Locked + Move Stop to BE)")
        lines.append(f"• TP2 ({ep['tp2']['target_r']}R): `${ep['tp2']['price']:,.4f}` (30% Locked)")
        lines.append(f"• TP3 (Runner): `${ep['tp3']['price']:,.4f}` (20% Trailed)")

    if s.micro_entry and s.micro_entry.get("status") == "TRIGGERED":
        lines.append("")
        lines.append(f"⚡ *Micro-Entry Watcher (1m):* `{s.micro_entry.get('pattern')}` (Wick: `{s.micro_entry.get('rejection_wick_size')}`)")

    if s.whale_data or s.macro_data:
        m_parts = []
        if s.whale_data:
            m_parts.append(f"Whale: {s.whale_data.get('flow_summary')}")
        if s.macro_data and s.macro_data.get("status") == "OK":
            m_parts.append(f"Sentiment: Fear & Greed {s.macro_data.get('score')} ({s.macro_data.get('classification')})")
        if m_parts:
            lines.append("")
            lines.append(f"🌊 *Smart Money Flow & Sentiment:* {' | '.join(m_parts)}")

    if s.ai_data:
        lines.append("")
        lines.append("🤖 *Groq AI Institutional Analysis (Qwen 27B):*")
        lines.append(format_ai_insight_text(s.ai_data))
    elif s.ai_insight:
        lines.append("")
        lines.append("🤖 *Groq AI Market Intelligence:*")
        lines.append(s.ai_insight)

    if s.chart_url:
        lines.append("")
        lines.append(f"🖼️ *Institutional Chart:* [View High-Res Chart]({s.chart_url})")

    lines.append(f"📈 *Live Interactive Chart:* [Open {s.symbol} on TradingView](https://www.tradingview.com/chart/?symbol=BINANCE:{s.symbol})")

    sheet_url = get_sheet_link()
    if sheet_url:
        lines.append("")
        lines.append(f"📊 *Google Sheet:* [Open Live Sheet & Audit Log]({sheet_url})")

    lines.append("")
    lines.append("⚠️ _Quantitative alert only - not financial advice. Confirm with price action on your chart._")

    return "\n".join(lines)


# =============================================================================
# GOOGLE SHEETS
# =============================================================================
SHEET_HEADERS = {
    "Alerts": [
        "Timestamp", "Symbol", "Timeframe", "Direction", "Setup", "Price",
        "Swept Level", "OB Low", "OB High", "Ref Entry", "Ref Stop", "Ref Target",
        "Confluence", "AI Trade Pick", "AI Pick Reason", "AI Suggestion for Trade",
        "Setup Grade", "Confidence Score", "Market Regime", "Dynamic Entry",
        "Dynamic Stop Loss", "Dynamic Take Profit", "Risk Reward", "Chart URL"
    ],
    "AI Trade Suggestions": [
        "Timestamp", "Symbol", "Timeframe", "Direction", "Current Price",
        "AI Trade Pick", "AI Pick Reason", "AI Suggestion for Trade",
        "Setup Grade", "Confidence Score", "Market Regime",
        "Dynamic Entry", "Dynamic Stop Loss", "Dynamic Take Profit", "Risk Reward",
        "Liquidity Target", "Actionable Plan & Invalidation", "Chart URL"
    ],
    "Paper Trading PnL": [
        "Timestamp", "Trade ID", "Symbol", "Direction", "Entry Price",
        "Exit Price", "Quantity", "Realized PnL ($)", "Realized R", "Exit Outcome", "Duration"
    ],
    "Live_Positions": [
        "Timestamp", "Trade ID", "Symbol", "Direction", "Entry Price",
        "Current Price", "Stop Loss", "Target", "Quantity", "Unrealized PnL ($)", "Stage", "Mode"
    ],
    "Trade_Journal": [
        "Timestamp", "Trade ID", "Symbol", "Direction", "Entry Price",
        "Exit Price", "Quantity", "Realized PnL ($)", "Realized R", "Exit Reason", "Duration", "AI Grade", "Execution Mode"
    ],
    "AI_Self_Tuning_Log": [
        "Timestamp", "Displacement ATR", "Target RR", "Sweep ATR", "Win Rate (%)", "Avg R", "Sample Trades", "Tuning Rationale"
    ],
    "Daily Summary": [
        "Date", "Scan Cycles", "Errors", "Assets Scanned", "Market Status (day change)",
        "Bias", "Setups Triggered", "Setup Details"
    ],
    "Daily_Summary": [
        "Date", "Scan Cycles", "Errors", "Assets Scanned", "Market Status (day change)",
        "Bias", "Setups Triggered", "Setup Details"
    ],
    "Scan Log": [
        "Timestamp", "Assets Scanned", "Prices", "Triggered Setups", "Status"
    ],
}


def get_sheet_link() -> Optional[str]:
    """Returns the direct clickable URL to the Google Sheet if configured."""
    custom_url = env_str("GOOGLE_SHEET_URL")
    if custom_url:
        return custom_url
    if GOOGLE_SHEET_ID:
        return f"https://docs.google.com/spreadsheets/d/{GOOGLE_SHEET_ID}/edit"
    return None


def sheets_enabled() -> bool:
    mode = env_str("ENABLE_SHEETS", "auto").lower()
    if mode in ("0", "false", "no", "off"):
        return False
    if not gspread:
        return False
    has_creds = bool(GOOGLE_CREDENTIALS_JSON or Path(GOOGLE_CREDENTIALS_FILE).exists())
    has_target = bool(GOOGLE_SHEET_ID or GOOGLE_SHEET_NAME)
    return has_creds and has_target


class SheetsLogger:
    def __init__(self) -> None:
        self.sh = None
        self.ws_cache: Dict[str, Any] = {}

    def _connect(self) -> None:
        if GOOGLE_CREDENTIALS_JSON:
            try:
                raw_json = GOOGLE_CREDENTIALS_JSON.strip()
                if (raw_json.startswith("'") and raw_json.endswith("'")) or (raw_json.startswith('"') and raw_json.endswith('"')):
                    raw_json = raw_json[1:-1].strip()
                creds_dict = json.loads(raw_json)
                if "private_key" in creds_dict and "\\n" in creds_dict["private_key"]:
                    creds_dict["private_key"] = creds_dict["private_key"].replace("\\n", "\n")
                gc = gspread.service_account_from_dict(creds_dict)
                log.info("Connected to Google Sheets via .env secret (GOOGLE_CREDENTIALS_JSON)")
            except Exception as exc:
                log.warning("Failed to authenticate via GOOGLE_CREDENTIALS_JSON (.env): %s. Falling back to %s", exc, GOOGLE_CREDENTIALS_FILE)
                if Path(GOOGLE_CREDENTIALS_FILE).exists():
                    gc = gspread.service_account(filename=GOOGLE_CREDENTIALS_FILE)
                    log.info("Connected to Google Sheets via %s", GOOGLE_CREDENTIALS_FILE)
                else:
                    raise
        else:
            gc = gspread.service_account(filename=GOOGLE_CREDENTIALS_FILE)
            log.info("Connected to Google Sheets via %s", GOOGLE_CREDENTIALS_FILE)

        try:
            self.sh = gc.open_by_key(GOOGLE_SHEET_ID) if GOOGLE_SHEET_ID else gc.open(GOOGLE_SHEET_NAME)
            self.ws_cache = {}
            log.info("Connected to Google Sheet: %s", self.sh.title)
        except Exception as sheet_err:
            err_msg = str(sheet_err)
            if "403" in err_msg or "PERMISSION_DENIED" in err_msg:
                sa_email = "your-service-account@iam.gserviceaccount.com"
                try:
                    if GOOGLE_CREDENTIALS_JSON:
                        sa_email = json.loads(GOOGLE_CREDENTIALS_JSON).get("client_email", sa_email)
                except Exception:
                    pass
                log.error(
                    "⚠️ GOOGLE SHEET PERMISSION DENIED (403): The service account does not have access to this sheet!\n"
                    "👉 FIX: Open your Google Sheet, click 'Share' (top right), and add '%s' with 'Editor' permissions.",
                    sa_email
                )
            raise

    def _worksheet(self, tab: str):
        if tab in self.ws_cache:
            return self.ws_cache[tab]
        header = SHEET_HEADERS.get(tab, [])
        try:
            ws = self.sh.worksheet(tab)
            # Ensure headers match if existing row 1 is outdated or shorter
            existing = ws.row_values(1)
            if not existing and header:
                ws.append_row(header, value_input_option="RAW")
            elif existing and len(existing) < len(header):
                try:
                    ws.insert_row(header, 1, value_input_option="RAW")
                except Exception:
                    pass
        except gspread.exceptions.WorksheetNotFound:
            ws = self.sh.add_worksheet(title=tab, rows=1000, cols=max(len(header), 12))
            if header:
                ws.append_row(header, value_input_option="RAW")
        self.ws_cache[tab] = ws
        return ws

    def append(self, tab: str, row: list) -> None:
        try:
            if self.sh is None:
                self._connect()
            self._worksheet(tab).append_row(row, value_input_option="RAW")
        except Exception:
            self.sh = None            # force a clean reconnect next time
            self.ws_cache = {}
            raise

    def update_sheet1(self, rows: list) -> None:
        """Append rows to Sheet1 with explicit AI Trade Pick & Suggestion columns."""
        headers = [
            "Timestamp", "Asset / Symbol", "Current Price", "24h High", "24h Low",
            "24h Change %", "Bias", "Scanner Status", "AI Trade Pick", "AI Suggestion for Trade"
        ]
        for attempt in range(2):
            try:
                if self.sh is None:
                    self._connect()
                try:
                    ws = self.sh.worksheet("Sheet1")
                except Exception:
                    ws = self.sh.add_worksheet(title="Sheet1", rows=1000, cols=12)

                # Check if headers exist; if empty or outdated, ensure full headers
                existing = ws.row_values(1)
                if not existing or len(existing) < len(headers):
                    try:
                        ws.insert_row(headers, 1, value_input_option="RAW")
                    except Exception:
                        ws.append_row(headers, value_input_option="RAW")

                # Append new data below old data (never clear)
                ws.append_rows(rows, value_input_option="RAW")
                return
            except Exception as exc:
                self.sh = None
                self.ws_cache = {}
                if attempt == 1:
                    log.warning("Could not append to Sheet1: %s", exc)
                time.sleep(1)


# =============================================================================
# STATE (persisted so restarts don't re-send alerts or lose queued sheet rows)
# =============================================================================
def new_stats() -> dict:
    return {"scans": 0, "errors": 0, "symbols": {}, "alerts": []}


def load_state() -> dict:
    default = {
        "alerted": {},
        "day": "",
        "stats": new_stats(),
        "sheet_queue": [],
        "custom_welcome": "",
        "stories": {},
        "active_stream": {},
        "execution_mode": env_str("EXECUTION_MODE", "HUMAN").upper(),
    }
    try:
        if STATE_FILE.exists():
            data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
            for k, v in default.items():
                data.setdefault(k, v)
            return data
    except Exception as exc:
        log.warning("State file unreadable (%s) - starting fresh.", exc)
    return default


def get_execution_mode() -> str:
    """
    Returns the current execution mode: 'HUMAN' or 'AUTONOMOUS'.
    Reads atomically from EXECUTION_MODE_FILE as single source of truth across decoupled processes,
    with safe fallback to bot_state.json and environment variable.
    """
    try:
        if EXECUTION_MODE_FILE.exists():
            content = EXECUTION_MODE_FILE.read_text(encoding="utf-8").strip()
            if content.startswith("{"):
                d = json.loads(content)
                val = d.get("execution_mode", "")
                if val:
                    return "AUTONOMOUS" if "AUTO" in val.upper() else "HUMAN"
            elif content:
                return "AUTONOMOUS" if "AUTO" in content.upper() else "HUMAN"
    except Exception:
        pass
    st = load_state()
    return st.get("execution_mode", "HUMAN").upper()


def set_execution_mode(mode: str) -> str:
    """
    Updates and persists the system execution mode ('HUMAN' or 'AUTONOMOUS') atomically.
    Persists to dedicated EXECUTION_MODE_FILE with atomic rename so decoupled processes
    (server.py and trader_bot.py) stay 100% synchronized without race condition clobbering.
    """
    norm = "AUTONOMOUS" if "AUTO" in (mode or "").upper() else "HUMAN"
    try:
        tmp_mode = EXECUTION_MODE_FILE.with_suffix(".tmp")
        tmp_mode.write_text(
            json.dumps({"execution_mode": norm, "updated_at": datetime.now(timezone.utc).isoformat()}),
            encoding="utf-8",
        )
        os.replace(tmp_mode, EXECUTION_MODE_FILE)
    except Exception as m_exc:
        log.warning("Could not persist execution_mode.json: %s", m_exc)

    st = load_state()
    st["execution_mode"] = norm
    save_state(st)
    log.info("System execution mode updated to: %s", norm)
    return norm


def save_state(state: dict) -> None:
    try:
        # Re-sync execution_mode from dedicated single source of truth to avoid overwriting toggles from decoupled processes
        state["execution_mode"] = get_execution_mode()
        tmp = STATE_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps(state), encoding="utf-8")
        os.replace(tmp, STATE_FILE)
    except OSError as exc:
        log.warning("Could not save state: %s", exc)


def queue_row(state: dict, tab: str, row: list) -> None:
    if not SHEETS_ON:
        return
    q = state["sheet_queue"]
    q.append({"tab": tab, "row": row})
    if len(q) > SHEET_QUEUE_MAX:
        del q[: len(q) - SHEET_QUEUE_MAX]


def flush_sheet_queue(state: dict, sheets: Optional[SheetsLogger]) -> None:
    """Send queued rows in order; stop at first failure and retry next cycle."""
    if not sheets:
        return
    q = state["sheet_queue"]
    while q and not STOP.is_set():
        item = q[0]
        try:
            sheets.append(item["tab"], item["row"])
        except Exception as exc:
            log.warning("Google Sheets write failed (%d row(s) queued, will retry): %s", len(q), exc)
            return
        q.pop(0)


# =============================================================================
# DAILY STATS / SUMMARY
# =============================================================================
def update_symbol_stats(stats: dict, sym: str, price: float) -> None:
    v = stats["symbols"].setdefault(sym, {"open": price, "high": price, "low": price, "last": price})
    v["high"], v["low"], v["last"] = max(v["high"], price), min(v["low"], price), price


def build_daily_row(day: str, stats: dict) -> list:
    parts, ups, downs = [], 0, 0
    for sym, v in stats["symbols"].items():
        chg = (v["last"] / v["open"] - 1) * 100 if v["open"] else 0.0
        ups += chg > 0.3
        downs += chg < -0.3
        parts.append(f"{sym} {chg:+.2f}% (H {fmt_price(v['high'])} / L {fmt_price(v['low'])})")
    bias = "Bullish" if ups > downs else "Bearish" if downs > ups else "Mixed / Neutral"
    alerts = stats["alerts"]
    return [day, stats["scans"], stats["errors"], ", ".join(stats["symbols"].keys()),
            " | ".join(parts) or "no data", bias, len(alerts), "; ".join(alerts) or "None"]


def roll_day_if_needed(state: dict, now: datetime, client: Optional[BinanceClient] = None) -> None:
    today = now.strftime("%Y-%m-%d")
    if state["day"] and state["day"] != today and state["stats"]["scans"] > 0:
        row = build_daily_row(state["day"], state["stats"])
        queue_row(state, "Daily Summary", row)
        log.info("Day rollover: queued daily summary for %s", state["day"])

        # Day Trader Skill: Post Morning Daily Bias Screener to Telegram
        if client and telegram_configured():
            try:
                screener_msg = generate_daily_bias_screener(client)
                send_telegram(screener_msg, parse_mode="Markdown")
            except Exception as s_exc:
                log.warning("Daily morning screener dispatch failed: %s", s_exc)

        # Autonomous Engine: Nightly AI Adaptive Logic Self-Tuning & Quant Optimization
        try:
            log.info("Day rollover: Initiating AI Adaptive Logic Self-Tuning...")
            closed_trades = PAPER_BROKER.get_closed_positions()
            new_cfg, tune_row = run_adaptive_self_tuning(closed_trades, groq_api_key=GROQ_API_KEY, groq_model=GROQ_MODEL)
            apply_adaptive_config_to_strategy(CFG)
            if tune_row:
                queue_row(state, "AI_Self_Tuning_Log", tune_row)
                if telegram_configured():
                    send_telegram(
                        f"🧠 *NIGHTLY AI ADAPTIVE LOGIC SELF-TUNING*\n\n"
                        f"• *Displacement ATR:* `{new_cfg.get('min_displacement_atr')}x`\n"
                        f"• *Target RR:* `{new_cfg.get('target_rr')}R`\n"
                        f"• *Sweep ATR:* `{new_cfg.get('min_sweep_atr')}`\n"
                        f"• *Total Tunings:* `{new_cfg.get('total_tunings')}`\n"
                        f"• *Rationale:* _{new_cfg.get('tuning_rationale')}_\n\n"
                        f"StrategyConfig dynamically updated & synced to `AI_Self_Tuning_Log`.",
                        parse_mode="Markdown"
                    )
        except Exception as tune_err:
            log.warning("Nightly AI self-tuning error: %s", tune_err)

        state["stats"] = new_stats()
        try:
            RISK_MGR.reset_daily_trades()
        except Exception:
            pass
    state["day"] = today
    cutoff = time.time() - 3 * 86400   # forget alert keys older than 3 days
    state["alerted"] = {k: t for k, t in state["alerted"].items() if t > cutoff}


# =============================================================================
# MAIN SCAN CYCLE
# =============================================================================
def load_symbol_config(symbol: str, timeframe: Optional[str] = None) -> Dict[str, Any]:
    """Loads per-symbol config from config.json FINAL_CONFIG (shared with engine_backtester)."""
    try:
        cfg_path = BASE_DIR / "config.json"
        if cfg_path.exists():
            data = json.loads(cfg_path.read_text(encoding="utf-8"))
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


def validate_setup_guards(
    setup: Setup,
    state: dict,
    df: Optional[pd.DataFrame] = None,
    client: Optional[BinanceClient] = None,
) -> Tuple[bool, Optional[str]]:
    """
    Evaluates all institutional capital preservation guards & trend filter:
    0. 200-EMA Multi-Timeframe Trend Gate (Blocks counter-trend trades)
    1. Risk Budget Manager (Correlation limits, daily loss, weekly loss, max concurrent)
    2. Stale Data Guard (180s freshness limit)
    3. Macro Event Buffer (30m pre-event slippage block)
    4. Anti-Tilt Lockout Guard (3 losses -> 4h cooldown)
    5. Flash Crash Circuit Breaker
    6. Pair Correlation & Synthetic Over-Leverage Guard
    7. Bid-Ask Spread Guard (< 0.08%)
    8. Funding Rate Squeeze Gate
    """
    # -1.5. Unified Strategy Registry Gate (strategies.json)
    _reg_ok, _reg_reason, _ = is_symbol_tf_allowed_by_registry(setup.symbol, setup.timeframe)
    if not _reg_ok:
        state["alerted"][setup.key] = time.time()
        return False, _reg_reason

    # -1.2. Live Health Auto-Block Gate (last 20 live/paper trades)
    if should_block_live(setup.symbol, setup.timeframe):
        _lh_reason = get_live_block_reason(setup.symbol, setup.timeframe) or "Live health PF/fee guard triggered"
        log.warning("🩺 LIVE_HEALTH_BLOCK (%s %s): %s", setup.symbol, setup.timeframe, _lh_reason)
        state["alerted"][setup.key] = time.time()
        return False, _lh_reason

    # -1. Per-Symbol Config & Directional Gate (config.json FINAL_CONFIG)
    _sym_cfg = load_symbol_config(setup.symbol, timeframe=setup.timeframe)
    if _sym_cfg:
        _cfg_max_daily = _sym_cfg.get("max_trades_per_day", _sym_cfg.get("max_per_day"))
        if _cfg_max_daily == 0:
            state["alerted"][setup.key] = time.time()
            return False, f"CONFIG_BLOCKED: {setup.symbol} is disabled (max_trades_per_day=0) in config.json"
        if setup.direction in ("LONG", "BUY") and not _sym_cfg.get("long_enabled", True):
            state["alerted"][setup.key] = time.time()
            return False, f"DIRECTION_BLOCKED: LONG disabled for {setup.symbol} in config.json"
        if setup.direction in ("SHORT", "SELL") and not _sym_cfg.get("short_enabled", True):
            state["alerted"][setup.key] = time.time()
            return False, f"DIRECTION_BLOCKED: SHORT disabled for {setup.symbol} in config.json"

    # -0.5. Commodity (Gold/Silver) Institutional Precondition Gate (shared with engine_backtester_gold)
    if setup.symbol.upper() in ("XAUTUSDT", "PAXGUSDT", "XAGUSDT"):
        try:
            c_daily = []
            c_4h = None
            if client is not None and hasattr(client, "klines"):
                df_d = client.klines(setup.symbol, "1d", 100)
                df_4h = client.klines(setup.symbol, "4h", 100)
                if isinstance(df_d, pd.DataFrame):
                    c_daily = _df_to_trend_candles(df_d)
                if isinstance(df_4h, pd.DataFrame):
                    c_4h = _df_to_trend_candles(df_4h)
            elif df is not None and isinstance(df, pd.DataFrame):
                c_daily = _df_to_trend_candles(df)

            today_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d")
            today_sym_trades = sum(
                1 for p in (PAPER_BROKER.get_open_positions() + PAPER_BROKER.get_closed_positions())
                if str(p.get("symbol", "")).upper() == setup.symbol.upper()
                and str(p.get("opened_at") or p.get("created_at") or "").startswith(today_utc)
            )
            gold_ok, gold_reason = validate_gold_trade_preconditions(
                symbol=setup.symbol,
                direction=setup.direction,
                candles_daily=c_daily,
                candles_4h=c_4h,
                trades_taken_today=today_sym_trades,
            )
            if not gold_ok:
                log.warning("🪙 GOLD_GATE_TRIGGERED (%s %s): %s", setup.symbol, setup.direction, gold_reason)
                state["alerted"][setup.key] = time.time()
                return False, gold_reason
        except Exception as _g_exc:
            log.debug("Gold precondition gate check error: %s", _g_exc)

    # 0. Universal Multi-Timeframe Trend Consensus Gate (Daily 50-EMA + 4h 50-EMA)
    trend_filter_on = os.getenv("TREND_FILTER_ENABLED", "true").lower() == "true"
    trend_tf = os.getenv("TREND_TIMEFRAME", "4h")
    trend = get_htf_trend(setup.symbol, timeframe=trend_tf, df=df, client=client)
    if trend_filter_on:
        if trend == "RANGE":
            log.warning("🚫 TREND_BLOCK_TRIGGERED: %s %s blocked - Daily/4h Universal Trend is RANGE", setup.symbol, setup.direction)
            state["alerted"][setup.key] = time.time()
            return False, "TREND_BLOCK_TRIGGERED: Counter-trend/chop blocked in Universal RANGE market"
        elif trend == "BEARISH" and setup.direction in ("LONG", "BUY"):
            log.warning("🚫 TREND_BLOCK_TRIGGERED: %s LONG blocked - %s Trend is BEARISH", setup.symbol, trend_tf)
            state["alerted"][setup.key] = time.time()
            return False, f"TREND_BLOCK_TRIGGERED: Counter-trend LONG blocked in {trend_tf} BEARISH market"
        elif trend == "BULLISH" and setup.direction in ("SHORT", "SELL"):
            log.warning("🚫 TREND_BLOCK_TRIGGERED: %s SHORT blocked - %s Trend is BULLISH", setup.symbol, trend_tf)
            state["alerted"][setup.key] = time.time()
            return False, f"TREND_BLOCK_TRIGGERED: Counter-trend SHORT blocked in {trend_tf} BULLISH market"

    # 1. Capital Preservation & Risk Limits
    open_positions = PAPER_BROKER.get_open_positions()
    open_count = len(open_positions)
    today_loss = PAPER_BROKER.get_today_realized_loss_usd()
    weekly_loss = PAPER_BROKER.get_weekly_realized_loss_usd()
    can_open, risk_block_reason = RISK_MGR.can_open_trade(
        current_open_count=open_count,
        today_realized_loss=today_loss,
        pair=setup.symbol,
        open_positions=open_positions,
        weekly_realized_loss=weekly_loss,
        trend=trend,
        direction=setup.direction,
    )
    if not can_open:
        log.warning("Setup %s %s skipped: %s", setup.symbol, setup.direction, risk_block_reason)
        state["alerted"][setup.key] = time.time()
        return False, risk_block_reason

    is_fresh, freshness_msg = verify_market_data_freshness(setup.symbol, df=df, client=client, max_age_seconds=180.0)
    if not is_fresh:
        log.warning("%s on %s %s. Halting order trigger.", freshness_msg, setup.symbol, setup.direction)
        return False, freshness_msg

    macro_block = check_macro_event_block(buffer_pre_min=30, buffer_post_min=15)
    if macro_block.get("is_blocked"):
        log.warning("High-Impact Macro Event active: %s. Skipping setup execution on %s %s.",
                    macro_block.get("event_name"), setup.symbol, setup.direction)
        warn_msg = (
            f"⚠️ *SETUP BLOCKED BY MACRO EVENT BUFFER: {setup.symbol} ({setup.direction})*\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"• *Event:* `{macro_block.get('event_name')}` ({macro_block.get('timing')})\n"
            f"• *Reason:* _{macro_block.get('reason')}_\n"
            f"• *Policy:* Day Trader Rule enforces 30m pre-announcement block against high slippage.\n"
            f"━━━━━━━━━━━━━━━━━━━━"
        )
        send_telegram(warn_msg, parse_mode="Markdown")
        state["alerted"][setup.key] = time.time()
        return False, "Macro event active"

    closed_history = PAPER_BROKER.get_all_historical_closed_positions()
    is_tilt_locked, tilt_msg, _ = check_anti_tilt_lockout(closed_history)
    if is_tilt_locked:
        log.warning("Setup %s %s blocked by Anti-Tilt Guard: %s", setup.symbol, setup.direction, tilt_msg)
        state["alerted"][setup.key] = time.time()
        return False, tilt_msg

    cb_tripped, cb_msg = check_flash_crash_circuit_breaker(client=client)
    if cb_tripped:
        log.warning("Setup %s %s blocked by Circuit Breaker: %s", setup.symbol, setup.direction, cb_msg)
        return False, cb_msg

    corr_ok, corr_msg = check_correlation_risk(setup.symbol, setup.direction, PAPER_BROKER.get_open_positions())
    if not corr_ok:
        log.warning("Setup %s %s blocked by Correlation Guard: %s", setup.symbol, setup.direction, corr_msg)
        state["alerted"][setup.key] = time.time()
        return False, corr_msg

    spread_ok, spread_msg, _ = check_market_spread(setup.symbol, client=client, max_spread_pct=0.08)
    if not spread_ok:
        log.warning("Setup %s %s blocked by Spread Guard: %s", setup.symbol, setup.direction, spread_msg)
        state["alerted"][setup.key] = time.time()
        return False, spread_msg

    funding_ok, funding_msg, _ = check_funding_rate_gate(setup.symbol, setup.direction, client=client)
    if not funding_ok:
        log.warning("Setup %s %s blocked by Funding Rate Gate: %s", setup.symbol, setup.direction, funding_msg)
        state["alerted"][setup.key] = time.time()
        return False, funding_msg

    return True, None


def enrich_setup_intelligence(
    setup: Setup,
    now: datetime,
    df: Optional[pd.DataFrame] = None,
    client: Optional[BinanceClient] = None,
) -> None:
    """
    Enriches setup with quantitative simulations, AI insights, and visual evidence:
    - Monte Carlo statistical probability
    - Position risk sizing & dynamic multi-target exit plans
    - Whale derivatives & sentiment
    - Micro-timeframe 1m confirmation
    - Groq LLM structured grading
    - Cloudinary chart generation
    """
    # 1. Monte Carlo Simulation (10,000 runs)
    try:
        sim_results = run_monte_carlo_simulation(
            df if df is not None else [],
            entry_price=setup.entry,
            stop_loss=setup.stop,
            take_profit=setup.target,
            direction=setup.direction,
            simulations=10000,
        )
        setup.sim_data = sim_results
    except Exception as exc:
        log.warning("Time Machine Monte Carlo simulation failed: %s", exc)

    # 2. Risk Sizing & Multi-Target Exit Plan
    try:
        open_positions = PAPER_BROKER.get_open_positions()
        open_count = len(open_positions)
        today_loss = PAPER_BROKER.get_today_realized_loss_usd()
        weekend_mult = get_weekend_risk_multiplier()
        risk_data = RISK_MGR.calculate_position(
            entry=setup.entry,
            stop_loss=setup.stop,
            target=setup.target,
            symbol=setup.symbol,
            current_open_count=open_count,
            today_realized_loss=today_loss,
            risk_multiplier=weekend_mult,
        )
        setup.risk_data = risk_data
    except Exception as exc:
        log.warning("Risk budget calculation failed: %s", exc)

    try:
        exit_plan = generate_exit_plan(
            entry=setup.entry,
            stop_loss=setup.stop,
            direction=setup.direction,
            target=setup.target,
        )
        setup.exit_plan = exit_plan
    except Exception as exc:
        log.warning("Exit plan generation failed: %s", exc)

    # 3. Macro Sentiment & Whale Derivatives
    try:
        setup.macro_data = get_crypto_sentiment()
    except Exception:
        pass
    try:
        setup.whale_data = get_whale_derivatives_data(setup.symbol)
    except Exception:
        pass

    # 4. Micro-Timeframe (1m) Entry Confirmation
    if client:
        try:
            df_1m = client.klines(setup.symbol, "1m", 10)
            if df_1m is not None and len(df_1m) > 0:
                last_1m = df_1m.iloc[-1]
                m_check = check_micro_entry(
                    current_1m_candle=last_1m,
                    ob_low=setup.ob_low,
                    ob_high=setup.ob_high,
                    direction=setup.direction,
                )
                setup.micro_entry = m_check
                if m_check.get("status") == "TRIGGERED":
                    setup.confluence = f"🎯 1m Micro-Wick Confirmed | {setup.confluence or ''}".strip(" |")
        except Exception as exc:
            log.warning("Micro-entry 1m check failed: %s", exc)

    # 5. Groq AI Structured Insight
    ai_data = generate_ai_insight(setup, now)
    setup.ai_data = ai_data
    setup.ai_insight = format_ai_insight_text(ai_data) if ai_data else None

    # 6. Chart Generation & Upload
    chart_url = None
    if df is not None:
        pdo, pdh, pdl, pdc = get_daily_levels(client, setup.symbol) if client else (None, None, None, None)
        chart_url = generate_and_upload_chart(df, setup=setup, pdo=pdo, pdh=pdh, pdl=pdl, pdc=pdc)
    setup.chart_url = chart_url


def dispatch_setup_execution(setup: Setup, now: datetime, state: dict) -> Optional[str]:
    """
    Executes trade (Autonomous or Semi-Autonomous) and dispatches notifications:
    - Broker order placement (PaperBroker & DeltaTestnetBroker)
    - Telegram interactive buttons / alert photo
    - Google Sheets auditing
    """
    ai_data = setup.ai_data
    pick = ai_data.get("trade_pick", "YES - TAKE TRADE" if ai_data and ai_data.get("verdict") == "APPROVE" else "NO - SKIP TRADE") if ai_data else "N/A"
    pick_reason = ai_data.get("trade_pick_reason", ai_data.get("summary_rationale", "N/A")) if ai_data else "N/A"
    suggestion = ai_data.get("ai_suggestion_for_trade", ai_data.get("actionable_bias", "N/A")) if ai_data else "N/A"
    grade = ai_data.get("setup_grade", "N/A") if ai_data else "N/A"
    score = ai_data.get("confidence_score", "N/A") if ai_data else "N/A"
    regime = ai_data.get("market_regime", "N/A") if ai_data else "N/A"
    risk = ai_data.get("dynamic_risk", {}) if ai_data else {}
    dyn_entry = risk.get("suggested_entry", setup.entry) or setup.entry
    dyn_sl = risk.get("suggested_sl", setup.stop) or setup.stop
    dyn_tp = risk.get("suggested_tp", setup.target) or setup.target
    dyn_rr = risk.get("risk_reward_ratio", CFG.rr) or CFG.rr
    liq_target = ai_data.get("liquidity_target", "N/A") if ai_data else "N/A"
    actionable = ai_data.get("actionable_bias", "N/A") if ai_data else "N/A"

    is_high_conf = is_high_confidence_setup(ai_data, direction=setup.direction, sim_data=setup.sim_data)
    setup_status = f"Grade {grade} ({score}/100)" if ai_data else "Raw Strategy Setup"

    trade_id = f"{setup.symbol}_{int(time.time())}"
    exec_mode = get_execution_mode()
    auto_executed = False
    reply_markup = None

    if setup.exit_plan and setup.risk_data and setup.risk_data.get("status") == "PASS":
        registered = PAPER_BROKER.register_pending_setup(
            trade_id=trade_id,
            symbol=setup.symbol,
            direction=setup.direction,
            timeframe=setup.timeframe,
            entry_price=float(dyn_entry),
            stop_loss=float(dyn_sl),
            target=float(dyn_tp),
            quantity=setup.risk_data.get("quantity", 1.0),
            max_loss_usd=setup.risk_data.get("max_loss_usd", 20.0),
            exit_plan=setup.exit_plan,
            ai_grade=grade,
            sim_win_prob=setup.sim_data.get("target_win_prob", "N/A") if setup.sim_data else "N/A",
        )
        if registered:
            score_num = float(score) if str(score).replace(".", "").isdigit() else 0.0
            min_exec_conf = float(load_adaptive_config().get("min_confidence_score", 75.0))
            is_valid_grade_for_dir = any(g in str(grade) for g in ("Grade A", "Grade A+", "A", "A+")) if setup.direction == "LONG" else any(g in str(grade) for g in ("Grade A", "Grade A+", "Grade B", "Grade B+", "A", "A+", "B", "B+"))
            if exec_mode == "AUTONOMOUS" and is_high_conf and score_num >= min_exec_conf and is_valid_grade_for_dir:
                trade = PAPER_BROKER.approve_trade(trade_id)
                if trade and trade.get("status") != "BLOCKED":
                    DELTA_BROKER.execute_approved_trade(trade)
                    auto_executed = True
                    reply_markup = None
                    log.info("🤖 AUTONOMOUS ZERO-TOUCH EXECUTION: %s %s trade_id=%s executed on broker", setup.symbol, setup.direction, trade_id)
                else:
                    reply_markup = None
            else:
                reply_markup = {
                    "inline_keyboard": [
                        [
                            {"text": "🟢 Approve Paper Trade", "callback_data": f"paper_approve_{trade_id}"},
                            {"text": "🔴 Reject / Skip", "callback_data": f"paper_reject_{trade_id}"},
                        ]
                    ]
                }

    msg = format_alert(setup, now, is_high_conf=is_high_conf)
    if auto_executed:
        msg = "🤖 *AUTONOMOUS ZERO-TOUCH TRADE EXECUTED (AI FULL AUTONOMY)*\n⚡ _Order executed immediately based on Grade A/A+ criteria_\n\n" + msg
    sent = send_telegram_chart_alert(msg, photo_url=setup.chart_url, parse_mode="Markdown", reply_markup=reply_markup)
    if not sent and telegram_configured():
        sent = send_telegram(msg, reply_markup=reply_markup)
        if not sent:
            log.warning("Alert for %s (%s) not delivered - will retry next cycle.", setup.symbol, setup.timeframe)
            return None

    state["alerted"][setup.key] = time.time()
    desc = f"{setup.symbol} {setup.direction} ({setup.timeframe}) @ {fmt_price(setup.price)}"
    if ai_data and "setup_grade" in ai_data:
        desc += f" [Pick: {pick} | Grade {grade}]"
    state["stats"]["alerts"].append(desc)

    queue_row(state, "Alerts", [
        fmt_ts(now), setup.symbol, setup.timeframe, setup.direction,
        f"Liquidity Sweep + OB Retest [{setup_status}]",
        round(setup.price, 6), round(setup.sweep_level, 6), round(setup.ob_low, 6),
        round(setup.ob_high, 6), round(float(dyn_entry), 6), round(float(dyn_sl), 6), round(float(dyn_tp), 6),
        setup.confluence or "Standard",
        pick, pick_reason, suggestion,
        grade, score, regime,
        round(float(dyn_entry), 6), round(float(dyn_sl), 6), round(float(dyn_tp), 6), dyn_rr,
        setup.chart_url or "N/A",
    ])

    queue_row(state, "AI Trade Suggestions", [
        fmt_ts(now), setup.symbol, setup.timeframe, setup.direction, round(setup.price, 6),
        pick, pick_reason, suggestion,
        grade, score, regime,
        round(float(dyn_entry), 6), round(float(dyn_sl), 6), round(float(dyn_tp), 6), dyn_rr,
        liq_target, actionable,
        setup.chart_url or "N/A",
    ])
    return desc


def handle_setup(setup: Setup, now: datetime, state: dict, df: Optional[pd.DataFrame] = None, client: Optional[BinanceClient] = None) -> Optional[str]:
    """
    Decoupled Orchestrator for Setup Processing (Fix 1: Split God Node):
    1. Guard Validation (7 Institutional Guards + 180s Stale Filter)
    2. Intelligence Enrichment (Groq, Monte Carlo, Chart, Macro, Whales)
    3. Execution & Notification Dispatch (Paper/Delta broker, Telegram, Sheets)
    """
    try:
        log.info("SETUP %s %s (%s) | price %s | OB %s-%s", setup.symbol, setup.direction, setup.timeframe,
                 fmt_price(setup.price), fmt_price(setup.ob_low), fmt_price(setup.ob_high))

        passed, block_reason = validate_setup_guards(setup, state, df=df, client=client)
        if not passed:
            return None

        enrich_setup_intelligence(setup, now, df=df, client=client)

        desc = dispatch_setup_execution(setup, now, state)
        return desc
    except Exception as exc:
        log.exception("Setup %s %s processing failed, continuing scan cycle: %s", setup.symbol, setup.direction, exc)
        state["alerted"][setup.key] = time.time()
        return None


def run_cycle(client: BinanceClient, sheets: Optional[SheetsLogger], state: dict, health: dict) -> None:
    if not SCANNING_ACTIVE.is_set():
        return
    now = datetime.now(LOCAL_TZ)
    roll_day_if_needed(state, now, client=client)
    # Issue 6 Fix: Adaptive Tuner Closed-Loop - reload dynamic config every scan cycle
    try:
        apply_adaptive_config_to_strategy(CFG)
    except Exception:
        pass
    stats = state["stats"]
    stats["scans"] += 1

    prices: Dict[str, float] = {}
    triggered: List[str] = []
    errors = 0

    for sym in SYMBOLS:
        if STOP.is_set() or not SCANNING_ACTIVE.is_set():
            break
        try:
            price = client.price(sym)
            prices[sym] = price
            update_symbol_stats(stats, sym, price)

            # 1. Fetch candles across all configured timeframes
            tf_dfs: Dict[str, pd.DataFrame] = {}
            for tf in TIMEFRAMES:
                try:
                    df = client.klines(sym, tf, KLINE_LIMIT)
                    tf_dfs[tf] = df
                except BinanceError as exc:
                    log.warning("%s (%s): %s", sym, tf, exc)
                STOP.wait(0.05)

            # 2. Compute Universal Multi-Timeframe Trend Consensus (Daily + 4h)
            htf_parts = []
            trend_tf = os.getenv("TREND_TIMEFRAME", "4h")
            df_htf = tf_dfs.get(trend_tf, tf_dfs.get("4h"))
            htf_trend_4h = get_htf_trend(sym, timeframe=trend_tf, df=df_htf, client=client)

            for htf in ("4h", "1h"):
                if htf in tf_dfs:
                    tr = compute_trend(tf_dfs[htf])
                    ico = "🟢" if "BULL" in tr else "🔴" if "BEAR" in tr else "🟡"
                    htf_parts.append(f"{htf} {ico} {tr}")
            htf_summary = " | ".join(htf_parts) if htf_parts else None

            # 3. Detect Liquidity Sweep + OB + FVG Retest setups across all timeframes
            trend_filter_on = os.getenv("TREND_FILTER_ENABLED", "true").lower() == "true"
            for tf, df in tf_dfs.items():
                for setup in detect_setup(df, sym, price, CFG, tf):
                    # Step 0: Universal Trend Consensus Filter check
                    if trend_filter_on:
                        if htf_trend_4h == "RANGE":
                            log.info("🚫 Filtered %s %s setup on %s - Universal Trend is RANGE", sym, setup.direction, tf)
                            continue
                        elif htf_trend_4h == "BULLISH" and setup.direction in ("SHORT", "SELL"):
                            log.info("🚫 Filtered %s SHORT setup on %s (%s) - Universal Trend is BULLISH", sym, tf, trend_tf)
                            continue
                        elif htf_trend_4h == "BEARISH" and setup.direction in ("LONG", "BUY"):
                            log.info("🚫 Filtered %s LONG setup on %s (%s) - Universal Trend is BEARISH", sym, tf, trend_tf)
                            continue
                    setup.htf_bias = htf_summary
                    if htf_summary:
                        if setup.direction == "LONG":
                            if "BULL" in htf_summary and "BEAR" not in htf_summary:
                                setup.confluence = "⚡ High Probability (Aligned with HTF Bull Trend)"
                            elif "BEAR" in htf_summary and "BULL" not in htf_summary:
                                setup.confluence = "⚠️ Counter-Trend Retracement (HTF is Bearish)"
                            else:
                                setup.confluence = "⚖️ Mixed HTF Alignment"
                        else:  # SHORT
                            if "BEAR" in htf_summary and "BULL" not in htf_summary:
                                setup.confluence = "⚡ High Probability (Aligned with HTF Bear Trend)"
                            elif "BULL" in htf_summary and "BEAR" not in htf_summary:
                                setup.confluence = "⚠️ Counter-Trend Retracement (HTF is Bullish)"
                            else:
                                setup.confluence = "⚖️ Mixed HTF Alignment"
                    elif tf in ("4h", "1h"):
                        setup.confluence = "💎 HTF Setup"

                    if setup.key in state["alerted"]:
                        continue
                    desc = handle_setup(setup, now, state, df=df, client=client)
                    if desc:
                        triggered.append(desc)
        except BinanceError as exc:
            errors += 1
            stats["errors"] += 1
            log.warning("%s: %s", sym, exc)
        except Exception:                # never let one symbol kill the cycle
            errors += 1
            stats["errors"] += 1
            log.exception("%s: unexpected error", sym)
        STOP.wait(0.2)                   # gentle pacing between symbols

    # --- health monitoring: warn via Telegram if everything keeps failing ----------
    if SYMBOLS and errors == len(SYMBOLS):
        health["fails"] += 1
        if health["fails"] == 6 and not health["notified"]:
            send_telegram("⚠️ trader_bot: all Binance requests have failed for 6 cycles in a row. Still retrying.")
            health["notified"] = True
    else:
        if health["notified"]:
            send_telegram("✅ trader_bot: data feed recovered.")
        health["fails"], health["notified"] = 0, False

    status = "OK" if errors == 0 else f"PARTIAL ({errors} error(s))"
    log.info("Cycle done | %s | %s | triggered: %s", status,
             ", ".join(f"{s} {fmt_price(p)}" for s, p in prices.items()) or "no prices",
             ", ".join(triggered) or "none")

    if LOG_EVERY_CYCLE:
        queue_row(state, "Scan Log", [
            fmt_ts(now), ", ".join(SYMBOLS),
            " | ".join(f"{s}:{fmt_price(p)}" for s, p in prices.items()),
            ", ".join(triggered) or "None", status,
        ])

    # Day Trader Skill: Check open paper positions against latest prices
    if prices:
        try:
            # Institutional Stale Trade TTL Guard (capital recycling for trades in chop > 4h with < 0.5R)
            for tid, pos in list(PAPER_BROKER.get_open_positions().items()):
                sym = pos.get("symbol")
                cur_p = prices.get(sym)
                if cur_p and cur_p > 0:
                    is_stale, stale_reason = check_stale_trade_ttl(pos, cur_p)
                    if is_stale:
                        log.info("Stale Trade TTL Triggered on %s: %s", tid, stale_reason)
                        early_ev = PAPER_BROKER.close_position_early(tid, cur_p, reason=stale_reason)
                        if early_ev:
                            send_telegram(early_ev["message"], parse_mode="Markdown")

            paper_events = PAPER_BROKER.update_positions(prices)
            for pe in paper_events:
                send_telegram(pe["message"], parse_mode="Markdown")
                if pe.get("type") in ("TP3_HIT", "STOP_HIT", "BE_HIT", "STALE_ALERT"):
                    td = pe.get("trade_data", {})
                    queue_row(state, "Paper Trading PnL", [
                        fmt_ts(now),
                        pe.get("trade_id", "N/A"),
                        pe.get("symbol", "N/A"),
                        pe.get("direction", "N/A"),
                        round(float(td.get("entry_price", 0)), 6),
                        round(float(pe.get("exit_price", 0)), 6),
                        td.get("quantity", 0),
                        round(float(pe.get("total_pnl_usd", 0)), 2),
                        round(float(pe.get("realized_r", 0)), 2),
                        pe.get("exit_reason", "N/A"),
                        f"{int((time.time() - float(td.get('opened_at', time.time()))) // 60)} mins",
                    ])
        except Exception as p_exc:
            log.warning("Paper position update error: %s", p_exc)

    flush_sheet_queue(state, sheets)
    save_state(state)
    update_daemon_heartbeat(status="ACTIVE")


# =============================================================================
# TELEGRAM ON-DEMAND INTERACTIVE LISTENER (/start, /scan, /status)
# =============================================================================
def generate_daily_bias_screener(client: BinanceClient) -> str:
    """
    Day Trader Skill: Multi-Pair Daily Bias Screener Table (/screener, /bias).
    Evaluates 4H Structure, Daily Bias (Price vs PDH/PDL),
    and Nearest Liquidity Targets for all monitored pairs.
    """
    lines = [
        "📊 *INSTITUTIONAL MULTI-PAIR DAILY BIAS SCREENER*",
        f"📅 Time: `{datetime.now(LOCAL_TZ).strftime('%Y-%m-%d %H:%M %Z')}`",
        "━━━━━━━━━━━━━━━━━━━━",
    ]

    for sym in SYMBOLS:
        try:
            cur_price = client.price(sym)
            pdo, pdh, pdl, pdc = get_daily_levels(client, sym)
            df_4h = client.klines(sym, "4h", 40)
            trend_4h = compute_trend(df_4h) if df_4h is not None else "NEUTRAL"

            # Determine Daily Bias relative to PDH / PDL
            if pdh and cur_price > pdh:
                bias = "🟢 LONG (Above PDH - Expansion)"
                target = "Equal Highs / HTF Resistance"
                status = "Watching 15m/5m OB Retest"
            elif pdl and cur_price < pdl:
                bias = "🔴 SHORT (Below PDL - Discount Sweep)"
                target = "Equal Lows / HTF Support"
                status = "Watching 15m/5m OB Retest"
            elif pdh and pdl:
                mid = (pdh + pdl) / 2
                if cur_price >= mid:
                    bias = "🟡 PREMIUM (Above 50% Equilibrium)"
                    target = f"PDH `${pdh:,.2f}`"
                else:
                    bias = "🟢 DISCOUNT (Below 50% Equilibrium)"
                    target = f"PDL `${pdl:,.2f}`"
                status = "Range-Bound Setup Hunt"
            else:
                bias = "NEUTRAL"
                target = "Local Equilibrium"
                status = "Active Scanning"

            t_ico = "🟢" if "BULL" in trend_4h else ("🔴" if "BEAR" in trend_4h else "🟡")
            pdh_str = f"${pdh:,.2f}" if pdh else "N/A"
            pdl_str = f"${pdl:,.2f}" if pdl else "N/A"
            lines.append(
                f"🔹 *{sym}* | Price: `${cur_price:,.2f}`\n"
                f"  • *4H Trend:* {t_ico} `{trend_4h}`\n"
                f"  • *Daily Bias:* {bias}\n"
                f"  • *Nearest Target:* {target}\n"
                f"  • *PDH / PDL:* `{pdh_str}` / `{pdl_str}`\n"
                f"  • *Status:* _{status}_\n"
            )
        except Exception as exc:
            lines.append(f"🔹 *{sym}*: Data unavailable ({scrub(exc)})\n")

    lines.append("━━━━━━━━━━━━━━━━━━━━")
    lines.append("💡 _Tip: Use /paper for virtual positions or /whales for Open Interest flow._")
    return "\n".join(lines)


def handle_telegram_whales(chat_id: str) -> None:
    """Day Trader Skill: Real-time Whale Derivatives Flow & Open Interest."""
    send_telegram_chat_action(chat_id, action="typing")
    lines = [
        "🌊 *SMART MONEY & WHALE DERIVATIVES FLOW REPORT*",
        "━━━━━━━━━━━━━━━━━━━━",
    ]
    for sym in SYMBOLS:
        try:
            w = get_whale_derivatives_data(sym)
            oi_str = f"{w['open_interest']:,.0f}" if w['open_interest'] > 0 else "Spot Only / N/A"
            lines.append(
                f"🔹 *{sym}*\n"
                f"  • *Top Trader Ratio:* `{w['top_traders_long_pct']} Long` vs `{w['top_traders_short_pct']} Short`\n"
                f"  • *Open Interest:* `{oi_str}` contracts\n"
                f"  • *Assessment:* _{w['flow_summary']}_\n"
            )
        except Exception as exc:
            lines.append(f"🔹 *{sym}*: Derivatives flow unavailable ({scrub(exc)})\n")
    lines.append("━━━━━━━━━━━━━━━━━━━━")
    lines.append("💡 _Source: Binance Futures Public Derivatives Feed_")
    send_telegram("\n".join(lines), chat_id=chat_id, parse_mode="Markdown")


def handle_telegram_sentiment(chat_id: str) -> None:
    """Day Trader Skill: Macro Economic & Crypto Sentiment Filter."""
    send_telegram_chat_action(chat_id, action="typing")
    sent = get_crypto_sentiment()
    score = sent.get("score", 50)
    classification = sent.get("classification", "Neutral")
    advice = sent.get("advice", "")

    bars = int(score / 10)
    meter = "🟩" * min(bars, 5) + "🟨" * max(0, min(bars - 5, 2)) + "🟥" * max(0, bars - 7)

    msg = (
        "🧠 *CRYPTO MARKET SENTIMENT & MACRO REGIME*\n"
        "━━━━━━━━━━━━━━━━━━━━\n"
        f"• *Fear & Greed Index:* `{score}/100` ({classification})\n"
        f"• *Gauge:* [{meter}]\n"
        f"• *Institutional Policy:* _{advice}_\n\n"
        "🛡️ *Risk Filter Rules:*\n"
        "• *Score < 25 (Extreme Fear):* High-probability liquidity sweep bounces favored.\n"
        "• *Score > 75 (Extreme Greed):* Avoid late-breakout chasing; beware long liquidation flushes.\n"
        "• *High-Impact USD Macro Events:* Bot blocks new setups 30m before CPI / FOMC.\n"
        "━━━━━━━━━━━━━━━━━━━━"
    )
    send_telegram(msg, chat_id=chat_id, parse_mode="Markdown")


def handle_telegram_start(client: BinanceClient, sheets: Optional[SheetsLogger], state: dict, chat_id: str, is_activity_report: bool = False) -> None:
    now = datetime.now(LOCAL_TZ)
    send_telegram_chat_action(chat_id, action="typing")

    market_raw = []
    prices_summary = []
    triggered = []
    mtf_trends = []

    # 1. Fetch 24h ticker data and multi-timeframe candles
    for sym in SYMBOLS:
        if STOP.is_set():
            break
        try:
            data_24h = client._get("/api/v3/ticker/24hr", {"symbol": sym})
            price = float(data_24h.get("lastPrice", 0))
            high = float(data_24h.get("highPrice", 0))
            low = float(data_24h.get("lowPrice", 0))
            chg = float(data_24h.get("priceChangePercent", 0))

            price_str = f"${price:,.4f}" if price < 10 else f"${price:,.2f}"
            high_str = f"${high:,.4f}" if high < 10 else f"${high:,.2f}"
            low_str = f"${low:,.4f}" if low < 10 else f"${low:,.2f}"

            prices_summary.append(f"{sym}:{fmt_price(price)}")

            # Multi-timeframe trend & setup check
            sym_tfs = []
            tf_dfs = {}
            for tf in TIMEFRAMES:
                try:
                    df = client.klines(sym, tf, KLINE_LIMIT)
                    tf_dfs[tf] = df
                    tr = compute_trend(df)
                    ico = "🟢" if "BULL" in tr else "🔴" if "BEAR" in tr else "🟡"
                    sym_tfs.append(f"{tf} {ico}")
                except Exception as exc:
                    log.warning("%s (%s): on-demand kline fetch failed: %s", sym, tf, exc)
                STOP.wait(0.05)

            if sym_tfs:
                mtf_trends.append(f"• *{sym}*: " + " | ".join(sym_tfs))

            # Confluence check for setups (Universal Trend Consensus)
            htf_parts = []
            trend_tf = os.getenv("TREND_TIMEFRAME", "4h")
            df_htf = tf_dfs.get(trend_tf, tf_dfs.get("4h"))
            htf_trend_4h = get_htf_trend(sym, timeframe=trend_tf, df=df_htf, client=client)

            for htf in ("4h", "1h"):
                if htf in tf_dfs:
                    tr = compute_trend(tf_dfs[htf])
                    ico = "🟢" if "BULL" in tr else "🔴" if "BEAR" in tr else "🟡"
                    htf_parts.append(f"{htf} {ico} {tr}")
            htf_summary = " | ".join(htf_parts) if htf_parts else None

            # Detect any active setups
            sym_setups = []
            trend_filter_on = os.getenv("TREND_FILTER_ENABLED", "true").lower() == "true"
            for tf, df in tf_dfs.items():
                try:
                    for setup in detect_setup(df, sym, price, CFG, tf):
                        if trend_filter_on:
                            if htf_trend_4h == "RANGE":
                                continue
                            elif htf_trend_4h == "BULLISH" and setup.direction in ("SHORT", "SELL"):
                                continue
                            elif htf_trend_4h == "BEARISH" and setup.direction in ("LONG", "BUY"):
                                continue
                        setup.htf_bias = htf_summary
                        desc = f"{setup.symbol} {setup.direction} ({tf}) @ {fmt_price(setup.price)}"
                        triggered.append(desc)
                        sym_setups.append(setup)
                except Exception as exc:
                    log.warning("%s (%s): setup check failed: %s", sym, tf, exc)

            primary_df = tf_dfs.get("15m")
            if primary_df is None and tf_dfs:
                primary_df = next(iter(tf_dfs.values()), None)

            market_raw.append({
                "sym": sym,
                "price": price,
                "high": high,
                "low": low,
                "chg": chg,
                "price_str": price_str,
                "high_str": high_str,
                "low_str": low_str,
                "htf_summary": htf_summary,
                "setups": sym_setups,
                "df_primary": primary_df,
                "tf_dfs": tf_dfs,
            })
        except Exception as exc:
            log.warning("Error fetching on-demand data for %s: %s", sym, exc)
        STOP.wait(0.1)

    # 2. Generate Real AI Trade Picks & Suggestions via Groq batch analysis
    ai_batch = generate_market_ai_suggestions_batch([
        {
            "symbol": item["sym"],
            "price": item["price"],
            "high": item["high"],
            "low": item["low"],
            "chg": item["chg"],
            "trend": item["htf_summary"] or ("BULLISH" if item["chg"] >= 0 else "BEARISH")
        }
        for item in market_raw
    ])

    # 3. Generate Live Chart Images via Cloudinary for ALL Monitored Symbols
    sym_chart_urls: Dict[str, str] = {}
    report_chart_url = None

    for item in market_raw:
        sym = item["sym"]
        sym_chart = None

        # If a Liquidity Sweep setup was detected for this symbol, render the setup chart
        for s in item["setups"]:
            s_tf = s.timeframe
            s_df = item.get("tf_dfs", {}).get(s_tf)
            if s_df is not None:
                s_pdo, s_pdh, s_pdl, s_pdc = get_daily_levels(client, s.symbol)
                s.chart_url = generate_and_upload_chart(s_df, setup=s, pdo=s_pdo, pdh=s_pdh, pdl=s_pdl, pdc=s_pdc)
                if s.chart_url:
                    sym_chart = s.chart_url
                    if not report_chart_url:
                        report_chart_url = s.chart_url
                    break

        # If no setup triggered for this symbol, render its real-time multi-timeframe structure chart with PD-OHLC!
        if not sym_chart:
            sym_df = item.get("df_primary")
            if sym_df is None:
                try:
                    sym_df = client.klines(sym, "15m", 65)
                except Exception:
                    pass
            if sym_df is not None:
                pdo, pdh, pdl, pdc = get_daily_levels(client, sym)
                sym_chart = generate_and_upload_chart(
                    sym_df,
                    symbol=sym,
                    timeframe="15m",
                    support=item.get("low"),
                    resistance=item.get("high"),
                    pdo=pdo,
                    pdh=pdh,
                    pdl=pdl,
                    pdc=pdc,
                )

        if sym_chart:
            sym_chart_urls[sym] = sym_chart
            if not report_chart_url:
                report_chart_url = sym_chart

    # Select the most volatile/top moving symbol for the featured Telegram report photo if no active setup triggered
    if not report_chart_url and market_raw:
        top_item = max(market_raw, key=lambda it: abs(it.get("chg", 0.0)))
        report_chart_url = sym_chart_urls.get(top_item["sym"])

    if is_activity_report:
        status_str = "🟢 ACTIVE & SCANNING 24/7" if SCANNING_ACTIVE.is_set() else "🛑 PAUSED (Band)"
        stats = state.get("stats", {})
        total_scans = stats.get("scans", 0)
        total_alerts = len(stats.get("alerts", []))
        lines = [
            "🤖 *BOT LIVE ACTIVITY & ANALYSIS REPORT*",
            "━━━━━━━━━━━━━━━━━━━━━━━━━━━━",
            "📌 *Sawaal:* _What are you doing? / Kya kar rahe ho?_",
            "",
            f"⚡ *Bot Status:* {status_str}",
            f"🕒 *Current Time:* {fmt_ts(now)}",
            f"⏱️ *Scan Interval:* Har {SCAN_INTERVAL} seconds me automated scan",
            f"🎯 *Strategy:* Liquidity Sweep + Displacement (MSS) + Order Block Retest",
            f"🧠 *AI Engine:* Groq `{GROQ_MODEL}` (Market Regime + Dynamic ATR SL/TP)",
            "",
            "📋 *Abhi Kya Kaam Ho Raha Hai:*",
            f"1. *Multi-Asset Monitor:* 7 assets ({', '.join(SYMBOLS)}) par 24/7 tracking chal rahi hai.",
            f"2. *Multi-Timeframe Scan:* {', '.join(TIMEFRAMES)} candles par liquidity grab aur OB zones detect ho rahe hain.",
            "3. *Groq AI Filtering:* Weak setups (< Grade B+) ko suppress karke sirf high-probability trades filter kiye ja rahe hain.",
            "4. *Google Sheets Sync:* Har alert aur AI suggestion live Google Sheet me cloud-logged ho raha hai.",
            "",
            "📈 *Aaj Ki Activity Stats:*",
            f"• Total Scan Cycles: `{total_scans}`",
            f"• High-Probability Alerts: `{total_alerts}`",
            f"• Google Sheets Connected: `{'YES ✅' if SHEETS_ON else 'NO ❌'}`",
            "",
            "📊 *Live Market Snapshot & Current AI Picks:*"
        ]
    else:
        lines = [
            "📊 *MULTI-TIMEFRAME SCANNER & AI TRADE SUGGESTIONS*",
            "",
            f"🕒 *Time:* {fmt_ts(now)}",
            f"⏱️ *Active Timeframes:* {', '.join(TIMEFRAMES)}",
            "",
            "🤖 *AI Trade Picks & Suggestions for All Monitored Assets:*"
        ]

    market_rows = []
    for item in market_raw:
        sym = item["sym"]
        price = item["price"]
        high = item["high"]
        low = item["low"]
        chg = item["chg"]
        htf_summary = item["htf_summary"]
        sym_setups = item["setups"]

        ai_item = ai_batch.get(sym, {})
        ai_pick = ai_item.get("trade_pick", "BUY ON DIP (LONG)" if chg > 1 else "WAIT / NEUTRAL")
        ai_sugg = ai_item.get("ai_suggestion", f"24h change {chg:+.2f}%. Await key support retest.")

        # If a live Liquidity Sweep setup was detected, prioritize that setup
        if sym_setups:
            s = sym_setups[0]
            ai_pick = f"YES - {s.direction} ({s.timeframe})"
            ai_sugg = f"Liquidity sweep at {fmt_price(s.sweep_level)}. Retest in OB zone ({fmt_price(s.ob_low)} - {fmt_price(s.ob_high)}). Entry {fmt_price(s.entry)}, SL {fmt_price(s.stop)}, TP {fmt_price(s.target)}."

        chart_link_md = f" • [📊 Chart]({sym_chart_urls[sym]})" if sym in sym_chart_urls else ""
        lines.append(f"• *{sym}*: `{item['price_str']}` ({chg:+.2f}%) | 🤖 *Pick:* `{ai_pick}`{chart_link_md}")
        lines.append(f"  💡 *AI Suggestion:* _{ai_sugg}_")

        market_rows.append([
            now.strftime("%Y-%m-%d %H:%M:%S"),
            sym,
            item["price_str"],
            item["high_str"],
            item["low_str"],
            f"{chg:+.2f}%",
            "BULLISH" if chg >= 0 else "BEARISH",
            "ACTIVE SCANNING",
            ai_pick,
            ai_sugg
        ])

        sym_chart = sym_chart_urls.get(sym, report_chart_url or "N/A")

        # Also queue directly into dedicated "AI Trade Suggestions" Google Sheet tab!
        queue_row(state, "AI Trade Suggestions", [
            fmt_ts(now), sym, "LIVE SCAN (15m/1h/4h)", "OVERVIEW", round(price, 6),
            ai_pick, f"24h change {chg:+.2f}%, Trend: {htf_summary or 'Neutral'}",
            ai_sugg, "A" if "YES" in ai_pick else "B", 75, htf_summary or "RANGING",
            round(price, 6), round(low, 6), round(high, 6), "2.0R",
            f"24h High: ${high:,.2f}", f"Key Support: ${low:,.2f} | Key Resistance: ${high:,.2f}",
            sym_chart
        ])

        # If any setups triggered, also log to Alerts tab
        for s in sym_setups:
            queue_row(state, "Alerts", [
                fmt_ts(now), s.symbol, s.timeframe, s.direction, "Liquidity Sweep + OB Retest",
                round(s.price, 6), round(s.sweep_level, 6), round(s.ob_low, 6),
                round(s.ob_high, 6), round(s.entry, 6), round(s.stop, 6), round(s.target, 6),
                s.confluence or "Standard",
                ai_pick, "On-demand sweep detected", ai_sugg,
                "A", 80, htf_summary or "RANGING",
                round(s.entry, 6), round(s.stop, 6), round(s.target, 6), CFG.rr,
                s.chart_url or sym_chart or "N/A"
            ])

    if mtf_trends:
        lines.append("")
        lines.append("🌐 *Multi-Timeframe Trend Matrix (EMA Structure):*")
        lines.extend(mtf_trends)

    lines.append("")
    lines.append("🎯 *Active Setups / Signals:*")
    if triggered:
        for t in triggered:
            lines.append(f"🚨 *{t}*")
    else:
        if is_activity_report:
            lines.append(f"• Abhi koi live sweep trigger nahi hua hai across {', '.join(TIMEFRAMES)}. Market actively monitor ho rahi hai aur next optimal order block retest ka wait chal raha hai.")
        else:
            lines.append(f"• No active sweep trigger right now across {', '.join(TIMEFRAMES)}. Follow AI suggestions above.")

    sheets_status = "Google Sheets Logging OFF"
    if sheets:
        try:
            sheets.update_sheet1(market_rows)
            queue_row(state, "Scan Log", [
                fmt_ts(now), ", ".join(SYMBOLS),
                " | ".join(prices_summary),
                ", ".join(triggered) or "None",
                "ACTIVITY REPORT" if is_activity_report else "TELEGRAM ON-DEMAND",
            ])
            flush_sheet_queue(state, sheets)
            save_state(state)
            sheets_status = "Google Sheet (Sheet1 & AI Trade Suggestions) Updated ✅"
        except Exception as exc:
            log.warning("On-demand sheet update failed: %s", exc)
            sheets_status = "Google Sheet update failed"

    if report_chart_url:
        lines.append("")
        lines.append(f"🖼️ *Live Candlestick Chart:* [View High-Res Chart Image]({report_chart_url})")

    target_sym = "BTCUSDT" if "BTCUSDT" in SYMBOLS else SYMBOLS[0]
    lines.append(f"📈 *Live TradingView Chart:* [Open {target_sym} on TradingView](https://www.tradingview.com/chart/?symbol=BINANCE:{target_sym})")

    lines.append("")
    sheet_url = get_sheet_link()
    if sheet_url:
        lines.append(f"📊 *Google Sheet:* [Open Live Sheet & Audit Log]({sheet_url})")
    lines.append(f"📋 *Sheet Status:* {sheets_status}")
    status_indicator = "🟢 Analysis Active 24/7 (Send 'end' to pause)" if SCANNING_ACTIVE.is_set() else "🛑 Analysis Paused (Send 'start' to resume)"
    lines.append(f"🤖 *Status:* {status_indicator}")

    if is_activity_report:
        lines.append("")
        lines.append("💡 *Quick Actions:*")
        lines.append("• Send `end` - Analysis pause karne ke liye")
        lines.append("• Send `start` - Analysis resume / live sync karne ke liye")
        lines.append("• Send `/scan` - Instant sweep scan ke liye")

    msg_text = "\n".join(lines)
    send_telegram_chart_alert(msg_text, photo_url=report_chart_url, chat_id=chat_id, parse_mode="Markdown")


def handle_telegram_charts(client: BinanceClient, chat_id: str, requested_sym: Optional[str] = None) -> None:
    """
    Generates and sends live institutional charts for all monitored symbols (or a requested symbol)
    directly to Telegram, along with each symbol's:
      - Exact Previous 1-Day Candle OHLC levels (PDH, PDL, PDO, PDC)
      - Groq AI Trade Decision / Pick (YES/NO/BUY/WAIT)
      - Actionable Groq AI Suggestion for Trade
    """
    targets = [requested_sym] if (requested_sym and requested_sym in SYMBOLS) else SYMBOLS
    sym_count = len(targets)
    if sym_count > 1:
        send_telegram(
            f"🖼️ *Sabhi {sym_count} symbols ke live charts, PD-OHLC levels aur Groq AI Trade Suggestions taiyar ho rahe hain... Ek pal rukhein!*",
            chat_id=chat_id,
            parse_mode="Markdown",
        )
    else:
        send_telegram(
            f"🖼️ *{targets[0]} ka live chart, PD-OHLC levels aur AI suggestion taiyar ho raha hai...*",
            chat_id=chat_id,
            parse_mode="Markdown",
        )

    # 1. Pre-fetch market data & daily levels to generate batch Groq AI suggestions
    market_items = []
    symbol_data = {}
    for sym in targets:
        if STOP.is_set():
            break
        try:
            try:
                data_24h = client._get("/api/v3/ticker/24hr", {"symbol": sym})
                price = float(data_24h.get("lastPrice", 0))
                high = float(data_24h.get("highPrice", 0))
                low = float(data_24h.get("lowPrice", 0))
                chg = float(data_24h.get("priceChangePercent", 0))
            except Exception:
                price = client.price(sym)
                high, low, chg = price, price, 0.0

            pdo, pdh, pdl, pdc = get_daily_levels(client, sym)
            item = {
                "symbol": sym,
                "price": price,
                "high": high,
                "low": low,
                "chg": chg,
                "pdo": pdo,
                "pdh": pdh,
                "pdl": pdl,
                "pdc": pdc,
                "trend": "BULLISH" if chg >= 0 else "BEARISH",
            }
            market_items.append(item)
            symbol_data[sym] = item
        except Exception as exc:
            log.warning("Could not pre-fetch data for %s: %s", sym, exc)

    # 2. Generate Real AI Trade Picks & Suggestions via Groq batch analysis
    ai_batch = generate_market_ai_suggestions_batch(market_items) if market_items else {}

    # 3. Render and dispatch individual chart alerts
    sent_count = 0
    for sym in targets:
        if STOP.is_set():
            break
        try:
            item = symbol_data.get(sym)
            if not item:
                continue

            price = item["price"]
            high = item["high"]
            low = item["low"]
            chg = item["chg"]
            pdo = item["pdo"]
            pdh = item["pdh"]
            pdl = item["pdl"]
            pdc = item["pdc"]

            price_str = f"${price:,.4f}" if price < 10 else f"${price:,.2f}"
            high_str = f"${high:,.4f}" if high < 10 else f"${high:,.2f}"
            low_str = f"${low:,.4f}" if low < 10 else f"${low:,.2f}"

            # Fetch 15m candles
            df = client.klines(sym, "15m", 65)
            if df is None or len(df) < 10:
                log.warning("Not enough candles to generate chart for %s", sym)
                continue

            # Generate high-precision institutional chart
            chart_url = generate_and_upload_chart(
                df,
                symbol=sym,
                timeframe="15m",
                support=low,
                resistance=high,
                pdo=pdo,
                pdh=pdh,
                pdl=pdl,
                pdc=pdc,
            )

            # AI trade decision and suggestion
            ai_item = ai_batch.get(sym, {})
            ai_pick = ai_item.get(
                "trade_pick",
                "BUY ON DIP (LONG)" if chg > 0.5 else "SELL ON RALLY (SHORT)" if chg < -0.5 else "WAIT / NEUTRAL"
            )
            ai_sugg = ai_item.get(
                "ai_suggestion",
                f"24h change {chg:+.2f}%. Monitor PDH ({fmt_price(pdh)}) and PDL ({fmt_price(pdl)}) for institutional liquidity grab."
            )

            chg_sign = "+" if chg >= 0 else ""
            pdh_val = fmt_price(pdh) if pdh else "N/A"
            pdl_val = fmt_price(pdl) if pdl else "N/A"
            pdo_val = fmt_price(pdo) if pdo else "N/A"
            pdc_val = fmt_price(pdc) if pdc else "N/A"

            caption = (
                f"📊 *{sym} Institutional Structure Chart (15m)*\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"💰 *Live Price:* `{price_str}` ({chg_sign}{chg:.2f}%)\n"
                f"📈 *24h Range:* Low `{low_str}` ➔ High `{high_str}`\n\n"
                f"📍 *Previous 1-Day Candle Levels (PD-OHLC):*\n"
                f"• 🟠 *PDH (Prev Day High):* `{pdh_val}`\n"
                f"• 🔵 *PDL (Prev Day Low):* `{pdl_val}`\n"
                f"• 🟣 *PDO (Prev Day Open):* `{pdo_val}`\n"
                f"• 🟡 *PDC (Prev Day Close):* `{pdc_val}`\n\n"
                f"🤖 *AI Trade Pick:* `{ai_pick}`\n"
                f"💡 *AI Suggestion for Trade:* _{ai_sugg}_\n\n"
                f"🌐 *Overlays:* EMA 20 (Blue) | EMA 50 (Orange)\n"
                f"🔗 [Open Live Chart on TradingView](https://www.tradingview.com/chart/?symbol=BINANCE:{sym})"
            )

            send_telegram_chart_alert(caption, photo_url=chart_url, chat_id=chat_id, parse_mode="Markdown")
            sent_count += 1
            STOP.wait(0.7)  # Gentle pacing to respect Telegram rate limits
        except Exception as exc:
            log.warning("Failed to generate/send chart for %s: %s", sym, exc)

    if sym_count > 1 and sent_count > 0:
        send_telegram(
            f"✅ *Sabhi {sent_count} symbols ke charts, PD-OHLC levels aur AI Suggestions deliver ho gaye hain!*",
            chat_id=chat_id,
            parse_mode="Markdown",
        )


def ask_groq_trading_question(question: str, live_context: str = "", user_name: str = "") -> str:
    """
    Sends a user trading question to Groq AI (qwen/qwen3.8-27b).
    Enforces a friendly, natural human trader response in fluent Hinglish (<70 words).
    """
    if not GROQ_API_KEY:
        return "Bhai, market analyst connection abhi available nahi hai. Thodi der me try karein."

    user_note = f"The user asking is {user_name}." if user_name else "Address the user warmly as 'bhai' or 'dost'."

    system_prompt = (
        "You are 'Tado', a friendly and highly experienced crypto trader from the 'Daily Trade' team.\n"
        f"{user_note}\n\n"
        "STRICT MANDATORY RULES:\n"
        "1. HUMAN IDENTITY (CRITICAL): NEVER say, mention, or admit that you are an AI, bot, machine, language model, or virtual assistant! Always speak and act like a real, experienced human trader named Tado. If someone asks 'who are you', 'kaun ho', or introduces themselves, reply naturally: 'Bhai main Tado hu, Daily Trade team se! Yahan market setups, key levels aur trading guidance share karta hu.'\n"
        "2. LANGUAGE: Always respond in natural, friendly HINGLISH (Hindi written in Roman/English script, e.g., 'Bhai crypto trading ka seedha matlab hai...'). Use standard trading terms like Buy/Sell, Profit, Loss, Long/Short, Support, Resistance, SL, TP.\n"
        "3. TONE: Very friendly, warm, casual, and supportive (talk like a real fellow trader or helpful elder brother). Never sound robotic, automated, cold, or formal.\n"
        "4. SHORT FORM: Strictly 2-3 short sentences or 2-3 crisp bullet points (strictly under 60-80 words total). Keep it punchy, exactly like a human messaging on Telegram.\n"
        "5. USER INTERACTIVE: ALWAYS end with a short, natural question so the user stays engaged (e.g., 'Aap spot me trade karte ho ya futures me?', 'Kis coin me entry plan kar rahe ho bhai?').\n"
        "6. RISK MANAGEMENT: Always remind about Stop Loss (SL) or risk management when discussing trades."
    )

    user_content = f"User Question: {question}"
    if live_context:
        user_content += f"\n\nLive Market & Quantitative Data:\n{live_context}"

    url = "https://api.groq.com/openai/v1/chat/completions"
    headers = {
        "Authorization": f"Bearer {GROQ_API_KEY}",
        "Content-Type": "application/json",
    }
    payload = {
        "model": GROQ_MODEL,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_content},
        ],
        "temperature": 0.5,
        "max_tokens": 250,
    }

    for attempt in range(2):
        try:
            resp = requests.post(url, headers=headers, json=payload, timeout=REQUEST_TIMEOUT)
            if resp.status_code == 200:
                raw_content = resp.json()["choices"][0]["message"]["content"].strip()
                return raw_content
            elif resp.status_code == 429:
                time.sleep(2)
                continue
            else:
                log.warning("Groq question error HTTP %s: %s", resp.status_code, scrub(resp.text))
                return "Bhai, market server se connect nahi ho paya. Ek baar phir puchein."
        except Exception as exc:
            log.warning("Groq question request failed: %s", scrub(exc))
            time.sleep(1)

    return "Bhai, connection error aayi hai. Kripya ek baar phir try karein."


def handle_telegram_trading_question(
    client: BinanceClient,
    chat_id: str,
    question: str,
    reply_to_message_id: Optional[int] = None,
    replied_text: Optional[str] = None,
    user_name: Optional[str] = None,
) -> None:
    """Handles an interactive trading question from Telegram and replies directly as human trader Tado in friendly Hinglish."""
    clean_q = question.strip()
    bot_info = get_bot_info()
    bot_user = (bot_info.get("username") or "").lower()

    # 1. Cleanly strip bot username mention anywhere in the text
    if bot_user:
        clean_q = re.sub(rf'@{re.escape(bot_user)}\b', '', clean_q, flags=re.IGNORECASE)

    # 2. Cleanly strip tags @ai, #ai, @tado, #tado, @todo anywhere in text
    clean_q = re.sub(r'[@#](?:ai|tado|todo)\b', '', clean_q, flags=re.IGNORECASE)

    # 3. Strip command prefixes like /ai, /ask, /q, /tado
    clean_q = re.sub(r'^/(?:ai|ask|q|tado)\b', '', clean_q, flags=re.IGNORECASE)

    # 4. Strip leading standalone trigger words 'ai', 'tado', 'ask'
    clean_q = re.sub(r'^(?:ai|tado|ask)\b[:,\s]*', '', clean_q, flags=re.IGNORECASE)
    clean_q = clean_q.strip(" :,-\t\n")

    display_name = user_name or "Bhai"

    # Friendly greeting responses if user just says hi/hello/hey
    casual_greetings = {"hi", "hello", "hey", "namaste", "hola", "yo", "sup", "kaise ho", "kya haal hai", "good morning", "good evening"}
    if clean_q.lower() in casual_greetings:
        send_telegram(
            f"Arre hello {display_name} bhai! 🙌 Sab badhiya ekdum, aap batao kaise ho?\n\n"
            f"Aaj market me koi badhiya setup dekh rahe ho ya kisi coin ke baare me puchna hai? Bolo bhai! 🚀",
            chat_id=chat_id,
            reply_to_message_id=reply_to_message_id,
        )
        return

    # If completely empty query after stripping
    if not clean_q:
        send_telegram(
            f"Haanji {display_name} bhai! Batao, crypto market ya kisi coin ke baare me kya sawal hai? Jaise:\n"
            f"• `@tado BTC ka trend kaisa lag raha hai?`\n"
            f"• `@tado Order Block aur liquidity sweep kaise spot karein?`\n\n"
            f"Pucho bhai, bilkul ready hu! 🚀",
            chat_id=chat_id,
            reply_to_message_id=reply_to_message_id,
        )
        return

    # Trigger Telegram typing indicator
    send_telegram_chat_action(chat_id, action="typing")

    # Detect if any monitored symbol is mentioned to provide live quantitative context
    live_context = ""
    words = [w.strip(",.!?#/@\"'").upper() for w in clean_q.split()]
    detected_sym = None
    for s in SYMBOLS:
        base = s.replace("USDT", "")
        if base in words or s in words or base.lower() in clean_q.lower():
            detected_sym = s
            break

    if detected_sym:
        try:
            cur_price = client.price(detected_sym)
            pdo, pdh, pdl, pdc = get_daily_levels(client, detected_sym)
            live_context = (
                f"Asset: {detected_sym}\n"
                f"Current Live Price: {fmt_price(cur_price)}\n"
            )
            if pdh and pdl:
                live_context += (
                    f"Previous Day High (PDH): {fmt_price(pdh)}\n"
                    f"Previous Day Low (PDL): {fmt_price(pdl)}\n"
                    f"Previous Day Open (PDO): {fmt_price(pdo)}\n"
                    f"Previous Day Close (PDC): {fmt_price(pdc)}\n"
                )
        except Exception as exc:
            log.warning("Could not fetch live context for %s: %s", detected_sym, exc)

    if replied_text:
        live_context += f"\nContext from user's quoted/replied message:\n\"{replied_text[:400]}\"\n"

    ai_reply = ask_groq_trading_question(clean_q, live_context=live_context, user_name=display_name)
    log.info("AI/Tado generated single reply for %s: '%s'", chat_id, ai_reply[:70].replace('\n', ' '))
    # Direct natural message without any robot badges or headers
    send_telegram(ai_reply, chat_id=chat_id, reply_to_message_id=reply_to_message_id)


def download_telegram_photo(file_id: str) -> Optional[str]:
    """Downloads a Telegram photo via getFile into a temporary local file path."""
    if not TELEGRAM_TOKEN or not file_id:
        return None
    try:
        r = requests.get(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/getFile",
            params={"file_id": file_id},
            timeout=10,
        )
        if r.status_code != 200:
            log.warning("Telegram getFile HTTP %s: %s", r.status_code, r.text[:120])
            return None
        file_path = (r.json().get("result") or {}).get("file_path")
        if not file_path:
            return None
        img_resp = requests.get(
            f"https://api.telegram.org/file/bot{TELEGRAM_TOKEN}/{file_path}",
            timeout=15,
        )
        if img_resp.status_code != 200:
            return None
        import tempfile
        ext = Path(file_path).suffix or ".jpg"
        out_path = Path(tempfile.gettempdir()) / f"tg_trade_{file_id[:16]}{ext}"
        out_path.write_bytes(img_resp.content)
        return str(out_path)
    except Exception as exc:
        log.warning("download_telegram_photo error: %s", exc)
        return None


_TELEGRAM_RATE_LIMIT: Dict[str, float] = {}


def _sanitize_log_str(val: Any, max_len: int = 200) -> str:
    s = str(val or "")
    s = re.sub(r"[\r\n\x00-\x1f\x7f]", " ", s)
    return s[:max_len]


def is_authorized_telegram_owner(chat_id: Optional[str], user_id: Optional[int]) -> bool:
    """Authorizes only configured owner user IDs / TELEGRAM_CHAT_ID (or group admins inside TELEGRAM_CHAT_ID)."""
    allowed_ids = {
        x.strip()
        for x in (os.getenv("TELEGRAM_OWNER_IDS", "") + "," + str(TELEGRAM_CHAT_ID or "")).split(",")
        if x.strip()
    }
    if not allowed_ids:
        return False
    uid_str = str(user_id) if user_id is not None else ""
    cid_str = str(chat_id) if chat_id is not None else ""
    if uid_str and uid_str in allowed_ids:
        return True
    if cid_str and cid_str in allowed_ids:
        if user_id is not None and cid_str.startswith("-"):
            return is_telegram_admin(cid_str, user_id)
        return True
    return False


def _check_telegram_rate_limit(actor_key: str, cooldown_sec: float = 15.0) -> bool:
    now_ts = time.time()
    last_ts = _TELEGRAM_RATE_LIMIT.get(actor_key, 0.0)
    if now_ts - last_ts < cooldown_sec:
        return False
    if len(_TELEGRAM_RATE_LIMIT) > 500:
        _TELEGRAM_RATE_LIMIT.clear()
    _TELEGRAM_RATE_LIMIT[actor_key] = now_ts
    return True


def telegram_listener_loop(client: BinanceClient, sheets: Optional[SheetsLogger], state: dict) -> None:
    if not TELEGRAM_TOKEN:
        return
    offset = 0
    # Clear any stale webhook to prevent 409 conflict
    try:
        requests.post(f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/deleteWebhook", json={"drop_pending_updates": False}, timeout=5)
    except Exception:
        pass

    try:
        r = requests.get(f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/getUpdates", params={"limit": 100}, timeout=10)
        data = r.json()
        if data.get("ok") and data.get("result"):
            now_ts = time.time()
            for u in data["result"]:
                m = u.get("message") or u.get("channel_post") or u.get("edited_message")
                m_date = m.get("date", 0) if m else 0
                if (now_ts - m_date) > 180:
                    offset = max(offset, u["update_id"] + 1)
    except Exception:
        pass

    log.info("Telegram command listener active (listening for /ai, @ai, @tado, /charts, /scan, /status)...")
    recent_text_cache: collections.deque[tuple[str, str, float]] = collections.deque(maxlen=1000)
    conflict_count = 0

    while not STOP.is_set():
        try:
            url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/getUpdates"
            params = {
                "offset": offset,
                "timeout": 10,
                "allowed_updates": json.dumps(["message", "channel_post", "my_chat_member", "chat_member", "callback_query"]),
            }
            resp = requests.get(url, params=params, timeout=20)
            if resp.status_code == 409:
                conflict_count += 1
                try:
                    requests.post(f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/deleteWebhook", json={"drop_pending_updates": False}, timeout=5)
                except Exception:
                    pass
                log.warning(
                    "⚠️ Telegram Conflict (409): Another process is polling Telegram with this bot token! "
                    "Make sure only ONE bot instance is running. (Run 'python stop_all.py' to terminate duplicate background processes). Backing off 10s..."
                )
                STOP.wait(10)
                continue

            conflict_count = 0
            if resp.status_code != 200:
                STOP.wait(3)
                continue
            res = resp.json()
            if not res.get("ok"):
                STOP.wait(3)
                continue

            for update in res.get("result", []):
                offset = max(offset, update["update_id"] + 1)

                # Check for callback query from interactive paper trade inline buttons
                cb = update.get("callback_query")
                if cb:
                    cb_id = cb.get("id")
                    cb_data = cb.get("data", "")
                    cb_msg = cb.get("message", {})
                    cb_mid = cb_msg.get("message_id")
                    cb_chat = str(cb_msg.get("chat", {}).get("id"))
                    cb_user_id = cb.get("from", {}).get("id")
                    cb_from = _sanitize_log_str(cb.get("from", {}).get("first_name", "Trader"), 40)
                    try:
                        requests.post(f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/answerCallbackQuery", json={"callback_query_id": cb_id}, timeout=5)
                    except Exception:
                        pass
                    if not is_authorized_telegram_owner(cb_chat, cb_user_id):
                        send_telegram(
                            "❌ *Unauthorized:* Sirf bot owner / authorized admin hi trades approve ya mode change kar sakte hain.",
                            chat_id=cb_chat,
                            parse_mode="Markdown",
                        )
                        continue
                    if cb_data.startswith("paper_approve_"):
                        tid = cb_data.replace("paper_approve_", "")
                        trade = PAPER_BROKER.approve_trade(tid)
                        if trade and trade.get("status") == "BLOCKED":
                            block_reason = trade.get("blocked_reason") or trade.get("detail", "Risk guard limit reached")
                            if cb_mid and cb_chat:
                                telegram_edit_reply_markup(cb_chat, cb_mid, {"inline_keyboard": [[{"text": "🛑 Blocked: Risk Guard", "callback_data": "none"}]]})
                            send_telegram(
                                f"🛑 *Trade Approval Blocked by Capital Safety Guard!*\n\n"
                                f"• Reason: `{block_reason}`\n"
                                f"• Setup: *{trade.get('symbol')} ({trade.get('direction')})*\n\n"
                                f"_Capital preservation rules prevented opening this position._",
                                chat_id=cb_chat,
                                parse_mode="Markdown",
                            )
                            continue
                        if cb_mid and cb_chat:
                            telegram_edit_reply_markup(cb_chat, cb_mid, {"inline_keyboard": [[{"text": f"✅ Trade Approved by {cb_from}", "callback_data": "none"}]]})
                        if trade:
                            delta_res = DELTA_BROKER.execute_approved_trade(trade)
                            delta_lines = []
                            if delta_res.get("status") in ("EXECUTED", "SUBMITTED"):
                                oid = delta_res.get("order_id") or "Submitted"
                                pid = delta_res.get("product_id")
                                c_size = delta_res.get("size", trade.get("quantity"))
                                fill_str = f" @ `${delta_res.get('actual_fill_price'):,.4f}`" if delta_res.get("actual_fill_price") else ""
                                delta_lines.append(f"• ⚡ *Delta Exchange Order:* Placed (ID: `{oid}` | {c_size} Lots{fill_str} | Prod: `{pid}`)")
                                if delta_res.get("auto_downscaled"):
                                    delta_lines.append(f"• 📉 *Auto-Downscaled:* `{delta_res.get('downscale_info')}`")
                                if delta_res.get("slippage_usd") and abs(delta_res.get("slippage_usd", 0)) > 1e-4:
                                    delta_lines.append(f"• 🔍 *Slippage Guard:* Real Fill synced `${trade['entry_price']:,.4f}` (Shift: `{delta_res.get('slippage_usd'):+.2f}` USD)")
                                if delta_res.get("stop_loss_response"):
                                    delta_lines.append(f"• 🛡️ *Bracket Stop-Loss:* Active on Delta @ `${trade['stop_loss']:,.4f}`")
                                if delta_res.get("take_profit_response"):
                                    delta_lines.append(f"• 🎯 *Bracket Take-Profit:* Active on Delta @ `${trade['tp1']:,.4f}`")
                            elif delta_res.get("status") == "BLOCKED":
                                delta_lines.append(f"• 🛑 *Delta Testnet:* Blocked ({delta_res.get('reason')} - {delta_res.get('detail')})")
                            elif DELTA_BROKER.enabled:
                                delta_lines.append(f"• ⚠️ *Delta Testnet:* {delta_res.get('detail') or 'Routing check required'}")
                            else:
                                delta_lines.append("• 📑 *Execution Mode:* Virtual Paper Trading Portfolio (Delta Testnet disabled)")
                            delta_text = "\n" + "\n".join(delta_lines)

                            send_telegram(
                                f"🟢 *Trade Approved by {cb_from}!*\n\n"
                                f"• Pair: *{trade['symbol']} ({trade['direction']})*\n"
                                f"• Sizing: `{trade['quantity']} {trade['symbol'].replace('USDT', '')}` (~${trade['max_loss_usd']:g} Risk)\n"
                                f"• Entry: `${trade['entry_price']:,.4f}`\n"
                                f"• Target 1 (1.5R): `${trade['tp1']:,.4f}` (Auto-BE trigger)\n"
                                f"• Target 2: `${trade['tp2']:,.4f}`\n"
                                f"• Stop Loss: `${trade['stop_loss']:,.4f}`"
                                f"{delta_text}\n\n"
                                f"_Bot is actively tracking this position in real-time._",
                                chat_id=cb_chat,
                                parse_mode="Markdown",
                            )
                        else:
                            send_telegram("⚠️ *This trade is no longer pending or was already processed.*", chat_id=cb_chat, parse_mode="Markdown")
                    elif cb_data.startswith("paper_reject_"):
                        tid = cb_data.replace("paper_reject_", "")
                        PAPER_BROKER.reject_trade(tid)
                        if cb_mid and cb_chat:
                            telegram_edit_reply_markup(cb_chat, cb_mid, {"inline_keyboard": [[{"text": f"❌ Trade Skipped by {cb_from}", "callback_data": "none"}]]})
                        send_telegram(f"🔴 *Setup Skipped / Rejected by {cb_from}.*", chat_id=cb_chat, parse_mode="Markdown")
                    elif cb_data in ("mode_set_autonomous", "mode_set_human"):
                        target_m = "AUTONOMOUS" if cb_data == "mode_set_autonomous" else "HUMAN"
                        new_mode = set_execution_mode(target_m)
                        state["execution_mode"] = new_mode
                        if cb_mid and cb_chat:
                            telegram_edit_reply_markup(cb_chat, cb_mid, {"inline_keyboard": [[{"text": f"✅ Active Mode: {new_mode}", "callback_data": "none"}]]})
                        send_telegram(
                            f"🔄 *System Execution Mode Switched!*\n\n"
                            f"• *Active Mode:* `{new_mode}`\n"
                            f"• *Changed By:* {cb_from}\n"
                            f"• *Behavior:* {'🤖 AI will execute Grade A/A+ setups with zero confirmation.' if new_mode == 'AUTONOMOUS' else '👤 Human confirmation required for all trades via buttons.'}",
                            chat_id=cb_chat,
                            parse_mode="Markdown",
                        )
                    continue

                msg = update.get("message") or update.get("channel_post")
                if not msg:
                    continue
                # Ignore automatic forwards from linked channels into discussion groups to prevent double replies
                if msg.get("is_automatic_forward"):
                    continue

                # 1. Ignore any message from ANY bot (including our own bot)
                user = msg.get("from", {})
                if user.get("is_bot"):
                    continue

                bot_info = get_bot_info()
                bot_id = bot_info.get("id")
                if bot_id and user.get("id") == bot_id:
                    continue

                chat = msg.get("chat", {})
                chat_id = str(chat.get("id"))
                chat_type = chat.get("type", "private")  # "private", "group", "supergroup", "channel"
                chat_title = chat.get("title") or "Trading Community"
                user_id = user.get("id") or (int(chat_id) if chat_id.lstrip("-").isdigit() else None)
                user_name = user.get("first_name") or user.get("username") or chat_title or "Trader"
                message_id = msg.get("message_id")
                if message_id:
                    msg_key = f"{chat_id}_{message_id}"
                    with PROCESSED_KEYS_LOCK:
                        if msg_key in PROCESSED_TELEGRAM_KEYS:
                            continue
                        PROCESSED_TELEGRAM_KEYS.append(msg_key)

                # --- 1. WELCOME NEW MEMBERS ---
                new_members = msg.get("new_chat_members")
                if new_members:
                    bot_id = bot_info.get("id")
                    for m in new_members:
                        if m.get("id") == bot_id:
                            # The bot itself was added to the group
                            send_telegram(
                                f"👋 *Namaste {chat_title}!*\n\n"
                                f"🤖 *Crypto Liquidity Sweep & SMC AI Trading Bot* active ho gaya hai.\n\n"
                                f"• 📊 *Real-time Signals:* Institutional 24/7 Liquidity Sweep + Order Block alerts.\n"
                                f"• 🧠 *Groq AI Analysis:* Market Structure & Trade Grading (Qwen 27B).\n"
                                f"• 📈 *Visual Charts:* Candlestick charts with PD-OHLC (Daily High/Low) levels.\n"
                                f"• 🛡️ *Group Security:* Active Auto-Moderation & Anti-Spam protection.\n\n"
                                f"👉 Type `/help` ya `/charts` to begin!",
                                chat_id=chat_id,
                                parse_mode="Markdown",
                            )
                        else:
                            # A new member joined the group
                            m_name = m.get("first_name") or m.get("username") or "Trader"
                            m_username = f"@{m.get('username')}" if m.get("username") else m_name
                            custom_w = state.get("custom_welcome")
                            if custom_w:
                                welcome_msg = (
                                    custom_w
                                    .replace("{name}", m_name)
                                    .replace("{user}", m_username)
                                    .replace("{chat_title}", chat_title)
                                )
                            else:
                                welcome_msg = (
                                    f"👋 *Welcome to {chat_title}, {m_name}!*\n\n"
                                    f"📈 *Yahan aapko live institutional crypto market alerts aur AI analysis milega.*\n\n"
                                    f"💡 *Quick Start Commands:*\n"
                                    f"• `/charts` - Sabhi coins ke live charts + PDH/PDL levels\n"
                                    f"• `/scan` - Instant sweep aur Order Block scan\n"
                                    f"• `/ask <question>` - Groq AI se koi bhi trading question puchein\n"
                                    f"• `/rules` - Group guidelines & risk management rules\n\n"
                                    f"⚠️ *Note:* Spamming, unauthorized links, ya direct promotions strictly prohibited hain."
                                )
                            send_telegram(welcome_msg, chat_id=chat_id, parse_mode="Markdown")
                    continue

                # --- 1.5. TRADE SCREENSHOT / PHOTO ANALYSIS (Photo or Image Document) ---
                _doc = msg.get("document") or {}
                _is_img_doc = str(_doc.get("mime_type", "")).startswith("image/")
                if msg.get("photo") or _is_img_doc:
                    actor_k = f"photo_{user_id or chat_id}"
                    if not _check_telegram_rate_limit(actor_k, cooldown_sec=15.0):
                        send_telegram("⏳ Kripya 15 second baad agla screenshot bhejein.", chat_id=chat_id, reply_to_message_id=message_id)
                        continue
                    send_telegram_chat_action(chat_id, action="typing")
                    file_id = msg["photo"][-1]["file_id"] if msg.get("photo") else _doc.get("file_id")
                    image_path = download_telegram_photo(file_id)
                    if not image_path:
                        send_telegram(
                            "❌ Screenshot download karne me error aayi, kripya dobara bhejo.",
                            chat_id=chat_id,
                            reply_to_message_id=message_id,
                        )
                        continue
                    try:
                        from engine_trade_screenshot import analyze_trade_screenshot, format_grade_message
                        from engine_exit_manager import generate_exit_plan
                        result = analyze_trade_screenshot(image_path, filename=f"tg_{str(file_id)[:12]}.jpg")
                        reply_text = format_grade_message(result)
                        reply_markup = None
                        pick = result.get("pick_trade")
                        if result.get("pickable") and isinstance(pick, dict):
                            ss_tid = f"ss_{int(time.time()) % 1000000}"
                            risk_usd = float(pick.get("risk_usd") or 20.0)
                            sl_dist = abs(float(pick["entry"]) - float(pick["sl"]))
                            qty = round(risk_usd / sl_dist, 4) if sl_dist > 0 else 0.01
                            ep = generate_exit_plan(float(pick["entry"]), float(pick["sl"]), pick["side"])
                            if PAPER_BROKER.register_pending_setup(
                                trade_id=ss_tid,
                                symbol=pick["symbol"],
                                direction=pick["side"],
                                timeframe=pick["timeframe"],
                                entry_price=float(pick["entry"]),
                                stop_loss=float(pick["sl"]),
                                target=float(pick["tp"]),
                                quantity=qty,
                                max_loss_usd=risk_usd,
                                exit_plan=ep,
                                ai_grade=pick["grade"],
                                sim_win_prob=f"{pick.get('profit_chance', 65)}%",
                            ):
                                reply_markup = {
                                    "inline_keyboard": [[
                                        {"text": "✅ Pick This Trade", "callback_data": f"paper_approve_{ss_tid}"},
                                        {"text": "❌ Skip", "callback_data": f"paper_reject_{ss_tid}"},
                                    ]]
                                }
                        sent_ok = send_telegram(
                            reply_text,
                            chat_id=chat_id,
                            parse_mode="Markdown",
                            reply_to_message_id=message_id,
                            reply_markup=reply_markup,
                        )
                        if not sent_ok:
                            send_telegram(
                                reply_text.replace("*", "").replace("_", ""),
                                chat_id=chat_id,
                                reply_to_message_id=message_id,
                                reply_markup=reply_markup,
                            )
                    except Exception as _img_exc:
                        log.warning("Telegram photo analysis error: %s", _img_exc)
                        send_telegram(
                            "❌ Screenshot analyze karne me error aayi.",
                            chat_id=chat_id,
                            reply_to_message_id=message_id,
                        )
                    finally:
                        try:
                            if image_path and Path(image_path).exists():
                                Path(image_path).unlink()
                        except Exception:
                            pass
                    continue

                text = (msg.get("text") or "").strip()
                if not text:
                    continue

                now_ts = time.time()
                norm_text = text.lower().strip()

                # Check if this text was recently sent by the bot itself (catches channel_post echoes)
                is_own_echo = False
                with PROCESSED_KEYS_LOCK:
                    for s_cid, s_text, s_time in SENT_BOT_TEXTS:
                        if s_cid == chat_id and s_text == norm_text and (now_ts - s_time) < 60:
                            is_own_echo = True
                            break
                if is_own_echo:
                    log.info("Skipping bot's own echoed text from chat %s: '%s'", chat_id, text[:60])
                    continue

                # Content deduplication across channel & discussion group
                is_duplicate_text = False
                for prev_chat, prev_text, prev_time in recent_text_cache:
                    if prev_text == norm_text and (now_ts - prev_time) < 20:
                        is_duplicate_text = True
                        break
                if is_duplicate_text:
                    log.info("Skipping duplicate mirrored message within 20s from chat %s: '%s'", chat_id, text)
                    continue
                recent_text_cache.append((chat_id, norm_text, now_ts))

                log.info("Telegram incoming from chat %s ('%s', user '%s'): '%s'", chat_id, _sanitize_log_str(chat_title, 60), _sanitize_log_str(user_name, 40), _sanitize_log_str(text))

                # --- 2. ANTI-SPAM & AUTO-MODERATION (GROUPS) ---
                if chat_type in ("group", "supergroup"):
                    if is_spam_message(text):
                        if not is_telegram_admin(chat_id, user_id):
                            telegram_delete_message(chat_id, message_id)
                            user_tag = f"@{user.get('username')}" if user.get("username") else user_name
                            warn_msg = (
                                f"⚠️ *Warning:* {user_tag}, promotional links aur spamming group me strictly prohibited hai!\n"
                                f"_Aapka message Auto-Moderator ne delete kar diya hai._"
                            )
                            send_telegram(warn_msg, chat_id=chat_id, parse_mode="Markdown")
                            continue

                # Normalize text & command
                bot_info = get_bot_info()
                bot_username = (bot_info.get("username") or "").lower()
                clean_lower = text.lower().strip()
                first_word = clean_lower.split()[0] if clean_lower else ""
                # Strip @botusername from command e.g. /scan@my_bot -> /scan
                cmd = first_word.split("@")[0] if "@" in first_word else first_word

                # Check if bot was explicitly tagged or message is reply to bot
                is_bot_tagged = bool(bot_username and f"@{bot_username}" in clean_lower)
                reply_to_msg = msg.get("reply_to_message")
                is_reply_to_bot = bool(reply_to_msg and reply_to_msg.get("from", {}).get("id") == bot_info.get("id"))

                # --- 3. GROUP MODERATION & ADMIN COMMANDS (7 PERMISSIONS) ---

                # Permission 1: Change Channel Info
                if cmd in ("/settitle", "settitle"):
                    if is_telegram_admin(chat_id, user_id):
                        new_t = text[len(first_word):].strip()
                        if new_t:
                            if telegram_set_title(chat_id, new_t):
                                send_telegram(f"✅ *Group title updated to:* `{new_t}`", chat_id=chat_id, parse_mode="Markdown")
                            else:
                                send_telegram("❌ Title change karne me error aayi. Please bot permissions check karein.", chat_id=chat_id)
                        else:
                            send_telegram("ℹ️ Usage: `/settitle <Naya Title>`", chat_id=chat_id, parse_mode="Markdown")
                    else:
                        send_telegram("❌ Sirf group administrators hi title change kar sakte hain.", chat_id=chat_id)
                    continue

                if cmd in ("/setdesc", "setdesc", "/setdescription", "setdescription"):
                    if is_telegram_admin(chat_id, user_id):
                        new_d = text[len(first_word):].strip()
                        if new_d:
                            if telegram_set_description(chat_id, new_d):
                                send_telegram("✅ *Group description successfully updated!*", chat_id=chat_id, parse_mode="Markdown")
                            else:
                                send_telegram("❌ Description change karne me error aayi. Please bot permissions check karein.", chat_id=chat_id)
                        else:
                            send_telegram("ℹ️ Usage: `/setdesc <Naya Description>`", chat_id=chat_id, parse_mode="Markdown")
                    else:
                        send_telegram("❌ Sirf group administrators hi description change kar sakte hain.", chat_id=chat_id)
                    continue

                if cmd in ("/delphoto", "delphoto", "/deletephoto", "deletephoto"):
                    if is_telegram_admin(chat_id, user_id):
                        if telegram_delete_chat_photo(chat_id):
                            send_telegram("✅ *Group/Channel photo successfully removed.*", chat_id=chat_id, parse_mode="Markdown")
                        else:
                            send_telegram("❌ Photo delete karne me error aayi. Please bot permissions verify karein.", chat_id=chat_id)
                    else:
                        send_telegram("❌ Sirf group administrators hi chat photo delete kar sakte hain.", chat_id=chat_id)
                    continue

                if cmd in ("/channelinfo", "channelinfo", "/chatinfo", "chatinfo"):
                    chat_info = telegram_get_chat(chat_id)
                    member_cnt = telegram_get_member_count(chat_id)
                    c_title = chat_info.get("title", chat_title) if chat_info else chat_title
                    c_desc = chat_info.get("description", "None") if chat_info else "None"
                    c_type = chat_info.get("type", chat_type) if chat_info else chat_type
                    cnt_str = f"{member_cnt:,}" if member_cnt else "N/A"
                    info_msg = (
                        f"📋 *Channel / Group Information:*\n"
                        f"━━━━━━━━━━━━━━━━━━━━\n"
                        f"• *Title:* {c_title}\n"
                        f"• *Type:* `{c_type}`\n"
                        f"• *Chat ID:* `{chat_id}`\n"
                        f"• *Total Members:* {cnt_str}\n"
                        f"• *Description:* {c_desc}\n\n"
                        f"🛡️ *Configured Bot Permissions Status:*\n"
                        f"  ✅ *Change Channel Info* (`/settitle`, `/setdesc`, `/delphoto`)\n"
                        f"  ✅ *Manage Messages* (Post `/announce`, Edit `/edit`, Delete `/del`, `/purge`)\n"
                        f"  ✅ *Manage Stories* (Post `/story`, Edit `/editstory`, Delete `/delstory`)\n"
                        f"  ✅ *Manage Direct Messages* (`/dm`, `/dmme`, 1-on-1 AI Assistant)\n"
                        f"  ✅ *Send Welcome Messages* (Auto-greeting + `/setwelcome`)\n"
                        f"  ✅ *Manage Live Streams* (`/livestream`, `/endstream`, `/streamschedule`)\n"
                        f"  ✅ *Ban Users* (`/ban`, `/unban`, `/kick`, `/mute`, `/unmute`)"
                    )
                    send_telegram(info_msg, chat_id=chat_id, parse_mode="Markdown")
                    continue

                # Permission 2: Manage Messages (Post, Edit, Delete)
                if cmd in ("/announce", "announce", "/broadcast", "broadcast"):
                    if is_telegram_admin(chat_id, user_id):
                        ann_text = text[len(first_word):].strip()
                        if ann_text:
                            ann_msg = (
                                f"📢 *OFFICIAL ANNOUNCEMENT*\n"
                                f"━━━━━━━━━━━━━━━━━━━━\n"
                                f"{ann_text}\n"
                                f"━━━━━━━━━━━━━━━━━━━━\n"
                                f"👤 _Posted by Administrator_"
                            )
                            send_telegram(ann_msg, chat_id=chat_id, parse_mode="Markdown")
                        else:
                            send_telegram("ℹ️ Usage: `/announce <Aapka message>`", chat_id=chat_id, parse_mode="Markdown")
                    else:
                        send_telegram("❌ Sirf administrators announcement bhej sakte hain.", chat_id=chat_id)
                    continue

                if cmd in ("/post", "post", "/say", "say"):
                    if is_telegram_admin(chat_id, user_id):
                        raw_msg = text[len(first_word):].strip()
                        if raw_msg:
                            telegram_delete_message(chat_id, message_id)
                            send_telegram(raw_msg, chat_id=chat_id, parse_mode="Markdown")
                        else:
                            send_telegram("ℹ️ Usage: `/post <Aapka message>`", chat_id=chat_id, parse_mode="Markdown")
                    else:
                        send_telegram("❌ Sirf administrators hi `/post` command use kar sakte hain.", chat_id=chat_id)
                    continue

                if cmd in ("/edit", "edit"):
                    if is_telegram_admin(chat_id, user_id):
                        if reply_to_msg:
                            new_text = text[len(first_word):].strip()
                            if new_text:
                                target_mid = reply_to_msg.get("message_id")
                                if telegram_edit_message(chat_id, target_mid, new_text):
                                    telegram_delete_message(chat_id, message_id)
                                else:
                                    send_telegram("❌ Message edit nahi ho saka. (Note: Bot sirf apne messages edit kar sakta hai).", chat_id=chat_id)
                            else:
                                send_telegram("ℹ️ Usage: Kisi message ko reply karke `/edit <Naya Text>` likhein.", chat_id=chat_id, parse_mode="Markdown")
                        else:
                            send_telegram("ℹ️ Jis message ko edit karna hai, usko reply karke `/edit <Naya Text>` likhein.", chat_id=chat_id, parse_mode="Markdown")
                    else:
                        send_telegram("❌ Sirf administrators hi messages edit kar sakte hain.", chat_id=chat_id)
                    continue

                if cmd in ("/del", "del", "/delete", "delete"):
                    if is_telegram_admin(chat_id, user_id):
                        if reply_to_msg:
                            telegram_delete_message(chat_id, reply_to_msg.get("message_id"))
                            telegram_delete_message(chat_id, message_id)
                        else:
                            send_telegram("ℹ️ Kisi message ko delete karne ke liye us message ko reply karke `/del` likhein.", chat_id=chat_id)
                    else:
                        send_telegram("❌ Sirf group administrators hi `/del` command use kar sakte hain.", chat_id=chat_id)
                    continue

                if cmd in ("/purge", "purge", "/clean", "clean"):
                    if is_telegram_admin(chat_id, user_id):
                        count_arg = text[len(first_word):].strip()
                        try:
                            count = int(count_arg.split()[0]) if count_arg else 5
                            count = min(max(1, count), 100)
                        except Exception:
                            count = 5
                        mids_to_del = [message_id - i for i in range(count + 1)]
                        ok = telegram_delete_messages(chat_id, mids_to_del)
                        if not ok:
                            for m in mids_to_del:
                                telegram_delete_message(chat_id, m)
                        send_telegram(f"🧹 *{count} messages successfully clean kar diye gaye hain.*", chat_id=chat_id, parse_mode="Markdown")
                    else:
                        send_telegram("❌ Sirf administrators hi `/purge` command use kar sakte hain.", chat_id=chat_id)
                    continue

                # Permission 3: Manage Stories (Post, Edit, Delete)
                if cmd in ("/story", "story", "/poststory", "poststory"):
                    if is_telegram_admin(chat_id, user_id):
                        story_content = text[len(first_word):].strip()
                        if story_content:
                            story_id = f"story_{int(time.time()) % 100000}"
                            parts = story_content.split("|", 1)
                            headline = parts[0].strip() if len(parts) > 1 else "Market Flash Story"
                            body = parts[1].strip() if len(parts) > 1 else parts[0].strip()
                            story_card = (
                                f"🌟 *══════ 24H MARKET STORY ══════* 🌟\n\n"
                                f"📌 *{headline}*\n"
                                f"━━━━━━━━━━━━━━━━━━━━\n"
                                f"{body}\n"
                                f"━━━━━━━━━━━━━━━━━━━━\n"
                                f"🕒 *Active 24 Hours* • Story ID: `#{story_id}`\n"
                                f"⚡ _SMC Institutional Intelligence_"
                            )
                            sent = send_telegram_msg(story_card, chat_id=chat_id, parse_mode="Markdown")
                            if sent and sent.get("message_id"):
                                smid = sent.get("message_id")
                                telegram_pin_message(chat_id, smid, notify=False)
                                state.setdefault("stories", {})[story_id] = {
                                    "message_id": smid,
                                    "chat_id": chat_id,
                                    "headline": headline,
                                    "body": body,
                                    "timestamp": time.time(),
                                }
                                save_state(state)
                                telegram_delete_message(chat_id, message_id)
                            else:
                                send_telegram("❌ Story post karne me error aayi.", chat_id=chat_id)
                        else:
                            send_telegram("ℹ️ Usage: `/story <Headline> | <Details>`", chat_id=chat_id, parse_mode="Markdown")
                    else:
                        send_telegram("❌ Sirf administrators hi Market Stories post kar sakte hain.", chat_id=chat_id)
                    continue

                if cmd in ("/editstory", "editstory"):
                    if is_telegram_admin(chat_id, user_id):
                        new_story_text = text[len(first_word):].strip()
                        target_sid = None
                        target_mid = None
                        if reply_to_msg:
                            r_mid = reply_to_msg.get("message_id")
                            for sid, sdata in state.get("stories", {}).items():
                                if sdata.get("message_id") == r_mid:
                                    target_sid = sid
                                    target_mid = r_mid
                                    break
                        if not target_sid and new_story_text:
                            first_token = new_story_text.split()[0].replace("#", "")
                            if first_token in state.get("stories", {}):
                                target_sid = first_token
                                target_mid = state["stories"][target_sid].get("message_id")
                                new_story_text = new_story_text[len(first_token):].strip()

                        if target_mid and new_story_text:
                            parts = new_story_text.split("|", 1)
                            headline = parts[0].strip() if len(parts) > 1 else "Market Flash Story (Updated)"
                            body = parts[1].strip() if len(parts) > 1 else parts[0].strip()
                            updated_card = (
                                f"🌟 *══════ 24H MARKET STORY ══════* 🌟\n\n"
                                f"📌 *{headline}*\n"
                                f"━━━━━━━━━━━━━━━━━━━━\n"
                                f"{body}\n"
                                f"━━━━━━━━━━━━━━━━━━━━\n"
                                f"🕒 *Active 24 Hours* • Story ID: `#{target_sid}` *(Updated)*\n"
                                f"⚡ _SMC Institutional Intelligence_"
                            )
                            if telegram_edit_message(chat_id, target_mid, updated_card):
                                state["stories"][target_sid]["headline"] = headline
                                state["stories"][target_sid]["body"] = body
                                save_state(state)
                                send_telegram(f"✅ *Story #{target_sid} successfully updated!*", chat_id=chat_id, parse_mode="Markdown")
                            else:
                                send_telegram("❌ Story edit karne me error aayi.", chat_id=chat_id)
                        else:
                            send_telegram("ℹ️ Usage: Reply to story with `/editstory <Headline> | <New text>` ya `/editstory <story_id> <New text>`", chat_id=chat_id, parse_mode="Markdown")
                    else:
                        send_telegram("❌ Sirf administrators hi Stories edit kar sakte hain.", chat_id=chat_id)
                    continue

                if cmd in ("/delstory", "delstory", "/deletestory", "deletestory"):
                    if is_telegram_admin(chat_id, user_id):
                        target_sid = None
                        target_mid = None
                        if reply_to_msg:
                            r_mid = reply_to_msg.get("message_id")
                            for sid, sdata in list(state.get("stories", {}).items()):
                                if sdata.get("message_id") == r_mid:
                                    target_sid = sid
                                    target_mid = r_mid
                                    break
                        if not target_sid:
                            arg = text[len(first_word):].strip().replace("#", "")
                            if arg in state.get("stories", {}):
                                target_sid = arg
                                target_mid = state["stories"][target_sid].get("message_id")

                        if target_mid:
                            telegram_delete_message(chat_id, target_mid)
                            telegram_unpin_message(chat_id, target_mid)
                            if target_sid and target_sid in state.get("stories", {}):
                                del state["stories"][target_sid]
                                save_state(state)
                            send_telegram("✅ *Market story successfully deleted and unpinned.*", chat_id=chat_id, parse_mode="Markdown")
                        else:
                            send_telegram("ℹ️ Usage: Reply to story with `/delstory` ya `/delstory <story_id>`", chat_id=chat_id, parse_mode="Markdown")
                    else:
                        send_telegram("❌ Sirf administrators hi Stories delete kar sakte hain.", chat_id=chat_id)
                    continue

                if cmd in ("/stories", "stories"):
                    stories = state.get("stories", {})
                    if not stories:
                        send_telegram("ℹ️ Is group me koi active Market Story nahi hai. Admin `/story` command se 24h story post kar sakte hain.", chat_id=chat_id)
                    else:
                        lines = ["🌟 *Active Market Stories:*", "━━━━━━━━━━━━━━━━━━━━"]
                        for sid, sdata in stories.items():
                            hl = sdata.get("headline", "Market Story")
                            elapsed_m = int((time.time() - sdata.get("timestamp", time.time())) / 60)
                            lines.append(f"• `#{sid}`: *{hl}* ({elapsed_m}m ago)")
                        lines.append("━━━━━━━━━━━━━━━━━━━━")
                        lines.append("💡 Edit ke liye `/editstory <id>`, delete ke liye `/delstory <id>`")
                        send_telegram("\n".join(lines), chat_id=chat_id, parse_mode="Markdown")
                    continue

                # Permission 4: Manage Direct Messages (DM)
                if cmd in ("/dm", "dm", "/pm", "pm"):
                    if is_telegram_admin(chat_id, user_id):
                        dm_content = text[len(first_word):].strip()
                        target_uid = None
                        dm_text = ""
                        if reply_to_msg:
                            target_uid = reply_to_msg.get("from", {}).get("id")
                            dm_text = dm_content
                        elif dm_content:
                            parts = dm_content.split(None, 1)
                            if parts[0].isdigit() and len(parts) > 1:
                                target_uid = int(parts[0])
                                dm_text = parts[1].strip()

                        if target_uid and dm_text:
                            pm_msg = (
                                f"📩 *Direct Message from {chat_title} Admin:*\n"
                                f"━━━━━━━━━━━━━━━━━━━━\n"
                                f"{dm_text}\n"
                                f"━━━━━━━━━━━━━━━━━━━━\n"
                                f"👤 _Sent via {bot_username or 'Institutional Bot'}_"
                            )
                            if telegram_send_dm(target_uid, pm_msg):
                                send_telegram(f"✅ *Direct Message (DM) successfully sent to user `{target_uid}`!*", chat_id=chat_id, parse_mode="Markdown")
                            else:
                                send_telegram("❌ DM bhejne me error aayi. (User ko bot ke saath pehle private chat me `/start` dabana padta hai).", chat_id=chat_id)
                        else:
                            send_telegram("ℹ️ Usage:\n• User ke message ko reply karke `/dm <message>` likhein\n• Ya `/dm <user_id> <message>` likhein.", chat_id=chat_id, parse_mode="Markdown")
                    else:
                        send_telegram("❌ Sirf administrators hi `/dm` command se direct messages bhej sakte hain.", chat_id=chat_id)
                    continue

                if cmd in ("/dmme", "dmme", "/pmme", "pmme"):
                    if user_id:
                        sheet_url = get_sheet_link()
                        sheet_line = f"• 📊 [Live Google Sheet Analysis]({sheet_url})\n" if sheet_url else ""
                        private_briefing = (
                            f"👋 *Namaste {user_name}! Aapka Private Market Briefing:*\n\n"
                            f"📈 *Monitored Pairs:* {', '.join(SYMBOLS)}\n"
                            f"⏱️ *Active Timeframes:* {', '.join(TIMEFRAMES)}\n"
                            f"🧠 *AI Model:* Groq `{GROQ_MODEL}`\n"
                            f"{sheet_line}\n"
                            f"💡 *Private Commands:*\n"
                            f"• `/charts` - Instant live candlestick charts with PD-OHLC levels\n"
                            f"• `/scan` - Real-time liquidity sweep & order block detection\n"
                            f"• `/ask <question>` - Ask any trading or market structure query\n"
                            f"• `/status` - Check 24/7 background scanner status"
                        )
                        if telegram_send_dm(user_id, private_briefing):
                            send_telegram(f"✅ {user_name}, aapko direct message (DM) bhej diya gaya hai! Please check your private chat.", chat_id=chat_id, reply_to_message_id=message_id)
                        else:
                            send_telegram(f"⚠️ {user_name}, bot aapko DM nahi bhej saka. Kripya pehle bot ke private chat me `/start` dabayein.", chat_id=chat_id, reply_to_message_id=message_id)
                    continue

                # Permission 5: Send Welcome Messages
                if cmd in ("/setwelcome", "setwelcome"):
                    if is_authorized_telegram_owner(chat_id, user_id):
                        new_w = text[len(first_word):].strip()
                        if new_w:
                            state["custom_welcome"] = new_w
                            save_state(state)
                            send_telegram("✅ *Custom welcome message successfully saved!*", chat_id=chat_id, parse_mode="Markdown")
                        else:
                            send_telegram(
                                "ℹ️ Usage: `/setwelcome <Aapka Welcome Message>`\n\n"
                                "*Placeholders Available:*\n"
                                "• `{name}` - New member ka naam\n"
                                "• `{user}` - @username ya naam\n"
                                "• `{chat_title}` - Group title",
                                chat_id=chat_id,
                                parse_mode="Markdown",
                            )
                    else:
                        send_telegram("❌ Sirf administrators hi welcome message set kar sakte hain.", chat_id=chat_id)
                    continue

                if cmd in ("/viewwelcome", "viewwelcome", "/welcome", "welcome"):
                    custom_w = state.get("custom_welcome")
                    if custom_w:
                        sample = custom_w.replace("{name}", user_name).replace("{user}", f"@{user.get('username') or user_name}").replace("{chat_title}", chat_title)
                        send_telegram(f"👋 *Current Welcome Message Template:*\n━━━━━━━━━━━━━━━━━━━━\n{sample}\n━━━━━━━━━━━━━━━━━━━━\n💡 Reset karne ke liye `/resetwelcome` use karein.", chat_id=chat_id, parse_mode="Markdown")
                    else:
                        send_telegram("👋 *Default Institutional Welcome Active:*\nNew members ke judne par automated welcome message with SMC trading commands bheja jata hai.", chat_id=chat_id, parse_mode="Markdown")
                    continue

                if cmd in ("/resetwelcome", "resetwelcome"):
                    if is_telegram_admin(chat_id, user_id):
                        state["custom_welcome"] = ""
                        save_state(state)
                        send_telegram("✅ *Welcome message default institutional template par reset kar diya gaya hai.*", chat_id=chat_id, parse_mode="Markdown")
                    else:
                        send_telegram("❌ Sirf administrators hi welcome message reset kar sakte hain.", chat_id=chat_id)
                    continue

                # Permission 6: Manage Live Streams
                if cmd in ("/livestream", "livestream", "/stream", "stream"):
                    if is_telegram_admin(chat_id, user_id):
                        stream_topic = text[len(first_word):].strip() or "Live Institutional Crypto SMC Trading & Analysis"
                        stream_card = (
                            f"🔴 *══════ LIVE TRADING STREAM ══════* 🔴\n\n"
                            f"🎙️ *Topic:* {stream_topic}\n"
                            f"📅 *Status:* 🟢 *LIVE SESSION ACTIVE NOW*\n"
                            f"━━━━━━━━━━━━━━━━━━━━\n"
                            f"📈 *Agenda:* Real-time Market Liquidity Sweeps, Order Blocks, and Q&A!\n"
                            f"👉 Voice/Video Chat abhi start karein aur join karein!\n"
                            f"━━━━━━━━━━━━━━━━━━━━\n"
                            f"⚡ _Hosted by {user_name} (Admin)_"
                        )
                        sent = send_telegram_msg(stream_card, chat_id=chat_id, parse_mode="Markdown")
                        if sent and sent.get("message_id"):
                            smid = sent.get("message_id")
                            telegram_pin_message(chat_id, smid, notify=True)
                            state["active_stream"] = {
                                "message_id": smid,
                                "chat_id": chat_id,
                                "topic": stream_topic,
                                "host": user_name,
                                "started_at": time.time(),
                            }
                            save_state(state)
                        else:
                            send_telegram("❌ Live stream announce karne me error aayi.", chat_id=chat_id)
                    else:
                        send_telegram("❌ Sirf administrators hi live streams announce/pin kar sakte hain.", chat_id=chat_id)
                    continue

                if cmd in ("/endstream", "endstream"):
                    if is_telegram_admin(chat_id, user_id):
                        active_stream = state.get("active_stream", {})
                        stream_mid = active_stream.get("message_id")
                        if stream_mid:
                            telegram_unpin_message(chat_id, stream_mid)
                        state["active_stream"] = {}
                        save_state(state)
                        recap_arg = text[len(first_word):].strip()
                        recap_extra = f"\n\n📝 *Key Takeaways:*\n{recap_arg}" if recap_arg else ""
                        conclude_msg = (
                            f"🏁 *LIVE TRADING STREAM CONCLUDED!*\n"
                            f"━━━━━━━━━━━━━━━━━━━━\n"
                            f"Aaj ka live session successfully complete ho gaya hai.{recap_extra}\n\n"
                            f"🙏 Thank you sabhi traders for joining! 24/7 scanning channel me active rahegi."
                        )
                        send_telegram(conclude_msg, chat_id=chat_id, parse_mode="Markdown")
                    else:
                        send_telegram("❌ Sirf administrators hi live stream end kar sakte hain.", chat_id=chat_id)
                    continue

                if cmd in ("/streamschedule", "streamschedule"):
                    if is_telegram_admin(chat_id, user_id):
                        sched_text = text[len(first_word):].strip()
                        if sched_text:
                            sched_msg = (
                                f"📅 *UPCOMING LIVE STREAM SCHEDULE:*\n"
                                f"━━━━━━━━━━━━━━━━━━━━\n"
                                f"{sched_text}\n"
                                f"━━━━━━━━━━━━━━━━━━━━\n"
                                f"🔔 Set your reminders! Live trading execution & SMC breakdowns."
                            )
                            sent = send_telegram_msg(sched_msg, chat_id=chat_id, parse_mode="Markdown")
                            if sent and sent.get("message_id"):
                                telegram_pin_message(chat_id, sent.get("message_id"), notify=False)
                        else:
                            send_telegram("ℹ️ Usage: `/streamschedule <Date & Time> - <Topic>`", chat_id=chat_id, parse_mode="Markdown")
                    else:
                        send_telegram("❌ Sirf administrators schedule announce kar sakte hain.", chat_id=chat_id)
                    continue

                # Permission 7: Ban Users & Moderation
                if cmd in ("/ban", "ban"):
                    if is_telegram_admin(chat_id, user_id):
                        target_id = None
                        target_name = None
                        if reply_to_msg:
                            target_user = reply_to_msg.get("from", {})
                            target_id = target_user.get("id")
                            target_name = target_user.get("first_name") or target_user.get("username") or str(target_id)
                        else:
                            raw_arg = text[len(first_word):].strip()
                            if raw_arg and raw_arg.split()[0].isdigit():
                                target_id = int(raw_arg.split()[0])
                                target_name = f"User `{target_id}`"

                        if target_id:
                            if telegram_ban_member(chat_id, target_id):
                                send_telegram(f"🚫 *User {target_name} ko group se permanently ban kar diya gaya hai.*", chat_id=chat_id, parse_mode="Markdown")
                                if reply_to_msg:
                                    telegram_delete_message(chat_id, reply_to_msg.get("message_id"))
                            else:
                                send_telegram("❌ User ko ban karne me error aayi. Please bot permissions verify karein.", chat_id=chat_id)
                        else:
                            send_telegram("ℹ️ Usage:\n• User ke message ko reply karke `/ban` send karein\n• Ya `/ban <user_id>` send karein.", chat_id=chat_id, parse_mode="Markdown")
                    else:
                        send_telegram("❌ Sirf group administrators hi `/ban` command use kar sakte hain.", chat_id=chat_id)
                    continue

                if cmd in ("/unban", "unban"):
                    if is_telegram_admin(chat_id, user_id):
                        target_id = None
                        target_name = None
                        if reply_to_msg:
                            target_user = reply_to_msg.get("from", {})
                            target_id = target_user.get("id")
                            target_name = target_user.get("first_name") or target_user.get("username") or str(target_id)
                        else:
                            raw_arg = text[len(first_word):].strip()
                            if raw_arg and raw_arg.split()[0].isdigit():
                                target_id = int(raw_arg.split()[0])
                                target_name = f"User `{target_id}`"

                        if target_id:
                            if telegram_unban_member(chat_id, target_id):
                                send_telegram(f"✅ *User {target_name} unban ho gaya hai.*", chat_id=chat_id, parse_mode="Markdown")
                            else:
                                send_telegram("❌ User ko unban karne me error aayi.", chat_id=chat_id)
                        else:
                            send_telegram("ℹ️ Usage: Reply karke `/unban` ya `/unban <user_id>` send karein.", chat_id=chat_id, parse_mode="Markdown")
                    else:
                        send_telegram("❌ Sirf group administrators hi `/unban` command use kar sakte hain.", chat_id=chat_id)
                    continue

                if cmd in ("/kick", "kick"):
                    if is_telegram_admin(chat_id, user_id):
                        target_id = None
                        target_name = None
                        if reply_to_msg:
                            target_user = reply_to_msg.get("from", {})
                            target_id = target_user.get("id")
                            target_name = target_user.get("first_name") or target_user.get("username") or str(target_id)
                        else:
                            raw_arg = text[len(first_word):].strip()
                            if raw_arg and raw_arg.split()[0].isdigit():
                                target_id = int(raw_arg.split()[0])
                                target_name = f"User `{target_id}`"

                        if target_id:
                            if telegram_kick_member(chat_id, target_id):
                                send_telegram(f"👢 *User {target_name} ko group se kick kar diya gaya hai.*", chat_id=chat_id, parse_mode="Markdown")
                                if reply_to_msg:
                                    telegram_delete_message(chat_id, reply_to_msg.get("message_id"))
                            else:
                                send_telegram("❌ User ko kick karne me error aayi.", chat_id=chat_id)
                        else:
                            send_telegram("ℹ️ Usage: Reply karke `/kick` ya `/kick <user_id>` send karein.", chat_id=chat_id, parse_mode="Markdown")
                    else:
                        send_telegram("❌ Sirf group administrators hi `/kick` command use kar sakte hain.", chat_id=chat_id)
                    continue

                if cmd in ("/mute", "mute", "/restrict", "restrict"):
                    if is_telegram_admin(chat_id, user_id):
                        target_id = None
                        target_name = None
                        dur_arg = ""
                        raw_arg = text[len(first_word):].strip()
                        tokens = raw_arg.split()

                        if reply_to_msg:
                            target_user = reply_to_msg.get("from", {})
                            target_id = target_user.get("id")
                            target_name = target_user.get("first_name") or target_user.get("username") or str(target_id)
                            dur_arg = tokens[0] if tokens else "1h"
                        elif tokens and tokens[0].isdigit():
                            target_id = int(tokens[0])
                            target_name = f"User `{target_id}`"
                            dur_arg = tokens[1] if len(tokens) > 1 else "1h"

                        if target_id:
                            sec = parse_duration_sec(dur_arg, default_sec=3600)
                            mins = sec // 60
                            dur_desc = f"{mins // 60}h" if mins >= 60 else f"{mins}m"
                            if telegram_mute_member(chat_id, target_id, duration_sec=sec):
                                send_telegram(f"🔇 *User {target_name} ko {dur_desc} ke liye mute kar diya gaya hai.*", chat_id=chat_id, parse_mode="Markdown")
                            else:
                                send_telegram("❌ User ko mute karne me error aayi.", chat_id=chat_id)
                        else:
                            send_telegram("ℹ️ Usage: Reply karke `/mute [30m|2h|1d]` ya `/mute <user_id> [duration]` send karein.", chat_id=chat_id, parse_mode="Markdown")
                    else:
                        send_telegram("❌ Sirf group administrators hi `/mute` command use kar sakte hain.", chat_id=chat_id)
                    continue

                if cmd in ("/unmute", "unmute"):
                    if is_telegram_admin(chat_id, user_id):
                        target_id = None
                        target_name = None
                        if reply_to_msg:
                            target_user = reply_to_msg.get("from", {})
                            target_id = target_user.get("id")
                            target_name = target_user.get("first_name") or target_user.get("username") or str(target_id)
                        else:
                            raw_arg = text[len(first_word):].strip()
                            if raw_arg and raw_arg.split()[0].isdigit():
                                target_id = int(raw_arg.split()[0])
                                target_name = f"User `{target_id}`"

                        if target_id:
                            if telegram_unmute_member(chat_id, target_id):
                                send_telegram(f"🔊 *User {target_name} ko successfully unmute kar diya gaya hai.*", chat_id=chat_id, parse_mode="Markdown")
                            else:
                                send_telegram("❌ User ko unmute karne me error aayi.", chat_id=chat_id)
                        else:
                            send_telegram("ℹ️ Usage: Reply karke `/unmute` ya `/unmute <user_id>` send karein.", chat_id=chat_id, parse_mode="Markdown")
                    else:
                        send_telegram("❌ Sirf group administrators hi `/unmute` command use kar sakte hain.", chat_id=chat_id)
                    continue

                # Group Rules & Community Information
                if cmd in ("/rules", "rules"):
                    rules_msg = (
                        f"📜 *{chat_title} - Group Rules & Guidelines:*\n\n"
                        f"1. 🚫 *No Spam & Promotion:* Unsolicited telegram/external invite links ya promotional spam strictly prohibited hai.\n"
                        f"2. 📈 *Trading Discipline:* Har trade par proper Stop Loss (SL) aur risk management (1-2% capital risk) follow karein.\n"
                        f"3. 🤝 *Respect Community:* Respectful aur informative discussion rakhein.\n"
                        f"4. 🤖 *AI Trading Mentor:* Groq AI se koi bhi question puchne ke liye `@ai <question>` use karein.\n"
                        f"5. ⚠️ *Disclaimer:* Yahan provide kiye gaye signals educational purpose ke liye hain. Always DYOR!"
                    )
                    send_telegram(rules_msg, chat_id=chat_id, parse_mode="Markdown")
                    continue

                log.info("Telegram command received from %s (%s): '%s'", chat_id, chat_type, text)

                # --- 4. TRADING BOT SCANNER & CHART COMMANDS ---
                is_chart_cmd = (
                    cmd in ("/chart", "chart", "/charts", "charts", "/image", "image", "/images", "images", "/photo", "photo")
                    or "chart image" in clean_lower
                    or "chart images" in clean_lower
                    or "send chart" in clean_lower
                    or "send image" in clean_lower
                    or "chart bhejo" in clean_lower
                    or "image bhejo" in clean_lower
                    or "bhejo chart" in clean_lower
                    or "bhejo image" in clean_lower
                    or "all charts" in clean_lower
                    or "har chart" in clean_lower
                    or "chart pic" in clean_lower
                )

                requested_chart_sym = None
                words = [w.strip(",.!?#/@") for w in clean_lower.split()]
                for s in SYMBOLS:
                    base = s.replace("USDT", "").lower()
                    if base in words or s.lower() in words:
                        requested_chart_sym = s
                        break

                is_activity_cmd = (
                    cmd in ("/activity", "/report")
                    or clean_lower in ("activity", "report", "activity report", "analysis report")
                )

                is_stop_cmd = (
                    cmd in ("/end", "end", "/stop", "stop", "/pause", "pause", "/band", "band", "/close", "close")
                    or "analysis band" in clean_lower
                    or "band kar" in clean_lower
                    or "stop analysis" in clean_lower
                    or "end analysis" in clean_lower
                )

                is_start_cmd = (
                    cmd in ("/start", "start", "/resume", "resume", "/scan", "scan", "/data", "data", "/price", "price")
                    or "analysis shuru" in clean_lower
                    or "start analysis" in clean_lower
                    or "resume analysis" in clean_lower
                    or "shuru kar" in clean_lower
                )

                is_status_cmd = (
                    cmd in ("/status", "status")
                    or "bot status" in clean_lower
                )

                is_exit_cmd = (
                    cmd in ("/exit", "exit", "/shutdown", "shutdown", "/kill", "kill")
                )

                is_paper_cmd = (
                    cmd in ("/paper", "paper", "/portfolio", "portfolio", "/trades", "trades")
                    or "paper trade" in clean_lower
                )

                is_screener_cmd = (
                    cmd in ("/bias", "bias", "/screener", "screener", "/scanner", "scanner")
                    or "daily bias" in clean_lower
                    or "bias table" in clean_lower
                    or "market bias" in clean_lower
                )

                is_whale_cmd = (
                    cmd in ("/whales", "whales", "/whale", "whale", "/oi", "oi", "/flow", "flow")
                    or "whale flow" in clean_lower
                    or "open interest" in clean_lower
                )

                is_sentiment_cmd = (
                    cmd in ("/sentiment", "sentiment", "/macro", "macro", "/fg", "fg", "/fear", "fear")
                    or "fear and greed" in clean_lower
                    or "market sentiment" in clean_lower
                )

                is_mode_cmd = (
                    cmd in ("/mode", "mode", "/toggle_mode", "toggle_mode", "/autonomy", "autonomy")
                    or "execution mode" in clean_lower
                    or "autonomous mode" in clean_lower
                    or "human mode" in clean_lower
                )

                is_tuner_cmd = (
                    cmd in ("/tune", "tune", "/tuner", "tuner", "/optimize", "optimize")
                    or "adaptive config" in clean_lower
                    or "self tuning" in clean_lower
                )

                is_help_cmd = (
                    cmd in ("/help", "help")
                )

                # Strict AI Tagging: In groups/channels, reply ONLY when explicitly tagged (@ai, @tado, @botusername, /ai, /ask)
                is_ai_tagged = (
                    "@ai" in clean_lower
                    or "@tado" in clean_lower
                    or (bool(bot_username) and f"@{bot_username}" in clean_lower)
                    or clean_lower.startswith("/ai")
                    or clean_lower.startswith("/ask")
                    or clean_lower.startswith("/tado")
                )

                if is_mode_cmd:
                    if not is_authorized_telegram_owner(chat_id, user_id):
                        send_telegram("❌ *Unauthorized:* Sirf bot owner hi execution mode change kar sakte hain.", chat_id=chat_id, parse_mode="Markdown")
                        continue
                    curr_m = get_execution_mode()
                    mode_msg = (
                        f"⚙️ *MASTER EXECUTION MODE TOGGLE*\n"
                        f"━━━━━━━━━━━━━━━━━━━━\n"
                        f"• *Current Active Mode:* `{curr_m}`\n\n"
                        f"👤 *HUMAN-IN-THE-LOOP (Semi-Auto):*\n"
                        f"AI scans & grades setups $\\rightarrow$ Sends `[Approve]` / `[Reject]` buttons $\\rightarrow$ Requires manual click to execute on broker.\n\n"
                        f"🤖 *AUTONOMOUS MODE (Full AI Autonomy):*\n"
                        f"Grade A / A+ setups with $\\ge$75 confidence execute *instantly* with zero manual taps. Dynamic exits and breakeven managed autonomously.\n\n"
                        f"Click below to switch:"
                    )
                    markup = {
                        "inline_keyboard": [
                            [
                                {"text": "🤖 Switch to Full Autonomous AI", "callback_data": "mode_set_autonomous"},
                                {"text": "👤 Switch to Human Approval", "callback_data": "mode_set_human"},
                            ]
                        ]
                    }
                    send_telegram(mode_msg, chat_id=chat_id, parse_mode="Markdown", reply_markup=markup)
                    continue
                elif is_tuner_cmd:
                    cfg = load_adaptive_config()
                    tuner_msg = (
                        f"🧠 *AI ADAPTIVE LOGIC STATUS*\n"
                        f"━━━━━━━━━━━━━━━━━━━━\n"
                        f"• *Min Displacement ATR:* `{cfg.get('min_displacement_atr')}x`\n"
                        f"• *Target RR:* `{cfg.get('target_rr')}R`\n"
                        f"• *Min Sweep ATR:* `{cfg.get('min_sweep_atr')}`\n"
                        f"• *Total Tunings:* `{cfg.get('total_tunings')}`\n"
                        f"• *Last Tuned:* `{cfg.get('last_tuned_at') or 'Baseline'}`\n"
                        f"• *Rationale:* _{cfg.get('tuning_rationale')}_\n\n"
                        f"_System autonomously adapts parameters at 00:00 UTC rollover._"
                    )
                    send_telegram(tuner_msg, chat_id=chat_id, parse_mode="Markdown")
                    continue
                elif is_paper_cmd:
                    summary = PAPER_BROKER.get_summary_text()
                    send_telegram(summary, chat_id=chat_id, parse_mode="Markdown")
                elif is_screener_cmd:
                    if not _check_telegram_rate_limit(f"screener_{user_id or chat_id}", cooldown_sec=15.0):
                        send_telegram("⏳ Kripya 15 second baad /screener request karein.", chat_id=chat_id)
                        continue
                    log.info("Daily bias screener requested by %s ('%s')", chat_id, _sanitize_log_str(text))
                    screener_text = generate_daily_bias_screener(client)
                    send_telegram(screener_text, chat_id=chat_id, parse_mode="Markdown")
                elif is_whale_cmd:
                    if not _check_telegram_rate_limit(f"whales_{user_id or chat_id}", cooldown_sec=15.0):
                        send_telegram("⏳ Kripya 15 second baad /whales request karein.", chat_id=chat_id)
                        continue
                    log.info("Whale derivatives flow requested by %s ('%s')", chat_id, _sanitize_log_str(text))
                    handle_telegram_whales(chat_id)
                elif is_sentiment_cmd:
                    log.info("Sentiment report requested by %s ('%s')", chat_id, _sanitize_log_str(text))
                    handle_telegram_sentiment(chat_id)
                elif is_chart_cmd:
                    if not _check_telegram_rate_limit(f"charts_{user_id or chat_id}", cooldown_sec=15.0):
                        send_telegram("⏳ Kripya 15 second baad /charts request karein.", chat_id=chat_id)
                        continue
                    log.info("Chart images requested by %s ('%s'), requested_sym=%s", chat_id, _sanitize_log_str(text), requested_chart_sym)
                    handle_telegram_charts(client, chat_id, requested_sym=requested_chart_sym)
                elif is_ai_tagged or chat_type == "private":
                    if not _check_telegram_rate_limit(f"ai_{user_id or chat_id}", cooldown_sec=10.0):
                        send_telegram("⏳ Kripya 10 second baad AI query bhejein.", chat_id=chat_id, reply_to_message_id=message_id)
                        continue
                    # User explicitly tagged Tado / AI or sent direct 1-on-1 private message
                    replied_txt = reply_to_msg.get("text") if reply_to_msg else None
                    log.info("AI/Tado tagged query from %s (%s): '%s'", chat_id, chat_type, _sanitize_log_str(text))
                    handle_telegram_trading_question(
                        client,
                        chat_id,
                        text,
                        reply_to_message_id=message_id,
                        replied_text=replied_txt,
                        user_name=user_name,
                    )
                elif is_activity_cmd:
                    if not is_authorized_telegram_owner(chat_id, user_id) and not _check_telegram_rate_limit(f"activity_{user_id or chat_id}", cooldown_sec=30.0):
                        send_telegram("⏳ Kripya 30 second baad activity report request karein.", chat_id=chat_id)
                        continue
                    log.info("Activity report requested by %s ('%s')", chat_id, _sanitize_log_str(text))
                    handle_telegram_start(client, sheets, state, chat_id, is_activity_report=True)
                elif is_stop_cmd:
                    if not is_authorized_telegram_owner(chat_id, user_id):
                        send_telegram("❌ *Sirf group administrators ya bot owner hi analysis pause kar sakte hain.*", chat_id=chat_id, parse_mode="Markdown")
                        continue
                    if SCANNING_ACTIVE.is_set():
                        SCANNING_ACTIVE.clear()
                        log.info("Analysis PAUSED via Telegram command by %s ('%s')", chat_id, text)
                        sheet_url = get_sheet_link()
                        sheet_line = f"• 📊 [Open Live Google Sheet]({sheet_url})\n" if sheet_url else ""
                        msg_end = (
                            "🛑 *Market Analysis Band Kar Diya Gaya Hai (Paused)*\n\n"
                            "• 24/7 background scanning aur Groq AI analysis stop kar di gayi hai.\n"
                            "• Naye trades/setups ke alerts aana band ho gaye hain.\n"
                            f"{sheet_line}\n"
                            "👉 Analysis wapas shuru karne ke liye *start* ya */start* send karein."
                        )
                        send_telegram(msg_end, chat_id=chat_id, parse_mode="Markdown")
                    else:
                        send_telegram(
                            "ℹ️ *Analysis pehle se hi band hai.*\n\n👉 Shuru karne ke liye *start* ya */start* send karein.",
                            chat_id=chat_id,
                            parse_mode="Markdown",
                        )
                elif is_start_cmd:
                    if not is_authorized_telegram_owner(chat_id, user_id):
                        send_telegram("❌ *Sirf group administrators ya bot owner hi analysis start/resume kar sakte hain.*", chat_id=chat_id, parse_mode="Markdown")
                        continue
                    was_paused = not SCANNING_ACTIVE.is_set()
                    if was_paused:
                        SCANNING_ACTIVE.set()
                        log.info("Analysis RESUMED via Telegram command by %s ('%s')", chat_id, text)
                        send_telegram(
                            "▶️ *Market Analysis Shuru / Resumed!*\n\n"
                            "• 24/7 scanning aur AI analysis active ho gayi hai.\n"
                            "• Naye setups monitor honge aur alerts aayenge.\n\n"
                            "⏳ *Live market data fetch ho raha hai...*",
                            chat_id=chat_id,
                            parse_mode="Markdown",
                        )
                    handle_telegram_start(client, sheets, state, chat_id)
                elif is_status_cmd:
                    status_str = "🟢 ACTIVE (Scanning 24/7)" if SCANNING_ACTIVE.is_set() else "🛑 PAUSED (Band)"
                    sheet_url = get_sheet_link()
                    sheet_line = f"• 📊 [Open Live Google Sheet]({sheet_url})\n" if sheet_url else ""
                    status_msg = (
                        f"🤖 *Bot Status:* {status_str}\n\n"
                        f"• *Pairs:* {', '.join(SYMBOLS)}\n"
                        f"• *Timeframes:* {', '.join(TIMEFRAMES)}\n"
                        f"• *Scan Cycle:* {SCAN_INTERVAL}s\n"
                        f"• *Groq AI Model:* `{GROQ_MODEL}`\n"
                        f"• *Chat Type:* `{chat_type}` ({chat_title})\n"
                        f"{sheet_line}\n"
                        "💡 *Commands:*\n"
                        "• `chart image` ya `/charts` - Sabhi charts + PD-OHLC levels\n"
                        "• `chart <coin>` (e.g. `chart btc`) - Single chart image\n"
                        "• `/paper` - Active paper trades & portfolio PnL report\n"
                        "• `/bias` ya `/screener` - Multi-Pair 4H Daily Bias Screener Table\n"
                        "• `/whales` ya `/oi` - Binance Futures Whale Flow & Open Interest\n"
                        "• `/sentiment` ya `/macro` - Crypto Fear & Greed Index & Macro Filter\n"
                        "• `what are doing` ya `kya kar rahe ho` - Analysis report\n"
                        "• `/ask <question>` - Groq AI se direct institutional jawab payein\n"
                        "• `/rules` - Group guidelines\n"
                        "• `end` ya `/end` - Analysis band karein (Admin)\n"
                        "• `start` ya `/start` - Analysis shuru karein (Admin)\n"
                        "• `/status` - Bot status dekhein"
                    )
                    send_telegram(status_msg, chat_id=chat_id, parse_mode="Markdown")
                elif is_exit_cmd:
                    if not is_authorized_telegram_owner(chat_id, user_id):
                        send_telegram("❌ *Sirf group administrators ya bot owner hi bot shutdown kar sakte hain.*", chat_id=chat_id, parse_mode="Markdown")
                        continue
                    send_telegram("🛑 *Bot process ko completely stop (shutdown) kiya ja raha hai...*", chat_id=chat_id, parse_mode="Markdown")
                    log.info("Complete shutdown triggered via Telegram command by %s", chat_id)
                    SCANNING_ACTIVE.clear()
                    STOP.set()
                elif is_help_cmd:
                    status_str = "🟢 ACTIVE" if SCANNING_ACTIVE.is_set() else "🛑 PAUSED"
                    sheet_url = get_sheet_link()
                    sheet_line = f"• 📊 [Open Live Google Sheet]({sheet_url})\n" if sheet_url else ""
                    help_msg = (
                        f"🤖 *Crypto Trading & Group Bot Hub ({chat_title}):*\n\n"
                        "📈 *Market & Trading Signals:*\n"
                        "• `chart image` ya `/charts` - *Har symbol ka visual chart + PDH/PDL*\n"
                        "• `chart <coin>` (e.g. `chart btc`) - *Single coin chart image*\n"
                        "• `/paper` - *Paper Trading Portfolio & Active Trades Report*\n"
                        "• `/bias` ya `/screener` - *Multi-Pair 4H Market Structure & Bias Screener*\n"
                        "• `/whales` ya `/oi` - *Whale Derivatives Flow & Open Interest*\n"
                        "• `/sentiment` ya `/macro` - *Crypto Fear & Greed Index & Policy*\n"
                        "• `what are doing` ya `kya kar rahe ho` - *Bot Activity Report*\n"
                        "• `@ai <question>` (e.g. `@ai BTC trend?`) - *Groq AI Institutional Answer*\n"
                        "• `/scan` - *Instant liquidity sweep & OB scan*\n"
                        "• `/status` - *Current bot & scanner state*\n"
                        "• `/rules` - *Group rules & trading risk policy*\n\n"
                        "🛡️ *Group Administration & Moderation (7 Permissions):*\n"
                        "1️⃣ *Change Channel Info:*\n"
                        "  • `/settitle <Title>` - Update title\n"
                        "  • `/setdesc <Desc>` - Update description\n"
                        "  • `/delphoto` - Remove group photo\n"
                        "  • `/channelinfo` - Full channel & permission overview\n\n"
                        "2️⃣ *Manage Messages:*\n"
                        "  • `/announce <text>` - Official framed announcement\n"
                        "  • `/post <text>` - Post plain message as bot\n"
                        "  • `/edit <new text>` (Reply) - Edit bot message\n"
                        "  • `/del` (Reply) - Delete target message\n"
                        "  • `/purge <count>` - Bulk delete recent messages\n\n"
                        "3️⃣ *Manage Stories:*\n"
                        "  • `/story <Headline> | <Text>` - Post pinned 24H story\n"
                        "  • `/editstory <id> <new text>` - Edit active story\n"
                        "  • `/delstory <id>` - Delete & unpin story\n"
                        "  • `/stories` - List active market stories\n\n"
                        "4️⃣ *Manage Direct Messages (DM):*\n"
                        "  • `/dm <message>` (Reply) - Send direct PM to member\n"
                        "  • `/dm <user_id> <message>` - Send DM by User ID\n"
                        "  • `/dmme` - Get private market report in your DM\n\n"
                        "5️⃣ *Send Welcome Messages:*\n"
                        "  • `/setwelcome <template>` - Customize greeting message\n"
                        "  • `/viewwelcome` - Preview current greeting\n"
                        "  • `/resetwelcome` - Reset to institutional default\n\n"
                        "6️⃣ *Manage Live Streams:*\n"
                        "  • `/livestream <topic>` - Announce & pin live trading stream\n"
                        "  • `/endstream [recap]` - Conclude session & unpin\n"
                        "  • `/streamschedule <time> - <topic>` - Announce stream schedule\n\n"
                        "7️⃣ *Ban Users & Moderation:*\n"
                        "  • `/ban` (Reply or `<id>`) - Permanent ban\n"
                        "  • `/unban` (Reply or `<id>`) - Unban user\n"
                        "  • `/kick` (Reply or `<id>`) - Remove member (kick)\n"
                        "  • `/mute [30m|2h|1d]` - Restrict messaging\n"
                        "  • `/unmute` (Reply or `<id>`) - Restore messaging\n\n"
                        "⚙️ *System Controls:*\n"
                        "  • `/end` - Pause 24/7 scanning\n"
                        "  • `/start` - Resume 24/7 scanning\n"
                        f"{sheet_line}\n"
                        f"Current State: {status_str}"
                    )
                    send_telegram(help_msg, chat_id=chat_id, parse_mode="Markdown")
                else:
                    # In groups, ignore casual messages between members so bot does not spam
                    pass
        except Exception as exc:
            log.warning("Telegram listener error: %s", scrub(exc))
            STOP.wait(3)


# =============================================================================
# ENTRY POINTS
# =============================================================================
SHEETS_ON = False


def run_test() -> int:
    """`python trader_bot.py --test` : verifies Binance, Telegram and Google Sheets."""
    print("1) Binance public API ...")
    try:
        client = BinanceClient()
        print(f"   OK - {SYMBOLS[0]} price = {fmt_price(client.price(SYMBOLS[0]))}")
    except Exception as exc:
        print(f"   FAILED: {exc}")

    print("2) Telegram ...")
    if send_telegram("✅ trader_bot test message - Telegram is configured correctly."):
        print("   OK - check your Telegram chat")
    else:
        print("   FAILED (check TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID, and press START on your bot)")

    print("3) Google Sheets ...")
    if not sheets_enabled():
        print("   SKIPPED/DISABLED (need: pip install gspread, credentials.json or GOOGLE_CREDENTIALS_JSON, GOOGLE_SHEET_ID or NAME)")
    else:
        try:
            auth_source = ".env secret (GOOGLE_CREDENTIALS_JSON)" if GOOGLE_CREDENTIALS_JSON else f"file ({GOOGLE_CREDENTIALS_FILE})"
            SheetsLogger().append("Scan Log", [fmt_ts(datetime.now(LOCAL_TZ)), "TEST", "-", "None", "TEST ROW"])
            print(f"   OK - connected and appended to 'Scan Log' via {auth_source}")
        except Exception as exc:
            print(f"   FAILED: {exc}")

    print("4) Groq AI API ...")
    if not GROQ_API_KEY:
        print("   SKIPPED/DISABLED (need: GROQ_API_KEY in .env)")
    else:
        try:
            url = "https://api.groq.com/openai/v1/chat/completions"
            h = {"Authorization": f"Bearer {GROQ_API_KEY}", "Content-Type": "application/json"}
            p = {
                "model": GROQ_MODEL,
                "messages": [
                    {"role": "system", "content": "You are a crypto quantitative analyst. Reply in JSON: {\"status\": \"READY\", \"model\": \"qwen\"}"},
                    {"role": "user", "content": "Ping test."}
                ],
                "response_format": {"type": "json_object"},
                "max_tokens": 40
            }
            r = requests.post(url, headers=h, json=p, timeout=REQUEST_TIMEOUT)
            if r.status_code == 200:
                resp_json = r.json()
                content = resp_json["choices"][0]["message"]["content"].strip()
                print(f"   OK - Model '{GROQ_MODEL}' connected successfully (JSON mode: {content})")
            else:
                print(f"   FAILED (HTTP {r.status_code}: {r.text})")
        except Exception as exc:
            print(f"   FAILED: {exc}")

    print("5) Cloudinary & mplfinance ...")
    if not mpf:
        print("   SKIPPED/DISABLED: mplfinance not installed")
    else:
        print("   OK - mplfinance loaded successfully")

    if not cloudinary_configured():
        print("   SKIPPED/DISABLED (need: CLOUDINARY_CLOUD_NAME, CLOUDINARY_API_KEY, CLOUDINARY_API_SECRET in .env)")
    else:
        try:
            ping_res = cloudinary.api.ping()
            print(f"   OK - Cloudinary connected successfully (status: {ping_res.get('status', 'OK')})")
        except Exception as exc:
            print(f"   WARNING (Cloudinary ping failed: {exc})")

    print("6) Day Trader Skill Quantitative Engines ...")
    try:
        # Test Monte Carlo
        test_candles = [{"open": 100, "high": 102, "low": 99, "close": 101} for _ in range(30)]
        mc = run_monte_carlo_simulation(test_candles, 100, 98, 105, simulations=1000)
        print(f"   OK - Time Machine Monte Carlo ({mc['simulations']} runs): Win {mc['target_win_prob']} | Stop {mc['stop_loss_prob']} | Edge: {mc['edge']}")
        # Test Risk Budget
        order = RISK_MGR.calculate_position(100, 98, 105)
        print(f"   OK - Risk Budget Manager: Qty {order.get('quantity_str')} | Capital ${order.get('capital_required_usd')} | RR {order.get('risk_reward_ratio')}")
        # Test Macro & Whale
        sentiment = get_crypto_sentiment()
        print(f"   OK - Macro Sentiment (Fear & Greed): {sentiment.get('score')}/100 ({sentiment.get('classification')})")
        # Test Paper Broker
        p_count = len(PAPER_BROKER.get_open_positions())
        print(f"   OK - Paper Broker Engine: Ready ({p_count} open trades)")
    except Exception as exc:
        print(f"   FAILED: {exc}")

    print("7) Delta Exchange Testnet Broker ...")
    if not DELTA_BROKER.enabled:
        print(f"   SKIPPED/DISABLED (DELTA_TESTNET_ENABLED=false in .env | Base URL: {DELTA_BROKER.base_url})")
    elif not DELTA_BROKER.api_key:
        print(f"   WARNING (DELTA_TESTNET_ENABLED=true but DELTA_API_KEY is not set in .env)")
    else:
        try:
            bal = DELTA_BROKER.get_balance()
            if "error" in bal:
                print(f"   WARNING (Delta auth/connectivity issue: {bal.get('error')})")
            else:
                print(f"   OK - Delta Testnet connected ({DELTA_BROKER.base_url})")
        except Exception as exc:
            print(f"   FAILED: {exc}")

    return 0


def evaluate_autonomous_dynamic_exit(pos: Dict[str, Any], client: BinanceClient, state: dict) -> None:
    """
    Autonomous Trade Lifecycle: Dynamic Exit, Opposing MSS Shield & Breakeven Migration.
    Runs periodically for open positions in AUTONOMOUS mode.
    If an opposing market structure shift (MSS) occurs, closes early to protect capital.
    If profit >= 1.2R, secures stop-loss at breakeven.
    """
    trade_id = pos.get("trade_id")
    sym = pos.get("symbol")
    direction = pos.get("direction", "LONG").upper()
    entry = float(pos.get("entry_price", 0.0))
    stop_loss = float(pos.get("stop_loss", 0.0))
    if not trade_id or not sym or entry <= 0:
        return

    now_ts = time.time()
    last_eval = pos.get("last_ai_eval_ts", 0)
    # Check at most once every 60 seconds per position
    if (now_ts - last_eval) < 60:
        return
    pos["last_ai_eval_ts"] = now_ts

    try:
        df_5m = client.klines(sym, "5m", 15)
        if df_5m is None or len(df_5m) < 6:
            return
        cur_price = float(df_5m["close"].iloc[-1])
        recent_high = float(df_5m["high"].iloc[-6:-1].max())
        recent_low = float(df_5m["low"].iloc[-6:-1].min())
        latest_close = float(df_5m["close"].iloc[-1])

        # Opposing Market Structure Shift (MSS) detection
        opposing_mss = False
        mss_reason = ""
        if direction == "LONG":
            if latest_close < recent_low and cur_price < entry:
                opposing_mss = True
                mss_reason = f"Opposing Bearish MSS: 5m candle ({cur_price:.4f}) broke structure low {recent_low:.4f}"
        else:  # SHORT
            if latest_close > recent_high and cur_price > entry:
                opposing_mss = True
                mss_reason = f"Opposing Bullish MSS: 5m candle ({cur_price:.4f}) broke structure high {recent_high:.4f}"

        if opposing_mss:
            log.warning("🚨 Autonomous Dynamic Exit triggered on %s: %s", sym, mss_reason)
            closed_event = PAPER_BROKER.close_position_early(trade_id, cur_price, reason=f"AI MSS Panic Exit: {mss_reason}")
            if closed_event:
                if hasattr(DELTA_BROKER, "close_position_on_exchange"):
                    DELTA_BROKER.close_position_on_exchange(sym)
                else:
                    DELTA_BROKER.cancel_all_orders_for_symbol(sym)
                send_telegram(
                    f"🚨 *AI AUTONOMOUS DYNAMIC EXIT (CAPITAL SHIELD)*\n\n"
                    f"• Symbol: *{sym} ({direction})*\n"
                    f"• Reason: `{mss_reason}`\n"
                    f"• Exit Price: `${cur_price:,.4f}`\n"
                    f"• Realized PnL: `${closed_event.get('total_pnl_usd', 0):+.2f}`\n"
                    f"_Trade aborted before hit of hard stop-loss._",
                    parse_mode="Markdown"
                )
                return

        # Autonomous Stop-to-Breakeven migration
        is_long = direction == "LONG"
        r_dist = abs(entry - stop_loss)
        if r_dist > 0:
            current_gain = (cur_price - entry) if is_long else (entry - cur_price)
            current_r = current_gain / r_dist
            current_stage = pos.get("stage", "OPEN")
            if current_r >= 1.2 and current_stage in ("OPEN", "PENDING"):
                upd = PAPER_BROKER.update_position_stop(trade_id, new_stop=entry, stage="BE")
                if upd:
                    c_size = DELTA_BROKER.normalize_contract_size(sym, float(pos.get("remaining_qty", pos.get("quantity", 1.0))))
                    close_side = "sell" if is_long else "buy"
                    DELTA_BROKER.update_stop_loss_to_breakeven(sym, c_size, close_side, entry)
                    send_telegram(
                        f"🛡️ *AI AUTONOMOUS STOP-LOSS MIGRATED TO BREAKEVEN*\n\n"
                        f"• Symbol: *{sym} ({direction})*\n"
                        f"• Current Profit: `+{current_r:.2f}R`\n"
                        f"• Protected Entry: `${entry:,.4f}`\n"
                        f"_Risk-free runner status activated._",
                        parse_mode="Markdown"
                    )
    except Exception as d_exc:
        log.warning("Dynamic exit eval error for %s: %s", sym, d_exc)


def paper_position_tracker_loop(client: BinanceClient, state: dict) -> None:
    """Continuously evaluates open paper trades against live prices every 10 seconds."""
    log.info("Paper position real-time tracking thread started (10s interval)...")
    tracker_cb = NetworkCircuitBreaker(name="PaperTracker")
    while not STOP.is_set():
        try:
            open_positions = PAPER_BROKER.get_open_positions()
            if open_positions:
                syms = list({p["symbol"] for p in open_positions})
                prices = {}
                fetch_err = None
                for s in syms:
                    try:
                        prices[s] = client.price(s)
                    except Exception as p_err:
                        fetch_err = p_err

                # Stale Data & Timestamp Sanity Guard (3 minutes = 180s)
                stale_syms = []
                for s in list(prices.keys()):
                    is_fresh, fresh_msg = verify_market_data_freshness(s, client=client, max_age_seconds=180.0)
                    if not is_fresh:
                        log.warning("10s Tracker evaluation halted for %s: %s", s, fresh_msg)
                        stale_syms.append(s)
                for s in stale_syms:
                    prices.pop(s, None)

                if fetch_err and not prices:
                    tracker_cb.record_failure(fetch_err)
                elif prices:
                    tracker_cb.record_success()

                    # Autonomous dynamic exit evaluation
                    if get_execution_mode() == "AUTONOMOUS":
                        for pos_item in list(open_positions):
                            evaluate_autonomous_dynamic_exit(pos_item, client, state)

                    events = PAPER_BROKER.update_positions(prices)
                    for pe in events:
                        send_telegram(pe["message"], parse_mode="Markdown")
                        pe_type = pe.get("type")
                        sym = pe.get("symbol", "")
                        td = pe.get("trade_data", {})

                        # 1. Breakeven Migration hook on Delta Exchange when TP1 or TP2 is hit (Lot Size Precision)
                        if pe_type in ("TP1_HIT", "TP2_HIT"):
                            try:
                                is_long = pe.get("direction", "LONG").upper() == "LONG"
                                close_side = "sell" if is_long else "buy"
                                rem_qty = pe.get("remaining_qty") or td.get("remaining_qty") or td.get("quantity", 1.0)
                                c_size = DELTA_BROKER.normalize_contract_size(sym, float(rem_qty))
                                be_price = float(pe.get("new_stop") or td.get("entry_price", 0.0))
                                if be_price > 0:
                                    be_res = DELTA_BROKER.update_stop_loss_to_breakeven(
                                        symbol=sym,
                                        size=c_size,
                                        side=close_side,
                                        entry_price=be_price,
                                    )
                                    if be_res.get("status") == "MIGRATED_TO_BREAKEVEN":
                                        log.info("Delta Breakeven successfully updated for %s @ %s (runner: %s contracts)", sym, be_price, c_size)
                            except Exception as be_exc:
                                log.warning("Delta breakeven migration error: %s", be_exc)

                        # 2. Bracket Order Cleanup (OCO Simulation) when trade completely closes
                        if pe_type in ("TP3_HIT", "STOP_HIT", "BE_HIT", "STALE_ALERT"):
                            try:
                                clean_res = DELTA_BROKER.cancel_all_orders_for_symbol(sym)
                                if clean_res.get("status") == "CLEANED":
                                    log.info("Delta OCO cleanup completed for %s: orphan orders cancelled", sym)
                            except Exception as cl_exc:
                                log.warning("Delta order cleanup error: %s", cl_exc)

                            queue_row(state, "Paper Trading PnL", [
                                fmt_ts(datetime.now(LOCAL_TZ)),
                                pe.get("trade_id", "N/A"),
                                pe.get("symbol", "N/A"),
                                pe.get("direction", "N/A"),
                                round(float(td.get("entry_price", 0)), 6),
                                round(float(pe.get("exit_price", 0)), 6),
                                td.get("quantity", 0),
                                round(float(pe.get("total_pnl_usd", 0)), 2),
                                round(float(pe.get("realized_r", 0)), 2),
                                pe.get("exit_reason", "N/A"),
                                f"{int((time.time() - float(td.get('opened_at', time.time()))) // 60)} mins",
                            ])
                            queue_row(state, "Trade_Journal", [
                                fmt_ts(datetime.now(LOCAL_TZ)),
                                pe.get("trade_id", "N/A"),
                                pe.get("symbol", "N/A"),
                                pe.get("direction", "N/A"),
                                round(float(td.get("entry_price", 0)), 6),
                                round(float(pe.get("exit_price", 0)), 6),
                                td.get("quantity", 0),
                                round(float(pe.get("total_pnl_usd", 0)), 2),
                                round(float(pe.get("realized_r", 0)), 2),
                                pe.get("exit_reason", "N/A"),
                                f"{int((time.time() - float(td.get('opened_at', time.time()))) // 60)} mins",
                                td.get("ai_grade", "N/A"),
                                get_execution_mode(),
                            ])
            else:
                tracker_cb.record_success()
        except Exception as exc:
            tracker_cb.record_failure(exc)
            log.warning("Position tracker error: %s", exc)

        update_daemon_heartbeat(status="ACTIVE")
        sleep_time = tracker_cb.get_sleep_duration(base_interval=10.0)
        STOP.wait(sleep_time)


def keep_alive_pinger_loop() -> None:
    """
    Automatic 24/7 Keep-Alive Daemon:
    Periodically sends lightweight GET requests to Render / Cloud Proxy or Web Dashboard
    every 5 minutes (default 300s) to keep cloud free-tier instances permanently awake.
    Configurable via KEEP_ALIVE_URL in .env, or auto-detects Render's native RENDER_EXTERNAL_URL.
    """
    raw_urls = os.getenv("KEEP_ALIVE_URL", "").strip()
    render_ext = os.getenv("RENDER_EXTERNAL_URL", "").strip()

    urls_to_ping: list[str] = []
    if raw_urls:
        urls_to_ping.extend([u.strip() for u in raw_urls.split(",") if u.strip()])
    elif render_ext:
        urls_to_ping.append(f"{render_ext.rstrip('/')}/health")

    if not urls_to_ping:
        log.debug("[KeepAlive] No KEEP_ALIVE_URL or RENDER_EXTERNAL_URL configured. Keep-alive daemon sleeping.")
        return

    interval = 300  # Default: 5 minutes (300 seconds)
    try:
        interval = max(60, int(os.getenv("KEEP_ALIVE_INTERVAL_SECONDS", "300")))
    except Exception:
        interval = 300

    log.info("[KeepAlive] 24/7 Service Keep-Alive active! Target(s): %s (Interval: %ss)", urls_to_ping, interval)

    # Initial brief warm-up delay (15s) so servers finish booting before receiving pings
    if STOP.wait(15.0):
        return

    while not STOP.is_set():
        for target_url in urls_to_ping:
            try:
                req_url = target_url
                if not req_url.startswith("http://") and not req_url.startswith("https://"):
                    req_url = f"https://{req_url}"
                req = urllib.request.Request(
                    req_url,
                    headers={"User-Agent": "TradeBot-KeepAlive/2.0 (+https://github.com/amit-programmer/trade)"}
                )
                with urllib.request.urlopen(req, timeout=10) as resp:
                    code = getattr(resp, "status", 200)
                log.info("[KeepAlive] Pinged %s -> HTTP %s (Service kept awake)", req_url, code)
            except Exception as p_err:
                log.debug("[KeepAlive] Ping to %s: %s", target_url, p_err)

        if STOP.wait(float(interval)):
            break


def main() -> int:
    global SHEETS_ON
    parser = argparse.ArgumentParser(description="Liquidity sweep + OB retest alert bot")
    parser.add_argument("--test", action="store_true", help="test Binance/Telegram/Sheets connections and exit")
    parser.add_argument("--once", action="store_true", help="run a single scan cycle and exit")
    parser.add_argument("--health", action="store_true", help="Inspect heartbeat.json health for docker/systemd and exit")
    args = parser.parse_args()

    if args.health:
        return run_health_check()

    setup_logging()
    if not validate_system_prerequisites():
        return 1

    # Single-instance PID lock: terminate any stale background instance to prevent Telegram 409 Conflict
    if not args.health and not args.test and not args.once:
        acquire_bot_pid_lock(force_kill_stale=True)

    SHEETS_ON = sheets_enabled()

    if args.test:
        return run_test()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    state = load_state()
    client = BinanceClient()
    sheets = SheetsLogger() if SHEETS_ON else None
    health = {"fails": 0, "notified": False}

    # Reconcile Delta exchange positions on startup to prevent duplicate orders
    if DELTA_BROKER.enabled:
        reconcile_res = DELTA_BROKER.reconcile_state_on_startup(PAPER_BROKER)
        log.info("Delta startup state reconciliation: %s", reconcile_res.get("status"))

    log.info("Starting | symbols=%s | timeframes=%s | interval=%ss | telegram=%s | sheets=%s | tz=%s",
             ",".join(SYMBOLS), TIMEFRAME, SCAN_INTERVAL, telegram_configured(), SHEETS_ON, TZ_NAME)
    if not SHEETS_ON:
        log.info("Google Sheets logging is OFF (missing gspread, credentials file, or sheet id/name).")
    if SEND_STARTUP_MESSAGE and telegram_configured() and not args.once:
        sheet_url = get_sheet_link()
        sheet_text = f"\n📊 *Google Sheet:* [Open Live Sheet]({sheet_url})" if sheet_url else ""
        send_telegram(f"🤖 *trader_bot started.* Watching {', '.join(SYMBOLS)} on {TIMEFRAME} ({SCAN_INTERVAL}s scan cycle).{sheet_text}", parse_mode="Markdown")

    if not args.once:
        if TELEGRAM_TOKEN:
            t_listener = threading.Thread(
                target=telegram_listener_loop,
                args=(client, sheets, state),
                name="TelegramListener",
                daemon=True,
            )
            t_listener.start()

        t_pos_tracker = threading.Thread(
            target=paper_position_tracker_loop,
            args=(client, state),
            name="PaperPositionTracker",
            daemon=True,
        )
        t_pos_tracker.start()

        # Keep-Alive Pinger Thread (Keeps Render free tier & proxies awake 24/7)
        t_keep_alive = threading.Thread(
            target=keep_alive_pinger_loop,
            name="KeepAlivePinger",
            daemon=True,
        )
        t_keep_alive.start()

    scanner_cb = NetworkCircuitBreaker(name="ScannerMain")
    last_keep_alive_ping = 0.0
    while not STOP.is_set():                       # 24/7 loop
        if not SCANNING_ACTIVE.is_set():
            # Analysis is paused by user ('end' command)
            # Sleep lightly so we stay responsive to STOP or start
            STOP.wait(2.0)
            continue

        started = time.time()
        try:
            run_cycle(client, sheets, state, health)
            scanner_cb.record_success()
        except Exception as sc_err:                    # absolute safety net: never crash
            scanner_cb.record_failure(sc_err)
            log.exception("Unhandled error in scan cycle - continuing")

        # Fallback inline Keep-Alive Ping check every ~5 minutes (300s)
        now_ts = time.time()
        if (now_ts - last_keep_alive_ping) >= 300.0:
            last_keep_alive_ping = now_ts
            k_url = os.getenv("KEEP_ALIVE_URL", "").strip() or os.getenv("RENDER_EXTERNAL_URL", "").strip()
            if k_url:
                try:
                    p_target = k_url.split(",")[0].strip()
                    if not p_target.startswith("http"):
                        p_target = f"https://{p_target}"
                    if not p_target.endswith("/health") and not p_target.endswith("/healthz"):
                        p_target = f"{p_target.rstrip('/')}/health"
                    urllib.request.urlopen(p_target, timeout=10)
                except Exception:
                    pass
        if args.once:
            break
        # Interruptible equivalent of time.sleep(SCAN_INTERVAL) with circuit breaker backoff
        base_sleep = max(1.0, SCAN_INTERVAL - (time.time() - started))
        actual_sleep = scanner_cb.get_sleep_duration(base_sleep)
        STOP.wait(actual_sleep)

    save_state(state)
    try:
        PAPER_BROKER.shutdown()
    except Exception:
        pass
    log.info("Stopped cleanly.")
    return 0


if __name__ == "__main__":
    sys.exit(main())