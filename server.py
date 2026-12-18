"""
server.py - FastAPI Web Dashboard & REST API for 24/7 SMC Crypto Trading Bot.

Provides:
- Web Dashboard UI on http://127.0.0.1:8000/
- Real-time bot status, paper trading portfolio, Fear & Greed sentiment, and Whale derivatives flow
- Interactive REST endpoints to control bot scanning and 1-click paper trade approvals
- Full multi-process state synchronization with trader_bot.py
"""
from __future__ import annotations

import asyncio
import collections
import concurrent.futures
import hmac
import html as html_lib
import json
import logging
import math
import os
import sys
import threading
import time
import requests
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
from dotenv import load_dotenv

# Ensure .env is loaded before importing brokers or submodules
ENV_PATH = Path(__file__).resolve().parent / ".env"
load_dotenv(ENV_PATH)

# Windows console UTF-8 resilience
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

try:
    from fastapi import FastAPI, File, Form, HTTPException, Request, UploadFile, WebSocket, WebSocketDisconnect
    from fastapi.middleware.cors import CORSMiddleware
    from fastapi.responses import HTMLResponse, JSONResponse
    from pydantic import BaseModel, Field
except ImportError:
    print("\n" + "=" * 65)
    print("❌ DEPENDENCY ERROR: 'fastapi' module nahi mila!")
    print("Dashboard server run karne ke liye dependencies install karein:")
    print("   pip install -r requirements.txt")
    print("Ya direct FastAPI aur Uvicorn install karein:")
    print("   pip install fastapi uvicorn")
    print("=" * 65 + "\n")
    sys.exit(1)

from engine_paper_broker import PAPER_BROKER
from engine_macro_filter import get_crypto_sentiment, check_macro_event_block
from engine_whale_tracker import get_whale_derivatives_data
from engine_delta_broker import DELTA_BROKER
from engine_adaptive_tuner import (
    load_adaptive_config,
    save_adaptive_config,
    run_adaptive_self_tuning,
    apply_adaptive_config_to_strategy,
)

# Import core configurations and state helpers safely from trader_bot
from trader_bot import (
    CFG,
    SYMBOLS,
    TIMEFRAMES,
    SCAN_INTERVAL,
    GROQ_MODEL,
    SCANNING_ACTIVE,
    BinanceClient,
    generate_daily_bias_screener,
    get_sheet_link,
    load_state,
    save_state,
    get_execution_mode,
    set_execution_mode,
    fmt_price,
    send_telegram,
    telegram_configured,
)

log = logging.getLogger("trade_server")

# --- WebSocket Streaming & Terminal Log Ring Buffer ---
TERMINAL_LOGS: collections.deque[Dict[str, str]] = collections.deque(maxlen=300)


class TerminalLogHandler(logging.Handler):
    def emit(self, record):
        try:
            msg = self.format(record)
            TERMINAL_LOGS.append({
                "time": datetime.now(timezone.utc).strftime("%H:%M:%S"),
                "level": record.levelname,
                "msg": msg,
            })
        except Exception:
            pass


_term_handler = TerminalLogHandler()
_term_handler.setFormatter(logging.Formatter("[%(asctime)s] %(levelname)s [%(name)s] %(message)s", datefmt="%H:%M:%S"))
logging.getLogger().addHandler(_term_handler)


class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []
        self._lock = threading.Lock()

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        with self._lock:
            if websocket not in self.active_connections:
                self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        with self._lock:
            try:
                if websocket in self.active_connections:
                    self.active_connections.remove(websocket)
            except Exception:
                pass

    def prune_dead_connections(self) -> int:
        """Removes any stale, disconnected, or dead WebSocket connections from the active pool."""
        with self._lock:
            alive: List[WebSocket] = []
            for ws in self.active_connections:
                try:
                    state = getattr(ws, "client_state", None)
                    if state is not None and getattr(state, "name", "") == "DISCONNECTED":
                        continue
                    alive.append(ws)
                except Exception:
                    continue
            pruned = len(self.active_connections) - len(alive)
            self.active_connections = alive
            return pruned

    async def broadcast(self, message: dict):
        with self._lock:
            conns = list(self.active_connections)
        dead: List[WebSocket] = []
        for connection in conns:
            try:
                await connection.send_json(message)
            except Exception:
                dead.append(connection)
        if dead:
            with self._lock:
                for d in dead:
                    try:
                        if d in self.active_connections:
                            self.active_connections.remove(d)
                    except Exception:
                        pass


manager = ConnectionManager()

app = FastAPI(
    title="SMC Crypto Trading Bot API & Dashboard",
    description="24/7 Quantitative Liquidity Sweep Scanner, Paper Trading Engine & Smart Money Intelligence",
    version="2.0.0",
)

DASHBOARD_API_TOKEN = os.getenv("DASHBOARD_API_TOKEN", "").strip()
_ALLOWED_ORIGINS = [
    o.strip()
    for o in os.getenv("ALLOWED_ORIGINS", "http://127.0.0.1:8000,http://localhost:8000").split(",")
    if o.strip()
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=_ALLOWED_ORIGINS,
    allow_credentials=False,
    allow_methods=["GET", "POST", "PATCH", "DELETE", "OPTIONS"],
    allow_headers=["Authorization", "Content-Type", "X-API-Key"],
)


def _is_local_client(host: Optional[str]) -> bool:
    return str(host or "").strip() in ("127.0.0.1", "::1", "localhost", "testclient")


def _is_valid_dashboard_token(candidate: Optional[str]) -> bool:
    if not DASHBOARD_API_TOKEN:
        return False
    if not candidate:
        return False
    return hmac.compare_digest(candidate.strip(), DASHBOARD_API_TOKEN)


@app.middleware("http")
async def dashboard_auth_middleware(request: Request, call_next):
    path = request.url.path
    if request.method == "OPTIONS" or path in ("/", "/health", "/healthz"):
        return await call_next(request)
    if path.startswith("/api/") or path == "/emergency-stop":
        if not DASHBOARD_API_TOKEN:
            # Fail closed for non-localhost / Render proxy callers when DASHBOARD_API_TOKEN is unset
            if os.getenv("RENDER") or not _is_local_client(request.client.host if request.client else None):
                return JSONResponse(status_code=401, content={"detail": "Unauthorized: DASHBOARD_API_TOKEN not configured"})
        else:
            auth_hdr = request.headers.get("authorization", "")
            bearer = auth_hdr[7:].strip() if auth_hdr.lower().startswith("bearer ") else None
            api_key = request.headers.get("x-api-key")
            if not (_is_valid_dashboard_token(bearer) or _is_valid_dashboard_token(api_key)):
                return JSONResponse(status_code=401, content={"detail": "Unauthorized: valid DASHBOARD_API_TOKEN required"})
    return await call_next(request)


_ORDERBOOK_EXECUTOR = concurrent.futures.ThreadPoolExecutor(max_workers=4)
_BACKTEST_SEMAPHORE = asyncio.Semaphore(2)

_client = BinanceClient()


@app.get("/health")
@app.get("/healthz")
def health_check() -> Dict[str, Any]:
    return {
        "status": "healthy",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "scanning_active": SCANNING_ACTIVE.is_set(),
    }


@app.get("/api/status")
def get_status() -> Dict[str, Any]:
    state = load_state()
    stats = state.get("stats", {})
    return {
        "scanning_active": SCANNING_ACTIVE.is_set(),
        "symbols": SYMBOLS,
        "timeframes": TIMEFRAMES,
        "scan_interval_sec": SCAN_INTERVAL,
        "groq_model": GROQ_MODEL,
        "total_scans": stats.get("scans", 0),
        "total_alerts": len(stats.get("alerts", [])),
        "errors": stats.get("errors", 0),
        "sheet_link": get_sheet_link(),
        "recent_alerts": stats.get("alerts", [])[-10:],
    }


@app.get("/api/paper")
def get_paper_trades() -> Dict[str, Any]:
    paper_positions = PAPER_BROKER.get_open_positions()
    delta_positions = DELTA_BROKER.get_formatted_open_positions()
    summary = PAPER_BROKER.get_summary_text()
    history = PAPER_BROKER.get_closed_positions()
    pending = PAPER_BROKER.pending_approvals
    return {
        "open_positions": paper_positions,
        "delta_positions": delta_positions,
        "all_open_positions": delta_positions + paper_positions,
        "closed_positions_count": len(history),
        "closed_positions": history[-20:],
        "summary_text": summary,
        "pending_count": len(pending),
        "pending_setups": pending,
    }


@app.post("/api/paper/approve/{trade_id}")
def approve_paper_trade(trade_id: str) -> Dict[str, Any]:
    trade = PAPER_BROKER.approve_trade(trade_id)
    if not trade:
        raise HTTPException(status_code=404, detail="Pending trade not found or already processed")
    if trade.get("status") == "BLOCKED":
        return {
            "status": "BLOCKED",
            "message": trade.get("blocked_reason") or trade.get("detail", "Blocked by risk guard"),
            "trade": trade,
        }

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

    if telegram_configured():
        send_telegram(
            f"🟢 *Paper Trade Approved via Web Dashboard!*\n\n"
            f"• Pair: *{trade['symbol']} ({trade['direction']})*\n"
            f"• Sizing: `{trade['quantity']} {trade['symbol'].replace('USDT', '')}` (~${trade['max_loss_usd']:g} Risk)\n"
            f"• Entry: `${trade['entry_price']:,.4f}`\n"
            f"• Target 1 (1.5R): `${trade['tp1']:,.4f}` (Auto-BE trigger)\n"
            f"• Target 2: `${trade['tp2']:,.4f}`\n"
            f"• Stop Loss: `${trade['stop_loss']:,.4f}`"
            f"{delta_text}",
            parse_mode="Markdown"
        )
    return {"status": "APPROVED", "trade_id": trade_id, "trade": trade, "delta_execution": delta_res}


@app.post("/api/paper/reject/{trade_id}")
def reject_paper_trade(trade_id: str) -> Dict[str, Any]:
    success = PAPER_BROKER.reject_trade(trade_id)
    if not success:
        raise HTTPException(status_code=404, detail="Pending trade not found or already processed")
    return {"status": "REJECTED", "trade_id": trade_id}


@app.get("/api/sentiment")
def get_sentiment() -> Dict[str, Any]:
    return get_crypto_sentiment()


@app.get("/api/macro-events")
def get_macro_events() -> Dict[str, Any]:
    return check_macro_event_block(buffer_pre_min=30, buffer_post_min=15)


@app.get("/api/whales")
def get_whales() -> Dict[str, Any]:
    flows = {}
    for s in SYMBOLS:
        try:
            flows[s] = get_whale_derivatives_data(s)
        except Exception as exc:
            flows[s] = {"error": str(exc)}
    return {"whale_flows": flows}


@app.get("/api/screener")
def get_screener() -> Dict[str, Any]:
    screener_text = generate_daily_bias_screener(_client)
    return {"screener_text": screener_text}


DELTA_BALANCE_HISTORY: collections.deque[Dict[str, Any]] = collections.deque(maxlen=60)


@app.get("/api/delta")
def get_delta_status() -> Dict[str, Any]:
    return {
        "enabled": DELTA_BROKER.enabled,
        "base_url": DELTA_BROKER.base_url,
        "has_api_key": bool(DELTA_BROKER.api_key),
        "has_api_secret": bool(DELTA_BROKER.api_secret),
        "product_cache": DELTA_BROKER._product_cache,
        "balance": DELTA_BROKER.get_balance() if (DELTA_BROKER.enabled and DELTA_BROKER.api_key) else {"status": "DISABLED_OR_NO_KEYS"},
    }


@app.get("/api/delta/wallet")
def get_delta_wallet() -> Dict[str, Any]:
    """Returns high-fidelity Delta account money balance, available capital, margin utilization, and trend history."""
    summary = DELTA_BROKER.get_financial_summary(paper_broker=PAPER_BROKER)
    now_str = datetime.now(timezone.utc).strftime("%H:%M:%S")

    if not DELTA_BALANCE_HISTORY:
        DELTA_BALANCE_HISTORY.append({
            "time": "Start",
            "equity": summary["total_equity"],
            "available": summary["available_balance"],
            "margin": summary["position_margin"],
        })

    last_val = DELTA_BALANCE_HISTORY[-1]["equity"]
    if len(DELTA_BALANCE_HISTORY) == 1 or abs(last_val - summary["total_equity"]) > 0.001 or len(DELTA_BALANCE_HISTORY) < 3:
        DELTA_BALANCE_HISTORY.append({
            "time": now_str,
            "equity": summary["total_equity"],
            "available": summary["available_balance"],
            "margin": summary["position_margin"],
        })

    summary["history"] = list(DELTA_BALANCE_HISTORY)
    return summary


@app.get("/api/delta/positions")
def get_delta_positions() -> Dict[str, Any]:
    """Returns live open perpetual positions from Delta Exchange."""
    positions = DELTA_BROKER.get_formatted_open_positions()
    return {
        "status": "success",
        "enabled": DELTA_BROKER.enabled,
        "count": len(positions),
        "positions": positions,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


@app.post("/api/delta/close/{symbol}")
def close_delta_position(symbol: str) -> Dict[str, Any]:
    """Closes live open position on Delta Exchange."""
    res = DELTA_BROKER.close_position_on_exchange(symbol)
    if telegram_configured():
        send_telegram(
            f"🛑 *Delta Live Position Closed via Dashboard!*\n\n"
            f"• Asset: *{symbol}*\n"
            f"• Result: `{res.get('status', 'CLOSED')}`",
            parse_mode="Markdown",
        )
    return res


# --- Institutional Market Summary, Order Book L2 & Manual Fast Order Desk ---
_WATCHLIST_SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT", "XAUTUSDT", "PAXGUSDT", "XAGUSDT"]

_DEFAULT_MARKET_TICKERS: Dict[str, Dict[str, Any]] = {
    "BTCUSDT": {
        "symbol": "BTCUSDT",
        "price": 91250.00,
        "change_24h_pct": 2.45,
        "high_24h": 92400.00,
        "low_24h": 89150.00,
        "volume_24h": 28450.25,
        "quote_volume_24h": 2580000000.0,
        "last_updated": 0.0,
    },
    "ETHUSDT": {
        "symbol": "ETHUSDT",
        "price": 3140.50,
        "change_24h_pct": 3.12,
        "high_24h": 3195.00,
        "low_24h": 3020.00,
        "volume_24h": 182400.00,
        "quote_volume_24h": 568000000.0,
        "last_updated": 0.0,
    },
    "SOLUSDT": {
        "symbol": "SOLUSDT",
        "price": 218.40,
        "change_24h_pct": 5.80,
        "high_24h": 224.50,
        "low_24h": 204.00,
        "volume_24h": 452000.00,
        "quote_volume_24h": 96500000.0,
        "last_updated": 0.0,
    },
    "XRPUSDT": {
        "symbol": "XRPUSDT",
        "price": 1.1450,
        "change_24h_pct": -1.25,
        "high_24h": 1.2100,
        "low_24h": 1.0950,
        "volume_24h": 85400000.0,
        "quote_volume_24h": 97800000.0,
        "last_updated": 0.0,
    },
    "DOGEUSDT": {
        "symbol": "DOGEUSDT",
        "price": 0.3845,
        "change_24h_pct": 8.40,
        "high_24h": 0.4120,
        "low_24h": 0.3520,
        "volume_24h": 412000000.0,
        "quote_volume_24h": 158000000.0,
        "last_updated": 0.0,
    },
    "XAUTUSDT": {
        "symbol": "XAUTUSDT",
        "price": 2648.50,
        "change_24h_pct": 0.45,
        "high_24h": 2665.00,
        "low_24h": 2635.00,
        "volume_24h": 18500.00,
        "quote_volume_24h": 48900000.0,
        "last_updated": 0.0,
    },
    "PAXGUSDT": {
        "symbol": "PAXGUSDT",
        "price": 2652.00,
        "change_24h_pct": 0.52,
        "high_24h": 2668.00,
        "low_24h": 2636.00,
        "volume_24h": 14200.00,
        "quote_volume_24h": 37600000.0,
        "last_updated": 0.0,
    },
    "XAGUSDT": {
        "symbol": "XAGUSDT",
        "price": 30.85,
        "change_24h_pct": 0.85,
        "high_24h": 31.40,
        "low_24h": 30.25,
        "volume_24h": 920000.0,
        "quote_volume_24h": 28400000.0,
        "last_updated": 0.0,
    },
}

_MARKET_CACHE: Dict[str, Any] = {
    "timestamp": 0.0,
    "tickers": {k: dict(v) for k, v in _DEFAULT_MARKET_TICKERS.items()},
}
_MARKET_CACHE_LOCK = threading.Lock()

_ORDERBOOK_CACHE: Dict[str, Dict[str, Any]] = {}
_ORDERBOOK_CACHE_LOCK = threading.Lock()


_FAST_SESSION = requests.Session()
_FAST_SESSION.headers.update({"User-Agent": "trade-station/2.0"})


def _update_ticker_cache(sym: str, item: Dict[str, Any], now: float) -> None:
    p = float(item.get("lastPrice") or 0.0)
    chg = float(item.get("priceChangePercent") or 0.0)
    h = float(item.get("highPrice") or p)
    l = float(item.get("lowPrice") or p)
    vol = float(item.get("volume") or 0.0)
    qvol = float(item.get("quoteVolume") or 0.0)
    _MARKET_CACHE["tickers"][sym] = {
        "symbol": sym,
        "price": p,
        "change_24h_pct": chg,
        "high_24h": h,
        "low_24h": l,
        "volume_24h": vol,
        "quote_volume_24h": qvol,
        "last_updated": now,
    }


def _bg_fetch_market_summary() -> None:
    now = time.time()
    try:
        resp = _FAST_SESSION.get(
            "https://api.binance.com/api/v3/ticker/24hr",
            params={"symbols": json.dumps(_WATCHLIST_SYMBOLS)},
            timeout=2.0,
        )
        if resp.status_code == 200:
            raw_list = resp.json()
            if isinstance(raw_list, list):
                with _MARKET_CACHE_LOCK:
                    for item in raw_list:
                        sym = item.get("symbol", "").upper()
                        if sym in _WATCHLIST_SYMBOLS:
                            _update_ticker_cache(sym, item, now)
                    _MARKET_CACHE["timestamp"] = now
                return

        # Fallback: fetch per-symbol (Spot first, then Futures) so non-Spot symbols don't break batch
        for sym in _WATCHLIST_SYMBOLS:
            for url in (
                "https://api.binance.com/api/v3/ticker/24hr",
                "https://fapi.binance.com/fapi/v1/ticker/24hr",
            ):
                try:
                    r = _FAST_SESSION.get(url, params={"symbol": sym}, timeout=1.5)
                    if r.status_code == 200:
                        item = r.json()
                        if isinstance(item, dict) and item.get("lastPrice"):
                            with _MARKET_CACHE_LOCK:
                                _update_ticker_cache(sym, item, now)
                                _MARKET_CACHE["timestamp"] = now
                            break
                except Exception:
                    continue
    except Exception as exc:
        log.debug("Background market summary fetch exception: %s", exc)


def get_market_summary_data() -> Dict[str, Any]:
    """Retrieves 24h market ticker stats for watchlist symbols with instant non-blocking cache."""
    now = time.time()
    with _MARKET_CACHE_LOCK:
        is_stale = (now - _MARKET_CACHE["timestamp"] > 3.0)
        tickers_list = list(_MARKET_CACHE["tickers"].values())
        tickers_map = dict(_MARKET_CACHE["tickers"])

    if is_stale:
        with _MARKET_CACHE_LOCK:
            _MARKET_CACHE["timestamp"] = now
        threading.Thread(target=_bg_fetch_market_summary, daemon=True).start()

    return {
        "status": "success",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "cached": True,
        "symbols": _WATCHLIST_SYMBOLS,
        "tickers": tickers_list,
        "data": tickers_map,
    }


def _bg_fetch_orderbook(sym: str, limit: int) -> None:
    now = time.time()
    try:
        resp = _FAST_SESSION.get(
            "https://api.binance.com/api/v3/depth",
            params={"symbol": sym, "limit": limit},
            timeout=2.0,
        )
        if resp.status_code == 200:
            raw_depth = resp.json()
            if isinstance(raw_depth, dict) and "bids" in raw_depth and "asks" in raw_depth:
                bids = [[float(p), float(q)] for p, q in raw_depth["bids"][:limit]]
                asks = [[float(p), float(q)] for p, q in raw_depth["asks"][:limit]]
                bids.sort(key=lambda x: x[0], reverse=True)
                asks.sort(key=lambda x: x[0])
                best_bid = bids[0][0] if bids else 0.0
                best_ask = asks[0][0] if asks else 0.0
                spread = round(best_ask - best_bid, 6) if (best_ask and best_bid) else 0.0
                mid_price = round((best_ask + best_bid) / 2.0, 6) if (best_ask and best_bid) else (best_bid or best_ask)
                spread_pct = round((spread / mid_price * 100.0), 4) if mid_price > 0 else 0.0
                with _ORDERBOOK_CACHE_LOCK:
                    _ORDERBOOK_CACHE[sym] = {
                        "timestamp": now,
                        "data": {
                            "status": "success",
                            "symbol": sym,
                            "timestamp": datetime.now(timezone.utc).isoformat(),
                            "bids": bids,
                            "asks": asks,
                            "spread": spread,
                            "spread_pct": spread_pct,
                            "mid_price": mid_price,
                            "best_bid": best_bid,
                            "best_ask": best_ask,
                        }
                    }
    except Exception as exc:
        log.debug("Background orderbook fetch exception for %s: %s", sym, exc)


def get_orderbook_data(symbol: str, limit: int = 10) -> Dict[str, Any]:
    """Retrieves top L2 bids/asks, calculate spread and spread percentage with instant non-blocking cache."""
    sym = symbol.strip().upper()
    allowed_syms = set(_WATCHLIST_SYMBOLS) | set(SYMBOLS)
    if sym not in allowed_syms:
        raise HTTPException(status_code=400, detail=f"Unsupported symbol '{sym}'")
    now = time.time()
    limit = max(5, min(50, limit))

    with _ORDERBOOK_CACHE_LOCK:
        cached = _ORDERBOOK_CACHE.get(sym)
        if cached and (now - cached.get("timestamp", 0) < 1.0):
            return cached["data"]

    _ORDERBOOK_EXECUTOR.submit(_bg_fetch_orderbook, sym, limit)

    if cached and "data" in cached:
        return cached["data"]

    ref_price = 100.0
    with _MARKET_CACHE_LOCK:
        t = _MARKET_CACHE["tickers"].get(sym)
        if t and t.get("price"):
            ref_price = float(t["price"])
    if ref_price <= 0:
        ref_price = _DEFAULT_MARKET_TICKERS.get(sym, {}).get("price", 100.0)

    tick = 0.01 if ref_price >= 100 else (0.0001 if ref_price >= 1 else 0.00001)
    spread_step = max(tick, ref_price * 0.0001)

    bids = []
    asks = []
    base_bid = ref_price - (spread_step / 2.0)
    base_ask = ref_price + (spread_step / 2.0)

    for i in range(limit):
        b_p = round(base_bid - (i * spread_step), 4 if ref_price < 1000 else 2)
        b_q = round(max(0.01, (1.2 + (i * 0.35) + ((int(now) + i * 7) % 5) * 0.2) * (1000.0 / ref_price)), 4)
        bids.append([b_p, b_q])

        a_p = round(base_ask + (i * spread_step), 4 if ref_price < 1000 else 2)
        a_q = round(max(0.01, (1.1 + (i * 0.30) + ((int(now) + i * 11) % 5) * 0.2) * (1000.0 / ref_price)), 4)
        asks.append([a_p, a_q])

    bids.sort(key=lambda x: x[0], reverse=True)
    asks.sort(key=lambda x: x[0])

    best_bid = bids[0][0] if bids else 0.0
    best_ask = asks[0][0] if asks else 0.0
    spread = round(best_ask - best_bid, 6) if (best_ask and best_bid) else 0.0
    mid_price = round((best_ask + best_bid) / 2.0, 6) if (best_ask and best_bid) else (best_bid or best_ask)
    spread_pct = round((spread / mid_price * 100.0), 4) if mid_price > 0 else 0.0

    result = {
        "status": "success",
        "symbol": sym,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "bids": bids,
        "asks": asks,
        "spread": spread,
        "spread_pct": spread_pct,
        "mid_price": mid_price,
        "best_bid": best_bid,
        "best_ask": best_ask,
    }

    with _ORDERBOOK_CACHE_LOCK:
        if len(_ORDERBOOK_CACHE) >= 32 and sym not in _ORDERBOOK_CACHE:
            oldest_key = min(_ORDERBOOK_CACHE, key=lambda k: _ORDERBOOK_CACHE[k].get("timestamp", 0))
            _ORDERBOOK_CACHE.pop(oldest_key, None)
        _ORDERBOOK_CACHE[sym] = {"timestamp": now, "data": result}

    return result


class OrderPlaceRequest(BaseModel):
    symbol: str = Field("BTCUSDT", description="Trading pair e.g. BTCUSDT")
    side: str = Field("BUY", description="BUY or SELL (or LONG / SHORT)")
    order_type: str = Field("MARKET", description="MARKET or LIMIT")
    size_usd: float = Field(100.0, description="Position size in USD / USDT notional")
    leverage: float = Field(10.0, description="Leverage multiplier e.g. 10x")
    stop_loss: Optional[float] = Field(None, description="Protective Stop-Loss price")
    take_profit: Optional[float] = Field(None, description="Take-Profit target price")
    limit_price: Optional[float] = Field(None, description="Limit price if LIMIT order")

    class Config:
        extra = "allow"


@app.get("/api/market-summary")
def get_market_summary_endpoint() -> Dict[str, Any]:
    """Returns live 24h market ticker stats (price, 24h change %, 24h high/low, volume) for watchlist symbols."""
    return get_market_summary_data()


@app.get("/api/orderbook/{symbol}")
def get_orderbook_endpoint(symbol: str, limit: int = 10) -> Dict[str, Any]:
    """Returns L2 order book depth (top 10 bids, top 10 asks, spread, spread_pct) for orderbook visualization."""
    return get_orderbook_data(symbol=symbol, limit=limit)


@app.post("/api/order/place")
async def place_order_endpoint(request: Request = None, body_data: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """
    Accepts manual order execution from the dashboard dock:
    symbol, side [BUY/SELL or LONG/SHORT], order_type [MARKET/LIMIT], size_usd, leverage, stop_loss, take_profit, limit_price
    Routes cleanly through DELTA_BROKER or PAPER_BROKER depending on system mode.
    """
    payload: Dict[str, Any] = {}
    if body_data is not None:
        payload = dict(body_data)
    elif request is not None:
        try:
            payload = await request.json()
        except Exception:
            payload = {}

    if not payload and request is not None:
        try:
            form = await request.form()
            if form:
                payload = dict(form)
        except Exception:
            pass

    raw_symbol = str(payload.get("symbol") or payload.get("asset") or "BTCUSDT").strip().upper()
    if not raw_symbol.endswith("USDT") and not raw_symbol.endswith("USD"):
        raw_symbol += "USDT"
    symbol = raw_symbol
    if symbol not in (set(_WATCHLIST_SYMBOLS) | set(SYMBOLS)):
        raise HTTPException(status_code=422, detail=f"Unsupported symbol '{symbol}'")

    raw_side = str(payload.get("side") or payload.get("direction") or "BUY").strip().upper()
    is_buy = raw_side in ("BUY", "LONG")
    side = "buy" if is_buy else "sell"
    direction = "LONG" if is_buy else "SHORT"

    raw_type = str(payload.get("order_type") or payload.get("type") or "MARKET").strip().upper()
    order_type = "LIMIT" if "LIMIT" in raw_type else "MARKET"

    try:
        size_usd = float(payload.get("size_usd") or payload.get("amount") or payload.get("size") or 100.0)
    except (ValueError, TypeError):
        size_usd = 100.0
    if not math.isfinite(size_usd) or size_usd <= 0 or size_usd > 100000.0:
        raise HTTPException(status_code=422, detail="size_usd must be a finite number between 0 and 100000")

    try:
        leverage = float(payload.get("leverage") or 10.0)
        if not math.isfinite(leverage):
            raise ValueError("non-finite leverage")
        leverage = max(1.0, min(100.0, leverage))
    except (ValueError, TypeError):
        leverage = 10.0

    # Determine reference price
    limit_price = payload.get("limit_price") or payload.get("price")
    entry_price = 0.0
    if order_type == "LIMIT" and limit_price:
        try:
            entry_price = float(limit_price)
            if not math.isfinite(entry_price) or entry_price <= 0:
                entry_price = 0.0
        except (ValueError, TypeError):
            entry_price = 0.0

    if entry_price <= 0:
        with _MARKET_CACHE_LOCK:
            t = _MARKET_CACHE["tickers"].get(symbol)
            if t and t.get("price"):
                entry_price = float(t["price"])
        if entry_price <= 0:
            entry_price = float(_DEFAULT_MARKET_TICKERS.get(symbol, {}).get("price", 100.0))

    # Position sizing
    notional_value = size_usd * (leverage if leverage > 1.0 else 1.0)
    quantity = round(notional_value / entry_price, 6) if entry_price > 0 else 1.0

    stop_loss = payload.get("stop_loss")
    take_profit = payload.get("take_profit")

    sl = 0.0
    if stop_loss is not None:
        try:
            sl = float(stop_loss)
            if not math.isfinite(sl):
                raise HTTPException(status_code=422, detail="stop_loss must be finite")
        except (ValueError, TypeError):
            sl = 0.0

    if sl <= 0:
        sl = round(entry_price * 0.985 if direction == "LONG" else entry_price * 1.015, 4)

    tp = 0.0
    if take_profit is not None:
        try:
            tp = float(take_profit)
            if not math.isfinite(tp):
                raise HTTPException(status_code=422, detail="take_profit must be finite")
        except (ValueError, TypeError):
            tp = 0.0

    if tp <= 0:
        tp = round(entry_price * 1.030 if direction == "LONG" else entry_price * 0.970, 4)

    max_loss_usd = round(abs(entry_price - sl) * quantity, 2)
    if max_loss_usd <= 0:
        max_loss_usd = round(size_usd * 0.15, 2)

    # Risk Check
    can_open, block_reason = PAPER_BROKER.can_open_new_trade()
    if not can_open:
        log.warning("Manual order for %s blocked by risk manager: %s", symbol, block_reason)
        return {
            "status": "BLOCKED",
            "reason": block_reason,
            "message": f"Order blocked by risk limits: {block_reason}",
        }

    now_ts = int(time.time() * 1000)
    trade_id = f"manual_{symbol.lower()}_{now_ts}"

    exit_plan = {
        "tp1": {"price": tp, "close_pct": 50},
        "tp2": {"price": round(entry_price + (tp - entry_price) * 1.5, 4), "close_pct": 30},
        "tp3": {"price": round(entry_price + (tp - entry_price) * 2.0, 4), "close_pct": 20},
    }

    # Register in PAPER_BROKER
    PAPER_BROKER.register_pending_setup(
        trade_id=trade_id,
        symbol=symbol,
        direction=direction,
        timeframe="1m",
        entry_price=entry_price,
        stop_loss=sl,
        target=tp,
        quantity=quantity,
        max_loss_usd=max_loss_usd,
        exit_plan=exit_plan,
        ai_grade="MANUAL",
        sim_win_prob="Manual Exec",
    )

    trade = PAPER_BROKER.approve_trade(trade_id)
    if not trade:
        raise HTTPException(status_code=500, detail="Failed to initialize trade in Paper Broker")

    trade["order_type"] = order_type
    trade["leverage"] = leverage
    trade["size_usd"] = size_usd
    trade["source"] = "MANUAL_DOCK"

    # Routing logic: DELTA_BROKER or PAPER_BROKER depending on mode / broker selector
    raw_mode = str(payload.get("mode") or payload.get("broker") or ("DELTA" if DELTA_BROKER.enabled else "PAPER")).strip().upper()
    use_delta = (raw_mode in ("DELTA", "LIVE", "TESTNET")) and DELTA_BROKER.enabled and bool(DELTA_BROKER.api_key) and bool(DELTA_BROKER.api_secret)

    delta_res: Dict[str, Any] = {}
    if use_delta:
        try:
            if order_type == "LIMIT":
                c_size = DELTA_BROKER.normalize_contract_size(symbol, quantity)
                delta_res = DELTA_BROKER.place_order(
                    symbol=symbol,
                    size=c_size,
                    side=side,
                    order_type="limit_order",
                    limit_price=entry_price,
                )
                delta_res["status"] = "SUBMITTED" if delta_res.get("success") else "FAILED"
            else:
                delta_res = DELTA_BROKER.execute_approved_trade(trade)
        except Exception as d_exc:
            log.warning("Delta broker execution error: %s", d_exc)
            delta_res = {"status": "ERROR", "detail": str(d_exc)}
    else:
        delta_res = {
            "status": "PAPER_ROUTED",
            "detail": f"Executed on Virtual Paper Portfolio ({'Delta Testnet bypassed by mode selector' if DELTA_BROKER.enabled else 'Delta Testnet disabled'})",
        }

    if manager.active_connections:
        try:
            await manager.broadcast({
                "type": "ORDER_PLACED",
                "trade_id": trade_id,
                "symbol": symbol,
                "direction": direction,
                "order_type": order_type,
                "entry_price": entry_price,
                "size_usd": size_usd,
                "leverage": leverage,
                "timestamp": time.time(),
            })
        except Exception:
            pass

    if telegram_configured():
        def _bg_telegram_alert():
            try:
                delta_tag = f"• Broker: `Delta Testnet ({delta_res.get('status', 'ROUTED')})`\n" if use_delta else "• Broker: `Virtual Paper Portfolio`\n"
                send_telegram(
                    f"🎯 *Manual Order Executed via Dashboard Dock!*\n\n"
                    f"• Asset: *{symbol} ({direction})*\n"
                    f"• Type: `{order_type}` | Leverage: `{leverage:.0f}x` | Margin: `${size_usd:,.2f}`\n"
                    f"• Coin Sizing: `{quantity:,.4f} {symbol.replace('USDT', '')}` (~${notional_value:,.2f} Notional)\n"
                    f"• Entry: `${entry_price:,.4f}`\n"
                    f"• Stop Loss: `${sl:,.4f}` (~${max_loss_usd:,.2f} Risk)\n"
                    f"• Target TP: `${tp:,.4f}`\n"
                    f"{delta_tag}"
                    f"• Trade ID: `{trade_id}`",
                    parse_mode="Markdown",
                )
            except Exception:
                pass
        threading.Thread(target=_bg_telegram_alert, daemon=True).start()

    return {
        "status": "EXECUTED",
        "trade_id": trade_id,
        "symbol": symbol,
        "side": raw_side,
        "direction": direction,
        "order_type": order_type,
        "entry_price": entry_price,
        "size_usd": size_usd,
        "leverage": leverage,
        "quantity": quantity,
        "stop_loss": sl,
        "take_profit": tp,
        "max_loss_usd": max_loss_usd,
        "paper_trade": trade,
        "delta_execution": delta_res,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


@app.post("/api/control/pause")
def pause_scanning() -> Dict[str, Any]:
    SCANNING_ACTIVE.clear()
    log.info("Scanning paused via API")
    return {"status": "PAUSED", "scanning_active": False}


@app.post("/api/control/resume")
def resume_scanning() -> Dict[str, Any]:
    SCANNING_ACTIVE.set()
    log.info("Scanning resumed via API")
    return {"status": "RESUMED", "scanning_active": True}


def get_micro_agents_status() -> Dict[str, Any]:
    state = load_state()
    stats = state.get("stats", {})
    sentiment = get_crypto_sentiment()
    macro = check_macro_event_block(buffer_pre_min=30, buffer_post_min=15)
    open_pos = PAPER_BROKER.get_open_positions()
    closed_pos = PAPER_BROKER.get_closed_positions()
    wins = sum(1 for p in closed_pos if float(p.get("total_pnl_usd", 0)) > 0)
    win_rate = (wins / len(closed_pos) * 100) if closed_pos else 0.0
    tot_pnl = sum(float(p.get("total_pnl_usd", 0)) for p in closed_pos)
    today_loss = PAPER_BROKER.get_today_realized_loss_usd()
    exec_m = get_execution_mode()

    return {
        "scanner": {
            "name": "Scanner Agent",
            "status": "RUNNING" if SCANNING_ACTIVE.is_set() else "PAUSED",
            "detail": f"{len(SYMBOLS)} Pairs | {len(TIMEFRAMES)} TFs | {stats.get('scans', 0)} cycles",
            "active": SCANNING_ACTIVE.is_set(),
        },
        "filter": {
            "name": "Filter Agent",
            "status": "BLOCKED" if macro.get("is_blocked") else "CLEAR",
            "detail": f"F&G: {sentiment.get('score', 50)} ({sentiment.get('classification', 'Neutral')}) | Macro: {macro.get('status', 'OK')}",
            "active": not macro.get("is_blocked"),
        },
        "sizer": {
            "name": "Sizer Agent",
            "status": "ARMED",
            "detail": f"$20 Max 1R Risk | ATR Sizing | ${today_loss:.2f}/$50 Daily Loss",
            "active": True,
        },
        "executor": {
            "name": "Executor Agent",
            "status": exec_m,
            "detail": f"Broker: {'Delta Testnet' if DELTA_BROKER.enabled else 'Paper Portfolio'} | Mode: {exec_m}",
            "active": True,
        },
        "logger": {
            "name": "Logger Agent",
            "status": "SYNCED",
            "detail": f"Telegram Alerting | 4-Tab Google Sheets | Log Rotation",
            "active": True,
        },
        "equity": {
            "name": "Equity Agent",
            "status": "HEALTHY",
            "detail": f"Net PnL: ${tot_pnl:+.2f} | Win Rate: {win_rate:.1f}% ({len(closed_pos)} trades) | Open: {len(open_pos)}",
            "active": True,
        },
    }


@app.get("/api/agents")
def get_agents_endpoint() -> Dict[str, Any]:
    return get_micro_agents_status()


@app.get("/api/control/mode")
def get_mode_endpoint() -> Dict[str, Any]:
    return {"execution_mode": get_execution_mode()}


@app.post("/api/control/toggle-mode")
def toggle_mode_endpoint() -> Dict[str, Any]:
    curr = get_execution_mode()
    target = "AUTONOMOUS" if curr == "HUMAN" else "HUMAN"
    new_m = set_execution_mode(target)
    if telegram_configured():
        send_telegram(
            f"🔄 *Master Execution Mode Toggled via Web Dashboard!*\n\n"
            f"• *New Mode:* `{new_m}`\n"
            f"• *Behavior:* {'🤖 AI Full Autonomy (Zero-touch Grade A/A+ execution)' if new_m == 'AUTONOMOUS' else '👤 Human Approval Required'}",
            parse_mode="Markdown",
        )
    return {"status": "SUCCESS", "previous_mode": curr, "execution_mode": new_m}


@app.post("/api/control/mode")
async def set_mode_endpoint(req: Request) -> Dict[str, Any]:
    try:
        body = await req.json()
        target = body.get("mode", "HUMAN")
    except Exception:
        target = "HUMAN"
    new_m = set_execution_mode(target)
    return {"status": "SUCCESS", "execution_mode": new_m}


@app.post("/api/paper/close/{trade_id}")
def manual_close_trade(trade_id: str) -> Dict[str, Any]:
    open_positions = PAPER_BROKER.get_open_positions()
    pos = next((p for p in open_positions if p["trade_id"] == trade_id), None)
    if not pos:
        raise HTTPException(status_code=404, detail="Open trade not found")
    sym = pos["symbol"]
    try:
        cur_price = _client.price(sym)
    except Exception:
        cur_price = float(pos.get("entry_price", 0.0))
    closed_event = PAPER_BROKER.close_position_early(trade_id, cur_price, reason="MANUAL_UI_EARLY_CLOSE")
    if not closed_event:
        raise HTTPException(status_code=400, detail="Could not close position early")
    if hasattr(DELTA_BROKER, "close_position_on_exchange"):
        DELTA_BROKER.close_position_on_exchange(sym)
    else:
        DELTA_BROKER.cancel_all_orders_for_symbol(sym)
    if telegram_configured():
        send_telegram(
            f"🛑 *Position Closed Early via Web Dashboard*\n\n"
            f"• Symbol: *{sym} ({pos.get('direction')})*\n"
            f"• Exit Price: `${cur_price:,.4f}`\n"
            f"• Realized PnL: `${closed_event.get('total_pnl_usd', 0):+.2f}`",
            parse_mode="Markdown",
        )
    return {"status": "CLOSED", "trade_id": trade_id, "event": closed_event}


@app.post("/emergency-stop")
@app.post("/api/control/emergency-stop")
def emergency_stop_kill_switch() -> Dict[str, Any]:
    """
    Emergency Kill Switch:
    1. Instantly flattens all open paper positions at current market price.
    2. Flattens all live exchange positions on Delta Exchange and cancels resting orders.
    3. Clears SCANNING_ACTIVE (pauses 24/7 scanner to halt new trade entries).
    4. Dispatches high-priority Telegram alert.
    """
    closed_paper: List[str] = []
    open_positions = PAPER_BROKER.get_open_positions()
    for pos in open_positions:
        tid = pos.get("trade_id")
        sym = pos.get("symbol")
        try:
            cur_price = _client.price(sym) if _client else float(pos.get("entry_price", 0.0))
        except Exception:
            cur_price = float(pos.get("entry_price", 0.0))
        PAPER_BROKER.close_position_early(tid, cur_price, reason="KILL_SWITCH_EMERGENCY_STOP")
        closed_paper.append(f"{sym} ({pos.get('direction')})")

    closed_delta: List[str] = []
    if DELTA_BROKER.enabled:
        delta_positions = DELTA_BROKER.get_formatted_open_positions()
        for dpos in delta_positions:
            dsym = dpos.get("symbol")
            if dsym:
                try:
                    DELTA_BROKER.close_position_on_exchange(dsym)
                    closed_delta.append(dsym)
                except Exception as dex:
                    log.error("Error closing Delta position for %s: %s", dsym, dex)

    # Pause 24/7 scanning
    SCANNING_ACTIVE.clear()

    alert_lines = [
        "🛑 *EMERGENCY KILL SWITCH ACTIVATED*",
        "━━━━━━━━━━━━━━━━━━━━",
        "• *Action:* All open positions emergency closed at market.",
        f"• *Paper Positions Closed ({len(closed_paper)}):* {', '.join(closed_paper) if closed_paper else 'None'}",
        f"• *Delta Positions Closed ({len(closed_delta)}):* {', '.join(closed_delta) if closed_delta else 'None'}",
        "• *Scanner Status:* ⏸️ **PAUSED** (Zero new entries will be taken)",
        "━━━━━━━━━━━━━━━━━━━━",
    ]
    if telegram_configured():
        send_telegram("\n".join(alert_lines), parse_mode="Markdown")

    log.critical("EMERGENCY KILL SWITCH ACTIVATED: Flattened %d paper, %d delta. Scanner PAUSED.",
                 len(closed_paper), len(closed_delta))

    return {
        "status": "ALL_CLOSED",
        "scanning_active": False,
        "closed_paper": closed_paper,
        "closed_delta": closed_delta,
        "message": "Emergency Kill Switch Activated. All open positions flattened and scanner paused.",
    }


@app.get("/api/adaptive-config")
def get_adaptive_config_endpoint() -> Dict[str, Any]:
    return load_adaptive_config()


@app.post("/api/control/run-tuner")
def run_tuner_endpoint() -> Dict[str, Any]:
    closed = PAPER_BROKER.get_closed_positions()
    new_cfg, row = run_adaptive_self_tuning(closed)
    apply_adaptive_config_to_strategy(CFG)
    return {"status": "SUCCESS", "adaptive_config": new_cfg, "log_row": row}


@app.get("/api/strategies")
def list_strategies_endpoint() -> Dict[str, Any]:
    from engine_strategy_registry import list_strategies_with_live_stats
    return {"strategies": list_strategies_with_live_stats()}


@app.post("/api/strategies")
async def create_strategy_endpoint(request: Request) -> Dict[str, Any]:
    from engine_strategy_registry import add_strategy
    payload = await request.json()
    try:
        strat = add_strategy(payload if isinstance(payload, dict) else {})
        return {"status": "CREATED", "strategy": strat}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/strategies/{strategy_id}/toggle")
def toggle_strategy_endpoint(strategy_id: str) -> Dict[str, Any]:
    from engine_strategy_registry import get_strategy, set_strategy_status
    existing = get_strategy(strategy_id)
    if not existing:
        raise HTTPException(status_code=404, detail=f"Strategy '{strategy_id}' not found")
    next_status = "PAUSED" if str(existing.get("status", "")).upper() == "ACTIVE" else "ACTIVE"
    updated = set_strategy_status(strategy_id, next_status)
    return {"status": "UPDATED", "strategy": updated}


@app.post("/api/strategies/{strategy_id}/backtest")
async def backtest_strategy_endpoint(strategy_id: str, request: Request) -> Dict[str, Any]:
    import sys
    from engine_strategy_registry import get_strategy

    strat = get_strategy(strategy_id)
    if not strat:
        raise HTTPException(status_code=404, detail=f"Strategy '{strategy_id}' not found")

    body: Dict[str, Any] = {}
    try:
        body = await request.json()
    except Exception:
        body = {}

    pairs = strat.get("pairs") or ["ETHUSDT"]
    tfs = strat.get("timeframes") or ["1h"]
    symbol = str(body.get("symbol") or pairs[0]).upper()
    timeframe = str(body.get("timeframe") or tfs[0]).lower()
    if timeframe not in ("1m", "5m", "15m", "1h", "4h"):
        raise HTTPException(status_code=422, detail="Invalid timeframe")
    try:
        days = max(1, min(365, int(body.get("days") or 30)))
    except (ValueError, TypeError):
        days = 30

    cmd = [
        sys.executable,
        "engine_backtester.py",
        "--strategy",
        str(strat["id"]),
        "--symbol",
        symbol,
        "--timeframe",
        timeframe,
        "--days",
        str(days),
    ]
    if _BACKTEST_SEMAPHORE.locked():
        raise HTTPException(status_code=429, detail="Too many concurrent backtests; try again shortly.")

    async with _BACKTEST_SEMAPHORE:
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=str(Path(__file__).resolve().parent),
            )
            stdout_b, stderr_b = await asyncio.wait_for(proc.communicate(), timeout=60)
            return {
                "status": "OK" if proc.returncode == 0 else "ERROR",
                "command": " ".join(cmd),
                "output": (stdout_b.decode("utf-8", errors="replace"))[-4000:],
                "error": (stderr_b.decode("utf-8", errors="replace"))[-1000:],
            }
        except asyncio.TimeoutError:
            try:
                proc.kill()
            except Exception:
                pass
            return {
                "status": "TIMEOUT",
                "command": " ".join(cmd),
                "output": "Backtest took >60s. Run from CLI for longer lookbacks.",
                "error": "",
            }


@app.post("/api/screenshot-analysis")
async def screenshot_analysis_endpoint(
    file: UploadFile = File(...),
    override_symbol: Optional[str] = Form(None),
    override_timeframe: Optional[str] = Form(None),
) -> Dict[str, Any]:
    import tempfile
    from engine_trade_screenshot import analyze_trade_screenshot, load_screenshot_history

    MAX_UPLOAD_BYTES = 5 * 1024 * 1024
    chunks: List[bytes] = []
    total_bytes = 0
    while True:
        chunk = await file.read(1024 * 1024)
        if not chunk:
            break
        total_bytes += len(chunk)
        if total_bytes > MAX_UPLOAD_BYTES:
            raise HTTPException(status_code=413, detail="Screenshot file too large (max 5MB).")
        chunks.append(chunk)

    raw_bytes = b"".join(chunks)
    if not raw_bytes:
        raise HTTPException(status_code=400, detail="Empty image file uploaded.")

    raw_suffix = Path(file.filename or "upload.png").suffix.lower()
    suffix = raw_suffix if raw_suffix in (".png", ".jpg", ".jpeg", ".webp") else ".png"
    tmp_file: Optional[Path] = None
    try:
        with tempfile.NamedTemporaryFile(prefix="ui_trade_", suffix=suffix, delete=False) as tf:
            tf.write(raw_bytes)
            tmp_file = Path(tf.name)
        result = analyze_trade_screenshot(
            str(tmp_file),
            filename=file.filename or "screenshot.png",
            override_symbol=override_symbol,
            override_timeframe=override_timeframe,
        )
        result["history"] = load_screenshot_history()
        return result
    finally:
        try:
            if tmp_file and tmp_file.exists():
                tmp_file.unlink()
        except Exception:
            pass


@app.get("/api/screenshot-history")
def screenshot_history_endpoint() -> Dict[str, Any]:
    from engine_trade_screenshot import load_screenshot_history
    return {"history": load_screenshot_history()}


@app.websocket("/ws/terminal")
async def websocket_terminal(websocket: WebSocket):
    if not DASHBOARD_API_TOKEN:
        if os.getenv("RENDER") or not _is_local_client(websocket.client.host if websocket.client else None):
            await websocket.close(code=1008)
            return
    else:
        ws_tok = websocket.query_params.get("token") or websocket.headers.get("x-api-key")
        if not _is_valid_dashboard_token(ws_tok):
            await websocket.close(code=1008)
            return
    await manager.connect(websocket)
    try:
        # Initial snapshot on connection
        paper_pos = PAPER_BROKER.get_open_positions()
        delta_pos = DELTA_BROKER.get_formatted_open_positions()
        snapshot = {
            "type": "SNAPSHOT",
            "execution_mode": get_execution_mode(),
            "scanning_active": SCANNING_ACTIVE.is_set(),
            "open_positions": paper_pos,
            "delta_positions": delta_pos,
            "all_open_positions": delta_pos + paper_pos,
            "pending_approvals": PAPER_BROKER.pending_approvals,
            "closed_count": len(PAPER_BROKER.get_closed_positions()),
            "logs": list(TERMINAL_LOGS)[-50:],
            "agents": get_micro_agents_status(),
            "market_summary": get_market_summary_data(),
        }
        await websocket.send_json(snapshot)

        # Heartbeat & client command listener
        while True:
            data = await websocket.receive_text()
            try:
                msg = json.loads(data)
                if msg.get("action") == "PING":
                    await websocket.send_json({"type": "PONG", "timestamp": time.time()})
                elif msg.get("action") == "TOGGLE_MODE":
                    curr = get_execution_mode()
                    new_m = set_execution_mode("AUTONOMOUS" if curr == "HUMAN" else "HUMAN")
                    await manager.broadcast({"type": "MODE_CHANGE", "execution_mode": new_m})
                elif msg.get("action") == "REFRESH":
                    r_paper_pos = PAPER_BROKER.get_open_positions()
                    r_delta_pos = DELTA_BROKER.get_formatted_open_positions()
                    await websocket.send_json({
                        "type": "REFRESH",
                        "agents": get_micro_agents_status(),
                        "open_positions": r_paper_pos,
                        "delta_positions": r_delta_pos,
                        "all_open_positions": r_delta_pos + r_paper_pos,
                        "pending_approvals": PAPER_BROKER.pending_approvals,
                        "logs": list(TERMINAL_LOGS)[-20:],
                        "market_summary": get_market_summary_data(),
                    })
                elif msg.get("action") == "GET_MARKET_SUMMARY":
                    await websocket.send_json({
                        "type": "MARKET_SUMMARY",
                        "data": get_market_summary_data(),
                    })
                elif msg.get("action") == "GET_ORDERBOOK":
                    sym = msg.get("symbol", "BTCUSDT")
                    limit = int(msg.get("limit", 10))
                    await websocket.send_json({
                        "type": "ORDERBOOK",
                        "data": get_orderbook_data(sym, limit=limit),
                    })
            except Exception:
                pass
    except (WebSocketDisconnect, ConnectionResetError):
        pass
    except Exception as exc:
        log.debug("WebSocket client disconnected: %s", exc)
    finally:
        manager.disconnect(websocket)


# In-memory mtime-based template cache to prevent repeated disk I/O on dashboard requests
_INDEX_HTML_CACHE: Dict[str, Any] = {"mtime": 0.0, "content": ""}


def _get_cached_index_html(tmpl_path: Path) -> str:
    """Reads index.html with mtime caching for zero-disk-I/O overhead while supporting hot reload."""
    try:
        mtime = tmpl_path.stat().st_mtime
        if mtime != _INDEX_HTML_CACHE["mtime"] or not _INDEX_HTML_CACHE["content"]:
            _INDEX_HTML_CACHE["content"] = tmpl_path.read_text(encoding="utf-8")
            _INDEX_HTML_CACHE["mtime"] = mtime
        return _INDEX_HTML_CACHE["content"]
    except Exception:
        return tmpl_path.read_text(encoding="utf-8")


@app.get("/", response_class=HTMLResponse)
def index_dashboard() -> Any:
    """Institutional Dark Theme Dashboard for Web Browsers."""
    tmpl_path = Path(__file__).resolve().parent / "templates" / "index.html"
    if tmpl_path.exists():
        return HTMLResponse(content=_get_cached_index_html(tmpl_path))

    status_str = "🟢 ACTIVE" if SCANNING_ACTIVE.is_set() else "🛑 PAUSED"
    status_badge_class = "badge-active" if SCANNING_ACTIVE.is_set() else "badge-paused"
    sheet_link = get_sheet_link() or "#"
    sent = get_crypto_sentiment()
    fg_score = sent.get("score", 50)
    fg_class = sent.get("classification", "Neutral")
    advice = sent.get("advice", "")

    macro_block = check_macro_event_block(buffer_pre_min=30, buffer_post_min=15)
    macro_status_str = "BLOCKED ⚠️" if macro_block.get("is_blocked") else "CLEAR ✅"
    macro_badge_cls = "badge-paused" if macro_block.get("is_blocked") else "badge-active"
    macro_sub = macro_block.get("reason", "No high-impact announcements near")

    delta_enabled = DELTA_BROKER.enabled
    delta_mode_str = "DELTA TESTNET ⚡" if delta_enabled else "VIRTUAL PAPER 📑"
    delta_badge_cls = "badge-stage" if delta_enabled else "badge-active"
    delta_sub = f"Base: {DELTA_BROKER.base_url.replace('https://', '')}" if delta_enabled else "Internal atomic portfolio tracking"

    positions = PAPER_BROKER.get_open_positions()
    pending = PAPER_BROKER.pending_approvals

    # Pending approvals table
    pending_rows_html = ""
    if not pending:
        pending_rows_html = '<tr><td colspan="7" class="text-center text-muted">No pending trade approvals. Waiting for high-probability SMC liquidity sweep setup.</td></tr>'
    else:
        for tid, p in pending.items():
            esc_tid = html_lib.escape(str(tid), quote=True)
            esc_sym = html_lib.escape(str(p.get("symbol", "")), quote=True)
            esc_dir = html_lib.escape(str(p.get("direction", "LONG")), quote=True)
            esc_tf = html_lib.escape(str(p.get("timeframe", "")), quote=True)
            esc_grade = html_lib.escape(str(p.get("ai_grade", "A")), quote=True)
            esc_prob = html_lib.escape(str(p.get("sim_win_prob", "N/A")), quote=True)
            pending_rows_html += f"""
            <tr>
                <td><strong>{esc_sym}</strong></td>
                <td><span class="badge badge-{esc_dir.lower()}">{esc_dir} ({esc_tf})</span></td>
                <td>${p.get('entry_price', 0):,.4f}</td>
                <td>${p.get('stop_loss', 0):,.4f}</td>
                <td>${p.get('tp1', 0):,.4f} (Auto-BE)</td>
                <td><span class="badge badge-stage">{esc_grade} ({esc_prob} Win)</span></td>
                <td>
                    <button onclick="approveTrade('{esc_tid}')" class="btn btn-green">🟢 Approve</button>
                    <button onclick="rejectTrade('{esc_tid}')" class="btn btn-red">🔴 Skip</button>
                </td>
            </tr>
            """

    # Open positions table
    pos_rows_html = ""
    if not positions:
        pos_rows_html = '<tr><td colspan="7" class="text-center text-muted">No open virtual trades active.</td></tr>'
    else:
        for p in positions:
            pnl = p.get("current_pnl_usd", 0.0)
            pnl_cls = "text-green" if pnl >= 0 else "text-red"
            pnl_sign = "+" if pnl >= 0 else ""
            esc_sym = html_lib.escape(str(p.get("symbol", "")), quote=True)
            esc_dir = html_lib.escape(str(p.get("direction", "LONG")), quote=True)
            esc_stage = html_lib.escape(str(p.get("stage", "OPEN")), quote=True)
            pos_rows_html += f"""
            <tr>
                <td><strong>{esc_sym}</strong></td>
                <td><span class="badge badge-{esc_dir.lower()}">{esc_dir}</span></td>
                <td>${p.get('entry_price', 0):,.4f}</td>
                <td>${p.get('current_price', p.get('entry_price', 0)):,.4f}</td>
                <td>${p.get('stop_loss', 0):,.4f}</td>
                <td><span class="badge badge-stage">{esc_stage}</span></td>
                <td class="{pnl_cls}"><strong>{pnl_sign}${pnl:.2f} ({pnl_sign}{p.get('current_r', 0):+.2f}R)</strong></td>
            </tr>
            """

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>SMC Quantitative Trading Terminal</title>
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@400;500;700&display=swap" rel="stylesheet">
    <style>
        :root {{
            --bg: #090c10;
            --surface: #11151c;
            --surface-border: #1c2331;
            --primary: #3b82f6;
            --green: #10b981;
            --red: #ef4444;
            --yellow: #f59e0b;
            --text-main: #f3f4f6;
            --text-muted: #9ca3af;
        }}
        * {{ margin: 0; padding: 0; box-sizing: border-box; }}
        body {{
            background: var(--bg);
            color: var(--text-main);
            font-family: 'Inter', -apple-system, sans-serif;
            padding: 24px;
            min-height: 100vh;
        }}
        .header {{
            display: flex;
            justify-content: space-between;
            align-items: center;
            border-bottom: 1px solid var(--surface-border);
            padding-bottom: 18px;
            margin-bottom: 24px;
        }}
        .brand {{
            display: flex;
            align-items: center;
            gap: 12px;
        }}
        .brand h1 {{
            font-size: 20px;
            font-weight: 700;
            letter-spacing: -0.5px;
        }}
        .grid-cards {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(260px, 1fr));
            gap: 16px;
            margin-bottom: 24px;
        }}
        .card {{
            background: var(--surface);
            border: 1px solid var(--surface-border);
            border-radius: 12px;
            padding: 18px;
            box-shadow: 0 4px 20px rgba(0,0,0,0.3);
        }}
        .card-title {{
            font-size: 12px;
            text-transform: uppercase;
            letter-spacing: 0.8px;
            color: var(--text-muted);
            margin-bottom: 8px;
        }}
        .card-value {{
            font-size: 24px;
            font-weight: 800;
            font-family: 'JetBrains Mono', monospace;
        }}
        .card-sub {{
            font-size: 13px;
            color: var(--text-muted);
            margin-top: 6px;
        }}
        .badge {{
            padding: 4px 10px;
            border-radius: 6px;
            font-size: 12px;
            font-weight: 700;
            text-transform: uppercase;
        }}
        .badge-active {{ background: rgba(16, 185, 129, 0.15); color: var(--green); border: 1px solid rgba(16, 185, 129, 0.3); }}
        .badge-paused {{ background: rgba(239, 68, 68, 0.15); color: var(--red); border: 1px solid rgba(239, 68, 68, 0.3); }}
        .badge-long {{ background: rgba(16, 185, 129, 0.2); color: var(--green); }}
        .badge-short {{ background: rgba(239, 68, 68, 0.2); color: var(--red); }}
        .badge-stage {{ background: rgba(59, 130, 246, 0.2); color: var(--primary); }}
        .table-wrap {{
            background: var(--surface);
            border: 1px solid var(--surface-border);
            border-radius: 12px;
            overflow-x: auto;
            margin-bottom: 24px;
        }}
        .table-header {{
            padding: 16px 18px;
            border-bottom: 1px solid var(--surface-border);
            font-size: 15px;
            font-weight: 700;
            display: flex;
            justify-content: space-between;
            align-items: center;
        }}
        table {{
            width: 100%;
            border-collapse: collapse;
            text-align: left;
            font-size: 14px;
        }}
        th, td {{
            padding: 14px 18px;
            border-bottom: 1px solid var(--surface-border);
        }}
        th {{
            background: rgba(255,255,255,0.02);
            color: var(--text-muted);
            font-size: 11px;
            text-transform: uppercase;
            letter-spacing: 0.8px;
        }}
        .text-green {{ color: var(--green); }}
        .text-red {{ color: var(--red); }}
        .text-muted {{ color: var(--text-muted); }}
        .text-center {{ text-align: center; }}
        .btn {{
            background: var(--surface);
            border: 1px solid var(--surface-border);
            color: var(--text-main);
            padding: 6px 14px;
            border-radius: 8px;
            font-size: 13px;
            font-weight: 600;
            cursor: pointer;
            text-decoration: none;
            display: inline-flex;
            align-items: center;
            gap: 6px;
            transition: all 0.2s;
        }}
        .btn:hover {{
            background: rgba(255,255,255,0.06);
            border-color: rgba(255,255,255,0.2);
        }}
        .btn-green {{ background: rgba(16, 185, 129, 0.2); color: var(--green); border: 1px solid rgba(16, 185, 129, 0.4); }}
        .btn-green:hover {{ background: rgba(16, 185, 129, 0.4); }}
        .btn-red {{ background: rgba(239, 68, 68, 0.2); color: var(--red); border: 1px solid rgba(239, 68, 68, 0.4); }}
        .btn-red:hover {{ background: rgba(239, 68, 68, 0.4); }}
        .btn-primary {{
            background: var(--primary);
            color: #fff;
            border: none;
        }}
        .btn-primary:hover {{
            background: #2563eb;
        }}
        .btn-group {{
            display: flex;
            gap: 10px;
        }}
    </style>
</head>
<body>
    <div class="header">
        <div class="brand">
            <span style="font-size: 26px;">⚡</span>
            <div>
                <h1>SMC Quantitative Trading Terminal</h1>
                <p style="font-size: 12px; color: var(--text-muted);">24/7 Binance Liquidity Sweep + Groq AI Qwen 27B + Monte Carlo 10,000x</p>
            </div>
        </div>
        <div class="btn-group">
            <a href="{sheet_link}" target="_blank" class="btn">📊 Google Sheet</a>
            <a href="/api/screener" target="_blank" class="btn">📋 Bias Screener</a>
            <a href="/api/delta" target="_blank" class="btn">⚡ Delta Broker API</a>
            <a href="/docs" target="_blank" class="btn btn-primary">📖 Swagger Docs</a>
        </div>
    </div>

    <div class="grid-cards">
        <div class="card">
            <div class="card-title">Scanner Engine Status</div>
            <div class="card-value"><span class="badge {status_badge_class}">{status_str}</span></div>
            <div class="card-sub">{len(SYMBOLS)} Pairs • {', '.join(TIMEFRAMES)} • Cycle: {SCAN_INTERVAL}s</div>
        </div>
        <div class="card">
            <div class="card-title">Fear & Greed Index</div>
            <div class="card-value text-green">{fg_score}<span style="font-size: 16px; color: var(--text-muted);">/100</span></div>
            <div class="card-sub">{fg_class} • {advice}</div>
        </div>
        <div class="card">
            <div class="card-title">Macro Event Buffer (30m)</div>
            <div class="card-value"><span class="badge {macro_badge_cls}">{macro_status_str}</span></div>
            <div class="card-sub">{macro_sub}</div>
        </div>
        <div class="card">
            <div class="card-title">Virtual Broker Portfolio</div>
            <div class="card-value text-green">{len(positions)} Active</div>
            <div class="card-sub">{len(pending)} Awaiting Approval • TP1 Auto-BE</div>
        </div>
        <div class="card">
            <div class="card-title">Execution Mode</div>
            <div class="card-value"><span class="badge {delta_badge_cls}">{delta_mode_str}</span></div>
            <div class="card-sub">{delta_sub}</div>
        </div>
    </div>

    <!-- PENDING SETUPS SECTION -->
    <div class="table-wrap">
        <div class="table-header">
            <span>⏳ Setups Awaiting 1-Click Interactive Approval ({len(pending)})</span>
            <span style="font-size: 12px; color: var(--text-muted);">Approve here or via Telegram Buttons</span>
        </div>
        <table>
            <thead>
                <tr>
                    <th>Asset</th>
                    <th>Direction</th>
                    <th>Entry Level</th>
                    <th>Stop Loss</th>
                    <th>Target 1</th>
                    <th>Grade & MC Odds</th>
                    <th>Actions</th>
                </tr>
            </thead>
            <tbody>
                {pending_rows_html}
            </tbody>
        </table>
    </div>

    <!-- OPEN POSITIONS SECTION -->
    <div class="table-wrap">
        <div class="table-header">
            <span>⚡ Active Open Virtual Positions ({len(positions)})</span>
            <span style="font-size: 12px; color: var(--text-muted);">Real-time tracking every 10s • Auto-BE at TP1</span>
        </div>
        <table>
            <thead>
                <tr>
                    <th>Asset</th>
                    <th>Direction</th>
                    <th>Entry Price</th>
                    <th>Current Price</th>
                    <th>Stop Loss</th>
                    <th>Stage</th>
                    <th>Unrealized PnL</th>
                </tr>
            </thead>
            <tbody>
                {pos_rows_html}
            </tbody>
        </table>
    </div>

    <div style="display: flex; justify-content: space-between; align-items: center; font-size: 12px; color: var(--text-muted);">
        <div>Terminal Engine: <code>trader_bot.py</code> (FastAPI ASGI Gateway & Synchronized State)</div>
        <div>Auto-refreshes every 10 seconds</div>
    </div>

    <script>
        async function approveTrade(tradeId) {{
            try {{
                const res = await fetch(`/api/paper/approve/${{tradeId}}`, {{ method: 'POST' }});
                if (res.ok) {{
                    window.location.reload();
                }} else {{
                    alert('Error approving trade');
                }}
            }} catch (e) {{
                alert('Connection error: ' + e);
            }}
        }}

        async function rejectTrade(tradeId) {{
            try {{
                const res = await fetch(`/api/paper/reject/${{tradeId}}`, {{ method: 'POST' }});
                if (res.ok) {{
                    window.location.reload();
                }} else {{
                    alert('Error rejecting trade');
                }}
            }} catch (e) {{
                alert('Connection error: ' + e);
            }}
        }}

        setTimeout(() => {{ window.location.reload(); }}, 10000);
    </script>
</body>
</html>
"""


if __name__ == "__main__":
    import argparse
    import subprocess
    import sys
    import uvicorn

    default_port = int(os.getenv("PORT", "8000"))
    default_host = os.getenv("HOST", "0.0.0.0" if (os.getenv("RENDER") or os.getenv("PORT")) else "127.0.0.1")
    parser = argparse.ArgumentParser(description="FastAPI Web Dashboard & REST Server")
    parser.add_argument("--host", default=default_host, help="Host IP to bind to (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=default_port, help="Port to bind to (default: 8000 or $PORT)")
    parser.add_argument("--with-bot", "--all", "-a", dest="with_bot", action="store_true", help="Start trader_bot.py in parallel alongside dashboard server")
    parser.add_argument("--reload", action="store_true", default=False, help="Enable uvicorn reloader")
    args, unknown = parser.parse_known_args()

    bot_process: Optional[subprocess.Popen] = None
    should_run_bot = args.with_bot or os.getenv("RUN_BOT_WITH_SERVER", "").strip().lower() in ("true", "1", "yes")

    if should_run_bot:
        bot_script = Path(__file__).resolve().parent / "trader_bot.py"
        bot_pid_file = Path(__file__).resolve().parent / ".trader_bot.pid"
        already_running = False
        if bot_pid_file.exists():
            try:
                pid = int(bot_pid_file.read_text(encoding="utf-8").strip())
                if pid > 0:
                    try:
                        os.kill(pid, 0)
                        already_running = True
                    except Exception:
                        pass
            except Exception:
                pass

        if already_running:
            print("\n" + "=" * 65)
            print("[INFO] trader_bot.py is ALREADY active in another process. Reusing existing instance.")
            print("=" * 65 + "\n")
        else:
            print("\n" + "=" * 65)
            print("[ALL-IN-ONE MODE] Starting trader_bot.py alongside server...")
            print("=" * 65 + "\n")
            bot_process = subprocess.Popen([sys.executable, str(bot_script)])

    try:
        print(f"[SERVER] Dashboard Server starting on http://localhost:{args.port}/ (Network: http://{args.host}:{args.port}/)")
        if not should_run_bot:
            print("[TIP] Dono (Server + Trading Bot) ek sath run karne ke liye use karein:")
            print("   python server.py --all   ya   python run_all.py\n")
        uvicorn.run("server:app", host=args.host, port=args.port, reload=args.reload)
    finally:
        if bot_process is not None and bot_process.poll() is None:
            print("\n[STOP] Stopping background trader_bot.py daemon...")
            try:
                bot_process.terminate()
                bot_process.wait(timeout=5)
            except Exception:
                bot_process.kill()
            print("[OK] trader_bot.py stopped cleanly.")
