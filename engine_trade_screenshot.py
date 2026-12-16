"""
Trade Screenshot Analysis Engine (engine_trade_screenshot.py)
Shared by both Telegram (trader_bot.py) and Web Dashboard (server.py).

Pipeline:
1. Vision Check: Determines whether the image is a trading chart / exchange order / position / PnL screenshot.
2. Data Extraction: Uses Groq Vision (llama-4-scout / llama-3.2-90b-vision) + optional pytesseract OCR
   to extract symbol, side (LONG/SHORT), entry, sl, tp, leverage, timeframe, and open-position status.
3. Unified Strategy Grading (100-point rubric):
   - Trend Match (30): Daily + 4h 50-EMA consensus via engine_trend.get_universal_trend
   - Structure (30): Sweep + MSS + OB/FVG check on live Binance candles
   - RR Ratio (20): >= 1.5R (20), 1.0-1.49R (10), < 1.0R (0)
   - Risk + Session (20): Leverage <= 10x, Daily Stop -$50, Macro news +-30m, Gold London/NY session
4. Grade & Profit/Loss Chance + Hinglish formatting for Telegram & UI.
"""
from __future__ import annotations

import base64
import json
import logging
import mimetypes
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import requests
from PIL import Image

from engine_gold_strategy import is_gold_session
from engine_macro_filter import check_macro_event_block
from engine_trend import get_universal_trend

log = logging.getLogger("engine_trade_screenshot")

ROOT_DIR = Path(__file__).resolve().parent
HISTORY_FILE = ROOT_DIR / "screenshot_history.json"
BINANCE_BASE_URLS = (
    "https://data-api.binance.vision",
    "https://api.binance.com",
)
GROQ_VISION_MODELS = (
    "meta-llama/llama-4-scout-17b-16e-instruct",
    "llama-3.2-90b-vision-preview",
    "llama-3.2-11b-vision-preview",
)


def _get_groq_api_key() -> str:
    key = os.getenv("GROQ_API_KEY", "").strip()
    if key:
        return key
    env_path = ROOT_DIR / ".env"
    if env_path.exists():
        for line in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
            line = line.strip()
            if line.startswith("GROQ_API_KEY="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    return ""


def _encode_image_data_uri(image_path: str) -> str:
    mime, _ = mimetypes.guess_type(image_path)
    if not mime or not mime.startswith("image/"):
        mime = "image/jpeg"
    raw = Path(image_path).read_bytes()
    b64 = base64.b64encode(raw).decode("ascii")
    return f"data:{mime};base64,{b64}"


def _optional_ocr_text(image_path: str) -> str:
    """Runs pytesseract if both pytesseract and tesseract binary are available."""
    try:
        import pytesseract  # type: ignore
        with Image.open(image_path) as img:
            return pytesseract.image_to_string(img) or ""
    except Exception:
        return ""


def _parse_ocr_numbers(ocr_text: str) -> Dict[str, Any]:
    """Extracts fallback symbol/side/entry/sl/tp/leverage from OCR text if present."""
    out: Dict[str, Any] = {}
    if not ocr_text:
        return out
    upper = ocr_text.upper()
    sym_match = re.search(r"\b(BTC|ETH|SOL|XRP|DOGE|XAUT|PAXG|XAG)[/\-_]?(USDT|USD)\b", upper)
    if sym_match:
        out["symbol"] = f"{sym_match.group(1)}USDT"
    if re.search(r"\b(LONG|BUY)\b", upper):
        out["side"] = "LONG"
    elif re.search(r"\b(SHORT|SELL)\b", upper):
        out["side"] = "SHORT"
    for key, pat in (
        ("entry", r"ENTRY(?:\s*PRICE)?[:\s\$]*([0-9]+(?:\.[0-9]+)?)"),
        ("sl", r"(?:SL|STOP\s*LOSS)[:\s\$]*([0-9]+(?:\.[0-9]+)?)"),
        ("tp", r"(?:TP|TAKE\s*PROFIT|TARGET)[:\s\$]*([0-9]+(?:\.[0-9]+)?)"),
        ("leverage", r"([0-9]{1,3})\s*X\b"),
    ):
        m = re.search(pat, upper)
        if m:
            try:
                out[key] = float(m.group(1))
            except ValueError:
                pass
    return out


def _groq_vision_inspect(image_path: str) -> Optional[Dict[str, Any]]:
    api_key = _get_groq_api_key()
    if not api_key:
        return None
    data_uri = _encode_image_data_uri(image_path)
    prompt = (
        "You are a strict institutional trading vision analyzer. Inspect this image and return ONLY valid JSON.\n"
        "1. First decide: is this a trading chart, candlestick chart, exchange order form, open position, or PnL screenshot? (is_trading: true/false).\n"
        "   Selfies, food, memes, random photos, receipts, or non-trading UI must have is_trading=false.\n"
        "2. If is_trading is true, extract what is visible (use null if not visible):\n"
        '   {"is_trading": true, "clarity": "CLEAR" or "BLURRY", "screenshot_type": "CHART" or "POSITION" or "ORDER" or "PNL", '
        '"symbol": "ETHUSDT", "side": "LONG" or "SHORT" or null, "timeframe": "15m" or "1h" or "4h" or "1d" or null, '
        '"entry": number or null, "sl": number or null, "tp": number or null, "current_price": number or null, '
        '"leverage": number or null, "unrealized_pnl": number or null, "is_open_position": true/false, "notes": "short summary"}\n'
        "Return ONLY JSON, no markdown."
    )
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }
    for model in GROQ_VISION_MODELS:
        try:
            payload = {
                "model": model,
                "temperature": 0.1,
                "max_tokens": 500,
                "messages": [
                    {
                        "role": "user",
                        "content": [
                            {"type": "text", "text": prompt},
                            {"type": "image_url", "image_url": {"url": data_uri}},
                        ],
                    }
                ],
            }
            resp = requests.post(
                "https://api.groq.com/openai/v1/chat/completions",
                headers=headers,
                json=payload,
                timeout=25,
            )
            if resp.status_code != 200:
                log.debug("Groq vision %s returned %s: %s", model, resp.status_code, resp.text[:200])
                continue
            content = resp.json()["choices"][0]["message"]["content"].strip()
            content = re.sub(r"^```(?:json)?\s*|\s*```$", "", content, flags=re.I).strip()
            parsed = json.loads(content)
            if isinstance(parsed, dict):
                return parsed
        except Exception as exc:
            log.debug("Groq vision %s failed: %s", model, exc)
            continue
    return None


def _heuristic_chart_check(image_path: str) -> Dict[str, Any]:
    """
    Lightweight local fallback when Groq Vision is unavailable:
    checks image dimensions and green/red candlestick pixel ratio on dark/light chart UIs.
    """
    try:
        import numpy as np  # type: ignore
        with Image.open(image_path) as img:
            rgb = img.convert("RGB").resize((256, 256))
            arr = np.asarray(rgb, dtype=np.int16)
        r, g, b = arr[:, :, 0], arr[:, :, 1], arr[:, :, 2]
        green_px = int(((g > r + 25) & (g > b + 20)).sum())
        red_px = int(((r > g + 25) & (r > b + 20)).sum())
        total = 256 * 256
        # Trading charts/positions typically have distinct red & green accents on a uniform dark/light canvas
        has_chart_colors = (green_px > 120 and red_px > 120) or ((green_px + red_px) / total > 0.015)
        return {"is_trading": bool(has_chart_colors), "clarity": "CLEAR" if has_chart_colors else "BLURRY"}
    except Exception:
        return {"is_trading": False, "clarity": "BLURRY"}


def vision_check(image_path: str) -> Tuple[bool, Dict[str, Any]]:
    """Checks whether image_path is a trading chart/order/position screenshot."""
    vision = _groq_vision_inspect(image_path)
    if vision is not None:
        return bool(vision.get("is_trading", False)), vision

    ocr_text = _optional_ocr_text(image_path)
    ocr_data = _parse_ocr_numbers(ocr_text)
    if ocr_data.get("symbol") or ocr_data.get("entry"):
        return True, {"is_trading": True, "clarity": "CLEAR", **ocr_data}

    heur = _heuristic_chart_check(image_path)
    return bool(heur.get("is_trading", False)), heur


def _normalize_symbol(raw_sym: Optional[str]) -> str:
    if not raw_sym:
        return "ETHUSDT"
    s = re.sub(r"[^A-Z0-9]", "", str(raw_sym).upper())
    if s.endswith("USD") and not s.endswith("USDT"):
        s = s + "T"
    if s in ("BTC", "ETH", "SOL", "XRP", "DOGE", "XAUT", "PAXG", "XAG"):
        s = s + "USDT"
    return s


def extract_trade_data(image_path: str, vision_raw: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Combines Vision extraction with optional OCR numeric verification."""
    raw = dict(vision_raw or {})
    ocr_data = _parse_ocr_numbers(_optional_ocr_text(image_path))

    symbol = _normalize_symbol(raw.get("symbol") or ocr_data.get("symbol") or "ETHUSDT")
    side = str(raw.get("side") or ocr_data.get("side") or "LONG").upper()
    if side not in ("LONG", "SHORT"):
        side = "LONG" if "BUY" in side else ("SHORT" if "SELL" in side else "LONG")

    def _to_float(val: Any) -> Optional[float]:
        if val is None or val == "":
            return None
        try:
            return float(str(val).replace("$", "").replace(",", "").strip())
        except Exception:
            return None

    entry = _to_float(raw.get("entry")) or _to_float(ocr_data.get("entry"))
    sl = _to_float(raw.get("sl")) or _to_float(ocr_data.get("sl"))
    tp = _to_float(raw.get("tp")) or _to_float(ocr_data.get("tp"))
    current_price = _to_float(raw.get("current_price"))
    leverage = _to_float(raw.get("leverage")) or _to_float(ocr_data.get("leverage")) or 10.0
    unrealized_pnl = _to_float(raw.get("unrealized_pnl"))
    timeframe = str(raw.get("timeframe") or "1h").lower()
    if timeframe not in ("1m", "5m", "15m", "1h", "4h", "1d"):
        timeframe = "1h"

    return {
        "symbol": symbol,
        "side": side,
        "timeframe": timeframe,
        "entry": entry,
        "sl": sl,
        "tp": tp,
        "current_price": current_price,
        "leverage": leverage,
        "unrealized_pnl": unrealized_pnl,
        "is_open_position": bool(raw.get("is_open_position", False)),
        "screenshot_type": str(raw.get("screenshot_type") or "CHART").upper(),
        "clarity": str(raw.get("clarity") or "CLEAR").upper(),
        "notes": str(raw.get("notes") or "").strip(),
    }


def _fetch_binance_candles(symbol: str, interval: str, limit: int = 120) -> List[Dict[str, float]]:
    for base in BINANCE_BASE_URLS:
        try:
            resp = requests.get(
                f"{base}/api/v3/klines",
                params={"symbol": symbol, "interval": interval, "limit": limit},
                timeout=8,
            )
            if resp.status_code == 200:
                rows = resp.json()
                return [
                    {
                        "open": float(r[1]),
                        "high": float(r[2]),
                        "low": float(r[3]),
                        "close": float(r[4]),
                        "volume": float(r[5]),
                    }
                    for r in rows
                ]
        except Exception:
            continue
    return []


def _fetch_live_price(symbol: str) -> Optional[float]:
    for base in BINANCE_BASE_URLS:
        try:
            resp = requests.get(
                f"{base}/api/v3/ticker/price",
                params={"symbol": symbol},
                timeout=6,
            )
            if resp.status_code == 200:
                return float(resp.json()["price"])
        except Exception:
            continue
    return None


def _check_smc_structure(candles: List[Dict[str, float]], side: str) -> Tuple[int, str, bool, bool, bool]:
    """Lightweight live SMC structure check (Sweep, MSS, OB/FVG) returning (score/30, summary, sweep, mss, ob)."""
    if len(candles) < 30:
        return 10, "Insufficient candles for full SMC structure check", False, False, False
    recent = candles[-25:]
    prior = candles[-55:-10] if len(candles) >= 55 else candles[:-10]
    prior_high = max(c["high"] for c in prior)
    prior_low = min(c["low"] for c in prior)
    last_close = candles[-1]["close"]

    if side == "LONG":
        sweep = any(c["low"] < prior_low and c["close"] > prior_low for c in recent)
        mss = last_close > max(c["high"] for c in recent[-12:-2])
        ob = any(c["close"] < c["open"] and candles[i + 1]["close"] > c["high"] for i, c in enumerate(recent[:-2]))
    else:
        sweep = any(c["high"] > prior_high and c["close"] < prior_high for c in recent)
        mss = last_close < min(c["low"] for c in recent[-12:-2])
        ob = any(c["close"] > c["open"] and candles[i + 1]["close"] < c["low"] for i, c in enumerate(recent[:-2]))

    pts = (10 if sweep else 0) + (10 if mss else 0) + (10 if ob else 0)
    parts = [
        f"Sweep {'mila' if sweep else 'nahi mila'}",
        f"MSS {'mila' if mss else 'nahi mila'}",
        f"OB {'confirmed' if ob else 'se door hai'}",
    ]
    return pts, ", ".join(parts), sweep, mss, ob


def _score_to_grade(score: int) -> Tuple[str, int, str]:
    if score >= 90:
        return "A+", 75, "Strong setup — Trade lo (SL zaroor lagao)."
    if score >= 80:
        return "A", 65, "Achha setup — Trade lo, lekin 50% hi risk lo."
    if score >= 65:
        return "B", 55, "Theek setup — Soch ke lo, TP1 par 50% book karo."
    if score >= 50:
        return "C", 42, "Kamzor setup — Mat lo, behtar setup ka wait karo."
    if score >= 35:
        return "D", 30, "Mat lo — Trend ke against ya structure weak hai."
    return "F", 15, "Bilkul mat lo — SL khane ka chance bahut zyada hai."


def grade_with_strategy(data: Dict[str, Any]) -> Dict[str, Any]:
    """Evaluates extracted trade setup against the live 100-point SMC strategy rubric."""
    symbol = data["symbol"]
    side = data["side"]
    tf = data.get("timeframe") or "1h"
    entry = data.get("entry")
    sl = data.get("sl")
    tp = data.get("tp")
    leverage = float(data.get("leverage") or 10.0)

    # 1. Trend Match (30 pts)
    c_daily = _fetch_binance_candles(symbol, "1d", 80)
    c_4h = _fetch_binance_candles(symbol, "4h", 80)
    c_tf = _fetch_binance_candles(symbol, tf, 80)
    live_price = data.get("current_price") or (c_tf[-1]["close"] if c_tf else _fetch_live_price(symbol))

    trend_res = get_universal_trend(c_daily, c_4h, c_tf or c_4h) if (c_daily and c_4h) else "RANGE"
    if isinstance(trend_res, dict):
        htf_trend = str(trend_res.get("trend", "RANGE")).upper()
        d_tr = str(trend_res.get("daily_trend", htf_trend))
        h4_tr = str(trend_res.get("h4_trend", htf_trend))
    else:
        htf_trend = str(trend_res or "RANGE").upper()
        d_tr = htf_trend
        h4_tr = htf_trend

    if (htf_trend == "BULLISH" and side == "LONG") or (htf_trend == "BEARISH" and side == "SHORT"):
        trend_score = 30
        trend_text = f"Daily {d_tr}, 4h {h4_tr} — Tumhara {side} trend ke saath hai."
    elif htf_trend == "RANGE":
        trend_score = 10
        trend_text = f"Daily {d_tr}, 4h {h4_tr} — Market RANGE me hai (mixed bias)."
    else:
        trend_score = 0
        opp = "SHORT" if side == "LONG" else "LONG"
        trend_text = f"Daily {d_tr}, 4h {h4_tr} — Tumhara {side} trend ke against hai ({opp} behtar hota)."

    # 2. Structure (30 pts)
    struct_score, struct_text, _, _, _ = _check_smc_structure(c_tf or c_4h, side)

    # 3. RR Ratio (20 pts)
    rr_ratio: Optional[float] = None
    if entry and sl and tp and abs(entry - sl) > 0:
        valid_dir = (tp > entry > sl) if side == "LONG" else (tp < entry < sl)
        if valid_dir:
            rr_ratio = round(abs(tp - entry) / abs(entry - sl), 2)
        else:
            rr_ratio = 0.0

    if rr_ratio is None:
        rr_score = 10
        rr_text = "Entry/SL/TP poora clear nahi dikha (partial RR score)."
    elif rr_ratio >= 1.5:
        rr_score = 20
        rr_text = f"RR {rr_ratio}R sahi hai (min 1.5R pass)."
    elif rr_ratio >= 1.0:
        rr_score = 10
        rr_text = f"RR {rr_ratio}R thoda kam hai (1.5R+ chahiye)."
    else:
        rr_score = 0
        rr_text = f"RR {rr_ratio}R bahut kam hai — loss ka risk zyada hai."

    # 4. Risk + Session (20 pts)
    risk_score = 20
    risk_notes: List[str] = []
    if leverage > 10:
        risk_score -= 10
        risk_notes.append(f"Leverage {leverage:.0f}x zyada hai (max 10x rakho)")
    macro_res = check_macro_event_block()
    if isinstance(macro_res, dict) and macro_res.get("blocked"):
        risk_score -= 10
        risk_notes.append(macro_res.get("reason") or "High-impact news window")
    if symbol in ("XAUTUSDT", "PAXGUSDT", "XAGUSDT") and not is_gold_session():
        risk_score -= 10
        risk_notes.append("Gold/Silver Asian session band hai (13:00-23:30 IST me trade karo)")
    risk_score = max(0, risk_score)
    risk_text = "; ".join(risk_notes) if risk_notes else "Leverage, Macro News & Session sab clear hain."

    total_score = max(0, min(100, trend_score + struct_score + rr_score + risk_score))
    grade_letter, profit_chance, base_suggestion = _score_to_grade(total_score)
    loss_chance = 100 - profit_chance

    # Open position progress calculation
    tp_progress_pct: Optional[float] = None
    if data.get("is_open_position") and entry and tp and live_price and abs(tp - entry) > 0:
        moved = (live_price - entry) if side == "LONG" else (entry - live_price)
        tp_progress_pct = round((moved / abs(tp - entry)) * 100.0, 1)

    suggestion = base_suggestion
    if trend_score == 0:
        opp = "SHORT" if side == "LONG" else "LONG"
        suggestion = f"Ye trade mat lo, Trend ke against hai. {opp} hota to score +{30} badh jata."

    return {
        "score": total_score,
        "grade": grade_letter,
        "profit_chance": profit_chance,
        "loss_chance": loss_chance,
        "rr": rr_ratio,
        "live_price": live_price,
        "tp_progress_pct": tp_progress_pct,
        "htf_trend": htf_trend,
        "breakdown": {
            "trend_score": trend_score,
            "structure_score": struct_score,
            "rr_score": rr_score,
            "risk_score": risk_score,
        },
        "analysis": {
            "trend": trend_text,
            "structure": struct_text,
            "risk": f"{rr_text} {risk_text}".strip(),
        },
        "suggestion": suggestion,
    }


def _record_history(result: Dict[str, Any], filename: Optional[str] = None) -> None:
    try:
        items: List[Dict[str, Any]] = []
        if HISTORY_FILE.exists():
            raw = json.loads(HISTORY_FILE.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                items = raw
        data = result.get("data") or {}
        grade = result.get("grade") or {}
        entry_rec = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "filename": filename or "screenshot",
            "is_trading": bool(result.get("is_trading", False)),
            "symbol": data.get("symbol"),
            "side": data.get("side"),
            "timeframe": data.get("timeframe"),
            "entry": data.get("entry"),
            "sl": data.get("sl"),
            "tp": data.get("tp"),
            "grade": grade.get("grade"),
            "score": grade.get("score"),
            "profit_chance": grade.get("profit_chance"),
            "suggestion": grade.get("suggestion") or result.get("message"),
        }
        items.insert(0, entry_rec)
        HISTORY_FILE.write_text(json.dumps(items[:10], indent=2), encoding="utf-8")
    except Exception as exc:
        log.debug("Failed saving screenshot history: %s", exc)


def load_screenshot_history() -> List[Dict[str, Any]]:
    if not HISTORY_FILE.exists():
        return []
    try:
        data = json.loads(HISTORY_FILE.read_text(encoding="utf-8"))
        return data[:10] if isinstance(data, list) else []
    except Exception:
        return []


def format_grade_message(result: Dict[str, Any]) -> str:
    """Formats the analysis result into a clean Hinglish Telegram message."""
    if not result.get("is_trading"):
        return result.get(
            "message",
            "❌ Ye trading related image nahi hai. Kripya chart / order / position ka screenshot bhejo.",
        )

    d = result["data"]
    g = result["grade"]
    entry_str = f"${d['entry']}" if d.get("entry") is not None else "N/A"
    sl_str = f"${d['sl']}" if d.get("sl") is not None else "N/A"
    tp_str = f"${d['tp']}" if d.get("tp") is not None else "N/A"
    rr_str = f"{g['rr']}R" if g.get("rr") is not None else "N/A"
    lev_str = f"{int(d['leverage'])}x" if d.get("leverage") else "10x"

    if d.get("is_open_position") and g.get("live_price"):
        pnl_txt = f" | PnL: `${d['unrealized_pnl']:+.2f}`" if d.get("unrealized_pnl") is not None else ""
        prog_txt = f"\nTP tak {g['tp_progress_pct']}% pahunch gaye ho" if g.get("tp_progress_pct") is not None else ""
        return (
            f"📸 *Trade Status: {d['symbol']} {d['side']}* — Entry {entry_str}\n"
            f"Abhi Price: `${g['live_price']}`{pnl_txt}{prog_txt}\n\n"
            f"📊 *Analysis:*\n"
            f"• Trend: {g['analysis']['trend']}\n"
            f"• Structure: {g['analysis']['structure']}\n"
            f"• Risk: {g['analysis']['risk']}\n\n"
            f"🎯 *Grade: {g['grade']} ({g['score']}/100)*\n"
            f"Profit Chance: *{g['profit_chance']}%* | Loss Chance: *{g['loss_chance']}%*\n"
            f"💡 *Suggestion:* {g['suggestion']}"
        )

    return (
        f"📸 *{d['symbol']} {d['side']}* ({d['timeframe']}) Trade Mila\n"
        f"Entry: {entry_str} | SL: {sl_str} | TP: {tp_str}\n"
        f"RR: {rr_str} | Leverage: {lev_str}\n\n"
        f"📊 *Analysis:*\n"
        f"• Trend: {g['analysis']['trend']}\n"
        f"• Structure: {g['analysis']['structure']}\n"
        f"• Risk: {g['analysis']['risk']}\n\n"
        f"🎯 *Grade: {g['grade']} ({g['score']}/100)*\n"
        f"Profit Chance: *{g['profit_chance']}%* | Loss Chance: *{g['loss_chance']}%*\n"
        f"💡 *Suggestion:* {g['suggestion']}\n\n"
        f"⚠️ _Note: Ye probability hai, guarantee nahi — SL zaroor lagayein._"
    )


def analyze_trade_screenshot(image_path: str, filename: Optional[str] = None) -> Dict[str, Any]:
    """Main entry point used by both Telegram bot and Dashboard UI."""
    is_trading, vision_raw = vision_check(image_path)
    if not is_trading:
        res = {
            "is_trading": False,
            "message": "❌ Ye trading related image nahi hai. Kripya chart / order / position ka screenshot bhejo.",
        }
        _record_history(res, filename=filename)
        return res

    data = extract_trade_data(image_path, vision_raw=vision_raw)
    if data.get("clarity") == "BLURRY" and data.get("entry") is None and data.get("sl") is None:
        res = {
            "is_trading": True,
            "blurry": True,
            "data": data,
            "grade": {
                "score": 0,
                "grade": "F",
                "profit_chance": 15,
                "loss_chance": 85,
                "analysis": {"trend": "-", "structure": "-", "risk": "-"},
                "suggestion": "Screenshot saaf nahi hai, Entry/SL/TP dikhne wala poora screenshot bhejo (crop mat karo).",
            },
            "message": "⚠️ Screenshot saaf nahi hai, Entry/SL/TP dikhne wala poora screenshot bhejo.",
        }
        _record_history(res, filename=filename)
        return res

    grade = grade_with_strategy(data)
    res = {
        "is_trading": True,
        "blurry": False,
        "data": data,
        "grade": grade,
        "formatted_text": "",
    }
    res["formatted_text"] = format_grade_message(res)
    _record_history(res, filename=filename)
    return res
