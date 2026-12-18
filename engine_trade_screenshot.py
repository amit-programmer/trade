"""
Trade Screenshot Analysis Engine (engine_trade_screenshot.py)
Shared by both Telegram (trader_bot.py) and Web Dashboard (server.py).

Core Principle:
- Screenshot is ONLY a hint to extract Symbol + Timeframe (+ Entry/SL/TP if an open position/order).
- Never default an undetected symbol to ETHUSDT (return a clear retry message instead).
- All market analysis (Trend, Sweep/MSS/OB, Live Price, Gold 1m Block, Setup Suggestion)
  is computed from LIVE Binance market candles.
- Separates Chart Screenshots (suggests new setup) vs Position Screenshots (grades existing trade).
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

Image.MAX_IMAGE_PIXELS = 16_000_000
ALLOWED_IMAGE_FORMATS = {"PNG", "JPEG", "JPG", "WEBP"}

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
SYMBOL_MAP = {
    "XAUTUSD": "XAUTUSDT",
    "XAGUSD": "XAGUSDT",
    "PAXGUSD": "PAXGUSDT",
    "BTCUSD": "BTCUSDT",
    "ETHUSD": "ETHUSDT",
    "SOLUSD": "SOLUSDT",
    "XRPUSD": "XRPUSDT",
    "DOGEUSD": "DOGEUSDT",
}
KNOWN_BASE_PATTERN = re.compile(
    r"(BTC|ETH|SOL|XRP|DOGE|XAUT|PAXG|XAG)[/\-_ ]?(USDT|USD)?",
    re.IGNORECASE,
)
TF_PATTERN = re.compile(r"\b(1m|5m|15m|1h|4h|1d)\b", re.IGNORECASE)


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


def _open_safe_image(image_path: str) -> Image.Image:
    """Opens an image after checking format and pixel count bounds to prevent decompression bombs."""
    img = Image.open(image_path)
    fmt = str(img.format or "").upper()
    if fmt and fmt not in ALLOWED_IMAGE_FORMATS:
        img.close()
        raise ValueError(f"Unsupported image format: {fmt}")
    w, h = img.size
    if w <= 0 or h <= 0 or (w * h) > 16_000_000:
        img.close()
        raise ValueError(f"Image dimensions exceed safe limit: {w}x{h}")
    return img


def _optional_ocr_text(image_path: str) -> str:
    """Runs pytesseract if both pytesseract and tesseract binary are available."""
    try:
        import pytesseract  # type: ignore
        with _open_safe_image(image_path) as img:
            return pytesseract.image_to_string(img) or ""
    except Exception:
        return ""


def _normalize_symbol(raw_sym: Optional[str]) -> Optional[str]:
    if not raw_sym:
        return None
    cleaned = re.sub(r"[^A-Z0-9]", "", str(raw_sym).upper())
    if not cleaned:
        return None
    if cleaned in SYMBOL_MAP:
        return SYMBOL_MAP[cleaned]
    if cleaned in ("BTC", "ETH", "SOL", "XRP", "DOGE", "XAUT", "PAXG", "XAG"):
        return cleaned + "USDT"
    if cleaned.endswith("USD") and not cleaned.endswith("USDT"):
        return SYMBOL_MAP.get(cleaned, cleaned + "T")
    m = KNOWN_BASE_PATTERN.search(cleaned)
    if m:
        base = m.group(1).upper()
        return f"{base}USDT"
    return cleaned


def _parse_ocr_numbers(ocr_text: str) -> Dict[str, Any]:
    """Extracts symbol, timeframe, side, entry, sl, tp, leverage from OCR text if present."""
    out: Dict[str, Any] = {}
    if not ocr_text:
        return out
    upper = ocr_text.upper()
    sym_match = re.search(r"(BTC|ETH|SOL|XRP|DOGE|XAUT|PAXG|XAG)[/_ ]?USD[T]?", upper)
    if sym_match:
        out["symbol"] = _normalize_symbol(sym_match.group(0))
    tf_match = TF_PATTERN.search(ocr_text)
    if tf_match:
        out["timeframe"] = tf_match.group(1).lower()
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
        "You are a strict institutional trading screenshot parser. Inspect this image and return ONLY valid JSON.\n"
        "1. Decide if this is a trading chart, candlestick chart, exchange order, open position, or PnL screenshot (is_trading: true/false).\n"
        "   Selfies, food, memes, random photos, or non-trading UI MUST have is_trading=false.\n"
        "2. Look carefully at the top-left/header/MARK ticker (e.g. XAUTUSD, BTCUSDT, ETH/USDT, SOLUSDT, PAXGUSD, XAGUSD) and timeframe (1m, 5m, 15m, 1h, 4h, 1d).\n"
        "   NEVER guess ETHUSDT if the symbol is not clearly visible — return null for symbol.\n"
        "3. Only fill entry/sl/tp/side if an actual order or open position is shown; for plain candlestick charts leave entry/sl/tp as null.\n"
        "Return JSON:\n"
        '{"is_trading": true, "clarity": "CLEAR" or "BLURRY", "screenshot_type": "CHART" or "POSITION" or "ORDER" or "PNL", '
        '"symbol": "XAUTUSD" or null, "timeframe": "1m" or "5m" or "15m" or "1h" or "4h" or "1d" or null, '
        '"side": "LONG" or "SHORT" or null, "entry": number or null, "sl": number or null, "tp": number or null, '
        '"current_price": number or null, "leverage": number or null, "unrealized_pnl": number or null, '
        '"is_open_position": true/false, "exchange": "Delta" or "Binance" or "TradingView" or null, "notes": "short summary"}'
    )
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }
    for model in GROQ_VISION_MODELS:
        try:
            payload = {
                "model": model,
                "temperature": 0.05,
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
    try:
        import numpy as np  # type: ignore
        with _open_safe_image(image_path) as img:
            rgb = img.convert("RGB").resize((256, 256))
            arr = np.asarray(rgb, dtype=np.int16)
        r, g, b = arr[:, :, 0], arr[:, :, 1], arr[:, :, 2]
        green_px = int(((g > r + 25) & (g > b + 20)).sum())
        red_px = int(((r > g + 25) & (r > b + 20)).sum())
        total = 256 * 256
        has_chart_colors = (green_px > 120 and red_px > 120) or ((green_px + red_px) / total > 0.015)
        return {"is_trading": bool(has_chart_colors), "clarity": "CLEAR" if has_chart_colors else "BLURRY"}
    except Exception:
        return {"is_trading": False, "clarity": "BLURRY"}


def vision_check(image_path: str) -> Tuple[bool, Dict[str, Any]]:
    vision = _groq_vision_inspect(image_path)
    if vision is not None:
        return bool(vision.get("is_trading", False)), vision

    ocr_text = _optional_ocr_text(image_path)
    ocr_data = _parse_ocr_numbers(ocr_text)
    if ocr_data.get("symbol") or ocr_data.get("entry"):
        return True, {"is_trading": True, "clarity": "CLEAR", **ocr_data}

    heur = _heuristic_chart_check(image_path)
    return bool(heur.get("is_trading", False)), heur


def extract_trade_data(
    image_path: str,
    vision_raw: Optional[Dict[str, Any]] = None,
    override_symbol: Optional[str] = None,
    override_timeframe: Optional[str] = None,
) -> Dict[str, Any]:
    """Combines Vision extraction + OCR text + optional user overrides. Never defaults symbol to ETHUSDT."""
    raw = dict(vision_raw or {})
    ocr_data = _parse_ocr_numbers(_optional_ocr_text(image_path))

    raw_symbol = override_symbol or raw.get("symbol") or ocr_data.get("symbol")
    symbol = _normalize_symbol(raw_symbol)

    tf_raw = override_timeframe or raw.get("timeframe") or ocr_data.get("timeframe")
    timeframe = str(tf_raw).lower().strip() if tf_raw else "1h"
    if timeframe not in ("1m", "5m", "15m", "1h", "4h", "1d"):
        timeframe = "1h"

    side_raw = raw.get("side") or ocr_data.get("side")
    side = str(side_raw).upper() if side_raw else None
    if side and side not in ("LONG", "SHORT"):
        side = "LONG" if "BUY" in side else ("SHORT" if "SELL" in side else None)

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

    return {
        "raw_symbol": raw_symbol,
        "symbol": symbol,
        "timeframe": timeframe,
        "side": side,
        "entry": entry,
        "sl": sl,
        "tp": tp,
        "current_price": current_price,
        "leverage": leverage,
        "unrealized_pnl": unrealized_pnl,
        "is_open_position": bool(raw.get("is_open_position", False)) or (entry is not None),
        "screenshot_type": "POSITION" if (entry is not None or raw.get("is_open_position")) else "CHART",
        "exchange": str(raw.get("exchange") or "Binance/Delta"),
        "clarity": str(raw.get("clarity") or "CLEAR").upper(),
        "notes": str(raw.get("notes") or "").strip(),
    }


def _fetch_binance_candles(symbol: str, interval: str, limit: int = 200) -> List[Dict[str, float]]:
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
    if len(candles) < 30:
        return 0, "Candles kam hain (structure unclear)", False, False, False
    recent = candles[-25:]
    prior = candles[-60:-10] if len(candles) >= 60 else candles[:-10]
    prior_high = max(c["high"] for c in prior)
    prior_low = min(c["low"] for c in prior)
    last_close = candles[-1]["close"]

    if side == "LONG":
        sweep = any(c["low"] < prior_low and c["close"] > prior_low for c in recent)
        mss = last_close > max(c["high"] for c in recent[-12:-2])
        ob = any(c["close"] < c["open"] and recent[i + 1]["close"] > c["high"] for i, c in enumerate(recent[:-2]))
    else:
        sweep = any(c["high"] > prior_high and c["close"] < prior_high for c in recent)
        mss = last_close < min(c["low"] for c in recent[-12:-2])
        ob = any(c["close"] > c["open"] and recent[i + 1]["close"] < c["low"] for i, c in enumerate(recent[:-2]))

    pts = (10 if sweep else 0) + (10 if mss else 0) + (10 if ob else 0)
    parts = [
        f"Sweep {'mila' if sweep else 'nahi mila'}",
        f"MSS {'mila' if mss else 'nahi mila'}",
        f"OB {'confirmed' if ob else 'clear nahi hai'}",
    ]
    return pts, ", ".join(parts), sweep, mss, ob


def _describe_recent_price_action(candles: List[Dict[str, float]], tf: str) -> str:
    if len(candles) < 10:
        return f"{tf} live price action data unavailable"
    window = candles[-30:]
    hi = max(c["high"] for c in window)
    lo = min(c["low"] for c in window)
    first = window[0]["close"]
    last = window[-1]["close"]
    direction = "Uptrend" if last > first * 1.001 else ("Downtrend" if last < first * 0.999 else "Sideways/Choppy")
    return f"{tf} {direction} — High {hi:,.2f} se Low {lo:,.2f} ke beech move, abhi {last:,.2f} par hai"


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


def suggest_new_setup(
    symbol: str,
    timeframe: str,
    candles_tf: List[Dict[str, float]],
    candles_4h: List[Dict[str, float]],
    candles_daily: List[Dict[str, float]],
    live_price: Optional[float],
    htf_trend: str,
) -> Dict[str, Any]:
    """Chart Screenshot Mode: Suggests whether to wait or where to look for Entry/SL/TP using live candles."""
    pa_summary = _describe_recent_price_action(candles_tf, timeframe)

    # Gold / Commodity low-timeframe hard rule
    if symbol in ("XAUTUSDT", "PAXGUSDT", "XAGUSDT") and timeframe in ("1m", "5m", "15m"):
        return {
            "mode": "BLOCKED",
            "grade": "BLOCKED",
            "score": 0,
            "profit_chance": 0,
            "loss_chance": 100,
            "rr": None,
            "live_price": live_price,
            "htf_trend": htf_trend,
            "suggested_setup": None,
            "breakdown": {"trend_score": 0, "structure_score": 0, "rr_score": 0, "risk_score": 0},
            "analysis": {
                "trend": f"{pa_summary} (Daily+4h HTF: {htf_trend})",
                "structure": f"{timeframe} par sirf noise hai, institutional Sweep/MSS clear nahi hai",
                "risk": f"Gold/Commodity {timeframe} BLOCKED hai — sirf 1h par London/NY session (13:00-23:30 IST) me chalega.",
            },
            "suggestion": (
                f"Is {timeframe} chart par trade mat lo. Gold ko 1h par dekho. "
                f"Agar 1h trend {htf_trend} hai aur 1h par Sweep + MSS bane tabhi trade lo, {timeframe} ke bounce par mat ghuso. Abhi 1h ka wait karo."
            ),
        }

    if htf_trend == "RANGE":
        return {
            "mode": "CHART_SETUP",
            "grade": "WAIT",
            "score": 40,
            "profit_chance": 35,
            "loss_chance": 65,
            "rr": None,
            "live_price": live_price,
            "htf_trend": htf_trend,
            "suggested_setup": None,
            "breakdown": {"trend_score": 10, "structure_score": 10, "rr_score": 0, "risk_score": 20},
            "analysis": {
                "trend": f"{pa_summary} | Daily aur 4h 50-EMA disagree kar rahe hain (RANGE)",
                "structure": "HTF trend clear nahi hone se fakeouts ka risk zyada hai",
                "risk": "Range market me naya trade lena avoid karo",
            },
            "suggestion": "Abhi Daily + 4h trend RANGE me hai. Naya trade mat lo — jab Daily aur 4h dono ek direction me agree karein tab setup lo.",
        }

    side = "LONG" if htf_trend == "BULLISH" else "SHORT"
    struct_score, struct_text, sweep, mss, ob = _check_smc_structure(candles_tf or candles_4h, side)
    recent = (candles_tf or candles_4h)[-20:]
    swing_hi = max(c["high"] for c in recent) if recent else (live_price or 0)
    swing_lo = min(c["low"] for c in recent) if recent else (live_price or 0)
    px = live_price or (recent[-1]["close"] if recent else 0)

    if side == "LONG":
        sug_entry = round((px + swing_lo) / 2.0, 4) if px else None
        sug_sl = round(swing_lo * 0.998, 4) if swing_lo else None
        risk_dist = abs(sug_entry - sug_sl) if (sug_entry and sug_sl) else 0
        sug_tp = round(sug_entry + risk_dist * 2.0, 4) if (sug_entry and risk_dist > 0) else None
    else:
        sug_entry = round((px + swing_hi) / 2.0, 4) if px else None
        sug_sl = round(swing_hi * 1.002, 4) if swing_hi else None
        risk_dist = abs(sug_sl - sug_entry) if (sug_entry and sug_sl) else 0
        sug_tp = round(sug_entry - risk_dist * 2.0, 4) if (sug_entry and risk_dist > 0) else None

    total_score = 30 + struct_score + 20 + 20  # Trend 30 + Struct + RR(2R=20) + Risk(20)
    grade_letter, profit_chance, _ = _score_to_grade(total_score)

    return {
        "mode": "CHART_SETUP",
        "grade": grade_letter if (sweep or mss) else "WAIT",
        "score": total_score,
        "profit_chance": profit_chance if (sweep or mss) else 45,
        "loss_chance": (100 - profit_chance) if (sweep or mss) else 55,
        "rr": 2.0,
        "live_price": live_price,
        "htf_trend": htf_trend,
        "suggested_setup": {
            "side": side,
            "entry": sug_entry,
            "sl": sug_sl,
            "tp": sug_tp,
        },
        "breakdown": {"trend_score": 30, "structure_score": struct_score, "rr_score": 20, "risk_score": 20},
        "analysis": {
            "trend": f"{pa_summary} | Daily+4h {htf_trend} hai — sirf {side} setup dekho",
            "structure": struct_text,
            "risk": "2.0R setup zone calculated from live Binance swing levels",
        },
        "suggestion": (
            f"Live {htf_trend} trend ke hisaab se {side} setup dekho: Entry ~${sug_entry}, SL ~${sug_sl}, TP ~${sug_tp} (2.0R)."
            if (sweep or mss)
            else f"Trend {htf_trend} hai, lekin {timeframe} par abhi clean Sweep + MSS nahi bana. {side} entry ke liye ~${sug_entry} zone par confirmation ka wait karo."
        ),
    }


def grade_existing_trade(
    symbol: str,
    timeframe: str,
    data: Dict[str, Any],
    candles_tf: List[Dict[str, float]],
    candles_4h: List[Dict[str, float]],
    candles_daily: List[Dict[str, float]],
    live_price: Optional[float],
    htf_trend: str,
) -> Dict[str, Any]:
    """Position Screenshot Mode: Grades an active/planned trade with Entry/SL/TP."""
    side = data.get("side") or ("LONG" if htf_trend == "BULLISH" else "SHORT")
    entry = data.get("entry")
    sl = data.get("sl")
    tp = data.get("tp")
    leverage = float(data.get("leverage") or 10.0)

    if (htf_trend == "BULLISH" and side == "LONG") or (htf_trend == "BEARISH" and side == "SHORT"):
        trend_score = 30
        trend_text = f"Daily+4h {htf_trend} — Tumhara {side} trend ke saath hai."
    elif htf_trend == "RANGE":
        trend_score = 10
        trend_text = f"Daily+4h RANGE — Market me clear direction nahi hai."
    else:
        trend_score = 0
        opp = "SHORT" if side == "LONG" else "LONG"
        trend_text = f"Daily+4h {htf_trend} — Tumhara {side} trend ke against hai ({opp} behtar hota)."

    struct_score, struct_text, _, _, _ = _check_smc_structure(candles_tf or candles_4h, side)

    rr_ratio: Optional[float] = None
    if entry and sl and tp and abs(entry - sl) > 0:
        valid_dir = (tp > entry > sl) if side == "LONG" else (tp < entry < sl)
        rr_ratio = round(abs(tp - entry) / abs(entry - sl), 2) if valid_dir else 0.0

    if rr_ratio is None:
        rr_score = 10
        rr_text = "SL/TP poora clear nahi dikha (partial RR score)."
    elif rr_ratio >= 1.5:
        rr_score = 20
        rr_text = f"RR {rr_ratio}R sahi hai (min 1.5R pass)."
    elif rr_ratio >= 1.0:
        rr_score = 10
        rr_text = f"RR {rr_ratio}R kam hai (1.5R+ chahiye)."
    else:
        rr_score = 0
        rr_text = f"RR {rr_ratio}R bahut kam hai — loss ka risk zyada hai."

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

    tp_progress_pct: Optional[float] = None
    if entry and tp and live_price and abs(tp - entry) > 0:
        moved = (live_price - entry) if side == "LONG" else (entry - live_price)
        tp_progress_pct = round((moved / abs(tp - entry)) * 100.0, 1)

    suggestion = base_suggestion
    if trend_score == 0:
        opp = "SHORT" if side == "LONG" else "LONG"
        suggestion = f"Ye trade mat lo / exit plan karo, Trend ke against hai. {opp} hota to score +30 badh jata."
    elif tp_progress_pct is not None and tp_progress_pct >= 50:
        suggestion = f"Hold karo — TP tak {tp_progress_pct}% pahunch gaye ho, TP1 par 50% book karke SL Breakeven par lao."

    return {
        "mode": "POSITION_GRADE",
        "score": total_score,
        "grade": grade_letter,
        "profit_chance": profit_chance,
        "loss_chance": 100 - profit_chance,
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


def analyze_with_live_market(symbol: str, timeframe: str, screenshot_data: Dict[str, Any]) -> Dict[str, Any]:
    """Fetches live Binance candles for (symbol, timeframe) and routes to Chart vs Position mode."""
    candles_tf = _fetch_binance_candles(symbol, timeframe, 200)
    candles_4h = _fetch_binance_candles(symbol, "4h", 100)
    candles_daily = _fetch_binance_candles(symbol, "1d", 100)
    live_price = (candles_tf[-1]["close"] if candles_tf else None) or _fetch_live_price(symbol) or screenshot_data.get("current_price")

    trend_res = get_universal_trend(candles_daily, candles_4h, candles_tf or candles_4h) if (candles_daily and candles_4h) else "RANGE"
    htf_trend = str(trend_res.get("trend", "RANGE") if isinstance(trend_res, dict) else trend_res).upper()

    if screenshot_data.get("entry") is None:
        return suggest_new_setup(symbol, timeframe, candles_tf, candles_4h, candles_daily, live_price, htf_trend)
    return grade_existing_trade(symbol, timeframe, screenshot_data, candles_tf, candles_4h, candles_daily, live_price, htf_trend)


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
    sym_label = f"{d.get('raw_symbol')} ({d['symbol']})" if (d.get("raw_symbol") and str(d.get("raw_symbol")).upper() != d["symbol"]) else d["symbol"]
    px_str = f"${g['live_price']:,.2f}" if g.get("live_price") is not None else "N/A"

    if g.get("mode") in ("BLOCKED", "CHART_SETUP"):
        sug = g.get("suggested_setup")
        setup_line = ""
        if sug:
            setup_line = f"\n🎯 *Suggested {sug['side']} Setup:* Entry `${sug['entry']}` | SL `${sug['sl']}` | TP `${sug['tp']}` (2.0R)"
        return (
            f"📸 *Detected:* {sym_label} | `{d['timeframe']}` | {d.get('exchange', 'Chart')} | Live Price: `{px_str}`\n\n"
            f"📊 *Live Market Analysis:*\n"
            f"• Trend: {g['analysis']['trend']}\n"
            f"• Structure: {g['analysis']['structure']}\n"
            f"• Rules: {g['analysis']['risk']}\n"
            f"{setup_line}\n\n"
            f"🎯 *Grade: {g['grade']}*\n"
            f"💡 *Suggestion:* {g['suggestion']}"
        )

    entry_str = f"${d['entry']}" if d.get("entry") is not None else "N/A"
    sl_str = f"${d['sl']}" if d.get("sl") is not None else "N/A"
    tp_str = f"${d['tp']}" if d.get("tp") is not None else "N/A"
    rr_str = f"{g['rr']}R" if g.get("rr") is not None else "N/A"
    lev_str = f"{int(d['leverage'])}x" if d.get("leverage") else "10x"
    prog_txt = f" | TP Progress: *{g['tp_progress_pct']}%*" if g.get("tp_progress_pct") is not None else ""

    return (
        f"📸 *Trade Status: {sym_label} {d.get('side') or ''}* ({d['timeframe']})\n"
        f"Entry: {entry_str} | SL: {sl_str} | TP: {tp_str}\n"
        f"Live Price: `{px_str}` | RR: {rr_str} | Leverage: {lev_str}{prog_txt}\n\n"
        f"📊 *Live Analysis:*\n"
        f"• Trend: {g['analysis']['trend']}\n"
        f"• Structure: {g['analysis']['structure']}\n"
        f"• Risk: {g['analysis']['risk']}\n\n"
        f"🎯 *Grade: {g['grade']} ({g['score']}/100)*\n"
        f"Profit Chance: *{g['profit_chance']}%* | Loss Chance: *{g['loss_chance']}%*\n"
        f"💡 *Suggestion:* {g['suggestion']}\n\n"
        f"⚠️ _Note: Ye live data par probability hai, guarantee nahi — SL zaroor lagayein._"
    )


def build_pickable_trade(result: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Returns a normalized executable trade payload when screenshot analysis is positive (Grade A+/A/B)."""
    if not result or not result.get("is_trading"):
        return None
    d = result.get("data") or {}
    g = result.get("grade") or {}
    grade_val = str(g.get("grade") or "").upper()
    if grade_val not in ("A+", "A", "B"):
        return None

    sug = g.get("suggested_setup") or {}
    side = (sug.get("side") or d.get("side") or "").upper()
    entry = sug.get("entry") if sug.get("entry") is not None else d.get("entry")
    sl = sug.get("sl") if sug.get("sl") is not None else d.get("sl")
    tp = sug.get("tp") if sug.get("tp") is not None else d.get("tp")

    if side not in ("LONG", "SHORT") or entry is None or sl is None or tp is None:
        return None
    try:
        entry_f, sl_f, tp_f = float(entry), float(sl), float(tp)
    except (TypeError, ValueError):
        return None
    if entry_f <= 0 or sl_f <= 0 or tp_f <= 0 or abs(entry_f - sl_f) <= 0:
        return None

    return {
        "symbol": d.get("symbol"),
        "side": side,
        "timeframe": d.get("timeframe") or "1h",
        "entry": entry_f,
        "sl": sl_f,
        "tp": tp_f,
        "leverage": float(d.get("leverage") or 10.0),
        "grade": grade_val,
        "profit_chance": g.get("profit_chance", 65),
        "risk_usd": 20.0,
    }


def analyze_trade_screenshot(
    image_path: str,
    filename: Optional[str] = None,
    override_symbol: Optional[str] = None,
    override_timeframe: Optional[str] = None,
) -> Dict[str, Any]:
    """Main entry point used by both Telegram bot and Dashboard UI."""
    if not (override_symbol and override_timeframe):
        is_trading, vision_raw = vision_check(image_path)
        if not is_trading:
            res = {
                "is_trading": False,
                "pickable": False,
                "message": "❌ Ye trading related image nahi hai. Kripya chart / order / position ka screenshot bhejo.",
            }
            _record_history(res, filename=filename)
            return res
    else:
        vision_raw = {"is_trading": True, "clarity": "CLEAR"}

    data = extract_trade_data(
        image_path,
        vision_raw=vision_raw,
        override_symbol=override_symbol,
        override_timeframe=override_timeframe,
    )

    if not data.get("symbol"):
        res = {
            "is_trading": False,
            "symbol_missing": True,
            "pickable": False,
            "message": "❌ Symbol clear nahi dikha, dobara saaf screenshot bhejo. Upar MARK: / ticker wala hissa kata hua na ho.",
        }
        _record_history(res, filename=filename)
        return res

    grade = analyze_with_live_market(data["symbol"], data["timeframe"], data)
    res = {
        "is_trading": True,
        "blurry": False,
        "data": data,
        "grade": grade,
        "formatted_text": "",
        "pickable": False,
        "pick_trade": None,
    }
    pick_payload = build_pickable_trade(res)
    res["pickable"] = bool(pick_payload)
    res["pick_trade"] = pick_payload
    res["formatted_text"] = format_grade_message(res)
    _record_history(res, filename=filename)
    return res
