"""AI Crypto Trader v44 — PAPER ONLY. Revised exit discipline; simulated trades only."""
from __future__ import annotations

import csv
import io
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import logging
import math
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, Response

# Optional analytical modules. These modules must never place orders.
try:
    from worker import analyze_advanced
except Exception as exc:
    analyze_advanced = None
    logging.getLogger("ai-trader").warning("Advanced analysis unavailable: %s", exc)

try:
    from trader_intelligence import collect_market_signals, market_filter_for_symbol, collect_provider_status
except Exception as exc:
    collect_market_signals = None
    market_filter_for_symbol = None
    collect_provider_status = None
    logging.getLogger("ai-trader").warning("Trader Intelligence unavailable: %s", exc)

try:
    from market_agents import collect_sentiment, macro_status, quantitative_signal, sentiment_adjustment, walk_forward_diagnostics
except Exception as exc:
    collect_sentiment = macro_status = quantitative_signal = sentiment_adjustment = walk_forward_diagnostics = None
    logging.getLogger("ai-trader").warning("Market agents unavailable: %s", exc)

# Claude is intentionally not part of the trading decision path.

APP_VERSION = "47.1.0-swing-pullback-paper-backtest"
MODE = "PAPER ONLY"
REAL_ORDERS_ENABLED = False

# --- Konto och risk ---------------------------------------------------------
START_BALANCE_SEK = float(os.getenv("START_BALANCE_SEK", "1000"))
MAX_TRADE_SEK = float(os.getenv("MAX_TRADE_SEK", "100"))
MAX_POSITION_SEK = float(os.getenv("MAX_POSITION_SEK", "150"))
MAX_TOTAL_LOSS_SEK = float(os.getenv("MAX_TOTAL_LOSS_SEK", "250"))
MAX_DAILY_LOSS_SEK = float(os.getenv("MAX_DAILY_LOSS_SEK", "50"))
MAX_OPEN_POSITIONS = int(os.getenv("MAX_OPEN_POSITIONS", "3"))
# Andel av kapitalet som får förloras om stoppen slår till (före takbeloppen ovan).
RISK_PER_TRADE_PCT = float(os.getenv("RISK_PER_TRADE_PCT", "1.0"))

# --- Kostnader -------------------------------------------------------------
FEE_RATE = float(os.getenv("FEE_RATE", "0.005"))  # per sida
ESTIMATED_SPREAD_SLIPPAGE_PCT = float(os.getenv("ESTIMATED_SPREAD_SLIPPAGE_PCT", "0.20"))  # tur och retur
ROUND_TRIP_COST_PCT = FEE_RATE * 200 + ESTIMATED_SPREAD_SLIPPAGE_PCT
# Kept for backwards-compatible status fields.
MIN_NET_EXIT_PCT = ROUND_TRIP_COST_PCT

# --- Strategi: trendföljande köp på rekyl, 1-timmesljus --------------------
# v47: 5-minutersljus + stopp på ~1,2 % gav förluster som var ~6 ggr större än
# vinsterna efter avgifter. Nu: långsammare tidsram, bredare ATR-stopp och
# vinster som får löpa (trailing stop), så att en vinst är större än en förlust.
CANDLE_SECONDS = 3600
DAILY_CANDLE_SECONDS = 86400
INTERVAL_SECONDS = max(300, int(os.getenv("AUTO_INTERVAL_SECONDS", "900")))
PULLBACK_RSI = float(os.getenv("PULLBACK_RSI", "42"))
MAX_ENTRY_RSI = float(os.getenv("MAX_ENTRY_RSI", "65"))
MAX_EXTENSION_ATR = float(os.getenv("MAX_EXTENSION_ATR", "0.75"))
STOP_ATR_MULT = float(os.getenv("STOP_ATR_MULT", "2.0"))
MIN_STOP_PCT = float(os.getenv("MIN_STOP_PCT", "3.0"))
MAX_STOP_PCT = float(os.getenv("MAX_STOP_PCT", "8.0"))
MAX_COST_SHARE_OF_STOP = float(os.getenv("MAX_COST_SHARE_OF_STOP", "0.4"))
BREAKEVEN_AT_R = float(os.getenv("BREAKEVEN_AT_R", "1.0"))
TRAIL_START_R = float(os.getenv("TRAIL_START_R", "1.5"))
TRAIL_ATR_MULT = float(os.getenv("TRAIL_ATR_MULT", "3.0"))
MAX_HOLD_HOURS = float(os.getenv("MAX_HOLD_HOURS", "120"))
COOLDOWN_SECONDS = max(3600, int(os.getenv("COOLDOWN_SECONDS", "21600")))

# Legacy names still shown in the dashboard/status.
STOP_LOSS_PCT = MIN_STOP_PCT
TRAILING_STOP_PCT = TRAIL_ATR_MULT
TRAIL_ACTIVATION_PCT = TRAIL_START_R
MIN_CONFIDENCE = int(os.getenv("MIN_CONFIDENCE", "0"))

# --- Marknader -------------------------------------------------------------
MAX_SCAN_MARKETS = max(5, min(30, int(os.getenv("MAX_SCAN_MARKETS", "12"))))
MARKET_DISCOVERY_CACHE_SECONDS = max(300, int(os.getenv("MARKET_DISCOVERY_CACHE_SECONDS", "3600")))
MIN_24H_QUOTE_VOLUME_USD = max(0.0, float(os.getenv("MIN_24H_QUOTE_VOLUME_USD", "5000000")))

# --- Lagring ---------------------------------------------------------------
# Render Free har ett tillfälligt filsystem: /tmp töms vid varje omstart,
# deploy och insomning. Sätt DATABASE_URL (Postgres) för att behålla historiken.
STATE_FILE = os.getenv("STATE_FILE", "/tmp/ai_trader_paper_state.json")
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
PRODUCT_SUFFIX = "-USD"
CANDLE_LIMIT = 300
BASE_SYMBOLS = [
    # Endast de mest likvida för hög kvalitet
    "BTC", "ETH", "SOL", "XRP", "ADA", "LINK", "AVAX", "DOT",
]
STABLE_OR_FIAT_SYMBOLS = {
    "USDC", "USDT", "DAI", "USDP", "GUSD", "PAX", "PYUSD", "EURC",
    "EUR", "GBP", "CAD", "AUD", "SGD", "USD", "RLUSD", "USD1",
}
SYMBOLS = list(BASE_SYMBOLS)
_market_cache: dict[str, Any] = {"symbols": [], "details": [], "at": 0.0}

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("ai-trader")
app = FastAPI(title="AI Crypto Trader", version=APP_VERSION)
lock = threading.RLock()
worker_thread: threading.Thread | None = None
stop_event = threading.Event()
last_scan: dict[str, Any] = {"signals": [], "updated_at": None, "errors": []}
last_error: str | None = None
_fx_cache: dict[str, Any] = {"rate": None, "at": 0.0}

# CryptoQuant market intelligence (read-only). Cached for one hour to keep
# API credit usage modest. Missing/invalid keys never stop the trading bot.
CRYPTOQUANT_API_KEY = os.getenv("CRYPTOQUANT_API_KEY", "").strip()
CRYPTOQUANT_CACHE_SECONDS = max(900, int(os.getenv("CRYPTOQUANT_CACHE_SECONDS", "3600")))
_cryptoquant_cache: dict[str, Any] = {"at": 0.0, "data": None}
_cryptoquant_lock = threading.Lock()

def _cq_get_metric(metric: str) -> dict[str, Any]:
    if not CRYPTOQUANT_API_KEY:
        raise RuntimeError("CRYPTOQUANT_API_KEY saknas")
    query = urllib.parse.urlencode({"exchange": "all_exchange", "window": "day", "limit": 2})
    url = f"https://api.cryptoquant.com/v1/btc/market-data/{metric}?{query}"
    req = urllib.request.Request(url, headers={
        "Authorization": f"Bearer {CRYPTOQUANT_API_KEY}",
        "User-Agent": "AI-Crypto-Trader-Paper/38.0",
        "Accept": "application/json",
    })
    with urllib.request.urlopen(req, timeout=10) as response:
        payload = json.loads(response.read().decode("utf-8"))
    status = payload.get("status", {}) if isinstance(payload, dict) else {}
    if status and int(status.get("code", 200)) != 200:
        raise RuntimeError(str(status.get("message", "CryptoQuant API-fel"))[:160])
    rows = payload.get("result", {}).get("data", []) if isinstance(payload, dict) else []
    if not isinstance(rows, list) or not rows:
        raise RuntimeError(f"CryptoQuant saknar data för {metric}")
    return {"latest": rows[0], "previous": rows[1] if len(rows) > 1 else None}

def _cq_number(row: Any, keys: tuple[str, ...]) -> float | None:
    if not isinstance(row, dict):
        return None
    for key in keys:
        value = row.get(key)
        try:
            number = float(value)
            if math.isfinite(number):
                return number
        except (TypeError, ValueError):
            continue
    return None

def collect_cryptoquant_context(force: bool = False) -> dict[str, Any]:
    """Fetch BTC derivatives metrics once per cache window; never places orders."""
    now = time.time()
    cached = _cryptoquant_cache.get("data")
    if not force and cached is not None and now - float(_cryptoquant_cache.get("at", 0)) < CRYPTOQUANT_CACHE_SECONDS:
        return cached
    if not CRYPTOQUANT_API_KEY:
        return {"enabled": False, "available": False, "status": "not_configured",
                "message": "Lägg till CRYPTOQUANT_API_KEY som Render Secret för att aktivera CryptoQuant.",
                "score_adjustment": 0, "metrics": {}}

    with _cryptoquant_lock:
        # Re-check after acquiring lock; concurrent scans should share one fetch.
        cached = _cryptoquant_cache.get("data")
        if not force and cached is not None and time.time() - float(_cryptoquant_cache.get("at", 0)) < CRYPTOQUANT_CACHE_SECONDS:
            return cached
        metrics: dict[str, Any] = {}
        errors: list[str] = []
        for metric in ("open-interest", "funding-rates", "taker-buy-sell-stats", "liquidations"):
            try:
                metrics[metric] = _cq_get_metric(metric)
            except Exception as exc:
                errors.append(f"{metric}: {str(exc)[:120]}")
        if not metrics:
            result = {"enabled": True, "available": False, "status": "error",
                      "message": "; ".join(errors)[:300] or "Ingen CryptoQuant-data",
                      "score_adjustment": 0, "metrics": {}}
        else:
            oi = metrics.get("open-interest", {})
            oi_now = _cq_number(oi.get("latest"), ("open_interest",))
            oi_prev = _cq_number(oi.get("previous"), ("open_interest",))
            oi_change = ((oi_now / oi_prev) - 1.0) * 100.0 if oi_now is not None and oi_prev not in (None, 0) else None
            funding = metrics.get("funding-rates", {})
            funding_now = _cq_number(funding.get("latest"), ("funding_rates",))
            taker = metrics.get("taker-buy-sell-stats", {})
            taker_ratio = _cq_number(taker.get("latest"), ("taker_buy_sell_ratio",))
            if taker_ratio is None:
                buy_ratio = _cq_number(taker.get("latest"), ("taker_buy_ratio",))
                taker_ratio = (buy_ratio / (1.0 - buy_ratio)) if buy_ratio is not None and 0 < buy_ratio < 1 else None

            adjustment = 0
            reasons: list[str] = []
            # Extreme positive funding can indicate crowded longs; negative funding
            # is only a small contrarian tailwind, never a standalone buy signal.
            if funding_now is not None and funding_now >= 0.05:
                adjustment -= 2; reasons.append("CryptoQuant: hög positiv funding – trång long-positionering")
            elif funding_now is not None and funding_now <= -0.05:
                adjustment += 1; reasons.append("CryptoQuant: negativ funding – möjlig short-tyngd")
            if taker_ratio is not None and taker_ratio >= 1.05:
                adjustment += 2; reasons.append("CryptoQuant: taker-köpare dominerar")
            elif taker_ratio is not None and taker_ratio <= 0.95:
                adjustment -= 2; reasons.append("CryptoQuant: taker-säljare dominerar")
            if oi_change is not None and oi_change >= 3.0 and taker_ratio is not None:
                if taker_ratio >= 1.05:
                    adjustment += 1; reasons.append("CryptoQuant: stigande open interest med köptryck")
                elif taker_ratio <= 0.95:
                    adjustment -= 1; reasons.append("CryptoQuant: stigande open interest med säljtryck")
            adjustment = max(-3, min(3, adjustment))
            result = {
                "enabled": True, "available": True, "status": "partial" if errors else "ok",
                "message": "BTC-derivatdata från CryptoQuant" if not errors else "Vissa CryptoQuant-mått kunde inte hämtas: " + "; ".join(errors)[:220],
                "updated_at": utc_now(), "score_adjustment": adjustment, "reasons": reasons,
                "metrics": {
                    "btc_open_interest": oi_now, "btc_open_interest_change_pct": round(oi_change, 3) if oi_change is not None else None,
                    "btc_funding_rate": funding_now, "btc_taker_buy_sell_ratio": taker_ratio,
                    "liquidations_latest": metrics.get("liquidations", {}).get("latest"),
                },
                "data_points": {name: value.get("latest", {}) for name, value in metrics.items()},
                "errors": errors,
            }
        _cryptoquant_cache.update({"at": time.time(), "data": result})
        return result


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def default_state() -> dict[str, Any]:
    return {
        "starting_balance_sek": START_BALANCE_SEK, "cash_sek": START_BALANCE_SEK,
        "realized_pnl_sek": 0.0, "fees_paid_sek": 0.0, "positions": {},
        "trades": [], "equity_history": [], "last_trade_at": {},
        "day_key": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "day_start_equity_sek": START_BALANCE_SEK, "auto_enabled": False,
        "risk_halt": False, "last_run": None, "last_success": None,
        "last_error": None, "cycle_count": 0, "last_signal_count": 0,
        "last_buy_candidate_count": 0, "unavailable_market_symbols": [],
    }


def _db_connect():
    import psycopg  # provided by psycopg[binary] in requirements.txt
    return psycopg.connect(DATABASE_URL, connect_timeout=10, autocommit=True)


def _db_load() -> dict[str, Any] | None:
    with _db_connect() as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS bot_state (id INTEGER PRIMARY KEY, data TEXT NOT NULL, updated_at TIMESTAMPTZ DEFAULT now())")
        row = conn.execute("SELECT data FROM bot_state WHERE id = 1").fetchone()
    if row and row[0]:
        data = json.loads(row[0])
        return data if isinstance(data, dict) else None
    return None


def _db_save(payload: str) -> None:
    with _db_connect() as conn:
        conn.execute(
            "INSERT INTO bot_state (id, data, updated_at) VALUES (1, %s, now()) "
            "ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data, updated_at = now()",
            (payload,),
        )


def load_state() -> dict[str, Any]:
    base = default_state()
    saved = None
    if DATABASE_URL:
        try:
            saved = _db_load()
            log.info("Paper state loaded from Postgres: %s", "found" if saved else "empty")
        except Exception as exc:
            log.warning("Could not load paper state from Postgres: %s", exc)
    if saved is None:
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                saved = json.load(f)
        except FileNotFoundError:
            pass
        except Exception as exc:
            log.warning("Could not load paper state: %s", exc)
    if isinstance(saved, dict):
        base.update(saved)
    for key, fallback in (("positions", {}), ("trades", []), ("equity_history", []), ("last_trade_at", {})):
        if not isinstance(base.get(key), type(fallback)):
            base[key] = fallback
    for pos in base["positions"].values():
        pos.setdefault("high_water_price_sek", float(pos.get("entry_price_sek", 0)))
    return base


state = load_state()


def save_state() -> None:
    payload = json.dumps(state, ensure_ascii=False, separators=(",", ":"))
    if DATABASE_URL:
        try:
            _db_save(payload)
        except Exception as exc:
            log.warning("Could not save paper state to Postgres: %s", exc)
    try:
        directory = os.path.dirname(STATE_FILE)
        if directory:
            os.makedirs(directory, exist_ok=True)
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(payload)
        os.replace(tmp, STATE_FILE)
    except Exception as exc:
        log.warning("Could not save paper state: %s", exc)


def check_admin(request: Request) -> None:
    expected = os.getenv("PAPER_API_TOKEN", "").strip()
    supplied = request.headers.get("X-Paper-Admin-Token", "").strip()
    if expected and supplied != expected:
        raise HTTPException(status_code=403, detail="Admin-token saknas eller är fel.")


def public_get(url: str) -> Any:
    req = urllib.request.Request(url, headers={
        "User-Agent": "AI-Crypto-Trader-Paper/31.0", "Accept": "application/json"
    })
    with urllib.request.urlopen(req, timeout=8) as response:
        if response.status != 200:
            raise RuntimeError(f"HTTP {response.status}")
        return json.loads(response.read().decode("utf-8"))


def get_fx_usd_sek() -> tuple[float, bool]:
    now = time.time()
    cached = _fx_cache.get("rate")
    age = now - float(_fx_cache.get("at", 0.0))
    if cached and age < 600:
        return float(cached), True
    try:
        data = public_get("https://api.frankfurter.app/latest?from=USD&to=SEK")
        rate = float(data["rates"]["SEK"])
        if math.isfinite(rate) and rate > 0:
            _fx_cache.update({"rate": rate, "at": now})
            return rate, True
    except Exception as exc:
        log.warning("USD/SEK unavailable: %s", exc)
    if cached and age < 86400:
        return float(cached), False
    return 10.0, False


def _market_stats(product_id: str) -> tuple[str, float]:
    """Approximate 24h quote volume in USD for a Coinbase product."""
    try:
        stats = public_get(
            f"https://api.exchange.coinbase.com/products/{urllib.parse.quote(product_id, safe='-')}/stats"
        )
        volume = float(stats.get("volume", 0) or 0)
        last = float(stats.get("last", 0) or 0)
        quote_volume = volume * last
        if not math.isfinite(quote_volume) or quote_volume < 0:
            quote_volume = 0.0
        return product_id, quote_volume
    except Exception as exc:
        log.debug("Market stats unavailable for %s: %s", product_id, exc)
        return product_id, 0.0


def get_available_symbols(force: bool = False) -> list[str]:
    """Discover active Coinbase USD spot markets, rank by 24h quote volume, cache."""
    global SYMBOLS
    now = time.time()
    cached_symbols = _market_cache.get("symbols") or []
    if not force and cached_symbols and now - float(_market_cache.get("at", 0)) < MARKET_DISCOVERY_CACHE_SECONDS:
        held = list(state.get("positions", {}).keys()) if "state" in globals() else []
        SYMBOLS = list(dict.fromkeys(cached_symbols + held))
        return SYMBOLS

    try:
        products = public_get("https://api.exchange.coinbase.com/products")
        eligible = []
        for product in products if isinstance(products, list) else []:
            if not isinstance(product, dict):
                continue
            base = str(product.get("base_currency", "")).upper()
            quote = str(product.get("quote_currency", "")).upper()
            product_id = str(product.get("id", ""))
            status = str(product.get("status", "")).lower()
            if (
                not base or quote != "USD" or not product_id.endswith("-USD")
                or status not in ("online", "")
                or product.get("trading_disabled") is True
                or product.get("cancel_only") is True
                or product.get("post_only") is True
                or base in STABLE_OR_FIAT_SYMBOLS
            ):
                continue
            eligible.append((base, product_id))

        by_symbol = {base: pid for base, pid in eligible}
        ordered = [(base, by_symbol.pop(base)) for base in BASE_SYMBOLS if base in by_symbol]
        ordered.extend((base, pid) for base, pid in by_symbol.items())
        ordered = ordered[:180]

        ranked = []
        with ThreadPoolExecutor(max_workers=10) as pool:
            futures = {pool.submit(_market_stats, pid): (base, pid) for base, pid in ordered}
            for future in as_completed(futures):
                base, pid = futures[future]
                try:
                    _, quote_volume = future.result()
                except Exception:
                    quote_volume = 0.0
                if quote_volume >= MIN_24H_QUOTE_VOLUME_USD:
                    ranked.append((base, quote_volume))

        ranked.sort(key=lambda item: item[1], reverse=True)
        discovered = [symbol for symbol, _ in ranked[:MAX_SCAN_MARKETS]]
        held = list(state.get("positions", {}).keys()) if "state" in globals() else []
        result = list(dict.fromkeys(discovered + held))
        if not result:
            result = list(BASE_SYMBOLS)

        _market_cache.update({
            "symbols": discovered or list(BASE_SYMBOLS),
            "details": [
                {"symbol": symbol, "quote_volume_24h_usd": round(volume, 2)}
                for symbol, volume in ranked[:MAX_SCAN_MARKETS]
            ],
            "at": now,
        })
        SYMBOLS = result
        log.info("Coinbase discovery selected %s markets (cap=%s)", len(SYMBOLS), MAX_SCAN_MARKETS)
        return SYMBOLS
    except Exception as exc:
        log.warning("Coinbase market discovery failed; using fallback list: %s", exc)
        held = list(state.get("positions", {}).keys()) if "state" in globals() else []
        SYMBOLS = list(dict.fromkeys(BASE_SYMBOLS + held))
        return SYMBOLS


_daily_cache: dict[str, Any] = {}


def get_candles(symbol: str, granularity: int = CANDLE_SECONDS) -> list[list[float]]:
    """Closed Coinbase candles, oldest first: [time, low, high, open, close, volume].

    The candle that is still forming is dropped, so signals never change
    mid-candle and every decision uses finished data only.
    """
    product = urllib.parse.quote(symbol + PRODUCT_SUFFIX, safe="-")
    raw = public_get(
        f"https://api.exchange.coinbase.com/products/{product}/candles?granularity={granularity}"
    )
    rows = []
    for row in raw if isinstance(raw, list) else []:
        if isinstance(row, list) and len(row) >= 6:
            try:
                rows.append([float(x) for x in row[:6]])
            except (TypeError, ValueError):
                continue
    rows.sort(key=lambda r: r[0])
    now = time.time()
    rows = [r for r in rows if r[0] + granularity <= now]
    return rows[-CANDLE_LIMIT:]


def ema(values: list[float], period: int) -> list[float]:
    if not values:
        return []
    alpha = 2.0 / (period + 1)
    out = [values[0]]
    for value in values[1:]:
        out.append(alpha * value + (1 - alpha) * out[-1])
    return out


def rsi_series(values: list[float], period: int = 14) -> list[float | None]:
    """Wilder RSI for every bar (None until enough data)."""
    out: list[float | None] = [None] * len(values)
    if len(values) <= period:
        return out
    changes = [values[i] - values[i - 1] for i in range(1, len(values))]
    avg_gain = sum(max(x, 0.0) for x in changes[:period]) / period
    avg_loss = sum(max(-x, 0.0) for x in changes[:period]) / period

    def _value(g: float, l: float) -> float:
        if l == 0:
            return 100.0 if g else 50.0
        return 100.0 - 100.0 / (1.0 + g / l)

    out[period] = _value(avg_gain, avg_loss)
    for i in range(period, len(changes)):
        avg_gain = (avg_gain * (period - 1) + max(changes[i], 0.0)) / period
        avg_loss = (avg_loss * (period - 1) + max(-changes[i], 0.0)) / period
        out[i + 1] = _value(avg_gain, avg_loss)
    return out


def rsi(values: list[float], period: int = 14) -> float | None:
    series = rsi_series(values, period)
    return series[-1] if series else None


def pct_change(new: float, old: float) -> float:
    return (new / old - 1.0) * 100.0 if old else 0.0


def atr_abs(highs: list[float], lows: list[float], closes: list[float], period: int = 14) -> float:
    trs = [
        max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))
        for i in range(1, len(closes))
    ]
    if not trs:
        return 0.0
    value = sum(trs[:period]) / min(period, len(trs))
    for tr in trs[period:]:
        value = (value * (period - 1) + tr) / period
    return value


def strategy_params(overrides: dict[str, Any] | None = None) -> dict[str, Any]:
    """All strategy knobs in one place. Live trading and the backtest both use
    these, so a backtest result describes exactly the rules the bot runs."""
    p = {
        "pullback_rsi": PULLBACK_RSI, "max_entry_rsi": MAX_ENTRY_RSI,
        "max_extension_atr": MAX_EXTENSION_ATR, "stop_atr_mult": STOP_ATR_MULT,
        "min_stop_pct": MIN_STOP_PCT, "max_stop_pct": MAX_STOP_PCT,
        "max_cost_share_of_stop": MAX_COST_SHARE_OF_STOP,
        "breakeven_at_r": BREAKEVEN_AT_R, "trail_start_r": TRAIL_START_R,
        "trail_atr_mult": TRAIL_ATR_MULT, "max_hold_hours": MAX_HOLD_HOURS,
        "fee_rate": FEE_RATE, "slippage_pct": ESTIMATED_SPREAD_SLIPPAGE_PCT,
        "use_btc_filter": True, "use_coin_daily_filter": True,
        "risk_per_trade_pct": RISK_PER_TRADE_PCT, "max_trade": MAX_TRADE_SEK,
        "max_open_positions": MAX_OPEN_POSITIONS, "cooldown_seconds": COOLDOWN_SECONDS,
    }
    for key, value in (overrides or {}).items():
        if key in p:
            p[key] = type(p[key])(value) if not isinstance(p[key], bool) else bool(value)
    p["round_trip_cost_pct"] = p["fee_rate"] * 200 + p["slippage_pct"]
    return p


def daily_trend_from_closes(closes: list[float]) -> dict[str, Any]:
    if len(closes) < 60:
        return {"ok": False, "reason": f"för lite dagsdata ({len(closes)} dagar)", "samples": len(closes)}
    e50 = ema(closes, 50)
    rising = e50[-1] > e50[-6]
    above = closes[-1] > e50[-1]
    return {
        "ok": bool(rising and above), "close": closes[-1], "ema50": round(e50[-1], 10),
        "ema50_rising": rising, "close_above_ema50": above,
        "reason": "dagstrend upp" if rising and above else "dagstrenden är inte uppåtriktad",
        "samples": len(closes),
    }


def daily_trend(symbol: str) -> dict[str, Any]:
    """Daily regime: close above a rising 50-day EMA. Cached for one hour."""
    cached = _daily_cache.get(symbol)
    if cached and time.time() - cached["at"] < 3600:
        return cached["data"]
    data = daily_trend_from_closes([r[4] for r in get_candles(symbol, DAILY_CANDLE_SECONDS)])
    _daily_cache[symbol] = {"at": time.time(), "data": data}
    return data


def decide(f: dict[str, Any], p: dict[str, Any]) -> dict[str, Any]:
    """Pure entry/exit decision from precomputed features (shared by live + backtest).

    f: price, prev_high, e20, e50, e50_prev5, rsi, recent_rsi_min, atr,
       coin_daily_ok, btc_daily_ok
    """
    price, atr, rv = f["price"], f["atr"], f["rsi"]
    atr_pct = atr / price * 100 if price else 0.0
    stop_pct = max(p["min_stop_pct"], min(p["max_stop_pct"], p["stop_atr_mult"] * atr_pct))
    conditions = {
        "btc_daily_uptrend": bool(f["btc_daily_ok"]) or not p["use_btc_filter"],
        "coin_daily_uptrend": bool(f["coin_daily_ok"]) or not p["use_coin_daily_filter"],
        "hourly_uptrend": bool(f["e20"] > f["e50"] and price > f["e50"] and f["e50"] > f["e50_prev5"]),
        "recent_pullback": f["recent_rsi_min"] <= p["pullback_rsi"],
        "turning_up": bool(price > f["prev_high"] and rv is not None and rv > f["recent_rsi_min"] + 5),
        "not_extended": (price - f["e20"]) <= p["max_extension_atr"] * atr,
        "rsi_not_hot": rv is not None and rv <= p["max_entry_rsi"],
        "costs_small_vs_risk": p["round_trip_cost_pct"] <= p["max_cost_share_of_stop"] * stop_pct,
    }
    return {
        "conditions": conditions, "buy_ready": all(conditions.values()),
        "trend_broken": bool(price < f["e50"] and f["e20"] < f["e50"]),
        "stop_pct": stop_pct, "atr_pct": atr_pct,
    }


def next_stop_price(entry: float, stop_pct: float, current_stop: float, high: float,
                    atr_pct: float, p: dict[str, Any]) -> float:
    """Stop only ever moves up: break-even (+costs) at +1R, ATR trail from +1.5R."""
    r_unit = entry * stop_pct / 100.0
    peak_r = (high - entry) / r_unit if r_unit > 0 else 0.0
    stop = current_stop
    if peak_r >= p["breakeven_at_r"]:
        stop = max(stop, entry * (1 + p["round_trip_cost_pct"] / 100.0))
    if peak_r >= p["trail_start_r"]:
        stop = max(stop, high * (1 - p["trail_atr_mult"] * atr_pct / 100.0))
    return stop


def analyze_market(symbol: str, btc_regime: dict[str, Any] | None = None) -> dict[str, Any]:
    """Trend-following pullback entry on closed 1h candles.

    Buy only when (1) BTC and the coin are in a daily uptrend, (2) the 1h trend
    is up, (3) price has recently pulled back (RSI dipped) and (4) is turning
    up again, without being stretched far above the 20 EMA. Every entry gets an
    ATR-based stop so losses are bounded and winners can run with a trail.
    """
    candles = get_candles(symbol)
    if len(candles) < 100:
        raise RuntimeError(f"not_enough_candles:{len(candles)}")
    closes = [c[4] for c in candles]
    highs = [c[2] for c in candles]
    lows = [c[1] for c in candles]
    volumes = [c[5] for c in candles]
    price = closes[-1]

    e20, e50 = ema(closes, 20), ema(closes, 50)
    rsis = rsi_series(closes)
    recent_rsi = [x for x in rsis[-9:-1] if x is not None]
    recent_rsi_min = min(recent_rsi) if recent_rsi else 50.0
    atr = atr_abs(highs, lows, closes)
    recent_vol = sum(volumes[-6:]) / 6
    prior_vol = sum(volumes[-30:-6]) / max(1, len(volumes[-30:-6]))
    vol_ratio = recent_vol / prior_vol if prior_vol > 0 else 1.0

    coin_daily = daily_trend(symbol)
    btc_ok = bool((btc_regime or {}).get("ok")) if symbol != "BTC" else bool(coin_daily.get("ok"))
    features = {
        "price": price, "prev_high": highs[-2], "e20": e20[-1], "e50": e50[-1], "e50_prev5": e50[-6],
        "rsi": rsis[-1], "recent_rsi_min": recent_rsi_min, "atr": atr,
        "coin_daily_ok": bool(coin_daily.get("ok")), "btc_daily_ok": btc_ok,
    }
    p = strategy_params()
    d = decide(features, p)
    conditions, rv = d["conditions"], rsis[-1]

    labels = {
        "btc_daily_uptrend": "BTC är inte i dagsupptrend",
        "coin_daily_uptrend": "myntet är inte i dagsupptrend",
        "hourly_uptrend": "ingen upptrend på timnivå",
        "recent_pullback": "ingen rekyl att köpa på",
        "turning_up": "rekylen har inte vänt upp än",
        "not_extended": "priset har dragit iväg för långt",
        "rsi_not_hot": "RSI för högt",
        "costs_small_vs_risk": "avgifterna är för stora i förhållande till rörelsen",
    }
    reasons = [k.replace("_", " ") for k, ok in conditions.items() if ok]
    if d["trend_broken"]:
        action, block = "SÄLJ", None
    elif d["buy_ready"]:
        action, block = "KÖP", None
    else:
        missing = [labels[k] for k, ok in conditions.items() if not ok]
        action, block = "AVVAKTA", "; ".join(missing[:3])
    confidence = int(round(100 * sum(conditions.values()) / len(conditions)))

    return {
        "symbol": symbol, "product_id": symbol + PRODUCT_SUFFIX, "price_usd": round(price, 10),
        "signal": action, "confidence": confidence, "score": confidence,
        "rsi_14": round(rv, 2) if rv is not None else None,
        "recent_rsi_min": round(recent_rsi_min, 2),
        "ema_20": round(e20[-1], 10), "ema_50": round(e50[-1], 10),
        "momentum_1h_pct": round(pct_change(price, closes[-2]), 3),
        "momentum_15m_pct": round(pct_change(price, closes[-5]), 3),  # legacy key: 4h change
        "atr_pct": round(d["atr_pct"], 3), "volume_ratio": round(vol_ratio, 2),
        "stop_pct": round(d["stop_pct"], 3), "round_trip_cost_pct": round(p["round_trip_cost_pct"], 3),
        "trend_broken": d["trend_broken"],
        "conditions": conditions, "daily_trend": coin_daily,
        "reasons": reasons, "reason": "; ".join(reasons) if reasons else "inga villkor uppfyllda",
        "block_reason": block,
        "data_source": "Coinbase public candles (closed 1h + 1d)",
        "timeframe": "1h-ljus, dagstrend som filter", "updated_at": utc_now(),
    }


def equity_snapshot() -> dict[str, Any]:
    fx, fx_live = get_fx_usd_sek()
    values = {}
    for symbol, pos in list(state.get("positions", {}).items()):
        try:
            ticker = public_get(f"https://api.exchange.coinbase.com/products/{urllib.parse.quote(symbol + PRODUCT_SUFFIX, safe='-')}/ticker")
            value = float(pos.get("quantity", 0)) * float(ticker["price"]) * fx
            pos["last_value_sek"] = value
            pos["last_price_sek"] = float(ticker["price"]) * fx
        except Exception:
            value = float(pos.get("last_value_sek", 0))
        values[symbol] = value
    cash = float(state.get("cash_sek", START_BALANCE_SEK))
    equity = cash + sum(values.values())
    start = float(state.get("starting_balance_sek", START_BALANCE_SEK))
    return {
        "cash_sek": round(cash, 2), "positions_value_sek": round(sum(values.values()), 2),
        "equity_sek": round(equity, 2), "realized_pnl_sek": round(float(state.get("realized_pnl_sek", 0)), 2),
        "total_pnl_sek": round(equity - start, 2), "fees_paid_sek": round(float(state.get("fees_paid_sek", 0)), 2),
        "position_values_sek": {k: round(v, 2) for k, v in values.items()}, "fx_usd_sek": fx, "fx_live": fx_live,
    }


def check_day() -> None:
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if state.get("day_key") != today:
        state["day_key"] = today
        equity = equity_snapshot()["equity_sek"]
        state["day_start_equity_sek"] = equity
        # The daily halt resets each day; the total-loss halt does not.
        total_loss = float(state.get("starting_balance_sek", START_BALANCE_SEK)) - equity
        state["risk_halt"] = total_loss >= MAX_TOTAL_LOSS_SEK


def buy_paper(symbol: str, amount: float, price_usd: float, fx: float, reason: str,
              stop_pct: float | None = None, atr_pct: float | None = None) -> tuple[bool, str]:
    if REAL_ORDERS_ENABLED or MODE != "PAPER ONLY":
        return False, "Säkerhetsstopp: endast PAPER ONLY tillåts"
    if symbol in state.get("positions", {}):
        return False, "position finns redan"
    if len(state.get("positions", {})) >= MAX_OPEN_POSITIONS:
        return False, "max antal öppna positioner uppnått"
    if amount > MAX_TRADE_SEK or amount > MAX_POSITION_SEK:
        return False, "beloppet överskrider maxgränsen"
    fee = amount * FEE_RATE
    total = amount + fee
    if total > float(state.get("cash_sek", 0)):
        return False, "otillräckligt saldo inklusive avgift"
    market_price_sek = price_usd * fx
    if market_price_sek <= 0:
        return False, "ogiltigt pris"
    price_sek = market_price_sek * (1 + (ESTIMATED_SPREAD_SLIPPAGE_PCT / 2) / 100.0)
    qty = amount / price_sek
    stop_pct = float(stop_pct if stop_pct else MIN_STOP_PCT)
    state["cash_sek"] = float(state.get("cash_sek", 0)) - total
    state["fees_paid_sek"] = float(state.get("fees_paid_sek", 0)) + fee
    state.setdefault("positions", {})[symbol] = {
        "quantity": qty, "cost_sek": amount + fee, "entry_price_sek": price_sek,
        "high_water_price_sek": price_sek, "last_value_sek": amount, "opened_at": utc_now(),
        "stop_pct": stop_pct, "atr_pct": float(atr_pct or stop_pct / STOP_ATR_MULT),
        "stop_price_sek": price_sek * (1 - stop_pct / 100.0),
    }
    state.setdefault("last_trade_at", {})[symbol] = time.time()
    state.setdefault("trades", []).append({
        "time": utc_now(), "symbol": symbol, "side": "BUY", "price_sek": round(price_sek, 6),
        "quantity": qty, "gross_sek": round(amount, 2), "fee_sek": round(fee, 2),
        "realized_pnl_sek": 0.0, "reason": reason, "automatic": reason.startswith("paper_auto"),
        "stop_pct": round(stop_pct, 3),
    })
    return True, "simulerat köp registrerat"


def sell_paper(symbol: str, price_usd: float, fx: float, reason: str) -> tuple[bool, str]:
    if REAL_ORDERS_ENABLED or MODE != "PAPER ONLY":
        return False, "Säkerhetsstopp: endast PAPER ONLY tillåts"
    pos = state.get("positions", {}).get(symbol)
    if not pos:
        return False, "ingen position"
    market_price_sek = price_usd * fx
    price_sek = market_price_sek * (1 - (ESTIMATED_SPREAD_SLIPPAGE_PCT / 2) / 100.0)
    qty = float(pos.get("quantity", 0))
    gross = qty * price_sek
    fee = gross * FEE_RATE
    net = gross - fee
    pnl = net - float(pos.get("cost_sek", 0))
    state["cash_sek"] = float(state.get("cash_sek", 0)) + net
    state["realized_pnl_sek"] = float(state.get("realized_pnl_sek", 0)) + pnl
    state["fees_paid_sek"] = float(state.get("fees_paid_sek", 0)) + fee
    state.setdefault("trades", []).append({
        "time": utc_now(), "symbol": symbol, "side": "SELL", "price_sek": round(price_sek, 6),
        "quantity": qty, "gross_sek": round(gross, 2), "fee_sek": round(fee, 2),
        "realized_pnl_sek": round(pnl, 2), "reason": reason, "automatic": reason.startswith("paper_auto"),
    })
    state.setdefault("last_trade_at", {})[symbol] = time.time()
    learning = state.setdefault("symbol_learning", {}).setdefault(symbol, {"outcomes": []})
    learning.setdefault("outcomes", []).append({"time": utc_now(), "pnl_sek": round(pnl, 4), "return_pct": round((pnl / max(1e-9, float(pos.get("cost_sek", 0)))) * 100, 4)})
    learning["outcomes"] = learning["outcomes"][-60:]
    del state["positions"][symbol]
    return True, f"simulerad försäljning registrerad; resultat {pnl:.2f} kr"


def dashboard_signals(signals: list[dict[str, Any]], errors: list[dict[str, str]]) -> dict[str, Any]:
    global last_scan
    fx, fx_live = get_fx_usd_sek()
    result = {
        "status": "ok", "version": APP_VERSION, "mode": MODE, "real_orders_enabled": False,
        "updated_at": utc_now(), "count": len(signals), "signals": signals, "errors": errors,
        "prices_sek": {s["symbol"]: round(s["price_usd"] * fx, 6) for s in signals},
        "market_source": "Coinbase public candles + technical ensemble + CryptoQuant BTC derivatives (when configured)",
        "cryptoquant": collect_cryptoquant_context(),
        "sentiment_agent": collect_sentiment() if collect_sentiment else {"status": "unavailable"},
        "macro_agent": macro_status() if macro_status else {"status": "unavailable"},
        "agent_stack": ["technical_ensemble", "quant_statistics", "headline_sentiment", "macro_blackout", "cryptoquant", "paper_trade_learning", "hard_risk_guard"],
        "fx_usd_sek": fx, "fx_live": fx_live,
    }
    last_scan = result
    return result


def run_scan() -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
    signals, errors = [], []
    symbols = get_available_symbols()
    try:
        btc_regime = daily_trend("BTC")
    except Exception as exc:
        btc_regime = {"ok": False, "reason": f"BTC-dagsdata saknas: {str(exc)[:120]}"}
        errors.append({"symbol": "BTC_REGIME", "error": str(exc)[:180]})

    # Few workers: Coinbase public endpoints rate-limit bursts.
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = {pool.submit(analyze_market, symbol, btc_regime): symbol for symbol in symbols}
        for future in as_completed(futures):
            symbol = futures[future]
            try:
                signals.append(future.result())
            except Exception as exc:
                errors.append({"symbol": symbol, "error": str(exc)[:180]})

    signals.sort(key=lambda item: (item.get("confidence", 0), item.get("momentum_1h_pct", 0)), reverse=True)
    if not signals:
        raise RuntimeError("Ingen marknadsdata tillgänglig: " + "; ".join(e["symbol"] + ": " + e["error"] for e in errors[:5]))
    return signals, errors


def _live_price_usd(symbol: str, fallback: float | None) -> float | None:
    try:
        ticker = public_get(f"https://api.exchange.coinbase.com/products/{urllib.parse.quote(symbol + PRODUCT_SUFFIX, safe='-')}/ticker")
        price = float(ticker["price"])
        if math.isfinite(price) and price > 0:
            return price
    except Exception as exc:
        log.debug("Ticker unavailable for %s: %s", symbol, exc)
    return fallback


def manage_open_positions(signals: list[dict[str, Any]], fx: float) -> None:
    """R-based exits: fixed ATR stop, break-even at +1R, ATR trail from +1.5R,
    trend-break exit and a time stop for trades that go nowhere."""
    by_symbol = {s["symbol"]: s for s in signals}
    for symbol, pos in list(state.get("positions", {}).items()):
        s = by_symbol.get(symbol)
        price_usd = _live_price_usd(symbol, s["price_usd"] if s else None)
        if not price_usd:
            continue
        current = price_usd * fx
        entry = float(pos.get("entry_price_sek", current))
        stop_pct = float(pos.get("stop_pct", MIN_STOP_PCT))
        r_unit = entry * stop_pct / 100.0
        high = max(float(pos.get("high_water_price_sek", entry)), current)
        pos["high_water_price_sek"] = high
        atr_now = float((s or {}).get("atr_pct") or pos.get("atr_pct") or stop_pct / STOP_ATR_MULT)
        stop_price = next_stop_price(entry, stop_pct, float(pos.get("stop_price_sek", entry - r_unit)),
                                     high, atr_now, strategy_params())
        pos["stop_price_sek"] = stop_price

        try:
            opened_ts = datetime.fromisoformat(str(pos.get("opened_at", "")).replace("Z", "+00:00")).timestamp()
        except Exception:
            opened_ts = time.time()
        held_hours = max(0.0, time.time() - opened_ts) / 3600.0
        current_r = (current - entry) / r_unit if r_unit > 0 else 0.0

        reason = None
        if current <= stop_price:
            reason = "paper_auto_stop_loss" if stop_price < entry else "paper_auto_trailing_stop"
        elif s and s.get("trend_broken") and held_hours >= 1:
            reason = "paper_auto_trend_exit"
        elif held_hours >= MAX_HOLD_HOURS and current_r < 0.5:
            reason = "paper_auto_time_exit"
        if reason:
            sell_paper(symbol, price_usd, fx, reason)


def run_cycle() -> dict[str, Any]:
    global last_error
    with lock:
        state["last_run"] = utc_now()
        check_day()
        try:
            signals, errors = run_scan()
            fx, _ = get_fx_usd_sek()

            # Exits first, independent of the risk halt (a halt must never block selling).
            manage_open_positions(signals, fx)

            snap = equity_snapshot()
            total_loss = float(state.get("starting_balance_sek", START_BALANCE_SEK)) - snap["equity_sek"]
            day_loss = float(state.get("day_start_equity_sek", START_BALANCE_SEK)) - snap["equity_sek"]
            if total_loss >= MAX_TOTAL_LOSS_SEK or day_loss >= MAX_DAILY_LOSS_SEK:
                if not state.get("risk_halt"):
                    log.warning("Risk stop reached: total_loss=%.2f day_loss=%.2f", total_loss, day_loss)
                state["risk_halt"] = True

            if state.get("auto_enabled") and not state.get("risk_halt"):
                candidates = [s for s in signals if s["signal"] == "KÖP" and s["symbol"] not in state.get("positions", {})]
                candidates.sort(key=lambda s: (s["confidence"], -s.get("rsi_14", 50)), reverse=True)
                for s in candidates:
                    if len(state.get("positions", {})) >= MAX_OPEN_POSITIONS:
                        break
                    last = float(state.get("last_trade_at", {}).get(s["symbol"], 0))
                    if time.time() - last < COOLDOWN_SECONDS:
                        continue
                    equity = max(0.0, float(equity_snapshot().get("equity_sek", START_BALANCE_SEK)))
                    stop_pct = float(s["stop_pct"])
                    risk_budget = equity * RISK_PER_TRADE_PCT / 100.0
                    risk_sized_amount = risk_budget / ((stop_pct + ROUND_TRIP_COST_PCT) / 100.0)
                    amount = min(MAX_TRADE_SEK, MAX_POSITION_SEK, risk_sized_amount,
                                 float(state.get("cash_sek", 0)) / (1 + FEE_RATE))
                    if amount >= 10:
                        buy_paper(s["symbol"], amount, s["price_usd"], fx, "paper_auto_entry",
                                  stop_pct=stop_pct, atr_pct=s.get("atr_pct"))

            state["last_success"] = utc_now()
            state["last_error"] = None
            state["cycle_count"] = int(state.get("cycle_count", 0)) + 1
            state["last_signal_count"] = len(signals)
            state["last_buy_candidate_count"] = sum(s["signal"] == "KÖP" for s in signals)
            state["unavailable_market_symbols"] = [e["symbol"] for e in errors]
            dashboard_signals(signals, errors)
            snap = equity_snapshot()
            state.setdefault("equity_history", []).append({
                "time": utc_now(), "equity_sek": snap["equity_sek"], "cash_sek": snap["cash_sek"],
                "total_pnl_sek": snap["total_pnl_sek"],
            })
            state["equity_history"] = state["equity_history"][-1000:]
            save_state()
            last_error = None
            return {"status": "ok", "signals": signals, "errors": errors, "count": len(signals), **snap}
        except Exception as exc:
            last_error = str(exc)[:250]
            state["last_error"] = last_error
            save_state()
            raise
def worker_loop() -> None:
    while not stop_event.is_set():
        if state.get("auto_enabled"):
            try:
                run_cycle()
            except Exception as exc:
                log.warning("Paper trading cycle failed: %s", exc)
        stop_event.wait(INTERVAL_SECONDS)


def ensure_worker() -> None:
    global worker_thread
    if worker_thread is None or not worker_thread.is_alive():
        stop_event.clear()
        worker_thread = threading.Thread(target=worker_loop, name="paper-trader-worker", daemon=True)
        worker_thread.start()


def portfolio_payload() -> dict[str, Any]:
    snap = equity_snapshot()
    holdings = {sym: {"quantity": float(p.get("quantity", 0)), "entry_price_sek": float(p.get("entry_price_sek", 0))}
                for sym, p in state.get("positions", {}).items()}
    trades = [{**t, "amount_sek": float(t.get("gross_sek", 0)),
               "automatic": bool(t.get("automatic", str(t.get("reason", "")).startswith("paper_auto")))}
              for t in state.get("trades", [])]
    return {
        **snap, "balance_sek": snap["cash_sek"], "holdings": holdings, "positions": holdings,
        "trades": trades[-500:], "trade_count": len(state.get("trades", [])),
        "risk_baseline_equity_sek": float(state.get("starting_balance_sek", START_BALANCE_SEK)),
        "starting_balance_sek": float(state.get("starting_balance_sek", START_BALANCE_SEK)),
        "mode": MODE, "real_orders_enabled": False, "auto_enabled": bool(state.get("auto_enabled")),
        "risk_halt": bool(state.get("risk_halt")), "last_run": state.get("last_run"),
        "last_success": state.get("last_success"), "last_error": state.get("last_error") or last_error,
        "cycle_count": state.get("cycle_count", 0), "last_buy_candidate_count": state.get("last_buy_candidate_count", 0),
        "worker_alive": bool(worker_thread and worker_thread.is_alive()), "fx_live": snap["fx_live"],
    }


def performance_payload() -> dict[str, Any]:
    """Summarize completed PAPER trades and equity history; no strategy side effects."""
    trades = list(state.get("trades", []))
    sells = [t for t in trades if str(t.get("side", "")).upper() == "SELL"]
    pnls = []
    for trade in sells:
        try:
            value = float(trade.get("realized_pnl_sek", 0) or 0)
            if math.isfinite(value):
                pnls.append(value)
        except (TypeError, ValueError):
            continue
    wins = [x for x in pnls if x > 0]
    losses = [x for x in pnls if x < 0]
    gross_wins = sum(wins)
    gross_losses = abs(sum(losses))
    history = state.get("equity_history", [])
    peak = None
    max_drawdown_pct = 0.0
    for point in history:
        try:
            equity = float(point.get("equity_sek", 0))
            if not math.isfinite(equity):
                continue
            peak = equity if peak is None else max(peak, equity)
            if peak and peak > 0:
                max_drawdown_pct = max(max_drawdown_pct, (peak - equity) / peak * 100.0)
        except (TypeError, ValueError, AttributeError):
            continue
    snap = equity_snapshot()
    return {
        "mode": MODE,
        "real_orders_enabled": False,
        "closed_trades": len(pnls),
        "winning_trades": len(wins),
        "losing_trades": len(losses),
        "win_rate_pct": round(len(wins) / len(pnls) * 100.0, 2) if pnls else None,
        "realized_pnl_sek": round(sum(pnls), 2),
        "average_closed_trade_pnl_sek": round(sum(pnls) / len(pnls), 2) if pnls else None,
        "gross_profit_sek": round(gross_wins, 2),
        "gross_loss_sek": round(gross_losses, 2),
        "profit_factor": round(gross_wins / gross_losses, 3) if gross_losses else (None if not gross_wins else "infinite"),
        "max_observed_drawdown_pct": round(max_drawdown_pct, 2),
        "fees_paid_sek": snap["fees_paid_sek"],
        "total_pnl_sek": snap["total_pnl_sek"],
        "equity_sek": snap["equity_sek"],
        "trade_count": len(trades),
        "history_points": len(history),
        "updated_at": utc_now(),
    }


@app.get("/api/performance")
def api_performance():
    with lock:
        return performance_payload()



# ---------------------------------------------------------------------------
# Backtest: replays the exact live rules (decide + next_stop_price) on
# historical Coinbase candles. Read-only; never touches the paper portfolio.
# ---------------------------------------------------------------------------
BACKTEST_SYMBOLS = list(BASE_SYMBOLS)
BACKTEST_VARIANTS: list[tuple[str, dict[str, Any]]] = [
    ("Nuvarande inställningar", {}),
    ("Utan BTC-filter", {"use_btc_filter": False}),
    ("Utan dagsfilter alls", {"use_btc_filter": False, "use_coin_daily_filter": False}),
    ("Låga avgifter (0,1 %/sida)", {"fee_rate": 0.001, "slippage_pct": 0.1}),
]
_backtest: dict[str, Any] = {"status": "idle", "progress": "", "started_at": None,
                             "finished_at": None, "error": None, "result": None}
_backtest_lock = threading.Lock()


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def fetch_history(symbol: str, granularity: int, start_ts: int, end_ts: int) -> list[list[float]]:
    """Closed candles between start and end, oldest first (300 per request)."""
    rows: dict[int, list[float]] = {}
    step = granularity * 300
    t = start_ts
    product = urllib.parse.quote(symbol + PRODUCT_SUFFIX, safe="-")
    while t < end_ts:
        e = min(end_ts, t + step)
        url = (f"https://api.exchange.coinbase.com/products/{product}/candles"
               f"?granularity={granularity}&start={_iso(t)}&end={_iso(e)}")
        raw: Any = None
        for attempt in range(4):
            try:
                raw = public_get(url)
                break
            except Exception:
                if attempt == 3:
                    raise
                time.sleep(1.5 * (attempt + 1))
        for r in raw if isinstance(raw, list) else []:
            try:
                row = [float(x) for x in r[:6]]
            except (TypeError, ValueError):
                continue
            rows[int(row[0])] = row
        t = e
        time.sleep(0.2)
    now = time.time()
    return [rows[k] for k in sorted(rows) if k + granularity <= now]


def _atr_series(highs: list[float], lows: list[float], closes: list[float], period: int = 14) -> list[float]:
    out = [0.0] * len(closes)
    trs = [highs[0] - lows[0]] + [
        max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))
        for i in range(1, len(closes))
    ]
    value = 0.0
    for i, tr in enumerate(trs):
        value = sum(trs[: i + 1]) / (i + 1) if i < period else (value * (period - 1) + tr) / period
        out[i] = value
    return out


def _prepare_symbol(hourly: list[list[float]], daily: list[list[float]]) -> dict[str, Any]:
    closes = [r[4] for r in hourly]
    highs = [r[2] for r in hourly]
    lows = [r[1] for r in hourly]
    dcl = [r[4] for r in daily]
    de50 = ema(dcl, 50)
    day_ok = [(int(daily[j][0]) + DAILY_CANDLE_SECONDS,
               j >= 59 and dcl[j] > de50[j] and de50[j] > de50[j - 5]) for j in range(len(daily))]
    return {
        "rows": hourly, "closes": closes, "highs": highs, "lows": lows,
        "e20": ema(closes, 20), "e50": ema(closes, 50), "rsi": rsi_series(closes),
        "atr": _atr_series(highs, lows, closes),
        "tindex": {int(r[0]): i for i, r in enumerate(hourly)},
        "day_ok": day_ok, "day_avail": [a for a, _ in day_ok],
    }


def _daily_ok_at(d: dict[str, Any], t: int) -> bool:
    import bisect
    j = bisect.bisect_right(d["day_avail"], t) - 1
    return bool(d["day_ok"][j][1]) if j >= 0 else False


def _features(d: dict[str, Any], i: int, coin_ok: bool, btc_ok: bool) -> dict[str, Any] | None:
    if i < 60:
        return None
    recent = [x for x in d["rsi"][i - 8:i] if x is not None]
    return {
        "price": d["closes"][i], "prev_high": d["highs"][i - 1],
        "e20": d["e20"][i], "e50": d["e50"][i], "e50_prev5": d["e50"][i - 5],
        "rsi": d["rsi"][i], "recent_rsi_min": min(recent) if recent else 50.0,
        "atr": d["atr"][i], "coin_daily_ok": coin_ok, "btc_daily_ok": btc_ok,
    }


def simulate(prepared: dict[str, dict[str, Any]], start_ts: int, end_ts: int,
             p: dict[str, Any], start_equity: float = START_BALANCE_SEK) -> dict[str, Any]:
    cash = start_equity
    positions: dict[str, dict[str, Any]] = {}
    trades: list[dict[str, Any]] = []
    last_trade: dict[str, int] = {}
    fees = 0.0
    curve: list[tuple[int, float]] = []
    exposure_hours = 0
    day_key, day_start_eq, halt = None, start_equity, False
    slip = p["slippage_pct"] / 200.0
    last_close: dict[str, float] = {}

    def sell(sym: str, px_raw: float, t: int, reason: str) -> None:
        nonlocal cash, fees
        pos = positions.pop(sym)
        px = px_raw * (1 - slip)
        gross = pos["qty"] * px
        fee = gross * p["fee_rate"]
        fees += fee
        cash += gross - fee
        pnl = gross - fee - pos["cost"]
        last_trade[sym] = t
        trades.append({"symbol": sym, "opened": _iso(pos["opened"]), "closed": _iso(t),
                       "entry": round(pos["entry"], 8), "exit": round(px, 8),
                       "pnl": round(pnl, 2), "return_pct": round(pnl / pos["cost"] * 100, 2),
                       "hours": int((t - pos["opened"]) / 3600), "reason": reason})

    for t in range(start_ts, end_ts + 1, 3600):
        bar_start = t - 3600
        cur = {s: d["tindex"].get(bar_start) for s, d in prepared.items()}
        btc_ok = _daily_ok_at(prepared["BTC"], t) if "BTC" in prepared else False

        # 1) exits (stop checked against the bar's low first = conservative)
        for sym, pos in list(positions.items()):
            d, i = prepared[sym], cur.get(sym)
            if i is None:
                continue
            o, h, l, c = d["rows"][i][3], d["rows"][i][2], d["rows"][i][1], d["rows"][i][4]
            if l <= pos["stop"]:
                sell(sym, min(o, pos["stop"]), t, "stop_loss" if pos["stop"] < pos["entry"] else "trailing_stop")
                continue
            pos["high"] = max(pos["high"], h)
            pos["stop"] = next_stop_price(pos["entry"], pos["stop_pct"], pos["stop"], pos["high"],
                                          d["atr"][i] / c * 100, p)
            held = (t - pos["opened"]) / 3600
            r_unit = pos["entry"] * pos["stop_pct"] / 100
            trend_broken = c < d["e50"][i] and d["e20"][i] < d["e50"][i]
            if c <= pos["stop"]:
                sell(sym, c, t, "stop_loss" if pos["stop"] < pos["entry"] else "trailing_stop")
            elif trend_broken and held >= 1:
                sell(sym, c, t, "trend_exit")
            elif held >= p["max_hold_hours"] and (c - pos["entry"]) / r_unit < 0.5:
                sell(sym, c, t, "time_exit")

        for s, i in cur.items():
            if i is not None:
                last_close[s] = prepared[s]["closes"][i]
        equity = cash + sum(pos["qty"] * last_close.get(s, pos["entry"]) for s, pos in positions.items())

        # 2) risk halts, same limits as the live bot
        dk = t // 86400
        if dk != day_key:
            day_key, day_start_eq = dk, equity
            halt = (start_equity - equity) >= MAX_TOTAL_LOSS_SEK
        if (start_equity - equity) >= MAX_TOTAL_LOSS_SEK or (day_start_eq - equity) >= MAX_DAILY_LOSS_SEK:
            halt = True

        # 3) entries at the close of the signal bar
        if not halt and len(positions) < p["max_open_positions"]:
            cands = []
            for s, i in cur.items():
                if i is None or s in positions or t - last_trade.get(s, 0) < p["cooldown_seconds"]:
                    continue
                d = prepared[s]
                coin_ok = _daily_ok_at(d, t)
                f = _features(d, i, coin_ok, btc_ok if s != "BTC" else coin_ok)
                if f is None:
                    continue
                dec = decide(f, p)
                if dec["buy_ready"]:
                    cands.append((f["rsi"] or 50, s, f, dec))
            for _, s, f, dec in sorted(cands):
                if len(positions) >= p["max_open_positions"]:
                    break
                risk = equity * p["risk_per_trade_pct"] / 100
                amount = min(p["max_trade"], risk / ((dec["stop_pct"] + p["round_trip_cost_pct"]) / 100),
                             cash / (1 + p["fee_rate"]))
                if amount < 10:
                    continue
                px = f["price"] * (1 + slip)
                fee = amount * p["fee_rate"]
                fees += fee
                cash -= amount + fee
                positions[s] = {"qty": amount / px, "cost": amount + fee, "entry": px, "high": px,
                                "stop_pct": dec["stop_pct"], "stop": px * (1 - dec["stop_pct"] / 100),
                                "opened": t}
                last_trade[s] = t

        if positions:
            exposure_hours += 1
        equity = cash + sum(pos["qty"] * last_close.get(s, pos["entry"]) for s, pos in positions.items())
        curve.append((t, equity))

    for sym in list(positions):  # close what is left at the last price for a fair total
        sell(sym, last_close.get(sym, positions[sym]["entry"]), end_ts, "end_of_test")

    final = cash
    pnls = [x["pnl"] for x in trades]
    wins = [x for x in pnls if x > 0]
    losses = [x for x in pnls if x <= 0]
    peak, max_dd = start_equity, 0.0
    for _, eq in curve:
        peak = max(peak, eq)
        max_dd = max(max_dd, (peak - eq) / peak * 100 if peak else 0.0)
    months: dict[str, float] = {}
    prev_eq = start_equity
    for ts, eq in curve:
        months[datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m")] = eq
    monthly = []
    for m, eq in months.items():
        monthly.append({"month": m, "result": round(eq - prev_eq, 2), "equity": round(eq, 2)})
        prev_eq = eq
    reasons: dict[str, int] = {}
    per_symbol: dict[str, dict[str, float]] = {}
    for x in trades:
        reasons[x["reason"]] = reasons.get(x["reason"], 0) + 1
        ps = per_symbol.setdefault(x["symbol"], {"trades": 0, "pnl": 0.0})
        ps["trades"] += 1
        ps["pnl"] = round(ps["pnl"] + x["pnl"], 2)
    return {
        "closed_trades": len(trades),
        "win_rate_pct": round(len(wins) / len(trades) * 100, 1) if trades else None,
        "avg_win": round(sum(wins) / len(wins), 2) if wins else None,
        "avg_loss": round(sum(losses) / len(losses), 2) if losses else None,
        "profit_factor": round(sum(wins) / abs(sum(losses)), 2) if losses and sum(losses) else None,
        "result": round(final - start_equity, 2),
        "return_pct": round((final / start_equity - 1) * 100, 2),
        "end_equity": round(final, 2), "max_drawdown_pct": round(max_dd, 2),
        "fees": round(fees, 2), "time_in_market_pct": round(exposure_hours / max(1, len(curve)) * 100, 1),
        "exit_reasons": reasons, "per_symbol": per_symbol, "monthly": monthly,
        "trades": trades[-40:],
    }


def run_backtest(days: int, custom: dict[str, Any] | None = None) -> dict[str, Any]:
    end_ts = int(time.time()) // 3600 * 3600
    start_ts = end_ts - days * 86400
    prepared: dict[str, dict[str, Any]] = {}
    missing = []
    for n, sym in enumerate(BACKTEST_SYMBOLS, 1):
        _backtest["progress"] = f"Hämtar kurshistorik {n}/{len(BACKTEST_SYMBOLS)}: {sym}"
        try:
            hourly = fetch_history(sym, CANDLE_SECONDS, start_ts - 400 * 3600, end_ts)
            daily = fetch_history(sym, DAILY_CANDLE_SECONDS, start_ts - 150 * 86400, end_ts)
            if len(hourly) < 200 or len(daily) < 60:
                missing.append(sym)
                continue
            prepared[sym] = _prepare_symbol(hourly, daily)
        except Exception as exc:
            missing.append(f"{sym} ({str(exc)[:60]})")

    variants = list(BACKTEST_VARIANTS)
    if custom:
        variants.append(("Egen variant", custom))
    results = []
    for n, (name, overrides) in enumerate(variants, 1):
        _backtest["progress"] = f"Simulerar variant {n}/{len(variants)}: {name}"
        p = strategy_params(overrides)
        results.append({"name": name, "overrides": overrides, **simulate(prepared, start_ts, end_ts, p)})

    def hold(sym: str) -> float | None:
        d = prepared.get(sym)
        if not d:
            return None
        i0 = next((i for i, r in enumerate(d["rows"]) if r[0] >= start_ts - 3600), None)
        return None if i0 is None else round((d["closes"][-1] / d["closes"][i0] - 1) * 100, 2)

    holds = {s: hold(s) for s in prepared}
    valid = [v for v in holds.values() if v is not None]
    return {
        "days": days, "from": _iso(start_ts), "to": _iso(end_ts),
        "symbols": list(prepared), "missing_symbols": missing,
        "start_equity": START_BALANCE_SEK,
        "limits": {"max_open_positions": MAX_OPEN_POSITIONS, "max_trade_sek": MAX_TRADE_SEK,
                   "cooldown_seconds": COOLDOWN_SECONDS, "fee_rate_each_side": FEE_RATE},
        "buy_and_hold_pct": {"BTC": holds.get("BTC"),
                             "basket_equal_weight": round(sum(valid) / len(valid), 2) if valid else None,
                             "per_symbol": holds},
        "variants": results,
        "note": ("Simulering på historiska 1h-ljus med samma regler som boten, inkl. avgifter och "
                 "spread. Stopp kontrolleras mot ljusets lägsta pris. Historiska resultat är ingen garanti."),
    }


def _backtest_worker(days: int, custom: dict[str, Any] | None) -> None:
    try:
        result = run_backtest(days, custom)
        _backtest.update({"status": "done", "result": result, "error": None, "finished_at": utc_now(),
                          "progress": "Klart"})
    except Exception as exc:
        log.exception("Backtest failed")
        _backtest.update({"status": "error", "error": str(exc)[:300], "finished_at": utc_now()})


def start_backtest(days: int, custom: dict[str, Any] | None = None) -> bool:
    with _backtest_lock:
        if _backtest["status"] == "running":
            return False
        _backtest.update({"status": "running", "progress": "Startar...", "started_at": utc_now(),
                          "finished_at": None, "error": None, "days": days})
        threading.Thread(target=_backtest_worker, args=(days, custom), daemon=True,
                         name="backtest").start()
        return True


_CUSTOM_KEYS = ("pullback_rsi", "max_entry_rsi", "max_extension_atr", "stop_atr_mult", "min_stop_pct",
                "max_stop_pct", "breakeven_at_r", "trail_start_r", "trail_atr_mult", "max_hold_hours",
                "fee_rate", "slippage_pct")


@app.get("/backtest/start")
def backtest_start(request: Request, days: int = 180):
    days = max(30, min(365, int(days)))
    custom = {}
    for key in _CUSTOM_KEYS:
        if key in request.query_params:
            try:
                custom[key] = float(request.query_params[key])
            except ValueError:
                pass
    start_backtest(days, custom or None)
    return Response(status_code=303, headers={"Location": "/backtest"})


@app.get("/api/backtest")
def api_backtest():
    return {k: v for k, v in _backtest.items()}


def _fmt(value: Any, suffix: str = "") -> str:
    if value is None:
        return "–"
    if isinstance(value, float):
        return f"{value:,.2f}".replace(",", " ").replace(".", ",") + suffix
    return f"{value}{suffix}"


@app.get("/backtest")
def backtest_page():
    import html as _html
    b = _backtest
    css = ("body{font-family:system-ui,sans-serif;background:#0b0d10;color:#e8e8e8;margin:0;padding:16px;"
           "font-size:15px}h1{font-size:20px}h2{font-size:17px;margin-top:24px}a.btn{display:inline-block;"
           "background:#2563eb;color:#fff;padding:10px 14px;border-radius:8px;text-decoration:none;margin:4px 6px 4px 0}"
           "table{border-collapse:collapse;width:100%;margin:8px 0}td,th{border-bottom:1px solid #2a2f36;"
           "padding:6px 4px;text-align:left;vertical-align:top}.pos{color:#4ade80}.neg{color:#f87171}"
           ".box{background:#151a20;border-radius:10px;padding:12px;margin:10px 0}.muted{color:#9aa4ae;font-size:13px}"
           ".wrap{overflow-x:auto}")
    refresh = '<meta http-equiv="refresh" content="8">' if b["status"] == "running" else ""
    out = [f"<!doctype html><html lang='sv'><head><meta charset='utf-8'>"
           f"<meta name='viewport' content='width=device-width,initial-scale=1'>{refresh}"
           f"<title>Backtest</title><style>{css}</style></head><body><h1>Backtest av strategin</h1>",
           "<div><a class='btn' href='/backtest/start?days=90'>Testa 90 dagar</a>"
           "<a class='btn' href='/backtest/start?days=180'>Testa 180 dagar</a>"
           "<a class='btn' href='/backtest/start?days=365'>Testa 365 dagar</a></div>"]
    if b["status"] == "running":
        out.append(f"<div class='box'>⏳ Pågår: {_html.escape(str(b['progress']))}<br>"
                   "<span class='muted'>Sidan uppdateras automatiskt. Det tar några minuter.</span></div>")
    elif b["status"] == "error":
        out.append(f"<div class='box neg'>Fel: {_html.escape(str(b['error']))}</div>")
    elif b["status"] == "idle":
        out.append("<div class='box'>Inget test kört än. Tryck på en knapp ovan.</div>")
    r = b.get("result")
    if r:
        cls = lambda v: "pos" if (v or 0) > 0 else ("neg" if (v or 0) < 0 else "")
        bh = r["buy_and_hold_pct"]
        out.append(f"<div class='box'><b>Period:</b> {r['from'][:10]} – {r['to'][:10]} ({r['days']} dagar)<br>"
                   f"<b>Mynt:</b> {', '.join(r['symbols'])}<br><b>Startkapital:</b> {_fmt(r['start_equity'], ' kr')}<br>"
                   f"<b>Köp och behåll BTC:</b> <span class='{cls(bh['BTC'])}'>{_fmt(bh['BTC'], ' %')}</span> · "
                   f"<b>alla mynt lika:</b> <span class='{cls(bh['basket_equal_weight'])}'>{_fmt(bh['basket_equal_weight'], ' %')}</span>"
                   + (f"<br><span class='muted'>Saknas: {_html.escape(', '.join(r['missing_symbols']))}</span>" if r["missing_symbols"] else "")
                   + "</div>")
        out.append("<h2>Jämförelse</h2><div class='wrap'><table><tr><th>Variant</th><th>Resultat</th><th>Affärer</th>"
                   "<th>Vinst&shy;andel</th><th>Snitt vinst / förlust</th><th>Profit factor</th><th>Max nedgång</th>"
                   "<th>Avgifter</th><th>Tid i marknad</th></tr>")
        for v in r["variants"]:
            out.append(f"<tr><td>{_html.escape(v['name'])}</td><td class='{cls(v['result'])}'>{_fmt(v['result'], ' kr')}<br>"
                       f"<span class='muted'>{_fmt(v['return_pct'], ' %')}</span></td><td>{v['closed_trades']}</td>"
                       f"<td>{_fmt(v['win_rate_pct'], ' %')}</td><td>{_fmt(v['avg_win'])} / {_fmt(v['avg_loss'])}</td>"
                       f"<td>{_fmt(v['profit_factor'])}</td><td>{_fmt(v['max_drawdown_pct'], ' %')}</td>"
                       f"<td>{_fmt(v['fees'], ' kr')}</td><td>{_fmt(v['time_in_market_pct'], ' %')}</td></tr>")
        out.append("</table></div>")
        base = r["variants"][0]
        out.append("<h2>Per månad (nuvarande inställningar)</h2><table><tr><th>Månad</th><th>Resultat</th><th>Kapital</th></tr>")
        for m in base["monthly"]:
            out.append(f"<tr><td>{m['month']}</td><td class='{cls(m['result'])}'>{_fmt(m['result'], ' kr')}</td>"
                       f"<td>{_fmt(m['equity'], ' kr')}</td></tr>")
        out.append("</table><h2>Per mynt</h2><table><tr><th>Mynt</th><th>Affärer</th><th>Resultat</th><th>Köp & behåll</th></tr>")
        for s in r["symbols"]:
            ps = base["per_symbol"].get(s, {"trades": 0, "pnl": 0.0})
            out.append(f"<tr><td>{s}</td><td>{ps['trades']}</td><td class='{cls(ps['pnl'])}'>{_fmt(float(ps['pnl']), ' kr')}</td>"
                       f"<td class='{cls(bh['per_symbol'].get(s))}'>{_fmt(bh['per_symbol'].get(s), ' %')}</td></tr>")
        out.append("</table><h2>Senaste affärerna</h2><div class='wrap'><table><tr><th>Mynt</th><th>Köpt</th><th>Såld</th>"
                   "<th>Timmar</th><th>Resultat</th><th>Orsak</th></tr>")
        for x in reversed(base["trades"]):
            out.append(f"<tr><td>{x['symbol']}</td><td>{x['opened'][:16].replace('T', ' ')}</td>"
                       f"<td>{x['closed'][:16].replace('T', ' ')}</td><td>{x['hours']}</td>"
                       f"<td class='{cls(x['pnl'])}'>{_fmt(x['pnl'], ' kr')} ({_fmt(x['return_pct'], ' %')})</td>"
                       f"<td>{x['reason']}</td></tr>")
        out.append(f"</table></div><p class='muted'>{_html.escape(r['note'])}</p>")
    out.append("</body></html>")
    return HTMLResponse("".join(out))


@app.on_event("startup")
def startup() -> None:
    try:
        get_available_symbols(force=True)
    except Exception as exc:
        log.warning("Initial market discovery skipped: %s", exc)
    # Start simulated trading automatically after deployment. The hard guard
    # ensures this application can never submit real exchange orders.
    if not REAL_ORDERS_ENABLED and MODE == "PAPER ONLY" and not state.get("risk_halt"):
        state["auto_enabled"] = True
        save_state()
        ensure_worker()


@app.get("/")
def root():
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "index.html")
    if os.path.isfile(path):
        return FileResponse(path, media_type="text/html; charset=utf-8")
    return HTMLResponse("<h1>AI Crypto Trader</h1><p>index.html saknas.</p>", status_code=503)


@app.head("/")
def root_head():
    return {"status": "online", "version": APP_VERSION, "mode": MODE}


@app.get("/health")
@app.get("/api/health")
def health():
    return {"status": "ok", "version": APP_VERSION, "mode": MODE, "real_orders_enabled": False}


@app.get("/api/status")
def api_status():
    with lock:
        snap = equity_snapshot()
        return {
            "status": "online", "version": APP_VERSION,
            "strategy_model": "learning_ensemble_multitimeframe_balanced_exit_paper",
            "decision_engine": "technical_ensemble_plus_btc_eth_regime_plus_cryptoquant_plus_closed_trade_learning",
            "claude_enabled": False,
            "learning_symbols": len(state.get("symbol_learning", {})),
            "learning_closed_trades": sum(len(v.get("outcomes", [])) for v in state.get("symbol_learning", {}).values()),
            "mode": MODE, "real_orders_enabled": False, "auto_enabled": bool(state.get("auto_enabled")),
            "worker_alive": bool(worker_thread and worker_thread.is_alive()), "state_file": STATE_FILE,
            "last_run": state.get("last_run"), "last_success": state.get("last_success"),
            "last_error": state.get("last_error") or last_error, "cycle_count": state.get("cycle_count", 0),
            "last_signal_count": state.get("last_signal_count", 0),
            "last_buy_candidate_count": state.get("last_buy_candidate_count", 0),
            "unavailable_market_symbols": state.get("unavailable_market_symbols", []),
            "settings": {
                "strategy": "1h trend pullback, daily BTC+coin regime, ATR stop, R-based trail",
                "interval_seconds": INTERVAL_SECONDS, "max_trade_sek": MAX_TRADE_SEK,
                "max_position_sek": MAX_POSITION_SEK, "max_daily_loss_sek": MAX_DAILY_LOSS_SEK,
                "max_total_loss_sek": MAX_TOTAL_LOSS_SEK, "fee_rate_each_side": FEE_RATE,
                "estimated_spread_slippage_pct": ESTIMATED_SPREAD_SLIPPAGE_PCT,
                "round_trip_cost_pct": round(ROUND_TRIP_COST_PCT, 3),
                "risk_per_trade_pct": RISK_PER_TRADE_PCT, "max_open_positions": MAX_OPEN_POSITIONS,
                "cooldown_seconds": COOLDOWN_SECONDS, "pullback_rsi": PULLBACK_RSI,
                "max_entry_rsi": MAX_ENTRY_RSI, "stop_atr_mult": STOP_ATR_MULT,
                "min_stop_pct": MIN_STOP_PCT, "max_stop_pct": MAX_STOP_PCT,
                "breakeven_at_r": BREAKEVEN_AT_R, "trail_start_r": TRAIL_START_R,
                "trail_atr_mult": TRAIL_ATR_MULT, "max_hold_hours": MAX_HOLD_HOURS,
                "max_scan_markets": MAX_SCAN_MARKETS, "min_24h_quote_volume_usd": MIN_24H_QUOTE_VOLUME_USD,
                "persistent_storage": "postgres" if DATABASE_URL else "ephemeral_file",
            }, **snap,
        }


@app.get("/api/auto/status")
def auto_status():
    result = api_status()
    result.update({
        "enabled": bool(state.get("auto_enabled")), "interval_seconds": INTERVAL_SECONDS,
        "daily_trade_limit": "risk-limited", "max_daily_trades": None, "purchase_amount_cap": True,
        "risk_halt": bool(state.get("risk_halt")), "stop_loss_pct": STOP_LOSS_PCT,
        "trailing_stop_pct": TRAILING_STOP_PCT, "min_confidence": MIN_CONFIDENCE,
        "worker": {"last_attempt": state.get("last_run"), "last_success": state.get("last_success"),
                   "worker_alive": bool(worker_thread and worker_thread.is_alive()),
                   "cycle_status": "error" if (state.get("last_error") or last_error) else "ok"},
    })
    return result


@app.get("/api/paper/status")
@app.get("/api/portfolio")
def paper_status():
    with lock:
        return portfolio_payload()


@app.get("/api/markets")
def api_markets(refresh: bool = False):
    symbols = get_available_symbols(force=refresh)
    return {
        "mode": MODE,
        "real_orders_enabled": False,
        "count": len(symbols),
        "max_scan_markets": MAX_SCAN_MARKETS,
        "min_24h_quote_volume_usd": MIN_24H_QUOTE_VOLUME_USD,
        "discovery_cache_seconds": MARKET_DISCOVERY_CACHE_SECONDS,
        "symbols": symbols,
        "ranked_markets": _market_cache.get("details", []),
        "updated_at": datetime.fromtimestamp(float(_market_cache.get("at", 0)), timezone.utc).isoformat()
            if _market_cache.get("at") else None,
    }


@app.get("/api/market")
def api_market():
    try:
        signals, errors = run_scan()
        return dashboard_signals(signals, errors)
    except Exception as exc:
        raise HTTPException(status_code=503, detail={"message": str(exc)})


@app.get("/api/scan")
def api_scan():
    try:
        signals, errors = run_scan()
        return {**dashboard_signals(signals, errors), "signal_count": len(signals),
                "buy_candidate_count": sum(s["signal"] == "KÖP" for s in signals)}
    except Exception as exc:
        raise HTTPException(status_code=503, detail={"message": str(exc)})


@app.get("/api/trades")
def api_trades(limit: int = 100):
    limit = max(1, min(limit, 500))
    trades = list(reversed(state.get("trades", [])[-limit:]))
    return {"mode": MODE, "real_orders_enabled": False, "count": len(trades), "trades": trades}


@app.get("/api/history")
def api_history(limit: int = 500):
    limit = max(1, min(limit, 1000))
    history = state.get("equity_history", [])[-limit:]
    return {"mode": MODE, "real_orders_enabled": False, "count": len(history), "history": history}


@app.get("/api/trader-intelligence/status")
def intelligence_status():
    return {
        "enabled": analyze_advanced is not None,
        "available": analyze_advanced is not None,
        "message": "Teknisk indikator-ensemble och BTC/ETH-filter; ingen tränad AI-modell påstås.",
        "model": "adaptive_multitimeframe_cost_aware_paper",
        "advanced_engine_available": analyze_advanced is not None,
        "market_context_available": collect_market_signals is not None,
        "cryptoquant_available": bool(CRYPTOQUANT_API_KEY),
        "cryptoquant_status_endpoint": "/api/cryptoquant/status",
        "claude_enabled": False,
        "decision_engine": "technical_ensemble_plus_btc_eth_regime_plus_cryptoquant_plus_closed_trade_learning",
        "mode": MODE, "real_orders_enabled": False,
    }


@app.get("/api/trader-intelligence/providers")
def intelligence_providers():
    if collect_provider_status is None:
        return {"mode": MODE, "real_orders_enabled": False, "influences_trades": False,
                "ready_count": 0, "configured_count": 0, "providers": [],
                "note": "Provider-diagnostik är inte tillgänglig."}
    result = collect_provider_status()
    result["influences_trades"] = False
    result["mode"] = MODE
    result["real_orders_enabled"] = False
    return result


@app.get("/api/cryptoquant/status")
def cryptoquant_status(refresh: bool = False):
    result = collect_cryptoquant_context(force=refresh)
    return {**result, "mode": MODE, "real_orders_enabled": False,
            "cache_seconds": CRYPTOQUANT_CACHE_SECONDS,
            "api_key_configured": bool(CRYPTOQUANT_API_KEY)}


@app.get("/api/news/status")
def news_status():
    return {"enabled": False, "available": False, "message": "Nyhetssentiment är inte anslutet.", "mode": MODE}


@app.post("/api/paper/start")
@app.post("/api/auto/start")
def paper_start():
    with lock:
        state["auto_enabled"] = True
        state["risk_halt"] = False
        save_state()
    ensure_worker()
    return {"ok": True, "running": True, "mode": MODE, "real_orders_enabled": False}


@app.post("/api/auto/stop")
def auto_stop():
    with lock:
        state["auto_enabled"] = False
        save_state()
    return {"ok": True, "running": False, "mode": MODE, "real_orders_enabled": False}


@app.post("/api/auto/run-once")
def auto_run_once():
    try:
        return run_cycle()
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc)[:250])


@app.post("/api/paper/order")
async def paper_order(request: Request):
    check_admin(request)
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Ogiltig JSON.")
    symbol = str(body.get("symbol", "")).upper().strip()
    side = str(body.get("side", "")).lower().strip()
    try:
        amount = float(body.get("amount_sek", 0))
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Beloppet måste vara ett tal.")
    allowed_symbols = set(get_available_symbols())
    allowed_symbols.update(state.get("positions", {}).keys())
    if symbol not in allowed_symbols:
        raise HTTPException(status_code=400, detail="Valutan stöds inte eller är inte en aktiv Coinbase USD-marknad.")
    if side not in ("buy", "sell"):
        raise HTTPException(status_code=400, detail="Sidan måste vara buy eller sell.")
    if not math.isfinite(amount) or amount < 1 or amount > MAX_TRADE_SEK:
        raise HTTPException(status_code=400, detail=f"Belopp måste vara mellan 1 och {MAX_TRADE_SEK:.0f} SEK.")
    try:
        ticker = public_get(f"https://api.exchange.coinbase.com/products/{urllib.parse.quote(symbol + PRODUCT_SUFFIX, safe='-')}/ticker")
        price_usd = float(ticker["price"])
        fx, _ = get_fx_usd_sek()
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Marknadsdata saknas: {str(exc)[:150]}")
    with lock:
        if side == "buy":
            if symbol in state.get("positions", {}):
                raise HTTPException(status_code=409, detail="Det finns redan en position i denna valuta.")
            ok, message = buy_paper(symbol, amount, price_usd, fx, "paper_manual_entry")
        else:
            if symbol not in state.get("positions", {}):
                raise HTTPException(status_code=400, detail="Det finns ingen position att sälja.")
            ok, message = sell_paper(symbol, price_usd, fx, "paper_manual_exit")
        if not ok:
            raise HTTPException(status_code=400, detail=message)
        save_state()
        return {"ok": True, "message": message, "mode": MODE, "real_orders_enabled": False, **portfolio_payload()}


@app.get("/api/trades.csv")
@app.get("/api/export.csv")
def export_csv(request: Request):
    check_admin(request)
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["time", "symbol", "side", "price_sek", "quantity", "gross_sek", "fee_sek", "realized_pnl_sek", "reason"])
    for trade in state.get("trades", []):
        writer.writerow([trade.get("time"), trade.get("symbol"), trade.get("side"), trade.get("price_sek"),
                         trade.get("quantity"), trade.get("gross_sek"), trade.get("fee_sek"),
                         trade.get("realized_pnl_sek"), trade.get("reason")])
    return Response(content=buf.getvalue(), media_type="text/csv; charset=utf-8",
                    headers={"Content-Disposition": 'attachment; filename="ai-trader-trades.csv"'})
