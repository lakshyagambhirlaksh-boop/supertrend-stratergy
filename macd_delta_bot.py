"""Delta India MACD crossover bot for supported perpetual futures contracts."""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import signal
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import pandas as pd
import requests
from dotenv import load_dotenv


load_dotenv()

API_BASE = os.getenv("DELTA_API_BASE", "https://api.india.delta.exchange").rstrip("/")
API_KEY = os.getenv("DELTA_API_KEY", "").strip()
API_SECRET = os.getenv("DELTA_API_SECRET", "").strip()
LIVE_TRADING = os.getenv("ENABLE_LIVE_TRADING", "false").strip().lower() == "true"
SUPPORTED_TIMEFRAMES = {"5m": 300, "10m": 600, "15m": 900, "30m": 1800, "1h": 3600}
TIMEFRAME = os.getenv("TIMEFRAME", "5m").strip().lower()
RSI_LENGTH = 14
RSI_LONG_TARGET = 75.0
RSI_SHORT_TARGET = 25.0
RISK_REWARD_TARGET = 3.0
MACD_FAST_LENGTH = 12
MACD_SLOW_LENGTH = 26
MACD_SIGNAL_LENGTH = 9
BOLLINGER_LENGTH = 20
CANDLE_STOP_LOOKBACK = 2
STOP_BUFFER_PERCENT = 0.15
CANDLE_TARGET_LOOKBACK = 35
STOP_STATE_PATH = Path(__file__).with_name(".strategy_trailing_stops.json")
EXIT_COOLDOWN_SECONDS = 5 * 60
EXIT_COOLDOWN_FILE = Path(__file__).with_name(".strategy_exit_cooldowns.json")
CANDLE_LIMIT = 500
# Check pending maker orders every 2 seconds and reprice five times. Orders
# remain post-only if they are still unfilled; the protective stop is separate.
POLL_SECONDS = 2
MAKER_REPRICE_SECONDS = (2, 4, 6, 8, 10)
PRODUCT_TICK_SIZES: dict[str, Decimal] = {}
STOP_REQUESTED = False
EXIT_COOLDOWN_LOCK = threading.Lock()
EXIT_COOLDOWNS: dict[str, dict[str, float | int]] = {}
try:
    loaded_cooldowns = json.loads(EXIT_COOLDOWN_FILE.read_text(encoding="utf-8"))
    if isinstance(loaded_cooldowns, dict):
        EXIT_COOLDOWNS = loaded_cooldowns
except (OSError, json.JSONDecodeError):
    pass
ORDER_REPRICE_ATTEMPTS: dict[str, int] = {}
ORDER_KEYS_BY_SYMBOL: dict[str, set[str]] = {}
STOP_STATE_LOCK = threading.Lock()
try:
    loaded_stop_state = json.loads(STOP_STATE_PATH.read_text(encoding="utf-8"))
    STOP_STATE: dict[str, dict[str, float | int | str]] = loaded_stop_state if isinstance(loaded_stop_state, dict) else {}
except (OSError, json.JSONDecodeError):
    STOP_STATE = {}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("delta-ema")
SESSION = requests.Session()
SESSION.headers.update({"Accept": "application/json", "User-Agent": "delta-ema-python"})
PAPER_POSITIONS: dict[str, int] = {}
LAST_KNOWN_POSITIONS: dict[str, int] = {}
TRADE_TIMEZONE = timezone(timedelta(hours=5, minutes=30))


def log_trade_event(message: str) -> None:
    event_time = datetime.now(TRADE_TIMEZONE).strftime("%H:%M:%S")
    log.info("TRADE_EVENT|%s|%s", event_time, message)


def make_client_order_id(prefix: str, symbol: str) -> str:
    """Create Delta-compatible IDs while keeping the epoch parseable for retries."""
    parts = [prefix, symbol, str(int(time.time()))]
    base = "-".join(parts)
    suffix_length = min(6, max(0, 32 - len(base) - 1))
    client_order_id = f"{base}-{uuid.uuid4().hex[:suffix_length]}" if suffix_length else base
    if len(client_order_id) > 32:
        raise ValueError(f"client_order_id exceeds Delta's 32-character limit: {client_order_id}")
    return client_order_id


def save_exit_cooldowns_locked() -> None:
    temporary_path = EXIT_COOLDOWN_FILE.with_suffix(".tmp")
    temporary_path.write_text(json.dumps(EXIT_COOLDOWNS), encoding="utf-8")
    temporary_path.replace(EXIT_COOLDOWN_FILE)


def set_exit_cooldown(symbol: str, direction: int) -> None:
    with EXIT_COOLDOWN_LOCK:
        EXIT_COOLDOWNS[symbol] = {
            "direction": direction,
            "until": time.time() + EXIT_COOLDOWN_SECONDS,
        }
        save_exit_cooldowns_locked()


def clear_exit_cooldown(symbol: str) -> None:
    with EXIT_COOLDOWN_LOCK:
        if EXIT_COOLDOWNS.pop(symbol, None) is not None:
            save_exit_cooldowns_locked()


@dataclass(frozen=True)
class Contract:
    symbol: str
    size: int


def configured_contracts() -> list[Contract]:
    if TIMEFRAME not in SUPPORTED_TIMEFRAMES:
        allowed = ", ".join(SUPPORTED_TIMEFRAMES)
        raise ValueError(f"TIMEFRAME must be one of: {allowed}")
    all_contracts = {
        "BTCUSD": Contract("BTCUSD", int(os.getenv("LOTS_PER_SEGMENT", os.getenv("BTC_SIZE", "1")))),
        "ETHUSD": Contract("ETHUSD", int(os.getenv("LOTS_PER_SEGMENT", os.getenv("ETH_SIZE", "1")))),
        "SOLUSD": Contract("SOLUSD", int(os.getenv("LOTS_PER_SEGMENT", os.getenv("SOL_SIZE", "1")))),
        "XRPUSD": Contract("XRPUSD", int(os.getenv("LOTS_PER_SEGMENT", os.getenv("XRP_SIZE", "1")))),
        "BNBUSD": Contract("BNBUSD", int(os.getenv("LOTS_PER_SEGMENT", os.getenv("BNB_SIZE", "1")))),
        "XAUTUSD": Contract("XAUTUSD", int(os.getenv("LOTS_PER_SEGMENT", os.getenv("XAUT_SIZE", "1")))),
        "SNDKBUSD": Contract("SNDKBUSD", int(os.getenv("LOTS_PER_SEGMENT", os.getenv("SNDKB_SIZE", "1")))),
        "SOXLBUSD": Contract("SOXLBUSD", int(os.getenv("LOTS_PER_SEGMENT", os.getenv("SOXLB_SIZE", "1")))),
        "MVLLBUSD": Contract("MVLLBUSD", int(os.getenv("LOTS_PER_SEGMENT", os.getenv("MVLL_SIZE", "1")))),
    }
    selected_symbols = [
        symbol.strip().upper()
        for symbol in os.getenv("TRADE_SYMBOLS", "BTCUSD,ETHUSD,SOLUSD,XRPUSD,BNBUSD,XAUTUSD,SNDKBUSD,SOXLBUSD,MVLLBUSD").split(",")
        if symbol.strip()
    ]
    if not selected_symbols or any(symbol not in all_contracts for symbol in selected_symbols):
        raise ValueError("TRADE_SYMBOLS must contain BTCUSD, ETHUSD, SOLUSD, XRPUSD, BNBUSD, XAUTUSD, SNDKBUSD, SOXLBUSD, and/or MVLLBUSD")
    contracts = [all_contracts[symbol] for symbol in dict.fromkeys(selected_symbols)]
    if any(contract.size <= 0 for contract in contracts):
        raise ValueError("All configured segment lot sizes must be positive integers")
    return contracts


def _query_string(params: dict[str, Any] | None) -> str:
    if not params:
        return ""
    return "?" + urlencode(params)


def _auth_headers(method: str, path: str, query: str = "", body: str = "") -> dict[str, str]:
    if not API_KEY or not API_SECRET:
        raise RuntimeError("Set DELTA_API_KEY and DELTA_API_SECRET in your .env file")
    timestamp = str(int(time.time()))
    prehash = method.upper() + timestamp + path + query + body
    signature = hmac.new(API_SECRET.encode(), prehash.encode(), hashlib.sha256).hexdigest()
    return {
        "api-key": API_KEY,
        "timestamp": timestamp,
        "signature": signature,
        "User-Agent": "delta-ema-python",
        "Content-Type": "application/json",
        "Accept": "application/json",
    }


def _check_response(response: requests.Response) -> dict[str, Any]:
    try:
        response.raise_for_status()
    except requests.HTTPError as exc:
        try:
            details: Any = response.json()
        except ValueError:
            details = response.text[:500]
        raise RuntimeError(f"Delta HTTP {response.status_code}: {details}") from exc
    data = response.json()
    if not data.get("success", False):
        raise RuntimeError(f"Delta API error: {data}")
    return data


def get_mark_candles(symbol: str, timeframe: str | None = None) -> pd.DataFrame:
    """Fetch recent Delta mark-price candles and discard the still-forming bar."""
    timeframe = (timeframe or TIMEFRAME).strip().lower()
    if timeframe not in SUPPORTED_TIMEFRAMES:
        raise ValueError(f"Unsupported timeframe: {timeframe}")
    now = int(time.time())
    # Delta has no native 10-minute candle resolution. Build each 10m bar from
    # its two aligned 5m mark-price candles instead.
    source_timeframe = "5m" if timeframe == "10m" else timeframe
    source_seconds = SUPPORTED_TIMEFRAMES[source_timeframe]
    params = {
        "resolution": source_timeframe,
        "symbol": f"MARK:{symbol}",
        "start": now - CANDLE_LIMIT * SUPPORTED_TIMEFRAMES[timeframe],
        "end": now,
    }
    response = SESSION.get(f"{API_BASE}/v2/history/candles", params=params, timeout=15)
    data = _check_response(response)
    candles = data.get("result", [])
    if not candles:
        raise RuntimeError(f"No candle data returned for MARK:{symbol}")
    frame = pd.DataFrame(candles)
    frame = frame.sort_values("time").drop_duplicates("time").reset_index(drop=True)
    # Delta timestamps candle opening time in Unix seconds. Only use bars whose
    # full candle interval has elapsed, avoiding intrabar signals.
    frame["time"] = pd.to_numeric(frame["time"], errors="raise").astype("int64")
    frame = frame[frame["time"] + source_seconds <= now].copy()
    if timeframe == "10m":
        for column in ("open", "high", "low", "close"):
            frame[column] = pd.to_numeric(frame[column], errors="raise")
        frame["bucket"] = (frame["time"] // 600) * 600
        aggregated: list[dict[str, Any]] = []
        for bucket, group in frame.groupby("bucket", sort=True):
            group = group.sort_values("time")
            if group["time"].tolist() != [int(bucket), int(bucket) + 300]:
                continue
            row: dict[str, Any] = {
                "time": int(bucket),
                "open": float(group.iloc[0]["open"]),
                "high": float(group["high"].max()),
                "low": float(group["low"].min()),
                "close": float(group.iloc[-1]["close"]),
            }
            if "volume" in group:
                row["volume"] = pd.to_numeric(group["volume"], errors="coerce").fillna(0).sum()
            aggregated.append(row)
        frame = pd.DataFrame(aggregated)
    if frame.empty:
        raise RuntimeError(f"No completed {timeframe} candles returned for MARK:{symbol}")
    if len(frame) < RSI_LENGTH + 2:
        raise RuntimeError(f"Not enough completed candles for MARK:{symbol}")
    for column in ("high", "low", "close"):
        frame[column] = pd.to_numeric(frame[column], errors="raise")
    return frame.reset_index(drop=True)


def add_rsi(frame: pd.DataFrame) -> pd.DataFrame:
    """Calculate RSI(14) for the existing target-close rule."""
    result = frame.copy()
    close = pd.to_numeric(result["close"], errors="raise")
    change = close.diff()
    average_gain = change.clip(lower=0).ewm(
        alpha=1 / RSI_LENGTH, adjust=False, min_periods=RSI_LENGTH
    ).mean()
    average_loss = -change.clip(upper=0).ewm(
        alpha=1 / RSI_LENGTH, adjust=False, min_periods=RSI_LENGTH
    ).mean()
    relative_strength = average_gain / average_loss
    result["rsi"] = 100 - 100 / (1 + relative_strength)
    result.loc[(average_loss == 0) & (average_gain > 0), "rsi"] = 100
    result.loc[(average_loss == 0) & (average_gain == 0), "rsi"] = 50
    return result.dropna(subset=["rsi"]).reset_index(drop=True)


def add_macd_bollinger(frame: pd.DataFrame) -> pd.DataFrame:
    """Add MACD(12,26,9) and the 20-period Bollinger middle SMA."""
    result = frame.copy()
    close = pd.to_numeric(result["close"], errors="raise")
    fast = close.ewm(span=MACD_FAST_LENGTH, adjust=False).mean()
    slow = close.ewm(span=MACD_SLOW_LENGTH, adjust=False).mean()
    result["macd"] = fast - slow
    result["macd_signal"] = result["macd"].ewm(span=MACD_SIGNAL_LENGTH, adjust=False).mean()
    result["bb_mid"] = close.rolling(BOLLINGER_LENGTH, min_periods=BOLLINGER_LENGTH).mean()
    return result.dropna(subset=["macd", "macd_signal", "bb_mid"]).reset_index(drop=True)


def macd_cross_direction(frame: pd.DataFrame, index: int = -1) -> int | None:
    """Return +1 for a completed bullish cross, -1 for bearish, else None."""
    resolved = index if index >= 0 else len(frame) + index
    if resolved < 1 or resolved >= len(frame):
        return None
    previous, current = frame.iloc[resolved - 1], frame.iloc[resolved]
    if float(previous["macd"]) <= float(previous["macd_signal"]) and float(current["macd"]) > float(current["macd_signal"]):
        return 1
    if float(previous["macd"]) >= float(previous["macd_signal"]) and float(current["macd"]) < float(current["macd_signal"]):
        return -1
    return None


def bollinger_mid_cross_direction(frame: pd.DataFrame, index: int = -1) -> int | None:
    """Return the direction of a completed close crossing the BB middle SMA."""
    resolved = index if index >= 0 else len(frame) + index
    if resolved < 1 or resolved >= len(frame):
        return None
    previous, current = frame.iloc[resolved - 1], frame.iloc[resolved]
    if float(previous["close"]) <= float(previous["bb_mid"]) and float(current["close"]) > float(current["bb_mid"]):
        return 1
    if float(previous["close"]) >= float(previous["bb_mid"]) and float(current["close"]) < float(current["bb_mid"]):
        return -1
    return None


def signed_request(method: str, path: str, params: dict[str, Any] | None = None,
                   body_obj: dict[str, Any] | None = None) -> dict[str, Any]:
    query = _query_string(params)
    body = json.dumps(body_obj, separators=(",", ":")) if body_obj is not None else ""
    headers = _auth_headers(method, path, query, body)
    response = SESSION.request(
        method.upper(), f"{API_BASE}{path}", params=params,
        data=body if body else None, headers=headers, timeout=15,
    )
    return _check_response(response)


def get_position(product_id: int) -> int:
    return get_position_details(product_id)[0]


def get_position_details(product_id: int) -> tuple[int, float | None]:
    data = signed_request("GET", "/v2/positions", {"product_id": product_id})
    position = data.get("result") or {}
    size = int(position.get("size", 0))
    entry_value = position.get("entry_price")
    entry_price = float(entry_value) if size and entry_value not in (None, "") else None
    return size, entry_price


def get_mark_price(symbol: str) -> float:
    response = SESSION.get(f"{API_BASE}/v2/tickers/{symbol}", timeout=10)
    ticker = _check_response(response).get("result") or {}
    value = ticker.get("mark_price")
    if value in (None, ""):
        raise RuntimeError(f"Delta did not return a mark price for {symbol}")
    return float(value)


def get_product_id(symbol: str) -> int:
    response = SESSION.get(f"{API_BASE}/v2/products/{symbol}", timeout=15)
    data = _check_response(response)
    return int(data["result"]["id"])


def get_product_tick_size(symbol: str) -> Decimal:
    if symbol not in PRODUCT_TICK_SIZES:
        response = SESSION.get(f"{API_BASE}/v2/products/{symbol}", timeout=15)
        data = _check_response(response)
        tick_size = (data.get("result") or {}).get("tick_size")
        if not tick_size:
            raise RuntimeError(f"Delta did not provide a tick size for {symbol}")
        PRODUCT_TICK_SIZES[symbol] = Decimal(str(tick_size))
    return PRODUCT_TICK_SIZES[symbol]


def get_best_quote(symbol: str, side: str) -> str:
    response = SESSION.get(f"{API_BASE}/v2/tickers/{symbol}", timeout=10)
    data = _check_response(response)
    ticker = data.get("result") or {}
    quotes = ticker.get("quotes") or {}
    best_bid = quotes.get("best_bid")
    best_ask = quotes.get("best_ask")
    if best_bid is None or best_ask is None:
        raise RuntimeError(f"Delta returned incomplete bid/ask quotes for {symbol}")
    tick = get_product_tick_size(symbol)
    bid_ticks = (Decimal(str(best_bid)) / tick).to_integral_value(rounding=ROUND_FLOOR)
    ask_ticks = (Decimal(str(best_ask)) / tick).to_integral_value(rounding=ROUND_CEILING)
    if side == "buy":
        # Keep the buy at or below the bid, and at least one tick below the ask.
        price_ticks = min(bid_ticks, ask_ticks - 1)
    else:
        # Keep the sell at or above the ask, and at least one tick above the bid.
        price_ticks = max(ask_ticks, bid_ticks + 1)
    if price_ticks <= 0:
        raise RuntimeError(f"Delta returned an invalid passive quote for {symbol} {side}")
    return format(price_ticks * tick, "f")


def get_strategy_open_orders(product_id: int) -> list[dict[str, Any]]:
    if not LIVE_TRADING:
        return []
    data = signed_request("GET", "/v2/orders", {"product_ids": product_id, "states": "open,pending"})
    orders = data.get("result", [])
    return [order for order in orders if str(order.get("client_order_id", "")).startswith("stbot-")]


def cancel_order(product_id: int, order: dict[str, Any]) -> None:
    if not LIVE_TRADING:
        return
    signed_request("DELETE", "/v2/orders", body_obj={"id": order["id"], "product_id": product_id})
    log.info("Cancelled strategy order %s for %s", order.get("id"), order.get("product_symbol"))


def get_strategy_open_stops(product_id: int) -> list[dict[str, Any]]:
    if not LIVE_TRADING:
        return []
    data = signed_request("GET", "/v2/orders", {"product_ids": product_id, "states": "open,pending"})
    return [order for order in data.get("result", [])
            if str(order.get("client_order_id", "")).startswith("stsl-")
            and order.get("stop_order_type") == "stop_loss_order"]


def stop_price_to_tick(symbol: str, position: int, level: float) -> str:
    """Round a stop level to a valid Delta price tick."""
    tick = get_product_tick_size(symbol)
    ticks = Decimal(str(level)) / tick
    rounding = ROUND_FLOOR if position > 0 else ROUND_CEILING
    return format(ticks.to_integral_value(rounding=rounding) * tick, "f")


def place_two_candle_stop(contract: Contract, product_id: int, position: int, price: str) -> None:
    side = "sell" if position > 0 else "buy"
    payload = {
        "product_id": product_id,
        "size": abs(position),
        "side": side,
        "order_type": "market_order",
        "stop_order_type": "stop_loss_order",
        "stop_price": price,
        "stop_trigger_method": "mark_price",
        "reduce_only": True,
        "time_in_force": "gtc",
        "client_order_id": make_client_order_id("stsl", contract.symbol),
    }
    data = signed_request("POST", "/v2/orders", body_obj=payload)
    result = data.get("result", data)
    log.warning("Placed reduce-only fixed two-candle stop id=%s %s %s lots=%d at %s",
                result.get("id"), contract.symbol, side, abs(position), price)


def save_stop_state_locked() -> None:
    temporary_path = STOP_STATE_PATH.with_suffix(".tmp")
    temporary_path.write_text(json.dumps(STOP_STATE), encoding="utf-8")
    temporary_path.replace(STOP_STATE_PATH)


def sync_fixed_two_candle_stop(
    contract: Contract,
    product_id: int,
    position: int,
    initial_level: float,
    entry_price: float | None,
) -> None:
    """Place a fixed stop at the two-candle extreme and preserve it unchanged."""
    if not LIVE_TRADING:
        return
    stops = get_strategy_open_stops(product_id)
    if position == 0:
        for order in stops:
            cancel_order(product_id, order)
        with STOP_STATE_LOCK:
            if STOP_STATE.pop(contract.symbol, None) is not None:
                save_stop_state_locked()
        return

    if entry_price is None:
        raise RuntimeError(f"Delta did not return an entry price for open {contract.symbol} position")

    expected_side = "sell" if position > 0 else "buy"
    matching = [order for order in stops
                if order.get("side") == expected_side and bool(order.get("reduce_only"))]
    keep = matching[0] if matching else None
    for order in stops:
        if keep is None or order.get("id") != keep.get("id"):
            cancel_order(product_id, order)

    tick = float(get_product_tick_size(contract.symbol))
    sign = 1 if position > 0 else -1
    with STOP_STATE_LOCK:
        state = STOP_STATE.get(contract.symbol)
        state_matches_position = state is not None and int(state.get("sign", 0)) == sign
        if keep is not None and keep.get("stop_price") not in (None, ""):
            stop_price = float(keep["stop_price"])
        elif state_matches_position and state.get("stop_price") is not None:
            stop_price = float(state["stop_price"])
        else:
            buffer_multiplier = 1 - STOP_BUFFER_PERCENT / 100 if position > 0 else 1 + STOP_BUFFER_PERCENT / 100
            stop_price = initial_level * buffer_multiplier
            if position > 0 and stop_price >= entry_price:
                stop_price = entry_price - tick
            elif position < 0 and stop_price <= entry_price:
                stop_price = entry_price + tick

        desired_price = stop_price_to_tick(contract.symbol, position, stop_price)
        stored_stop_price = float(desired_price)
        distance = (float(state["distance"]) if state_matches_position and state.get("distance") is not None
                    else abs(entry_price - stored_stop_price))
        state_changed = state is None or not state_matches_position or state.get("stop_price") != stored_stop_price or state.get("distance") != distance
        state = {"sign": sign, "distance": distance, "stop_price": stored_stop_price, "mode": "fixed_two_candle"}
        STOP_STATE[contract.symbol] = state
        if state_changed:
            save_stop_state_locked()

    if keep is None:
        place_two_candle_stop(contract, product_id, position, desired_price)
        return

    current_price = str(keep.get("stop_price", ""))
    current_size = int(keep.get("size", keep.get("unfilled_size", 0)) or 0)
    try:
        price_changed = Decimal(current_price) != Decimal(desired_price)
    except Exception:
        price_changed = current_price != desired_price
    if price_changed or current_size != abs(position):
        signed_request("PUT", "/v2/orders", body_obj={
            "id": keep["id"],
            "product_id": product_id,
            "size": abs(position),
            "stop_price": desired_price,
        })
        log.info("Updated fixed two-candle stop for %s to %s (%d lots)",
                 contract.symbol, desired_price, abs(position))


def reprice_post_only_order(product_id: int, symbol: str, order: dict[str, Any]) -> None:
    """Move an existing maker order to the current passive best quote."""
    if not LIVE_TRADING:
        return
    side = str(order.get("side", ""))
    order_id = order.get("id")
    price = get_best_quote(symbol, side)
    tick = get_product_tick_size(symbol)
    old_price = order.get("limit_price")
    try:
        if old_price is not None and float(old_price) == float(price):
            log.info("Maker order %s already at current %s quote %s", order_id, side, price)
            return
    except (TypeError, ValueError):
        if str(old_price) == str(price):
            return
    price_decimal = Decimal(price)
    for attempt in range(4):
        payload = {
            "id": order_id,
            "product_id": product_id,
            "limit_price": format(price_decimal, "f"),
            "size": int(order.get("size", order.get("unfilled_size", 0))),
            "post_only": True,
        }
        try:
            data = signed_request("PUT", "/v2/orders", body_obj=payload)
            result = data.get("result", data)
            log.info("Repriced post-only order id=%s %s %s from %s to %s state=%s",
                     order_id, symbol, side, old_price, price_decimal, result.get("state"))
            return
        except RuntimeError as exc:
            if "immediate_execution_post_only" not in str(exc) or attempt == 3:
                raise
            # The book can move between the quote and edit requests. Back off
            # another tick and retry so the order remains maker-only.
            price_decimal += -tick if side == "buy" else tick


def manage_pending_maker_order(
    contract: Contract, product_id: int, direction: int, order: dict[str, Any]
) -> None:
    """Reprice post-only at 2, 4, 6, 8, and 10 seconds; never cross to market."""
    order_id = str(order.get("id") or order.get("client_order_id") or "")
    age = order_age_seconds(order)
    if age is None:
        return
    completed_attempts = ORDER_REPRICE_ATTEMPTS.get(order_id, 0)
    next_attempt = completed_attempts + 1
    if next_attempt > len(MAKER_REPRICE_SECONDS) or age < MAKER_REPRICE_SECONDS[next_attempt - 1]:
        return
    # Mark the attempt before calling Delta so transient edit errors do not cause
    # repeated amend requests on every 2-second poll.
    ORDER_REPRICE_ATTEMPTS[order_id] = next_attempt
    try:
        reprice_post_only_order(product_id, contract.symbol, order)
    except Exception as exc:
        log.warning("Could not reprice maker order %s for %s: %s", order_id, contract.symbol, exc)


def place_post_only_limit_order(
    symbol: str, lots: int, side: str, reduce_only: bool = False,
    client_order_prefix: str = "stbot",
) -> str | None:
    limit_price = get_best_quote(symbol, side)
    payload = {
        "product_symbol": symbol,
        "size": int(lots),
        "side": side,
        "order_type": "limit_order",
        "limit_price": limit_price,
        "time_in_force": "gtc",
        "post_only": True,
        "reduce_only": reduce_only,
        "client_order_id": make_client_order_id(client_order_prefix, symbol),
    }
    if not LIVE_TRADING:
        log.warning("PAPER MODE: would place post-only %s %s lots=%d price=%s reduce_only=%s",
                    symbol, side, lots, limit_price, reduce_only)
        return None
    for attempt in range(4):
        payload["limit_price"] = limit_price
        try:
            data = signed_request("POST", "/v2/orders", body_obj=payload)
            result = data.get("result", data)
            log.info("Delta accepted post-only limit order id=%s %s %s lots=%d at %s state=%s",
                     result.get("id"), symbol, side, lots, limit_price, result.get("state"))
            return limit_price
        except RuntimeError as exc:
            if "immediate_execution_post_only" not in str(exc) or attempt == 3:
                raise
            tick = get_product_tick_size(symbol)
            quote = Decimal(get_best_quote(symbol, side))
            # Move at least one valid tick farther away than both the rejected
            # price and the refreshed passive quote. Recomputing only from the
            # quote can repeat the same rejected price when the book is static.
            rejected_price = Decimal(limit_price)
            safer_reference = min(rejected_price, quote) if side == "buy" else max(rejected_price, quote)
            price_ticks = safer_reference / tick
            if side == "buy":
                price_ticks = price_ticks.to_integral_value(rounding=ROUND_FLOOR) - 1
            else:
                price_ticks = price_ticks.to_integral_value(rounding=ROUND_CEILING) + 1
            limit_price = format(price_ticks * tick, "f")
            log.warning("Delta rejected a marketable post-only %s for %s; retrying farther from the market at %s (attempt %d/3)",
                        side, symbol, limit_price, attempt + 1)


def order_age_seconds(order: dict[str, Any]) -> float | None:
    created = order.get("created_at")
    try:
        timestamp = float(created)
    except (TypeError, ValueError):
        try:
            parts = str(order.get("client_order_id", "")).split("-")
            timestamp_text = next((part for part in reversed(parts) if len(part) == 10 and part.isdigit()), None)
            if timestamp_text is None:
                return None
            timestamp = float(timestamp_text)
        except (IndexError, TypeError, ValueError):
            return None
    if timestamp > 1e14:  # Delta order timestamps are microseconds.
        timestamp /= 1_000_000
    elif timestamp > 1e11:  # tolerate millisecond timestamps
        timestamp /= 1_000
    return max(0.0, time.time() - timestamp)


def reconcile_position(
    contract: Contract, product_id: int, direction: int | None, rsi: float,
    long_stop_level: float, short_stop_level: float,
    last_35_high: float, last_35_low: float,
    rsi_long_trigger: bool, rsi_short_trigger: bool,
) -> None:
    """Manage risk continuously and enter/reverse only on a confirmed MACD signal."""
    desired_sign = 1 if direction == 1 else -1 if direction == -1 else 0
    if LIVE_TRADING:
        current, entry_price = get_position_details(product_id)
        if current:
            try:
                mark_price = get_mark_price(contract.symbol)
            except Exception as exc:
                mark_price = None
                log.warning("Could not read mark price for %s; keeping the fixed stop: %s",
                            contract.symbol, exc)
        else:
            mark_price = None
    else:
        current = PAPER_POSITIONS.get(contract.symbol, 0)
        entry_price = None
        mark_price = None
    stop_level = long_stop_level if current >= 0 else short_stop_level
    sync_fixed_two_candle_stop(contract, product_id, current, stop_level, entry_price)
    previous = LAST_KNOWN_POSITIONS.setdefault(contract.symbol, current)
    if current != previous:
        instrument = contract.symbol.removesuffix("USD")
        if previous == 0 and current != 0:
            position_side = "long" if current > 0 else "short"
            log_trade_event(f"{instrument} {position_side} opened at {abs(current)} lots after MACD and Bollinger confirmation")
        elif current == 0 and previous != 0:
            position_side = "long" if previous > 0 else "short"
            log_trade_event(f"{instrument} {position_side} closed")
        elif previous * current < 0:
            position_side = "long" if current > 0 else "short"
            log_trade_event(f"{instrument} reversed to {position_side} after MACD and Bollinger confirmation")
        else:
            position_side = "long" if current > 0 else "short"
            log_trade_event(f"{instrument} {position_side} size changed to {abs(current)} lots")
        LAST_KNOWN_POSITIONS[contract.symbol] = current
    existing_orders = get_strategy_open_orders(product_id)
    previous_sign = 0 if previous == 0 else (1 if previous > 0 else -1)
    has_pending_entry = any(not bool(order.get("reduce_only")) for order in existing_orders)
    if previous_sign != 0 and current == 0 and not has_pending_entry:
        set_exit_cooldown(contract.symbol, previous_sign)
        log.info("%s exited; waiting for a new confirmed MACD crossover or the 5-minute timeout",
                 contract.symbol)

    with EXIT_COOLDOWN_LOCK:
        cooldown = EXIT_COOLDOWNS.get(contract.symbol)
    if current == 0 and cooldown is not None:
        cooldown_until = float(cooldown.get("until", 0))
        if direction is not None or time.time() >= cooldown_until:
            clear_exit_cooldown(contract.symbol)
        else:
            for order in existing_orders:
                cancel_order(product_id, order)
            return

    active_order_keys = {
        str(order.get("id") or order.get("client_order_id") or "")
        for order in existing_orders
    }
    previous_order_keys = ORDER_KEYS_BY_SYMBOL.get(contract.symbol, set())
    for order_key in previous_order_keys - active_order_keys:
        ORDER_REPRICE_ATTEMPTS.pop(order_key, None)
    ORDER_KEYS_BY_SYMBOL[contract.symbol] = active_order_keys
    current_sign = 0 if current == 0 else (1 if current > 0 else -1)

    if direction is not None and current_sign and current_sign != desired_sign:
        close_side = "sell" if current > 0 else "buy"
        open_side = "buy" if desired_sign == 1 else "sell"
        close_order = next((order for order in existing_orders
                            if order.get("side") == close_side and bool(order.get("reduce_only"))), None)
        open_order = next((order for order in existing_orders
                           if order.get("side") == open_side and not bool(order.get("reduce_only"))), None)
        keep_ids = {
            order.get("id") for order in (close_order, open_order) if order is not None
        }
        for order in existing_orders:
            if order.get("id") not in keep_ids:
                cancel_order(product_id, order)

        reversal_orders = [order for order in (close_order, open_order) if order is not None]
        for order in reversal_orders:
            manage_pending_maker_order(contract, product_id, direction, order)

        instrument = contract.symbol.removesuffix("USD")
        if close_order is None:
            log.info("%s confirmed MACD signal reversed direction; place reduce-only close limit %s lots=%d",
                     contract.symbol, close_side, abs(current))
            place_post_only_limit_order(contract.symbol, abs(current), close_side, reduce_only=True,
                                        client_order_prefix="stbot-c")
            log_trade_event(f"{instrument} close order pending after opposite MACD and Bollinger signal")
        if open_order is None:
            log.info("%s confirmed MACD signal; place new-side open limit %s lots=%d alongside close",
                     contract.symbol, open_side, contract.size)
            place_post_only_limit_order(contract.symbol, contract.size, open_side, reduce_only=False,
                                        client_order_prefix="stbot-c")
            position_side = "long" if desired_sign == 1 else "short"
            log_trade_event(f"{instrument} {position_side} order pending alongside close after MACD and Bollinger confirmation")
        if not LIVE_TRADING:
            PAPER_POSITIONS[contract.symbol] = desired_sign * contract.size
        return

    target_close_side = "sell" if current_sign > 0 else "buy"
    pending_target_close = next((order for order in existing_orders
                                 if current_sign != 0
                                 and order.get("side") == target_close_side
                                 and bool(order.get("reduce_only"))), None)
    rr_target_price: float | None = None
    rr_target_hit = False
    if current_sign and entry_price is not None and mark_price is not None:
        with STOP_STATE_LOCK:
            stop_state = STOP_STATE.get(contract.symbol)
            risk_distance = float(stop_state["distance"]) if stop_state else 0.0
        if risk_distance > 0:
            rr_target_price = entry_price + RISK_REWARD_TARGET * risk_distance * current_sign
            rr_target_hit = mark_price >= rr_target_price if current_sign > 0 else mark_price <= rr_target_price
    candle_target_price = last_35_high if current_sign > 0 else last_35_low
    candle_target_hit = False
    if current_sign and entry_price is not None and mark_price is not None:
        favorable_target = candle_target_price > entry_price if current_sign > 0 else candle_target_price < entry_price
        if favorable_target:
            candle_target_hit = mark_price >= candle_target_price if current_sign > 0 else mark_price <= candle_target_price
    long_target_hit = current_sign > 0 and (rsi_long_trigger or rr_target_hit or candle_target_hit)
    short_target_hit = current_sign < 0 and (rsi_short_trigger or rr_target_hit or candle_target_hit)
    if pending_target_close is not None or long_target_hit or short_target_hit:
        for order in existing_orders:
            if pending_target_close is None or order.get("id") != pending_target_close.get("id"):
                cancel_order(product_id, order)
        if pending_target_close is not None:
            manage_pending_maker_order(contract, product_id, direction, pending_target_close)
        else:
            side = "sell" if current_sign > 0 else "buy"
            if rr_target_hit:
                reason = f"1:3 risk/reward target reached at {rr_target_price:.8g}"
            elif candle_target_hit:
                swing = "last-35-candle high" if current_sign > 0 else "last-35-candle low"
                reason = f"{swing} target reached at {candle_target_price:.8g}"
            else:
                reason = f"RSI {rsi:.1f} reached {RSI_LONG_TARGET:.0f}" if current_sign > 0 else f"RSI {rsi:.1f} reached {RSI_SHORT_TARGET:.0f}"
            log.info("%s %s; submitting reduce-only post-only target close", contract.symbol, reason)
            place_post_only_limit_order(contract.symbol, abs(current), side, reduce_only=True,
                                        client_order_prefix="stbot-r")
            log_trade_event(f"{contract.symbol.removesuffix('USD')} position closing: {reason}")
            if not LIVE_TRADING:
                PAPER_POSITIONS[contract.symbol] = 0
        return

    if direction is None:
        pending_entry = next((order for order in existing_orders
                              if not bool(order.get("reduce_only"))), None)
        if pending_entry is not None:
            pending_direction = 1 if pending_entry.get("side") == "buy" else -1
            manage_pending_maker_order(contract, product_id, pending_direction, pending_entry)
        return

    fully_aligned = current_sign == desired_sign and abs(current) >= contract.size
    if fully_aligned:
        for order in existing_orders:
            cancel_order(product_id, order)
        return

    side = "buy" if desired_sign == 1 else "sell"
    lots = contract.size - abs(current) if current_sign == desired_sign else contract.size
    reduce_only = False
    action = "open"

    matching = [
        order for order in existing_orders
        if order.get("side") == side
        and bool(order.get("reduce_only")) == reduce_only
        and (reduce_only or int(order.get("unfilled_size") or order.get("size", 0)) == lots)
    ]
    keep_id = matching[0].get("id") if matching else None
    for order in existing_orders:
        if order.get("id") != keep_id:
            cancel_order(product_id, order)
    if keep_id is not None:
        pending_order = next(order for order in matching if order.get("id") == keep_id)
        manage_pending_maker_order(contract, product_id, direction, pending_order)
        return

    log.info("%s confirmed MACD and Bollinger signal; place maker %s order %s lots=%d",
             contract.symbol, action, side, lots)
    place_post_only_limit_order(contract.symbol, lots, side, reduce_only=reduce_only,
                                client_order_prefix="stbot-e")
    instrument = contract.symbol.removesuffix("USD")
    if action == "open":
        position_side = "long" if direction == 1 else "short"
        log_trade_event(f"{instrument} {position_side} order pending at {lots} lots after MACD and Bollinger confirmation")
    else:
        position_side = "long" if current > 0 else "short"
        log_trade_event(f"{instrument} {position_side} close order pending")
    if not LIVE_TRADING:
        PAPER_POSITIONS[contract.symbol] = 0 if reduce_only else desired_sign * contract.size


def main() -> None:
    global STOP_REQUESTED
    STOP_REQUESTED = False
    contracts: list[Contract] = []
    product_ids: dict[str, int] = {}
    last_processed: dict[str, int] = {}
    active_setups: dict[str, dict[str, Any]] = {}
    retry_after: dict[str, float] = {}
    retry_delay: dict[str, int] = {}

    def wait_or_stop(seconds: int) -> None:
        deadline = time.monotonic() + seconds
        while not STOP_REQUESTED and time.monotonic() < deadline:
            time.sleep(min(0.25, max(0, deadline - time.monotonic())))

    def report_status(status: str, message: str) -> None:
        log.info("BOT_STATUS|%s|%s", status, message.replace("|", "/").replace("\n", " ")[:240])

    def request_stop(signum: int, frame: Any) -> None:
        global STOP_REQUESTED
        del signum, frame
        STOP_REQUESTED = True

    signal.signal(signal.SIGINT, request_stop)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, request_stop)
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, request_stop)
    try:
        # Startup errors keep the bot process alive but paused. It retries with
        # a bounded delay, so an API or configuration error cannot submit
        # orders, and a temporary Delta outage doesn't end the strategy.
        startup_delay = 5
        while not STOP_REQUESTED:
            try:
                if LIVE_TRADING and (not API_KEY or not API_SECRET):
                    raise RuntimeError("Live trading requires DELTA_API_KEY and DELTA_API_SECRET in .env")
                contracts = configured_contracts()
                if LIVE_TRADING:
                    log.warning("LIVE TRADING ENABLED. This script can submit real futures orders.")
                else:
                    log.info("Paper mode: no orders will be sent. Set ENABLE_LIVE_TRADING=true to enable live orders.")

                # Product lookups are independent. Resolve selected contracts
                # concurrently so startup doesn't wait through one network
                # timeout after another when several segments are selected.
                with ThreadPoolExecutor(max_workers=min(6, len(contracts))) as pool:
                    resolved_ids = list(pool.map(get_product_id, [c.symbol for c in contracts]))
                product_ids = {contract.symbol: product_id
                               for contract, product_id in zip(contracts, resolved_ids)}
                report_status("OK", "Connected; monitoring selected contracts")
                break
            except Exception as exc:
                log.exception("Strategy startup problem; keeping process alive")
                report_status("RETRYING", str(exc))
                log.warning("Strategy remains active but paused; retrying startup in %d seconds", startup_delay)
                wait_or_stop(startup_delay)
                startup_delay = min(startup_delay * 2, 60)

        def process_contract(contract: Contract) -> None:
            if time.monotonic() < retry_after.get(contract.symbol, 0):
                return
            try:
                candles = add_macd_bollinger(add_rsi(get_mark_candles(contract.symbol)))
                latest = candles.iloc[-1]
                previous_rsi = float(candles.iloc[-2]["rsi"])
                current_rsi = float(latest["rsi"])
                recent_candles = candles.tail(CANDLE_STOP_LOOKBACK)
                long_stop_level = float(recent_candles["low"].min())
                short_stop_level = float(recent_candles["high"].max())
                target_candles = candles.tail(CANDLE_TARGET_LOOKBACK)
                last_35_high = float(target_candles["high"].max())
                last_35_low = float(target_candles["low"].min())
                candle_time = int(latest["time"])
                timeframe_seconds = SUPPORTED_TIMEFRAMES[TIMEFRAME]
                new_closed_candle = last_processed.get(contract.symbol) != candle_time
                if new_closed_candle:
                    cross_direction = macd_cross_direction(candles)
                    setup = active_setups.get(contract.symbol)
                    if cross_direction is not None:
                        for order in get_strategy_open_orders(product_ids[contract.symbol]):
                            if not bool(order.get("reduce_only")):
                                cancel_order(product_ids[contract.symbol], order)
                        active_setups.pop(contract.symbol, None)
                        setup = {
                            "direction": cross_direction,
                            "triggered": None,
                            "expires_at": candle_time + 2 * timeframe_seconds,
                        }
                        first_confirmation_index = max(1, len(candles) - 3)
                        prior_or_cross_confirmations = [
                            bollinger_mid_cross_direction(candles, index)
                            for index in range(first_confirmation_index, len(candles))
                        ]
                        if cross_direction in prior_or_cross_confirmations:
                            setup["triggered"] = cross_direction
                            setup["long_stop"] = long_stop_level
                            setup["short_stop"] = short_stop_level
                            side_name = "bullish" if cross_direction > 0 else "bearish"
                            log_trade_event(
                                f"{contract.symbol.removesuffix('USD')} MACD {side_name} crossover with Bollinger middle-line confirmation in prior two candles or crossover candle"
                            )
                            log.info("%s MACD %s crossover confirmed by a matching Bollinger middle-line cross in the prior two candles or crossover candle",
                                     contract.symbol, side_name)
                        else:
                            log.info("%s MACD crossover detected; waiting up to two more closed candles for a matching Bollinger middle-line cross",
                                     contract.symbol)
                        active_setups[contract.symbol] = setup
                    elif setup is not None and setup["triggered"] is None:
                        if candle_time > int(setup["expires_at"]):
                            active_setups.pop(contract.symbol, None)
                            setup = None
                            log.info("%s MACD crossover expired without Bollinger middle-line confirmation",
                                     contract.symbol)
                        elif bollinger_mid_cross_direction(candles) == int(setup["direction"]):
                            setup["triggered"] = int(setup["direction"])
                            setup["long_stop"] = long_stop_level
                            setup["short_stop"] = short_stop_level
                            side_name = "bullish" if setup["direction"] > 0 else "bearish"
                            log_trade_event(
                                f"{contract.symbol.removesuffix('USD')} MACD {side_name} crossover confirmed by Bollinger middle-line cross in the next two candles"
                            )
                            log.info("%s MACD signal confirmed by matching Bollinger middle-line cross on a following candle close",
                                     contract.symbol)
                    last_processed[contract.symbol] = candle_time

                setup = active_setups.get(contract.symbol)
                if setup is not None and setup.get("triggered") == 1:
                    long_stop_level = float(setup["long_stop"])
                elif setup is not None and setup.get("triggered") == -1:
                    short_stop_level = float(setup["short_stop"])
                signal_direction: int | None = setup["triggered"] if setup is not None else None
                # Reconcile each poll so maker orders are checked on a short
                # cadence. Entries need a completed MACD cross plus BB confirmation.
                reconcile_position(contract, product_ids[contract.symbol],
                                   signal_direction, current_rsi,
                                   long_stop_level, short_stop_level,
                                   last_35_high, last_35_low,
                                   previous_rsi < RSI_LONG_TARGET <= current_rsi,
                                   previous_rsi > RSI_SHORT_TARGET >= current_rsi)
                if setup is not None and setup["triggered"] is not None:
                    current_position = get_position(product_ids[contract.symbol])
                    if current_position * int(setup["triggered"]) > 0:
                        active_setups.pop(contract.symbol, None)
                had_error = contract.symbol in retry_delay
                retry_delay.pop(contract.symbol, None)
                retry_after.pop(contract.symbol, None)
                if had_error:
                    report_status("OK", f"Recovered; monitoring {contract.symbol}")
                if new_closed_candle:
                    log.info("%s completed candle close=%s rsi14=%.2f macd=%s signal=%s bb_mid=%s stop2_low=%s stop2_high=%s",
                             contract.symbol, latest["close"], current_rsi, latest["macd"],
                             latest["macd_signal"], latest["bb_mid"],
                             long_stop_level, short_stop_level)
            except Exception as exc:
                log.exception("Problem processing %s", contract.symbol)
                delay = min(retry_delay.get(contract.symbol, 1) * 2, 60)
                retry_delay[contract.symbol] = delay
                retry_after[contract.symbol] = time.monotonic() + delay
                report_status("RETRYING", f"{contract.symbol}: {exc}")
                log.warning("Keeping strategy process running; retrying %s in %d seconds", contract.symbol, delay)

        with ThreadPoolExecutor(max_workers=min(6, len(contracts))) as pool:
            while not STOP_REQUESTED:
                cycle_started = time.monotonic()
                list(pool.map(process_contract, contracts))
                wait_or_stop(max(0, POLL_SECONDS - (time.monotonic() - cycle_started)))
    finally:
        if LIVE_TRADING:
            def cancel_contract_orders(contract: Contract) -> None:
                try:
                    for order in get_strategy_open_orders(product_ids[contract.symbol]):
                        cancel_order(product_ids[contract.symbol], order)
                except Exception:
                    log.exception("Could not cancel pending strategy orders for %s during shutdown", contract.symbol)

            if contracts:
                with ThreadPoolExecutor(max_workers=min(6, len(contracts))) as pool:
                    list(pool.map(cancel_contract_orders, contracts))
        report_status("STOPPED", "Stopped by request; open positions were left as-is")
        log.info("Strategy stopped; open positions were left as-is")


if __name__ == "__main__":
    # Streamlit Cloud may still be configured with this file as its entry point.
    # Route that invocation to the UI; the UI starts this file again as a plain
    # Python child process when the user presses Start.
    if "streamlit" in sys.modules:
        from streamlit_app import run

        run()
    else:
        main()
