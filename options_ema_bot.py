"""Delta BTC/ETH EMA option-selling strategy using immediate market orders."""
from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import signal
import threading
import time
import uuid
from datetime import date, datetime, time as day_time, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlencode
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from dotenv import load_dotenv

load_dotenv()
API_BASE = os.getenv("DELTA_API_BASE", "https://api.india.delta.exchange").rstrip("/")
API_KEY = os.getenv("DELTA_API_KEY", "").strip()
API_SECRET = os.getenv("DELTA_API_SECRET", "").strip()
LIVE = os.getenv("ENABLE_LIVE_TRADING", "false").lower() == "true"
LIVE_TRADING = LIVE  # Dashboard compatibility name.
TF_SECONDS = {"10m": 600, "15m": 900, "30m": 1800, "1h": 3600, "4h": 14400}
TIMEFRAME = os.getenv("TIMEFRAME", "1h").lower()
SYMBOLS = tuple(x.strip().upper() for x in os.getenv("TRADE_SYMBOLS", "BTC,ETH").split(",") if x.strip())
LOTS = int(os.getenv("LOTS_PER_SEGMENT", "1"))
STATE_PATH = Path(__file__).with_name(".options_ema_state.json")
STRIKE_SELECTION_PATH = Path(__file__).with_name(".options_strike_selection.json")
POLL = 2
IST = ZoneInfo("Asia/Kolkata")
STOP = False
STATE_LOCK = threading.Lock()
session = requests.Session()
session.headers.update({"Accept": "application/json", "User-Agent": "delta-options-ema-python"})
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("delta-options-ema")


def status(health: str, message: str) -> None:
    log.info("BOT_STATUS|%s|%s", health, message.replace("|", "/"))


def request_api(method: str, path: str, params: dict[str, Any] | None = None,
                body: dict[str, Any] | None = None, auth: bool = False) -> dict[str, Any]:
    method = method.upper()
    query = "?" + urlencode(params) if params else ""
    payload = json.dumps(body, separators=(",", ":")) if body is not None else ""
    attempts = 3 if method == "GET" else 1
    for attempt in range(attempts):
        headers = {"Accept": "application/json", "Content-Type": "application/json"}
        if auth:
            if not API_KEY or not API_SECRET:
                raise RuntimeError("Delta API credentials are missing.")
            stamp = str(int(time.time()))
            signature = hmac.new(
                API_SECRET.encode(), (method + stamp + path + query + payload).encode(), hashlib.sha256
            ).hexdigest()
            headers.update({"api-key": API_KEY, "timestamp": stamp, "signature": signature})
        try:
            response = session.request(
                method, API_BASE + path, params=params, data=payload if payload else None,
                headers=headers, timeout=(3.05, 8),
            )
        except requests.exceptions.RequestException as exc:
            if attempt + 1 >= attempts:
                raise
            log.warning("Temporary Delta GET connection failure for %s; retry %d/%d: %s",
                        path, attempt + 1, attempts - 1, exc)
            time.sleep(0.4 * (attempt + 1))
            continue
        if method == "GET" and response.status_code in (429, 500, 502, 503, 504) and attempt + 1 < attempts:
            log.warning("Delta GET %s returned HTTP %d; retry %d/%d.",
                        path, response.status_code, attempt + 1, attempts - 1)
            response.close()
            time.sleep(0.4 * (attempt + 1))
            continue
        try:
            response.raise_for_status()
            data = response.json()
        except Exception as exc:
            raise RuntimeError(f"Delta HTTP {response.status_code}: {response.text[:400]}") from exc
        if not data.get("success", False):
            raise RuntimeError(f"Delta API rejected request: {data.get('error', data)}")
        return data
    raise RuntimeError(f"Delta {method} {path} failed after retries.")


def signed_request(method: str, path: str, params: dict[str, Any] | None = None,
                   body_obj: dict[str, Any] | None = None) -> dict[str, Any]:
    """Dashboard-compatible authenticated request helper."""
    return request_api(method, path, params=params, body=body_obj, auth=True)


def save_state(state: dict[str, Any]) -> None:
    with STATE_LOCK:
        tmp = STATE_PATH.with_suffix(".tmp")
        tmp.write_text(json.dumps(state, separators=(",", ":")), encoding="utf-8")
        tmp.replace(STATE_PATH)


def load_state() -> dict[str, Any]:
    try:
        value = json.loads(STATE_PATH.read_text(encoding="utf-8"))
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError):
        return {}


def candles(symbol: str, timeframe: str) -> pd.DataFrame:
    now = int(time.time())
    resolution = "5m" if timeframe == "10m" else timeframe
    seconds = TF_SECONDS[resolution]
    data = request_api("GET", "/v2/history/candles", {
        "resolution": resolution, "symbol": f"MARK:{symbol}USD",
        "start": now - max(TF_SECONDS[timeframe] * 250, seconds * 250), "end": now,
    })
    frame = pd.DataFrame(data.get("result") or [])
    if frame.empty or "time" not in frame:
        raise RuntimeError(f"No completed {timeframe} candles for {symbol}.")
    frame["time"] = pd.to_numeric(frame["time"]).astype("int64")
    frame = frame[frame.time + seconds <= now].sort_values("time").drop_duplicates("time")
    if timeframe == "10m":
        frame["bucket"] = frame.time // 600 * 600
        rows = []
        for bucket, group in frame.groupby("bucket", sort=True):
            group = group.sort_values("time")
            if group.time.tolist() == [int(bucket), int(bucket) + 300]:
                rows.append({"time": int(bucket), "close": float(group.iloc[-1].close)})
        frame = pd.DataFrame(rows)
    if len(frame) < 30:
        raise RuntimeError(f"Not enough completed {timeframe} candles for EMA 9/21.")
    close = pd.to_numeric(frame["close"], errors="raise")
    frame["ema9"] = close.ewm(span=9, adjust=False, min_periods=9).mean()
    frame["ema21"] = close.ewm(span=21, adjust=False, min_periods=21).mean()
    return frame.dropna(subset=["ema9", "ema21"]).reset_index(drop=True)


def get_products_and_tickers(asset: str) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    products: list[dict[str, Any]] = []
    cursor = None
    for _ in range(10):
        params: dict[str, Any] = {"contract_types": "call_options,put_options", "states": "live", "page_size": 100}
        if cursor:
            params["after"] = cursor
        data = request_api("GET", "/v2/products", params)
        batch = data.get("result") or []
        products.extend(
            p for p in batch
            if str(p.get("underlying_asset_symbol") or
                   (p.get("underlying_asset") or {}).get("symbol", "")).upper() == asset
        )
        cursor = (data.get("meta") or {}).get("after")
        if not cursor or not batch:
            break
    ticks: list[dict[str, Any]] = []
    cursor = None
    for _ in range(10):
        params = {"contract_types": "call_options,put_options",
                  "underlying_asset_symbols": asset, "page_size": 100}
        if cursor:
            params["after"] = cursor
        data = request_api("GET", "/v2/tickers", params)
        batch = data.get("result") or []
        ticks.extend(batch)
        cursor = (data.get("meta") or {}).get("after")
        if not cursor or not batch:
            break
    by_symbol = {str(t.get("symbol", "")): t for t in ticks}
    return products, by_symbol


def expiry_value(product: dict[str, Any]) -> datetime | None:
    for key in ("settlement_time", "expiry_time", "expiry_timestamp"):
        raw = product.get(key)
        if raw in (None, ""):
            continue
        try:
            if isinstance(raw, (int, float)) or str(raw).isdigit():
                n = float(raw)
                if n > 10_000_000_000:
                    n /= 1000
                return datetime.fromtimestamp(n, tz=timezone.utc).astimezone(IST)
            parsed = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=IST)
            return parsed.astimezone(IST)
        except (TypeError, ValueError, OSError, OverflowError):
            continue
    raw_date = product.get("expiry") or product.get("expiry_date")
    if raw_date:
        try:
            day = date.fromisoformat(str(raw_date)[:10])
            return datetime.combine(day, day_time(17, 30), tzinfo=IST)
        except ValueError:
            pass
    return None


def current_price(asset: str, tickers: dict[str, dict[str, Any]]) -> float:
    for ticker in tickers.values():
        value = ticker.get("spot_price") or ticker.get("underlying_price")
        if value not in (None, "", 0, "0"):
            return float(value)
    data = request_api("GET", f"/v2/tickers/{asset}USD")
    ticker = data.get("result") or {}
    value = ticker.get("spot_price") or ticker.get("mark_price") or ticker.get("close")
    if value in (None, ""):
        raise RuntimeError(f"Delta did not return a current {asset} price.")
    return float(value)


def choose_contract(asset: str, direction: str, price: float,
                    products: list[dict[str, Any]], ticks: dict[str, dict[str, Any]],
                    selected_strike: float | None = None) -> dict[str, Any]:
    now = datetime.now(IST)
    expiring = [(expiry_value(p), p) for p in products]
    expiring = [(e, p) for e, p in expiring if e and e > now]
    if not expiring:
        raise RuntimeError(f"No live {asset} option expiry was returned by Delta.")
    nearest = min(e for e, _ in expiring)
    premium_floor = 100.0 if asset == "BTC" else 3.0
    wanted = "put_options" if direction == "bullish" else "call_options"
    minimum_gap = 0.01
    candidates = []
    for expiry, product in expiring:
        if expiry.date() != nearest.date() or product.get("contract_type") != wanted:
            continue
        symbol = str(product.get("symbol", ""))
        ticker = ticks.get(symbol, {})
        try:
            strike = float(product.get("strike_price"))
            premium_raw = ticker.get("close") or (ticker.get("quotes") or {}).get("best_bid")
            premium = float(premium_raw)
        except (TypeError, ValueError):
            continue
        is_otm = strike < price if direction == "bullish" else strike > price
        is_automatic_distance_ok = (
            strike <= price * (1 - minimum_gap) if direction == "bullish"
            else strike >= price * (1 + minimum_gap)
        )
        if selected_strike is not None:
            selected_and_otm = abs(strike - selected_strike) < 1e-9 and is_otm
            if selected_and_otm and ticker.get("quotes", {}).get("best_bid") is not None:
                candidates.append((abs(price - strike), product, ticker, strike, premium, expiry))
        elif is_automatic_distance_ok and premium > premium_floor and ticker.get("quotes", {}).get("best_bid") is not None:
            candidates.append((abs(price - strike), product, ticker, strike, premium, expiry))
    if not candidates:
        if selected_strike is not None:
            raise RuntimeError(f"Selected {asset} strike {selected_strike:g} is not an available OTM {wanted} contract for the nearest expiry. Refresh the dashboard strike list or select Automatic.")
        raise RuntimeError(f"No nearest-expiry {asset} {wanted} contract is at least 1% OTM with last premium above {premium_floor:g}.")
    # Manual selection bypasses both the 1% gap and premium floor; automatic
    # selection keeps the existing farther-OTM premium-filter behavior.
    _, product, ticker, strike, premium, expiry = (
        candidates[0] if selected_strike is not None
        else max(candidates, key=lambda row: row[0])
    )
    return {"asset": asset, "symbol": product["symbol"], "product_id": int(product["id"]),
            "contract_type": wanted, "strike": strike, "last_premium": premium,
            "expiry": expiry.isoformat(), "tick_size": str(product.get("tick_size", "0.01")),
            "contract_value": str(product.get("contract_value", ""))}


def selected_strike(asset: str, direction: str) -> float | None:
    try:
        saved = json.loads(STRIKE_SELECTION_PATH.read_text(encoding="utf-8"))
        key = "put" if direction == "bullish" else "call"
        value = (saved.get(asset) or {}).get(key)
        return float(value) if value not in (None, "") else None
    except (OSError, ValueError, TypeError, AttributeError):
        return None


def order(product: dict[str, Any], side: str, size: int, tag: str,
          reduce_only: bool = False) -> dict[str, Any]:
    body = {"product_id": product["product_id"], "size": int(size), "side": side,
            "order_type": "market_order", "time_in_force": "ioc",
            "reduce_only": reduce_only or tag.startswith(("target-", "expiry-", "maxloss-close-")),
            "client_order_id": f"optbot-{tag}-{int(time.time())}-{uuid.uuid4().hex[:6]}"[:32]}
    data = request_api("POST", "/v2/orders", body=body, auth=True)
    result = data.get("result") or {}
    if not result.get("id"):
        raise RuntimeError(f"Delta did not return an order ID for {product['symbol']}.")
    return {"id": result.get("id"), "created_at": time.time(), "product": product,
            "side": side, "size": size, "order_type": "market_order", "tag": tag,
            "state": result.get("state"), "unfilled_size": result.get("unfilled_size"),
            "average_fill_price": result.get("average_fill_price")}


def place_stop_limit_order(product: dict[str, Any], side: str, size: int, tag: str,
                           stop_price: float, limit_price: float) -> dict[str, Any]:
    """Place a GTC stop-limit order for the futures hedge leg."""
    client_id = f"optbot-{tag}-{int(time.time())}-{uuid.uuid4().hex[:6]}"[:32]
    body = {"product_id": product["product_id"], "size": int(size), "side": side,
            "order_type": "limit_order", "stop_order_type": "stop_loss_order",
            "stop_price": str(stop_price), "limit_price": str(limit_price),
            "stop_trigger_method": "last_traded_price", "time_in_force": "gtc",
            "reduce_only": False, "client_order_id": client_id}
    data = request_api("POST", "/v2/orders", body=body, auth=True)
    result = data.get("result") or {}
    if not result.get("id"):
        raise RuntimeError(f"Delta did not return a stop-limit order ID for {product['symbol']}.")
    return {**result, "id": result["id"], "created_at": time.time(), "product": product,
            "side": side, "size": int(size), "order_type": "stop_limit_order", "tag": tag,
            "stop_price": str(stop_price), "limit_price": str(limit_price)}


def get_order(order_id: Any, product_id: int) -> dict[str, Any]:
    return request_api("GET", f"/v2/orders/{order_id}", {"product_id": product_id}, auth=True).get("result") or {}


def order_product_id(order_info: dict[str, Any]) -> int:
    product = order_info.get("product") or {}
    product_id = order_info.get("product_id") or product.get("product_id") or product.get("id")
    if product_id is None:
        raise RuntimeError("Delta order response did not include its product ID.")
    return int(product_id)


def cancel(order_info: dict[str, Any]) -> None:
    request_api("DELETE", "/v2/orders", body={"id": order_info["id"], "product_id": order_product_id(order_info)}, auth=True)


def place_market_order(product: dict[str, Any], side: str, size: int, tag: str,
                       state: dict[str, Any]) -> dict[str, Any]:
    """Submit one immediate market IOC order; never post or reprice a limit."""
    key = f"pending_{tag}"
    result = state.get(key)
    if result:
        if result.get("order_type") != "market_order" or not result.get("id"):
            raise RuntimeError(f"{tag} has an unresolved prior order; check Delta before another submission.")
        order_result = get_order(result["id"], int(product["product_id"]))
        result.update(order_result)
    else:
        result = order(product, side, size, tag,
                       reduce_only=tag.startswith("target-") or tag.startswith("expiry-"))
        state[key] = result
        save_state(state)
    order_state = str(result.get("state") or "").lower()
    if order_state not in ("closed", "filled", "completed", "cancelled", "rejected", "expired"):
        order_result = get_order(result["id"], int(product["product_id"]))
        result.update(order_result)
        result["order_type"] = "market_order"
        state[key] = result
        order_state = str(result.get("state") or "").lower()
    if order_state not in ("closed", "filled", "completed", "cancelled", "rejected", "expired"):
        save_state(state)
        raise RuntimeError(f"{tag} market order status is {order_state or 'unknown'}; check Delta before retrying.")
    state.pop(key, None)
    save_state(state)
    requested = int(size)
    unfilled = result.get("unfilled_size")
    try:
        if unfilled not in (None, ""):
            filled_size = max(0, requested - int(unfilled))
        elif order_state in ("cancelled", "rejected", "expired"):
            filled_size = 0
        else:
            filled_size = requested
    except (TypeError, ValueError):
        filled_size = requested
    if filled_size <= 0:
        raise RuntimeError(f"{tag} market IOC did not fill; no limit order was placed.")
    if filled_size < requested:
        log.warning("%s market IOC partially filled: %d of %d lots.", tag, filled_size, requested)
    result["filled_size"] = filled_size
    return result


def future_product(asset: str) -> dict[str, Any]:
    data = request_api("GET", f"/v2/products/{asset}USD")
    p = data.get("result") or {}
    if not p:
        raise RuntimeError(f"Could not resolve {asset}USD perpetual.")
    return {"symbol": p["symbol"], "product_id": int(p["id"]),
            "tick_size": str(p.get("tick_size", "0.01")),
            "contract_type": str(p.get("contract_type", "perpetual_futures")),
            "contract_value": str(p.get("contract_value", ""))}


def option_hedge_product(asset: str, option_type: str, strike: float,
                         expiry: datetime) -> dict[str, Any]:
    products, _ = get_products_and_tickers(asset)
    next_expiries = [
        e for p in products
        if (e := expiry_value(p)) is not None and e.date() > expiry.date()
    ]
    if not next_expiries:
        raise RuntimeError(f"Delta has no option expiry after {expiry.date()} for {asset} hedge.")
    next_expiry = min(next_expiries)
    matches = []
    for p in products:
        e = expiry_value(p)
        if not e or e.date() != next_expiry.date() or p.get("contract_type") != option_type:
            continue
        try:
            same_strike = abs(float(p.get("strike_price")) - strike) < 1e-9
        except (TypeError, ValueError):
            same_strike = False
        if same_strike:
            matches.append(p)
    if not matches:
        raise RuntimeError(f"Delta has no same-expiry, same-strike {option_type} hedge for {asset}.")
    p = matches[0]
    return {"symbol": p["symbol"], "product_id": int(p["id"]),
            "tick_size": str(p.get("tick_size", "0.01")),
            "contract_type": str(p.get("contract_type", "perpetual_futures")),
            "expiry": next_expiry.isoformat(), "strike": strike,
            "contract_value": str(p.get("contract_value", ""))}


def stop_filled_size(order_info: dict[str, Any]) -> int:
    """Read cumulative fills from a Delta order response without assuming state means filled."""
    try:
        requested = int(order_info.get("size", 0))
        unfilled = order_info.get("unfilled_size")
        if unfilled not in (None, ""):
            return max(0, min(requested, requested - int(unfilled)))
        if str(order_info.get("state", "")).lower() in ("closed", "filled", "completed"):
            return requested
    except (TypeError, ValueError):
        pass
    return 0


def refresh_hedge_stop(trade: dict[str, Any]) -> int:
    stop = trade["hedge_stop_order"]
    product_id = order_product_id(stop)
    product = stop.get("product") or {}
    product_symbol = product.get("symbol") or stop.get("product_symbol")
    tick_size = product.get("tick_size", "0.01")
    result = get_order(stop["id"], product_id)
    stop.update(result)
    stop["order_type"] = "stop_limit_order"
    stop["product"] = {"product_id": product_id, "symbol": product_symbol, "tick_size": tick_size}
    trade["hedge_stop_order"] = stop
    trade["future_filled_size"] = max(int(trade.get("future_filled_size", 0)), stop_filled_size(stop))
    return int(trade["future_filled_size"])


def hedge_stop_prices(asset: str, direction: str, strike: float) -> tuple[str, float, float]:
    """Return futures side, trigger, and limit. ETH gap is $1; BTC gap is $10."""
    distance = 10 if asset == "ETH" else 100
    gap = 1 if asset == "ETH" else 10
    if direction == "bearish":  # short call: buy futures if price rises toward strike
        limit_price = strike - distance
        return "buy", limit_price - gap, limit_price
    # short put: sell futures if price falls toward strike
    limit_price = strike + distance
    return "sell", limit_price + gap, limit_price


def live_hedged_positions(trade: dict[str, Any], require_all: bool = True
                          ) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """Return Delta's current positions and top-of-book quotes for the three legs."""
    products = {
        "short_option": trade.get("option") or {},
        "future": trade.get("future") or {},
        "hedge_option": trade.get("hedge_option") or {},
    }
    if any(not product.get("product_id") or not product.get("symbol") for product in products.values()):
        raise RuntimeError("The three-leg hedge product details are incomplete; payoff check is paused.")
    ids = ",".join(str(product["product_id"]) for product in products.values())
    payload = request_api("GET", "/v2/positions/margined", {"product_ids": ids}, auth=True)
    rows = payload.get("result") or []
    by_symbol = {str(row.get("product_symbol")): row for row in rows if row.get("product_symbol")}
    positions: dict[str, dict[str, Any]] = {}
    for name, product in products.items():
        position = by_symbol.get(str(product["symbol"]))
        if not position or not int(float(position.get("size", 0) or 0)):
            if not require_all:
                continue
            raise RuntimeError(f"Delta does not confirm the {name.replace('_', ' ')} leg open yet.")
        positions[name] = position
    symbols = ",".join(str(products[name]["symbol"]) for name in positions)
    tickers: dict[str, dict[str, Any]] = {}
    if symbols:
        tick_payload = request_api("GET", f"/v2/tickers/{symbols}")
        result = tick_payload.get("result") or []
        tick_rows = [result] if isinstance(result, dict) else result
        tickers = {str(row.get("symbol")): row for row in tick_rows if row.get("symbol")}
    return positions, tickers


def payoff_risk_metrics(trade: dict[str, Any], positions: dict[str, dict[str, Any]],
                        tickers: dict[str, dict[str, Any]]) -> tuple[float, float]:
    """Return executable current P&L and worst expiry payoff for the three legs."""
    products = {
        "short_option": trade.get("option") or {},
        "future": trade.get("future") or {},
        "hedge_option": trade.get("hedge_option") or {},
    }
    legs: list[tuple[int, float, float, str, float]] = []
    current_pnl = 0.0
    strikes: list[float] = []
    high_tail_slope = 0.0
    for name, product in products.items():
        symbol = str(product["symbol"])
        position = positions[name]
        signed_size = int(float(position.get("size", 0)))
        entry = float(position.get("entry_price"))
        metadata = position.get("product") or {}
        contract_value = float(metadata.get("contract_value") or product.get("contract_value") or 0)
        if contract_value <= 0:
            raise RuntimeError(f"Delta did not provide a usable contract value for {symbol}.")
        ticker = tickers.get(symbol) or {}
        quotes = ticker.get("quotes") or {}
        exit_quote = quotes.get("best_ask" if signed_size < 0 else "best_bid")
        if exit_quote in (None, "", 0, "0"):
            raise RuntimeError(f"Delta did not provide the executable close quote for {symbol}.")
        current_pnl += (float(exit_quote) - entry) * signed_size * contract_value
        contract_type = str(metadata.get("contract_type") or product.get("contract_type") or "")
        strike_raw = metadata.get("strike_price", product.get("strike"))
        strike = float(strike_raw) if strike_raw not in (None, "") else 0.0
        if contract_type in ("call_options", "put_options"):
            if strike <= 0:
                raise RuntimeError(f"Delta did not provide a strike for {symbol} payoff analysis.")
            strikes.append(strike)
        elif contract_type not in ("futures", "perpetual_futures"):
            raise RuntimeError(f"Unsupported product type for payoff analysis: {contract_type or symbol}.")
        if contract_type in ("perpetual_futures", "futures") or contract_type == "call_options":
            high_tail_slope += signed_size * contract_value
        legs.append((signed_size, entry, contract_value, contract_type, strike))

    if not strikes:
        raise RuntimeError("The hedged options have no payoff strike to analyze.")
    max_strike = max(strikes)
    # Expiry payoff is piecewise linear, so check zero and each option kink.
    scenario_prices = {0.0, max_strike}
    for strike in strikes:
        scenario_prices.add(strike)
        scenario_prices.add(max(0.0, strike - max(0.01, strike * 1e-8)))
        scenario_prices.add(strike + max(0.01, strike * 1e-8))
    scenario_prices.add(max_strike * 2 + 1.0)

    def pnl_at_expiry(underlying: float) -> float:
        result = 0.0
        for signed_size, entry, contract_value, contract_type, strike in legs:
            if contract_type in ("futures", "perpetual_futures"):
                result += (underlying - entry) * signed_size * contract_value
            elif contract_type == "call_options":
                result += (max(underlying - strike, 0.0) - entry) * signed_size * contract_value
            elif contract_type == "put_options":
                result += (max(strike - underlying, 0.0) - entry) * signed_size * contract_value
        return result

    if high_tail_slope < -1e-9:
        raise RuntimeError("The three-leg payoff has unbounded loss above the highest strike; automatic max-loss comparison is disabled.")
    max_loss_pnl = min(pnl_at_expiry(price) for price in scenario_prices)
    return current_pnl, max_loss_pnl


def close_hedged_trade_for_payoff_loss(asset: str, trade: dict[str, Any], state: dict[str, Any],
                                       positions: dict[str, dict[str, Any]]) -> bool:
    """Reduce-only market-close all three legs, resuming safely after partial fills."""
    names = ("short_option", "future", "hedge_option")
    products = {
        "short_option": trade["option"],
        "future": trade["future"],
        "hedge_option": trade["hedge_option"],
    }
    remaining = trade.setdefault("payoff_close_remaining", {
        name: abs(int(float((positions.get(name) or {}).get("size", 0)))) for name in names
    })
    trade["phase"] = "payoff_loss_close_pending"
    save_state(state)
    for name in names:
        quantity = int(remaining.get(name, 0))
        if quantity <= 0:
            continue
        position = positions.get(name)
        if not position:
            remaining[name] = 0
            save_state(state)
            continue
        signed_size = int(float(position.get("size", 0)))
        if not signed_size:
            remaining[name] = 0
            save_state(state)
            continue
        quantity = min(quantity, abs(signed_size))
        side = "buy" if signed_size < 0 else "sell"
        execution = place_market_order(
            products[name], side, quantity, f"maxloss-close-{asset}-{name}", state
        )
        remaining[name] = max(0, quantity - int(execution["filled_size"]))
        save_state(state)
    if all(int(remaining.get(name, 0)) <= 0 for name in names):
        state.setdefault("trades", {}).pop(asset, None)
        save_state(state)
        status("OK", f"{asset}: all three hedge legs market-closed after the 30-minute payoff max-loss threshold.")
        return True
    return False


def run_asset(asset: str, timeframe: str, state: dict[str, Any]) -> None:
    state.setdefault("carry_hedges", [])
    state.setdefault("last_entry_dates", {})
    now = datetime.now(IST)
    carry_hedges = state["carry_hedges"]
    retained = []
    for carry in carry_hedges:
        if carry.get("asset") != asset:
            retained.append(carry)
            continue
        expiry_raw = (carry.get("option") or {}).get("expiry")
        try:
            carry_expiry = datetime.fromisoformat(expiry_raw)
            if carry_expiry.tzinfo is None:
                carry_expiry = carry_expiry.replace(tzinfo=IST)
        except (TypeError, ValueError):
            retained.append(carry)
            continue
        if now < carry_expiry:
            retained.append(carry)
        else:
            status("OK", f"{asset}: carried next-expiry hedge reached expiry and was removed from tracking.")
    if len(retained) != len(carry_hedges):
        state["carry_hedges"] = retained
        save_state(state)

    trade = state.get("trades", {}).get(asset)
    try:
        frame = candles(asset, timeframe)
        latest = frame.iloc[-1]
        direction = "bullish" if float(latest.ema9) > float(latest.ema21) else "bearish"
        state.setdefault("trends", {})[asset] = {
            "direction": direction, "ema9": float(latest.ema9), "ema21": float(latest.ema21),
            "candle_time": int(latest.time), "updated_at": datetime.now(IST).isoformat(),
        }
        save_state(state)
    except Exception as exc:
        log.warning("Could not refresh %s EMA status: %s", asset, exc)
        frame = None
    products, ticks = get_products_and_tickers(asset)
    spot = current_price(asset, ticks)
    if trade:
        if trade.get("phase") == "closed_externally":
            now = datetime.now(IST)
            after_expiry_open = (now.hour, now.minute) >= (17, 31)
            if frame is None and not after_expiry_open:
                return
            if not after_expiry_open and frame is not None:
                current_direction = "bullish" if float(frame.iloc[-1].ema9) > float(frame.iloc[-1].ema21) else "bearish"
                if current_direction == trade.get("direction"):
                    return
            state.setdefault("trades", {}).pop(asset, None)
            save_state(state)
            return
    if trade:
        if trade.get("phase") == "hedge_only":
            hedge_option = trade.get("hedge_option") or {}
            hedge_size = int(trade.get("option_hedge_filled_size", 0))
            if hedge_option and hedge_size > 0:
                existing = {str((item.get("option") or {}).get("symbol")) for item in state["carry_hedges"]}
                if str(hedge_option.get("symbol")) not in existing:
                    state["carry_hedges"].append({
                        "asset": asset, "option": hedge_option, "lots": hedge_size,
                        "entry_price": trade.get("hedge_option_entry_price"),
                        "carried_at": trade.get("short_option_settled_at") or now.isoformat(),
                    })
            state.setdefault("trades", {}).pop(asset, None)
            save_state(state)
            return
        latest_premium = ticks.get(trade["option"]["symbol"], {}).get("close")
        if latest_premium not in (None, "", 0, "0"):
            trade["last_premium"] = float(latest_premium)
            save_state(state)
        expiry = datetime.fromisoformat(trade["option"]["expiry"])
        if trade.get("phase") == "payoff_loss_close_pending":
            positions, _ = live_hedged_positions(trade, require_all=False)
            close_hedged_trade_for_payoff_loss(asset, trade, state, positions)
            return
        if trade.get("hedge_open") and trade.get("hedge_time"):
            hedged_at = datetime.fromisoformat(trade["hedge_time"])
            if hedged_at.tzinfo is None:
                hedged_at = hedged_at.replace(tzinfo=IST)
            if (datetime.now(IST) - hedged_at).total_seconds() >= 30 * 60:
                positions, live_tickers = live_hedged_positions(trade, require_all=False)
                if not positions:
                    trade["phase"] = "closed_externally"
                    trade["hedge_open"] = False
                    trade["closed_externally_at"] = datetime.now(IST).isoformat()
                    save_state(state)
                    status("OK", f"{asset}: Delta confirms the dashboard trade is already closed; no replacement entry will be opened.")
                    return
                if len(positions) != 3:
                    raise RuntimeError(f"Delta shows only {len(positions)} of the three hedge legs open; payoff check paused for manual reconciliation.")
                current_pnl, max_loss_pnl = payoff_risk_metrics(trade, positions, live_tickers)
                trade["payoff_review"] = {
                    "reviewed_at": datetime.now(IST).isoformat(),
                    "current_pnl": current_pnl,
                    "max_loss_pnl": max_loss_pnl,
                }
                save_state(state)
                if current_pnl <= max_loss_pnl:
                    log.info("TRADE_EVENT|%s|%s 30-minute payoff maximum-loss threshold", datetime.now(IST).strftime("%H:%M:%S"), asset.lower())
                    status("OK", f"{asset}: 30-minute payoff max-loss threshold reached; closing all three legs at market.")
                    close_hedged_trade_for_payoff_loss(asset, trade, state, positions)
                    return
        if trade.get("phase") == "entry_pending":
            execution = place_market_order(trade["option"], "sell", int(trade["lots"]), f"entry-{asset}", state)
            filled_size = int(execution["filled_size"])
            if filled_size:
                trade["lots"] = filled_size
                if execution.get("average_fill_price") not in (None, ""):
                    trade["entry_premium"] = float(execution["average_fill_price"])
                trade["phase"] = "short_open"
                trade["filled_at"] = datetime.now(IST).isoformat()
                save_state(state)
            return
        if trade.get("phase") == "target_pending":
            stop = trade.get("hedge_stop_order")
            if stop and not trade.get("hedge_stop_cancelled"):
                try:
                    if str(stop.get("state", "")).lower() not in ("closed", "cancelled", "rejected", "expired"):
                        cancel(stop)
                    stop.update(get_order(stop["id"], order_product_id(stop)))
                    stop["order_type"] = "stop_limit_order"
                    trade["future_filled_size"] = max(int(trade.get("future_filled_size", 0)), stop_filled_size(stop))
                    if trade["future_filled_size"] > 0:
                        trade["phase"] = "short_open"
                        save_state(state)
                        return
                    if str(stop.get("state", "")).lower() not in ("cancelled", "rejected", "expired"):
                        return
                    trade["hedge_stop_cancelled"] = True
                    save_state(state)
                except Exception:
                    log.exception("Could not confirm %s stop cancellation before target close.", asset)
                    return
            execution = place_market_order(trade["option"], "buy", int(trade["lots"]), f"target-{asset}", state)
            remaining = int(trade["lots"]) - int(execution["filled_size"])
            if remaining <= 0:
                state["trades"].pop(asset, None)
            else:
                trade["lots"] = remaining
                trade["phase"] = "short_open"
            save_state(state)
            return
        if trade.get("hedge_open"):
            if datetime.now(IST) >= expiry:
                if trade.get("future"):
                    p = trade["future"]
                    future_lots = int(trade.get("future_lots", trade["lots"]))
                    execution = place_market_order(p, "sell" if trade["future_side"] == "buy" else "buy",
                                                   future_lots, f"expiry-{asset}", state)
                    remaining = future_lots - int(execution["filled_size"])
                    trade["future_lots"] = remaining
                    if remaining <= 0:
                        trade["future"] = None
                if not trade.get("future"):
                    hedge_option = trade.get("hedge_option") or {}
                    hedge_size = int(trade.get("option_hedge_filled_size", 0))
                    if hedge_option and hedge_size > 0:
                        state["carry_hedges"].append({
                            "asset": asset, "option": hedge_option, "lots": hedge_size,
                            "entry_price": trade.get("hedge_option_entry_price"),
                            "carried_at": datetime.now(IST).isoformat(),
                        })
                    state.setdefault("trades", {}).pop(asset, None)
                    save_state(state)
            return
        if datetime.now(IST) >= expiry:
            stop = trade.get("hedge_stop_order")
            if stop:
                if str(stop.get("state", "")).lower() not in ("closed", "cancelled", "rejected", "expired"):
                    cancel(stop)
                stop.update(get_order(stop["id"], order_product_id(stop)))
                stop["order_type"] = "stop_limit_order"
                filled = max(int(trade.get("future_filled_size", 0)), stop_filled_size(stop))
                option_filled = int(trade.get("option_hedge_filled_size", 0))
                if filled > option_filled and trade.get("hedge_option"):
                    execution = place_market_order(trade["hedge_option"], "buy", filled - option_filled,
                                                   f"option-hedge-{asset}", state)
                    trade["option_hedge_filled_size"] = option_filled + int(execution["filled_size"])
                if filled > 0:
                    trade["future_filled_size"] = filled
                    trade["future_lots"] = min(filled, int(trade["option_hedge_filled_size"]))
                    trade["hedge_open"] = trade["future_lots"] > 0
                    if trade["hedge_open"]:
                        trade["phase"] = "hedged"
                        save_state(state)
                        return
            state["trades"].pop(asset, None)
            save_state(state)
            return
        # Refresh the stop-limit hedge first. Buy the matching option only for
        # futures contracts that Delta confirms as filled.
        if trade.get("hedge_stop_order") and not trade.get("hedge_stop_cancelled"):
            future_filled = refresh_hedge_stop(trade)
            option_filled = int(trade.get("option_hedge_filled_size", 0))
            if future_filled > option_filled:
                hedge_option = trade["hedge_option"]
                execution = place_market_order(hedge_option, "buy", future_filled - option_filled,
                                               f"option-hedge-{asset}", state)
                trade["option_hedge_filled_size"] = option_filled + int(execution["filled_size"])
                if execution.get("average_fill_price") not in (None, ""):
                    trade["hedge_option_entry_price"] = float(execution["average_fill_price"])
                save_state(state)
            stop_state = str(trade["hedge_stop_order"].get("state", "")).lower()
            if (future_filled >= int(trade["lots"]) and
                    int(trade.get("option_hedge_filled_size", 0)) >= int(trade["lots"])):
                trade.update({"hedge_open": True, "phase": "hedged",
                              "hedge_time": trade.get("hedge_time") or datetime.now(IST).isoformat(),
                              "future_lots": future_filled})
                save_state(state)
                return
            if stop_state in ("cancelled", "rejected", "expired") and not trade.get("hedge_stop_cancelled"):
                remaining_future = max(0, int(trade["lots"]) - future_filled)
                if remaining_future:
                    replacement = place_stop_limit_order(
                        trade["future"], trade["future_side"], remaining_future,
                        f"future-stop-{asset}", float(trade["hedge_stop_price"]),
                        float(trade["hedge_limit_price"]))
                    trade["hedge_stop_order"] = replacement
                    trade["hedge_stop_placed_at"] = datetime.now(IST).isoformat()
                    save_state(state)
                    return
            if future_filled > 0:
                trade["phase"] = "hedge_filling" if stop_state in ("open", "pending") else "hedge_partial"
                save_state(state)
                return

        # The 80% decay target applies only while no futures hedge has filled.
        last = ticks.get(trade["option"]["symbol"], {}).get("close")
        if last not in (None, "", 0, "0") and float(last) <= float(trade["entry_premium"]) * 0.2:
            if trade.get("hedge_stop_order") and not trade.get("hedge_stop_cancelled"):
                try:
                    cancel(trade["hedge_stop_order"])
                    refreshed = get_order(trade["hedge_stop_order"]["id"],
                                          order_product_id(trade["hedge_stop_order"]))
                    trade["hedge_stop_order"].update(refreshed)
                    trade["hedge_stop_order"]["order_type"] = "stop_limit_order"
                    trade["future_filled_size"] = max(int(trade.get("future_filled_size", 0)),
                                                       stop_filled_size(trade["hedge_stop_order"]))
                except Exception:
                    log.exception("Could not confirm cancellation of %s hedge stop; target close is held for safety.", asset)
                    return
                if int(trade.get("future_filled_size", 0)) > 0:
                    return
                if str(trade["hedge_stop_order"].get("state", "")).lower() not in ("cancelled", "rejected", "expired"):
                    return
                trade["hedge_stop_cancelled"] = True
                save_state(state)
            trade["phase"] = "target_pending"
            save_state(state)
            execution = place_market_order(trade["option"], "buy", int(trade["lots"]), f"target-{asset}", state)
            remaining = int(trade["lots"]) - int(execution["filled_size"])
            if remaining <= 0:
                state["trades"].pop(asset, None)
            else:
                trade["lots"] = remaining
                trade["phase"] = "short_open"
            save_state(state)
            return

        # Submit the futures stop-limit 10 seconds after the short option is
        # confirmed filled. The stop is held open until it fills or the target
        # closes the short option.
        if (not trade.get("hedge_stop_order") and not trade.get("hedge_stop_cancelled") and
                trade.get("filled_at")):
            filled_at = datetime.fromisoformat(trade["filled_at"])
            if filled_at.tzinfo is None:
                filled_at = filled_at.replace(tzinfo=IST)
            if (datetime.now(IST) - filled_at).total_seconds() >= 10:
                future = future_product(asset)
                opposite_type = "call_options" if trade["direction"] == "bullish" else "put_options"
                hedge_option = option_hedge_product(asset, opposite_type,
                                                    float(trade["option"]["strike"]), expiry)
                future_side, stop_price, limit_price = hedge_stop_prices(
                    asset, trade["direction"], float(trade["option"]["strike"]))
                trade.update({"future": future, "future_side": future_side,
                              "hedge_option": hedge_option, "hedge_option_type": opposite_type,
                              "hedge_stop_price": stop_price, "hedge_limit_price": limit_price,
                              "phase": "hedge_stop_pending"})
                save_state(state)
                stop_order = place_stop_limit_order(future, future_side, int(trade["lots"]),
                                                    f"future-stop-{asset}", stop_price, limit_price)
                trade["hedge_stop_order"] = stop_order
                trade["hedge_stop_placed_at"] = datetime.now(IST).isoformat()
                trade["phase"] = "hedge_stop_pending"
                save_state(state)
        return

    if frame is None:
        raise RuntimeError(f"Could not read completed {timeframe} EMA candles for {asset}.")
    now = datetime.now(IST)
    if (now.hour, now.minute) < (17, 31):
        status("OK", f"{asset}: waiting for the scheduled 5:31 PM IST expiry-cycle entry.")
        return
    if state["last_entry_dates"].get(asset) == now.date().isoformat():
        status("OK", f"{asset}: today’s 5:31 PM IST entry has already been submitted.")
        return
    latest = frame.iloc[-1]
    direction = "bullish" if float(latest.ema9) > float(latest.ema21) else "bearish"
    manual_strike = selected_strike(asset, direction)
    option = choose_contract(asset, direction, spot, products, ticks, manual_strike)
    status("OK", f"{asset}: {direction} EMA 9/21; selected {option['symbol']} at last premium {option['last_premium']}")
    state.setdefault("trades", {})[asset] = {
        "asset": asset, "direction": direction, "option": option, "lots": LOTS,
        "entry_premium": option["last_premium"], "phase": "entry_pending",
        "created_at": datetime.now(IST).isoformat(),
    }
    state["last_entry_dates"][asset] = now.date().isoformat()
    save_state(state)
    execution = place_market_order(option, "sell", LOTS, f"entry-{asset}", state)
    filled_size = int(execution["filled_size"])
    if filled_size:
        state["trades"][asset]["lots"] = filled_size
        if execution.get("average_fill_price") not in (None, ""):
            state["trades"][asset]["entry_premium"] = float(execution["average_fill_price"])
        state["trades"][asset]["phase"] = "short_open"
        state["trades"][asset]["filled_at"] = datetime.now(IST).isoformat()
        save_state(state)


def stop_handler(*_: Any) -> None:
    global STOP
    STOP = True


def asset_loop(asset: str, state: dict[str, Any]) -> None:
    while not STOP:
        try:
            if LIVE:
                run_asset(asset, TIMEFRAME, state)
            else:
                status("PAUSED", "ENABLE_LIVE_TRADING is false; no orders can be placed.")
        except Exception as exc:
            log.exception("%s strategy loop error; it will retry.", asset)
            status("RETRYING", f"{asset}: {exc}")
        time.sleep(POLL)


def main() -> None:
    if TIMEFRAME not in TF_SECONDS:
        raise ValueError("TIMEFRAME must be 10m, 15m, 30m, 1h or 4h.")
    if any(s not in ("BTC", "ETH") for s in SYMBOLS) or not SYMBOLS:
        raise ValueError("TRADE_SYMBOLS can contain BTC and/or ETH only.")
    if LOTS < 1:
        raise ValueError("LOTS_PER_SEGMENT must be positive.")
    if not API_KEY or not API_SECRET:
        raise RuntimeError("Delta API credentials are missing.")
    signal.signal(signal.SIGTERM, stop_handler)
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, stop_handler)
    state = load_state()
    state.setdefault("trades", {})
    status("OK", "Bot started; waiting for completed-candle EMA 9/21 state.")
    workers = [threading.Thread(target=asset_loop, args=(asset, state), name=f"{asset}-strategy", daemon=True)
               for asset in SYMBOLS]
    for worker in workers:
        worker.start()
    while not STOP:
        time.sleep(1)
    for worker in workers:
        worker.join(timeout=15)
    for key, pending in list(state.items()):
        if key.startswith("pending_") and isinstance(pending, dict) and pending.get("id"):
            try:
                cancel(pending)
            except Exception as exc:
                log.warning("Could not cancel unresolved market IOC order %s while stopping: %s", pending.get("id"), exc)
            state.pop(key, None)
    # A stopped bot must not leave an unmonitored futures stop that could open
    # a hedge without its matching option leg. Cancel it and hedge any fill
    # that raced with cancellation before leaving positions open.
    for asset, trade in list((state.get("trades") or {}).items()):
        stop = trade.get("hedge_stop_order")
        if not stop or trade.get("hedge_open") or not LIVE:
            continue
        try:
            if str(stop.get("state", "")).lower() not in ("closed", "cancelled", "rejected", "expired"):
                cancel(stop)
            stop.update(get_order(stop["id"], order_product_id(stop)))
            stop["order_type"] = "stop_limit_order"
            filled = max(int(trade.get("future_filled_size", 0)), stop_filled_size(stop))
            option_filled = int(trade.get("option_hedge_filled_size", 0))
            if filled > option_filled and trade.get("hedge_option"):
                execution = place_market_order(trade["hedge_option"], "buy", filled - option_filled,
                                               f"option-hedge-{asset}", state)
                trade["option_hedge_filled_size"] = option_filled + int(execution["filled_size"])
            trade["future_filled_size"] = filled
            if filled >= int(trade["lots"]) and int(trade.get("option_hedge_filled_size", 0)) >= int(trade["lots"]):
                trade["hedge_open"] = True
                trade["phase"] = "hedged"
                trade["future_lots"] = filled
            else:
                trade["phase"] = "short_open"
            save_state(state)
        except Exception as exc:
            log.exception("Could not cancel/settle %s hedge stop on shutdown: %s", asset, exc)
    save_state(state)
    status("STOPPED", "Stopped by dashboard; open positions are left as they are.")


if __name__ == "__main__":
    main()
