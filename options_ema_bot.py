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
ENTRY_REQUEST_PATH = Path(__file__).with_name(".options_entry_requests.json")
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


def load_entry_requests() -> dict[str, dict[str, Any]]:
    try:
        value = json.loads(ENTRY_REQUEST_PATH.read_text(encoding="utf-8"))
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError):
        return {}


def clear_entry_request(asset: str) -> None:
    requests = load_entry_requests()
    if asset not in requests:
        return
    requests.pop(asset, None)
    temporary = ENTRY_REQUEST_PATH.with_suffix(".tmp")
    temporary.write_text(json.dumps(requests, separators=(",", ":")), encoding="utf-8")
    temporary.replace(ENTRY_REQUEST_PATH)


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
                    selected_strike: float | None = None,
                    selected_sale_expiry: str | None = None
                    ) -> tuple[dict[str, Any], dict[str, Any]]:
    now = datetime.now(IST)
    expiring = [(expiry_value(p), p) for p in products]
    expiring = [(e, p) for e, p in expiring if e and e > now]
    if not expiring:
        raise RuntimeError(f"No live {asset} option expiry was returned by Delta.")
    all_expiries = sorted({e.date() for e, _ in expiring})
    sale_dates = all_expiries[:-1]
    if not sale_dates:
        raise RuntimeError(f"Delta has no sale expiry with a later expiry available to hedge {asset}.")
    nearest_date = sale_dates[0]
    if selected_sale_expiry:
        try:
            sale_date = date.fromisoformat(selected_sale_expiry[:10])
        except ValueError as exc:
            raise RuntimeError("The saved sale expiry is invalid; choose an available sale expiry in the dashboard.") from exc
        if sale_date not in sale_dates:
            if sale_date < nearest_date:
                sale_date = nearest_date
            else:
                raise RuntimeError(f"Selected sale expiry {sale_date.isoformat()} is unavailable; choose an available sale expiry in the dashboard.")
    else:
        sale_date = nearest_date
    hedge_dates = [expiry_date for expiry_date in all_expiries if expiry_date > sale_date]
    if not hedge_dates:
        raise RuntimeError(f"Delta has no later expiry available to hedge the selected {asset} sale expiry.")
    hedge_date = min(hedge_dates)
    premium_floor = 100.0 if asset == "BTC" else 3.0
    wanted = "put_options" if direction == "bullish" else "call_options"
    hedge_type = "call_options" if wanted == "put_options" else "put_options"
    next_expiry = min(e for e, _ in expiring if e.date() == hedge_date)
    next_expiry_by_strike: dict[float, dict[str, Any]] = {}
    for expiry, product in expiring:
        if expiry.date() != hedge_date or product.get("contract_type") != hedge_type:
            continue
        try:
            next_expiry_by_strike[float(product.get("strike_price"))] = product
        except (TypeError, ValueError):
            continue
    minimum_gap = 0.01
    candidates = []
    for expiry, product in expiring:
        if expiry.date() != sale_date or product.get("contract_type") != wanted:
            continue
        symbol = str(product.get("symbol", ""))
        ticker = ticks.get(symbol, {})
        try:
            strike = float(product.get("strike_price"))
            premium_raw = ticker.get("close") or (ticker.get("quotes") or {}).get("best_bid")
            premium = float(premium_raw)
        except (TypeError, ValueError):
            continue
        hedge_product = next_expiry_by_strike.get(strike)
        if hedge_product is None:
            continue
        is_otm = strike < price if direction == "bullish" else strike > price
        is_automatic_distance_ok = (
            strike <= price * (1 - minimum_gap) if direction == "bullish"
            else strike >= price * (1 + minimum_gap)
        )
        if selected_strike is not None:
            if (abs(strike - selected_strike) < 1e-9 and is_otm and
                    ticker.get("quotes", {}).get("best_bid") is not None):
                candidates.append((0.0, abs(price - strike), product, hedge_product,
                                   ticker, strike, premium, expiry))
        elif is_automatic_distance_ok and premium > premium_floor and ticker.get("quotes", {}).get("best_bid") is not None:
            candidates.append((abs(price - strike), abs(price - strike), product,
                               hedge_product, ticker, strike, premium, expiry))
    if not candidates:
        if selected_strike is not None:
            raise RuntimeError(f"The selected {asset} strike {selected_strike:g} is not an OTM contract with a live quote and same-strike hedge in the selected sale expiry and following expiry; no different strike was substituted.")
        raise RuntimeError(f"No {asset} {wanted} strike is available in the selected sale expiry and its following hedge expiry with at least 1% OTM distance and premium above {premium_floor:g}.")
    # Manual selection bypasses both the 1% gap and premium floor; automatic
    # selection keeps the existing farther-OTM premium-filter behavior.
    _, _, product, hedge_product, ticker, strike, premium, expiry = (
        min(candidates, key=lambda row: (row[0], row[1])) if selected_strike is not None
        else max(candidates, key=lambda row: row[0])
    )
    option = {"asset": asset, "symbol": product["symbol"], "product_id": int(product["id"]),
              "contract_type": wanted, "strike": strike, "last_premium": premium,
              "expiry": expiry.isoformat(), "tick_size": str(product.get("tick_size", "0.01")),
              "contract_value": str(product.get("contract_value", ""))}
    hedge = {"asset": asset, "symbol": hedge_product["symbol"],
             "product_id": int(hedge_product["id"]), "contract_type": hedge_type,
             "strike": strike, "expiry": next_expiry.isoformat(),
             "tick_size": str(hedge_product.get("tick_size", "0.01")),
             "contract_value": str(hedge_product.get("contract_value", ""))}
    return option, hedge


def selected_manual_option(asset: str) -> tuple[str, float] | None:
    try:
        saved = json.loads(STRIKE_SELECTION_PATH.read_text(encoding="utf-8"))
        row = saved.get(asset) or {}
        if "kind" in row:
            kind = row.get("kind")
            value = row.get("strike")
        else:
            # Accept the old two-selector file until the dashboard saves the new choice.
            kind = "put" if row.get("put") not in (None, "") else "call"
            value = row.get(kind)
        return (str(kind), float(value)) if kind in ("put", "call") and value not in (None, "") else None
    except (OSError, ValueError, TypeError, AttributeError):
        return None


def selected_sale_expiry(asset: str) -> str | None:
    try:
        saved = json.loads(STRIKE_SELECTION_PATH.read_text(encoding="utf-8"))
        value = saved.get("sale_expiry")
        return str(value) if value not in (None, "", "AUTO") else None
    except (OSError, ValueError, TypeError, AttributeError):
        return None


def order(product: dict[str, Any], side: str, size: int, tag: str,
          reduce_only: bool = False) -> dict[str, Any]:
    body = {"product_id": product["product_id"], "size": int(size), "side": side,
            "order_type": "market_order", "time_in_force": "ioc",
            "reduce_only": reduce_only or tag.startswith(("target-", "expiry-")),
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
    """Resolve an exact-strike option hedge at the next expiry for saved trades."""
    products, _ = get_products_and_tickers(asset)
    next_dates = [e.date() for p in products
                  if (e := expiry_value(p)) is not None and e.date() > expiry.date()]
    if not next_dates:
        raise RuntimeError(f"Delta has no next expiry for the {asset} option hedge.")
    next_date = min(next_dates)
    match = None
    for product in products:
        product_expiry = expiry_value(product)
        try:
            same_strike = abs(float(product.get("strike_price")) - strike) < 1e-9
        except (TypeError, ValueError):
            same_strike = False
        if (product_expiry and product_expiry.date() == next_date
                and product.get("contract_type") == option_type and same_strike):
            match = product
            break
    if match is None:
        raise RuntimeError(f"The saved {asset} sale strike {strike:g} has no matching next-expiry hedge; futures stop was not placed.")
    next_expiry = expiry_value(match)
    return {"asset": asset, "symbol": match["symbol"], "product_id": int(match["id"]),
            "tick_size": str(match.get("tick_size", "0.01")),
            "contract_type": option_type, "expiry": next_expiry.isoformat(),
            "strike": strike, "contract_value": str(match.get("contract_value", ""))}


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
    distance = 7 if asset == "ETH" else 50
    gap = 1 if asset == "ETH" else 10
    if direction == "bearish":  # short call: buy futures if price rises toward strike
        limit_price = strike - distance
        return "buy", limit_price - gap, limit_price
    # short put: sell futures if price falls toward strike
    limit_price = strike + distance
    return "sell", limit_price + gap, limit_price


def live_position_size(product: dict[str, Any]) -> int:
    if not product.get("product_id") or not product.get("symbol"):
        raise RuntimeError("Position check is missing Delta product details.")
    payload = request_api("GET", "/v2/positions/margined",
                          {"product_ids": str(product["product_id"])}, auth=True)
    position = next((row for row in (payload.get("result") or [])
                     if str(row.get("product_symbol")) == str(product["symbol"])), None)
    return int(float((position or {}).get("size", 0) or 0))


def close_expiry_position(product: dict[str, Any], asset: str, tag: str,
                          state: dict[str, Any]) -> int:
    """Reduce-only market-close a live Delta position; return the remaining lots."""
    if not product.get("product_id") or not product.get("symbol"):
        raise RuntimeError(f"{asset}: expiry close is missing product details for {tag}.")
    signed_size = live_position_size(product)
    if signed_size == 0:
        return 0
    execution = place_market_order(product, "buy" if signed_size < 0 else "sell",
                                   abs(signed_size), tag, state)
    return max(0, abs(signed_size) - int(execution["filled_size"]))


def reconcile_manually_closed_trade(asset: str, trade: dict[str, Any],
                                   state: dict[str, Any]) -> bool:
    """Clear stale bot state after its short option was closed directly on Delta."""
    if trade.get("phase") == "entry_pending":
        return False
    if live_position_size(trade.get("option") or {}) != 0:
        return False

    status("OK", f"{asset}: Delta shows the short option was closed outside the bot; clearing the old trade and any remaining hedge legs.")
    trade["phase"] = "external_close_pending"
    save_state(state)
    stop = trade.get("hedge_stop_order")
    if stop:
        try:
            stop_state = str(stop.get("state", "")).lower()
            if stop_state not in ("closed", "cancelled", "rejected", "expired"):
                cancel(stop)
                stop.update(get_order(stop["id"], order_product_id(stop)))
                stop["order_type"] = "stop_limit_order"
            trade["future_filled_size"] = max(
                int(trade.get("future_filled_size", 0)), stop_filled_size(stop))
            if str(stop.get("state", "")).lower() not in ("closed", "cancelled", "rejected", "expired"):
                status("RETRYING", f"{asset}: waiting for Delta to confirm cancellation of its old futures stop.")
                return True
        except Exception:
            log.exception("Could not cancel %s futures stop after external option close.", asset)
            status("RETRYING", f"{asset}: retrying cancellation of the old futures stop.")
            return True

    errors = []
    for key in ("future", "hedge_option"):
        product = trade.get(key)
        if not product:
            continue
        try:
            remaining = close_expiry_position(product, asset, f"external-close-{asset}-{key}", state)
            if remaining == 0:
                trade[key] = None
            else:
                errors.append(f"{key} has {remaining} lots remaining")
        except Exception as exc:
            errors.append(f"{key}: {exc}")
            log.exception("Could not close %s after external option close.", key)
    if errors:
        save_state(state)
        status("RETRYING", f"{asset}: retrying cleanup after manual close ({'; '.join(errors)}).")
        return True
    state.setdefault("trades", {}).pop(asset, None)
    save_state(state)
    status("OK", f"{asset}: manually closed trade reconciled; no stale option or hedge remains in bot state.")
    return True


def close_expiry_hedge_legs(asset: str, trade: dict[str, Any], state: dict[str, Any]) -> bool:
    """At the short option expiry, close any live futures and next-expiry hedge legs."""
    if trade.get("phase") != "expiry_close_pending":
        status("OK", f"{asset}: 5:30 PM IST expiry; market-closing futures and next-expiry hedge.")
    trade["phase"] = "expiry_close_pending"
    save_state(state)
    errors: list[str] = []
    stop = trade.get("hedge_stop_order")
    if stop and str(stop.get("state", "")).lower() not in ("closed", "cancelled", "rejected", "expired"):
        try:
            cancel(stop)
            stop.update(get_order(stop["id"], order_product_id(stop)))
            stop["order_type"] = "stop_limit_order"
            trade["future_filled_size"] = max(int(trade.get("future_filled_size", 0)), stop_filled_size(stop))
            if str(stop.get("state", "")).lower() not in ("cancelled", "rejected", "expired"):
                raise RuntimeError(f"stop-limit is still {stop.get('state', 'unconfirmed')}")
            trade["hedge_stop_cancelled"] = True
            save_state(state)
        except Exception as exc:
            log.exception("%s 5:30 expiry futures stop cancellation failed; it will retry.", asset)
            status("RETRYING", f"{asset}: confirming the futures stop is cancelled before expiry close.")
            return False
    future = trade.get("future") or {}
    if future:
        try:
            remaining = close_expiry_position(future, asset, f"expiry-{asset}-future", state)
            trade["future_lots"] = remaining
            if remaining == 0:
                trade["future"] = None
        except Exception as exc:
            errors.append(f"futures: {exc}")
            log.exception("%s 5:30 expiry futures close failed; it will retry.", asset)
    hedge_option = trade.get("hedge_option") or {}
    if hedge_option:
        try:
            remaining = close_expiry_position(hedge_option, asset, f"expiry-{asset}-hedge", state)
            trade["option_hedge_filled_size"] = remaining
            if remaining == 0:
                trade["hedge_option_closed_at"] = datetime.now(IST).isoformat()
        except Exception as exc:
            errors.append(f"next-expiry hedge: {exc}")
            log.exception("%s 5:30 expiry option hedge close failed; it will retry.", asset)
    save_state(state)
    if errors or trade.get("future") or int(trade.get("option_hedge_filled_size", 0)) > 0:
        status("RETRYING", f"{asset}: retrying the unfilled 5:30 PM expiry close.")
        return False
    state.setdefault("trades", {}).pop(asset, None)
    save_state(state)
    status("OK", f"{asset}: futures and next-expiry hedge closed; expiring option left to Delta settlement.")
    return True


def close_expiring_carry(asset: str, carry: dict[str, Any], state: dict[str, Any]) -> int:
    option = carry.get("option") or {}
    return close_expiry_position(option, asset, f"expiry-{asset}-carry", state)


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
            try:
                remaining = close_expiring_carry(asset, carry, state)
                if remaining > 0:
                    carry["lots"] = remaining
                    retained.append(carry)
                    status("RETRYING", f"{asset}: retrying the remaining carried-hedge expiry close.")
                else:
                    status("OK", f"{asset}: carried next-expiry hedge market-closed at expiry.")
            except Exception:
                retained.append(carry)
                log.exception("%s carried next-expiry hedge close failed; it will retry.", asset)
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
        if reconcile_manually_closed_trade(asset, trade, state):
            return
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
        latest_premium = ticks.get(trade["option"]["symbol"], {}).get("close")
        if latest_premium not in (None, "", 0, "0"):
            trade["last_premium"] = float(latest_premium)
            save_state(state)
        expiry = datetime.fromisoformat(trade["option"]["expiry"])
        if expiry.tzinfo is None:
            expiry = expiry.replace(tzinfo=IST)
        if datetime.now(IST) >= expiry:
            close_expiry_hedge_legs(asset, trade, state)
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

        # The 55% decay target applies only while no futures hedge has filled.
        last = ticks.get(trade["option"]["symbol"], {}).get("close")
        if last not in (None, "", 0, "0") and float(last) <= float(trade["entry_premium"]) * 0.45:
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
                hedge_option = trade.get("hedge_option")
                if not hedge_option:
                    opposite_type = "call_options" if trade["direction"] == "bullish" else "put_options"
                    hedge_option = option_hedge_product(
                        asset, opposite_type, float(trade["option"]["strike"]), expiry
                    )
                    trade["hedge_option"] = hedge_option
                opposite_type = hedge_option["contract_type"]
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
    request = load_entry_requests().get(asset)
    request_time = None
    if isinstance(request, dict):
        try:
            request_time = datetime.fromisoformat(str(request["not_before"]))
            if request_time.tzinfo is None:
                request_time = request_time.replace(tzinfo=IST)
            else:
                request_time = request_time.astimezone(IST)
        except (KeyError, TypeError, ValueError):
            request_time = now
    entry_requested = request_time is not None and now >= request_time
    if request_time is not None and not entry_requested:
        status("OK", f"{asset}: saved entry is queued for {request_time.strftime('%d %b %Y %I:%M %p')} IST after the current trade cycle.")
        return

    if not entry_requested:
        selected_expiry = selected_sale_expiry(asset)
        future_expiries = sorted({expiry.date() for product in products
                                  if (expiry := expiry_value(product)) is not None and expiry > now})
        sale_dates = future_expiries[:-1]
        if not sale_dates:
            raise RuntimeError(f"Delta has no sale expiry with a later expiry available to hedge {asset}.")
        explicit_future_selection = False
        if selected_expiry:
            try:
                chosen_date = date.fromisoformat(selected_expiry[:10])
            except ValueError as exc:
                raise RuntimeError("The saved sale expiry is invalid; choose an available sale expiry in the dashboard.") from exc
            if chosen_date in sale_dates:
                effective_sale_date = chosen_date
                explicit_future_selection = True
            elif chosen_date < sale_dates[0]:
                effective_sale_date = sale_dates[0]
            else:
                raise RuntimeError(f"Selected sale expiry {chosen_date.isoformat()} is unavailable for {asset}.")
        else:
            effective_sale_date = sale_dates[0]
        scheduled_date = (effective_sale_date - timedelta(days=1)
                          if explicit_future_selection else now.date())
        if now.date() != scheduled_date or (now.hour, now.minute) < (17, 31):
            status("OK", f"{asset}: sale expiry {effective_sale_date.isoformat()} is scheduled for {scheduled_date.isoformat()} at 5:31 PM IST.")
            return
    if not entry_requested and state["last_entry_dates"].get(asset) == now.date().isoformat():
        status("OK", f"{asset}: today’s 5:31 PM IST entry has already been submitted.")
        return
    latest = frame.iloc[-1]
    ema_direction = "bullish" if float(latest.ema9) > float(latest.ema21) else "bearish"
    manual_option = selected_manual_option(asset)
    if manual_option:
        manual_kind, manual_strike = manual_option
        direction = "bullish" if manual_kind == "put" else "bearish"
    else:
        manual_kind, manual_strike = None, None
        direction = ema_direction
    sale_expiry = selected_sale_expiry(asset)
    option, hedge_option = choose_contract(asset, direction, spot, products, ticks,
                                           manual_strike, sale_expiry)
    if manual_option:
        status("OK", f"{asset}: manual {manual_kind.upper()} strike {manual_strike:g} selected; using exact {option['symbol']} regardless of EMA direction ({ema_direction}).")
    else:
        status("OK", f"{asset}: {ema_direction} EMA 9/21; selected {option['symbol']} at last premium {option['last_premium']}")
    state.setdefault("trades", {})[asset] = {
        "asset": asset, "direction": direction, "option": option, "lots": LOTS,
        "hedge_option": hedge_option, "hedge_option_type": hedge_option["contract_type"],
        "entry_premium": option["last_premium"], "phase": "entry_pending",
        "created_at": datetime.now(IST).isoformat(),
    }
    state["last_entry_dates"][asset] = now.date().isoformat()
    save_state(state)
    if entry_requested:
        clear_entry_request(asset)
        status("OK", f"{asset}: placing the saved sale expiry/strike entry now because no strategy trade was open.")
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
    for asset in SYMBOLS:
        try:
            clear_entry_request(asset)
        except OSError:
            log.exception("Could not clear pending %s entry request on strategy stop.", asset)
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
