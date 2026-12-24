"""Delta BTC/ETH EMA option-selling strategy.

The process is deliberately gated by ENABLE_LIVE_TRADING. It uses post-only
orders only; an unfilled maker order remains pending after ten reprices.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import signal
import threading
import time
from concurrent.futures import ThreadPoolExecutor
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
TF_SECONDS = {"10m": 600, "15m": 900, "1h": 3600, "4h": 14400}
TIMEFRAME = os.getenv("TIMEFRAME", "1h").lower()
SYMBOLS = tuple(x.strip().upper() for x in os.getenv("TRADE_SYMBOLS", "BTC,ETH").split(",") if x.strip())
LOTS = int(os.getenv("LOTS_PER_SEGMENT", "1"))
STATE_PATH = Path(__file__).with_name(".options_ema_state.json")
POLL = 2
REPRICE_AT = (2, 4, 6, 8, 10)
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
    query = "?" + urlencode(params) if params else ""
    payload = json.dumps(body, separators=(",", ":")) if body is not None else ""
    headers = {"Accept": "application/json", "Content-Type": "application/json"}
    if auth:
        if not API_KEY or not API_SECRET:
            raise RuntimeError("Delta API credentials are missing.")
        stamp = str(int(time.time()))
        signature = hmac.new(API_SECRET.encode(), (method.upper() + stamp + path + query + payload).encode(), hashlib.sha256).hexdigest()
        headers.update({"api-key": API_KEY, "timestamp": stamp, "signature": signature})
    response = session.request(method.upper(), API_BASE + path, params=params,
                               data=payload if payload else None, headers=headers, timeout=15)
    try:
        response.raise_for_status()
        data = response.json()
    except Exception as exc:
        raise RuntimeError(f"Delta HTTP {response.status_code}: {response.text[:400]}") from exc
    if not data.get("success", False):
        raise RuntimeError(f"Delta API rejected request: {data.get('error', data)}")
    return data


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
                    products: list[dict[str, Any]], ticks: dict[str, dict[str, Any]]) -> dict[str, Any]:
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
            premium = float(ticker.get("close"))
        except (TypeError, ValueError):
            continue
        is_otm = strike <= price * (1 - minimum_gap) if direction == "bullish" else strike >= price * (1 + minimum_gap)
        if is_otm and premium > premium_floor and ticker.get("quotes", {}).get("best_bid") is not None:
            candidates.append((abs(price - strike), product, ticker, strike, premium, expiry))
    if not candidates:
        raise RuntimeError(f"No nearest-expiry {asset} {wanted} contract is at least 1% OTM with last premium above {premium_floor:g}.")
    # Farthest OTM contract whose last traded premium still clears the floor.
    _, product, ticker, strike, premium, expiry = max(candidates, key=lambda row: row[0])
    return {"asset": asset, "symbol": product["symbol"], "product_id": int(product["id"]),
            "contract_type": wanted, "strike": strike, "last_premium": premium,
            "expiry": expiry.isoformat(), "tick_size": str(product.get("tick_size", "0.01"))}


def quote_price(product: dict[str, Any], side: str) -> str:
    data = request_api("GET", f"/v2/tickers/{product['symbol']}")
    q = (data.get("result") or {}).get("quotes") or {}
    bid, ask = q.get("best_bid"), q.get("best_ask")
    if bid is None or ask is None:
        raise RuntimeError(f"No two-sided order book for {product['symbol']}.")
    tick = float(product.get("tick_size", "0.01"))
    # At the best bid, a limit buy/sell rests as maker unless the book changes;
    # Delta's post_only flag provides the final protection against taking.
    value = float(bid)
    if side == "buy":
        value = max(tick, value - tick)
    return f"{value:.10f}".rstrip("0").rstrip(".")


def order(product: dict[str, Any], side: str, size: int, tag: str,
          reduce_only: bool = False) -> dict[str, Any]:
    limit = quote_price(product, side)
    body = {"product_id": product["product_id"], "size": int(size), "side": side,
            "order_type": "limit_order", "limit_price": limit, "time_in_force": "gtc",
            "post_only": True, "reduce_only": reduce_only,
            "client_order_id": f"optbot-{tag}-{int(time.time())}-{uuid.uuid4().hex[:6]}"[:32]}
    data = request_api("POST", "/v2/orders", body=body, auth=True)
    result = data.get("result") or {}
    if not result.get("id"):
        raise RuntimeError(f"Delta did not return an order ID for {product['symbol']}.")
    return {"id": result.get("id"), "created_at": time.time(), "product": product,
            "side": side, "size": size, "limit_price": limit, "attempts": 0, "tag": tag}


def get_order(order_id: Any, product_id: int) -> dict[str, Any]:
    return request_api("GET", f"/v2/orders/{order_id}", {"product_id": product_id}, auth=True).get("result") or {}


def cancel(order_info: dict[str, Any]) -> None:
    request_api("DELETE", "/v2/orders", body={"id": order_info["id"], "product_id": order_info["product"]["product_id"]}, auth=True)


def reprice(order_info: dict[str, Any]) -> None:
    new_price = quote_price(order_info["product"], order_info["side"])
    request_api("PUT", "/v2/orders", body={"id": order_info["id"],
                 "product_id": order_info["product"]["product_id"], "size": order_info["size"],
                 "limit_price": new_price, "post_only": True}, auth=True)
    order_info["limit_price"] = new_price


def maker_status(order_info: dict[str, Any]) -> str:
    result = get_order(order_info["id"], order_info["product"]["product_id"])
    remaining = result.get("unfilled_size")
    if remaining not in (None, ""):
        order_info["size"] = int(remaining)
    return str(result.get("state", "open")).lower()


def place_and_wait(product: dict[str, Any], side: str, size: int, tag: str,
                   state: dict[str, Any]) -> bool:
    """Place maker order and manage it until filled; never fall back to market."""
    key = f"pending_{tag}"
    pending = state.get(key)
    if not pending:
        pending = order(product, side, size, tag,
                        reduce_only=tag.startswith("target-") or tag.startswith("expiry-"))
        state[key] = pending
        save_state(state)
    while not STOP:
        status_value = maker_status(pending)
        if status_value in ("closed", "filled", "completed"):
            state.pop(key, None)
            save_state(state)
            return True
        if status_value in ("cancelled", "rejected", "expired"):
            state.pop(key, None)
            save_state(state)
            raise RuntimeError(f"{tag} maker order {status_value}; it will be retried.")
        age = time.time() - float(pending.get("created_at", time.time()))
        next_attempt = int(pending.get("attempts", 0))
        if next_attempt < len(REPRICE_AT) and age >= REPRICE_AT[next_attempt]:
            try:
                reprice(pending)
            except Exception as exc:
                log.warning("Maker reprice %s/%d failed: %s", tag, next_attempt + 1, exc)
            pending["attempts"] = next_attempt + 1
            save_state(state)
        time.sleep(POLL)
    return False


def future_product(asset: str) -> dict[str, Any]:
    data = request_api("GET", f"/v2/products/{asset}USD")
    p = data.get("result") or {}
    if not p:
        raise RuntimeError(f"Could not resolve {asset}USD perpetual.")
    return {"symbol": p["symbol"], "product_id": int(p["id"]), "tick_size": str(p.get("tick_size", "0.01"))}


def option_hedge_product(asset: str, option_type: str, strike: float,
                         expiry: datetime) -> dict[str, Any]:
    products, _ = get_products_and_tickers(asset)
    matches = []
    for p in products:
        e = expiry_value(p)
        if not e or e.date() != expiry.date() or p.get("contract_type") != option_type:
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
    return {"symbol": p["symbol"], "product_id": int(p["id"]), "tick_size": str(p.get("tick_size", "0.01"))}


def hedge_trigger(asset: str, direction: str, strike: float, spot: float) -> bool:
    distance = 10 if asset == "ETH" else 100
    if direction == "bearish":  # short call: price rises to strike minus distance
        return spot >= strike - distance
    return spot <= strike + distance  # short put: mirrored trigger


def wait_for_hedge_leg(asset: str, trade: dict[str, Any], product: dict[str, Any],
                       side: str, tag: str, state: dict[str, Any], flag: str) -> bool:
    if trade.get(flag):
        return True
    filled = place_and_wait(product, side, int(trade["lots"]), tag, state)
    if filled:
        trade[flag] = True
        save_state(state)
    return filled


def run_asset(asset: str, timeframe: str, state: dict[str, Any]) -> None:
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
        latest_premium = ticks.get(trade["option"]["symbol"], {}).get("close")
        if latest_premium not in (None, "", 0, "0"):
            trade["last_premium"] = float(latest_premium)
            save_state(state)
        expiry = datetime.fromisoformat(trade["option"]["expiry"])
        if trade.get("phase") == "entry_pending":
            filled = place_and_wait(trade["option"], "sell", int(trade["lots"]), f"entry-{asset}", state)
            if filled:
                trade["phase"] = "short_open"
                trade["filled_at"] = datetime.now(IST).isoformat()
                save_state(state)
            return
        if trade.get("phase") == "target_pending":
            closed = place_and_wait(trade["option"], "buy", int(trade["lots"]), f"target-{asset}", state)
            if closed:
                state["trades"].pop(asset, None)
                save_state(state)
            return
        if trade.get("hedge_pending"):
            future = trade["future"]
            hedge_option = trade["hedge_option"]
            future_side = trade["future_side"]
            with ThreadPoolExecutor(max_workers=2) as pool:
                future_order = pool.submit(wait_for_hedge_leg, asset, trade, future, future_side, f"future-hedge-{asset}", state, "future_hedge_filled")
                option_order = pool.submit(wait_for_hedge_leg, asset, trade, hedge_option, "buy", f"option-hedge-{asset}", state, "option_hedge_filled")
                both_filled = future_order.result() and option_order.result()
            if both_filled:
                trade["hedge_open"] = True
                trade["hedge_pending"] = False
                trade["phase"] = "hedged"
                trade["hedge_time"] = datetime.now(IST).isoformat()
                save_state(state)
            return
        if trade.get("hedge_open"):
            if datetime.now(IST) >= expiry:
                if trade.get("future"):
                    p = trade["future"]
                    await_close = place_and_wait(p, "sell" if trade["future_side"] == "buy" else "buy",
                                                  int(trade["lots"]), f"expiry-{asset}", state)
                    if await_close:
                        trade["future"] = None
                if not trade.get("future"):
                    state["trades"].pop(asset, None)
                    save_state(state)
            return
        if datetime.now(IST) >= expiry:
            state["trades"].pop(asset, None)
            save_state(state)
            return
        if hedge_trigger(asset, trade["direction"], float(trade["option"]["strike"]), spot):
            future = future_product(asset)
            opposite_type = "call_options" if trade["direction"] == "bullish" else "put_options"
            hedge_option = option_hedge_product(asset, opposite_type, float(trade["option"]["strike"]), expiry)
            future_side = "sell" if trade["direction"] == "bullish" else "buy"
            # Persist the hedge intention before orders, so a restart cannot
            # duplicate the hedge legs.
            trade.update({"hedge_pending": True, "future": future, "future_side": future_side,
                          "hedge_option": hedge_option, "hedge_option_type": opposite_type})
            save_state(state)
            with ThreadPoolExecutor(max_workers=2) as pool:
                future_order = pool.submit(wait_for_hedge_leg, asset, trade, future, future_side, f"future-hedge-{asset}", state, "future_hedge_filled")
                option_order = pool.submit(wait_for_hedge_leg, asset, trade, hedge_option, "buy", f"option-hedge-{asset}", state, "option_hedge_filled")
                both_filled = future_order.result() and option_order.result()
            if both_filled:
                trade["hedge_open"] = True
                trade["hedge_pending"] = False
                trade["phase"] = "hedged"
                trade["hedge_time"] = datetime.now(IST).isoformat()
                save_state(state)
            return
        # The 80% decay target applies only before a futures hedge is open.
        last = ticks.get(trade["option"]["symbol"], {}).get("close")
        if last not in (None, "", 0, "0") and float(last) <= float(trade["entry_premium"]) * 0.2:
            trade["phase"] = "target_pending"
            save_state(state)
            closed = place_and_wait(trade["option"], "buy", int(trade["lots"]), f"target-{asset}", state)
            if closed:
                state["trades"].pop(asset, None)
                save_state(state)
        return

    if frame is None:
        raise RuntimeError(f"Could not read completed {timeframe} EMA candles for {asset}.")
    latest = frame.iloc[-1]
    direction = "bullish" if float(latest.ema9) > float(latest.ema21) else "bearish"
    option = choose_contract(asset, direction, spot, products, ticks)
    status("OK", f"{asset}: {direction} EMA 9/21; selected {option['symbol']} at last premium {option['last_premium']}")
    state.setdefault("trades", {})[asset] = {
        "asset": asset, "direction": direction, "option": option, "lots": LOTS,
        "entry_premium": option["last_premium"], "phase": "entry_pending",
        "created_at": datetime.now(IST).isoformat(),
    }
    save_state(state)
    filled = place_and_wait(option, "sell", LOTS, f"entry-{asset}", state)
    if filled:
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
        raise ValueError("TIMEFRAME must be 10m, 15m, 1h or 4h.")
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
                log.warning("Could not cancel pending maker order %s while stopping: %s", pending.get("id"), exc)
            state.pop(key, None)
    save_state(state)
    status("STOPPED", "Stopped by dashboard; open positions are left as they are.")


if __name__ == "__main__":
    main()
