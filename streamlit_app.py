"""Streamlit Cloud dashboard for the Delta EMA-trend breakout strategy."""

from __future__ import annotations

import ipaddress
import os
import re
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

import streamlit as st
from dotenv import load_dotenv

load_dotenv()

ROOT = Path(__file__).resolve().parent
BOT_PATH = ROOT / "macd_delta_bot.py"
PID_PATH = Path("/tmp/delta_macd_bot.pid")
LOG_PATH = Path("/tmp/delta_macd_bot.log")
TRADE_SYMBOLS = ("BTCUSD", "ETHUSD", "SOLUSD", "XRPUSD", "BNBUSD", "XAUTUSD", "SNDKBUSD", "SOXLBUSD", "MVLLBUSD")
POSITIONS_SYMBOLS = TRADE_SYMBOLS
SECRETS_CONFIG_ERROR: str | None = None
_manual_close_reprice_lock = threading.Lock()
_manual_close_reprice_attempts: dict[str, int] = {}


def _manage_manual_close_reprice(product_id: int, symbol: str, order: dict[str, Any]) -> int:
    """Reprice maker closes every two seconds, up to ten times; never market them."""
    order_id = str(order.get("id") or order.get("client_order_id") or "")
    age = bot.order_age_seconds(order)
    if not order_id or age is None:
        return 0
    due_attempts = min(10, int(age // 2))
    with _manual_close_reprice_lock:
        completed = _manual_close_reprice_attempts.get(order_id, 0)
        if due_attempts > completed:
            try:
                bot.reprice_post_only_order(product_id, symbol, order)
            except Exception as exc:
                st.warning(f"Maker close repricing failed for {symbol}: {exc}")
            _manual_close_reprice_attempts[order_id] = due_attempts
        return _manual_close_reprice_attempts.get(order_id, 0)


def _load_secrets_into_environment() -> None:
    """Accept Streamlit Cloud secrets, while still supporting a local .env."""
    global SECRETS_CONFIG_ERROR
    try:
        secrets = st.secrets
    except Exception:
        return
    mapping = {
        "DELTA_API_KEY": "DELTA_API_KEY",
        "DELTA_API_SECRET": "DELTA_API_SECRET",
        "DELTA_API_BASE": "DELTA_API_BASE",
    }
    for env_name, secret_name in mapping.items():
        try:
            value = secrets.get(secret_name)
        except Exception:
            # Do not expose secret values or parser details in the dashboard.
            SECRETS_CONFIG_ERROR = "Streamlit Secrets could not be read. Check TOML syntax and put each value on the same line as its name."
            value = None
        if value:
            os.environ[env_name] = str(value)
    # Cloud deployment is explicitly live-capable; the bot itself still starts
    # only after the user presses the Start button in this page.
    os.environ["ENABLE_LIVE_TRADING"] = "true"


_load_secrets_into_environment()

import macd_delta_bot as bot  # noqa: E402


def _read_pid() -> int | None:
    try:
        pid = int(PID_PATH.read_text(encoding="utf-8").strip())
        os.kill(pid, 0)
        # Guard against stale PID files and a PID reused by another Cloud process.
        command = Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\0", b" ")
        if b"macd_delta_bot.py" not in command:
            PID_PATH.unlink(missing_ok=True)
            return None
        return pid
    except (OSError, ValueError):
        PID_PATH.unlink(missing_ok=True)
        return None


def _start(timeframe: str, segment: str, lots_per_segment: int) -> None:
    if not bot.API_KEY or not bot.API_SECRET:
        raise RuntimeError("Set DELTA_API_KEY and DELTA_API_SECRET in Streamlit Cloud app secrets.")
    if _read_pid():
        raise RuntimeError("A strategy process is already running.")
    env = os.environ.copy()
    env.update({
        "TIMEFRAME": timeframe,
        "TRADE_SYMBOLS": segment,
        "LOTS_PER_SEGMENT": str(lots_per_segment),
        "ENABLE_LIVE_TRADING": "true",
    })
    log_file = LOG_PATH.open("a", encoding="utf-8")
    try:
        child = subprocess.Popen(
            [sys.executable, "-u", str(BOT_PATH)],
            cwd=str(ROOT), env=env, stdin=subprocess.DEVNULL,
            stdout=log_file, stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    finally:
        log_file.close()
    PID_PATH.write_text(str(child.pid), encoding="utf-8")


def _stop() -> None:
    pid = _read_pid()
    if pid is None:
        return
    os.kill(pid, signal.SIGTERM)
    # Bot handles SIGTERM, cancels its pending strategy orders, and leaves
    # existing positions open on Delta.


def _latest_activity() -> str:
    try:
        lines = LOG_PATH.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return "No bot activity yet."
    for line in reversed(lines):
        if "TRADE_EVENT|" in line:
            try:
                event = line.split("TRADE_EVENT|", 1)[1]
                clock, message = event.split("|", 1)
                return f"{message.strip()} · {clock}"
            except ValueError:
                return line[-180:]
    return "No trade action yet."


def _live_data() -> tuple[list[dict[str, Any]], str | None, str | None, bool]:
    rows: list[dict[str, Any]] = []
    error: str | None = None
    delta_ip: str | None = None
    api_authenticated = False
    if not bot.API_KEY or not bot.API_SECRET:
        return rows, "Add Delta API credentials to Streamlit app secrets.", None, False
    try:
        products = {symbol: bot.get_product_id(symbol) for symbol in POSITIONS_SYMBOLS}
        margined: dict[str, dict[str, Any]] = {}
        try:
            payload = bot.signed_request("GET", "/v2/positions/margined", {
                "product_ids": ",".join(str(value) for value in products.values()),
            })
            margined = {str(p.get("product_symbol")): p for p in payload.get("result", [])}
        except Exception:
            pass
        for symbol, product_id in products.items():
            position = bot.get_position(product_id)
            api_authenticated = True
            try:
                mark_price = bot.get_mark_price(symbol) if position else None
            except Exception:
                mark_price = None
            orders_data = bot.signed_request("GET", "/v2/orders", {
                "product_ids": product_id, "states": "open,pending",
            })
            orders = orders_data.get("result", [])
            pending = next((o for o in orders if str(o.get("client_order_id", "")).startswith("stbot-")), None)
            manual_close = next((o for o in orders if str(o.get("client_order_id", "")).startswith(f"manualclose-{symbol}-")), None)
            if position == 0 and manual_close is not None:
                bot.cancel_order(product_id, manual_close)
                manual_close = None
            elif manual_close is not None:
                manual_close["reprice_attempts"] = _manage_manual_close_reprice(product_id, symbol, manual_close)
            stop_loss = next((o.get("bracket_stop_loss_price") or o.get("stop_price")
                              for o in orders
                              if o.get("stop_order_type") == "stop_loss_order"
                              or o.get("bracket_stop_loss_price")), None)
            rows.append({
                "symbol": symbol,
                "position": position,
                "mark_price": mark_price,
                "pnl": margined.get(symbol, {}).get("unrealized_pnl"),
                "stop": stop_loss,
                "pending": pending,
                "manual_close": manual_close,
            })
    except Exception as exc:
        error = str(exc)
        # Delta sometimes returns its observed egress IP in the API error.
        client_ip_match = re.search(r"['\"]client_ip['\"]\s*:\s*['\"]([^'\"]+)", error)
        if client_ip_match:
            delta_ip = client_ip_match.group(1)
        else:
            plain_ip_match = re.search(r"Your IP:\s*([0-9a-fA-F:.]+)", error)
            if plain_ip_match:
                delta_ip = plain_ip_match.group(1)
    return rows, error, delta_ip, api_authenticated


def _close_position(symbol: str) -> str:
    """Place or cancel a reduce-only post-only maker close order."""
    if not bot.LIVE_TRADING or not bot.API_KEY or not bot.API_SECRET:
        raise RuntimeError("Live Delta trading is not configured.")
    product_id = bot.get_product_id(symbol)
    order_data = bot.signed_request("GET", "/v2/orders", {
        "product_ids": product_id, "states": "open,pending",
    })
    manual_order = next((order for order in order_data.get("result", [])
                         if str(order.get("client_order_id", "")).startswith(f"manualclose-{symbol}-")), None)
    if manual_order is not None:
        bot.cancel_order(product_id, manual_order)
        return f"Pending {symbol} maker close cancelled."
    position = bot.get_position(product_id)
    if position == 0:
        return f"{symbol} is already flat."
    for order in bot.get_strategy_open_orders(product_id):
        bot.cancel_order(product_id, order)
    position = bot.get_position(product_id)
    if position == 0:
        return f"{symbol} position is already closed."
    side = "sell" if position > 0 else "buy"
    limit_price = bot.place_post_only_limit_order(
        symbol, abs(position), side, reduce_only=True, client_order_prefix="manualclose"
    )
    return f"Reduce-only maker close placed for {symbol} at {limit_price} USD. It will remain pending until filled."


@st.cache_data(ttl=10, show_spinner=False)
def _public_egress_ips() -> tuple[str, str]:
    services = {
        4: ("https://api.ipify.org", "https://checkip.amazonaws.com", "https://ipv4.icanhazip.com"),
        6: ("https://api6.ipify.org", "https://ipv6.icanhazip.com"),
    }
    values: list[str] = []
    for version in (4, 6):
        value = "Unavailable"
        for url in services[version]:
            try:
                response = bot.SESSION.get(url, timeout=3)
                response.raise_for_status()
                candidate = response.text.strip()
                if ipaddress.ip_address(candidate).version == version:
                    value = candidate
                    break
            except Exception:
                continue
        values.append(value)
    return values[0], values[1]


def run() -> None:
    st.set_page_config(page_title="Delta Breakout Strategy (748)", layout="wide")
    st.markdown("""
    <style>
    .stApp { background: #e8eef5; color: #1d2a3a; }
    [data-testid="stHeader"] { background: rgba(232,238,245,.92); }
    [data-testid="stSidebar"] { display: none; }
    .block-container { max-width: 1220px; padding-top: 2rem; }
    [data-testid="stVerticalBlockBorderWrapper"] { background: #f8fbff;
      border: 1px solid #cbd8e6; border-radius: 15px; padding: 18px; }
    [data-testid="stMetric"] { background: #f8fbff; border: 0; padding: 4px; }
    [data-testid="stMetricLabel"] { color: #53677d; }
    [data-testid="stMetricValue"] { color: #1d2a3a; }
    div.stButton > button { background: #008b69; color: white; border: 0; font-weight: 700; }
    div.stButton > button:hover { background: #007454; color: white; }
    div.stButton > button:disabled { background: #9aaabd; color: white; }
    .open-trade-title { font-size: 1.2rem; font-weight: 750; color: #1d2a3a; }
    .open-trade-detail { font-size: 1.05rem; line-height: 1.6; color: #53677d; }
    </style>
    """, unsafe_allow_html=True)

    rows, error, delta_ip, api_authenticated = _live_data()
    public_ipv4, public_ipv6 = _public_egress_ips()

    title_col, api_col = st.columns([4, 1])
    with title_col:
        st.title("Delta Breakout Strategy (748)")
        st.caption("BTCUSD / ETHUSD / SOLUSD / XRPUSD / BNBUSD / XAUTUSD / SNDKBUSD / SOXLBUSD / MVLLBUSD perpetuals | 1h EMA 50/200 trend filter | 15m close breakout beyond the previous 20 candles")
    with api_col:
        if api_authenticated:
            label, color = "CONNECTED", "#008b69"
        elif not bot.API_KEY or not bot.API_SECRET:
            label, color = "DISCONNECTED", "#b64f66"
        else:
            label, color = "API ERROR", "#b64f66"
            st.markdown(f"<div style='text-align:center;background:#f8fbff;border:1px solid #cbd8e6;border-radius:14px;padding:10px'><small>Delta API key</small><br><b style='color:{color}'>{label}</b></div>", unsafe_allow_html=True)
    delta_ip_note = (
        f"<span><b>Delta saw:</b> <code>{delta_ip}</code></span>"
        if delta_ip else ""
    )
    st.markdown(
        "<div style='margin:5px 0 15px;background:#f8fbff;border:1px solid #cbd8e6;"
        "border-radius:10px;padding:8px 12px;display:flex;flex-wrap:wrap;gap:8px 22px;"
        "align-items:center;font-size:.9rem'>"
        f"<b>Whitelist IPs</b><span>IPv4: <code>{public_ipv4}</code></span>"
        f"<span>IPv6: <code>{public_ipv6}</code></span>{delta_ip_note}</div>",
        unsafe_allow_html=True,
    )
    if SECRETS_CONFIG_ERROR and (not bot.API_KEY or not bot.API_SECRET):
        st.warning(SECRETS_CONFIG_ERROR)

    left, right = st.columns([1, 1.35])
    with left:
        with st.container(border=True):
            st.subheader("Strategy status")
            running = _read_pid() is not None
            state_color = "#008b69" if running else "#986078"
            st.markdown(f"<h3 style='margin-top:0;color:{state_color}'>{'RUNNING' if running else 'STOPPED'}</h3>", unsafe_allow_html=True)
            st.caption("Live order placement is enabled when you start the strategy.")
            st.caption("Entry timeframe: 15m · Trend filter: 1h EMA 50/200")
            timeframe = "15m"
            if "selected_trade_symbols" not in st.session_state:
                configured = [s.strip().upper() for s in os.getenv("TRADE_SYMBOLS", ",".join(TRADE_SYMBOLS)).split(",")]
                st.session_state.selected_trade_symbols = [s for s in TRADE_SYMBOLS if s in configured]
            for symbol in TRADE_SYMBOLS:
                key = f"segment_{symbol}"
                if key not in st.session_state:
                    st.session_state[key] = symbol in st.session_state.selected_trade_symbols
            if "select_all_segments" not in st.session_state:
                st.session_state.select_all_segments = all(st.session_state[f"segment_{s}"] for s in TRADE_SYMBOLS)

            def sync_all_segments() -> None:
                for selected_symbol in TRADE_SYMBOLS:
                    st.session_state[f"segment_{selected_symbol}"] = st.session_state.select_all_segments

            def sync_master_state() -> None:
                st.session_state.select_all_segments = all(
                    st.session_state[f"segment_{selected_symbol}"] for selected_symbol in TRADE_SYMBOLS
                )

            st.caption("Trading segments")
            st.checkbox("Select all", key="select_all_segments", disabled=running, on_change=sync_all_segments)
            segment_cols = st.columns(len(TRADE_SYMBOLS))
            for index, symbol in enumerate(TRADE_SYMBOLS):
                segment_cols[index].checkbox(symbol, key=f"segment_{symbol}", disabled=running, on_change=sync_master_state)
            active_symbols = [s for s in TRADE_SYMBOLS if st.session_state[f"segment_{s}"]]
            lots_per_segment = st.number_input(
                "Lots for each selected segment", min_value=1, max_value=10000,
                value=max(1, int(os.getenv("LOTS_PER_SEGMENT", "1"))), step=1, disabled=running,
            )
            button_cols = st.columns(2)
            if button_cols[0].button("Start live strategy", disabled=running, use_container_width=True):
                try:
                    if not active_symbols:
                        raise RuntimeError("Select at least one trading segment.")
                    _start(timeframe, ",".join(active_symbols), int(lots_per_segment))
                    st.success("Live strategy started.")
                    st.rerun()
                except Exception as exc:
                    st.error(str(exc))
            if button_cols[1].button("Stop strategy", disabled=not running, use_container_width=True):
                _stop()
                st.rerun()
            st.caption("Entry: a completed 15m candle closes beyond the previous 20-candle high/low, in the direction of the completed 1h EMA 50/200 trend. Exit: fixed stop at the latest two completed 15m candles or a 2R target. Entries and target closes use post-only maker limits, repriced every 2 seconds up to five times; unfilled orders remain pending. Stop leaves open positions as-is.")

    with right:
        with st.container(border=True):
            st.subheader("Open strategy trades")
            if error:
                st.error(f"Delta data unavailable: {error}")
            open_rows = [row for row in rows if int(row["position"]) != 0]
            if not open_rows and not error:
                st.info("No open strategy trades.")
            for row in open_rows:
                with st.container(border=True):
                    side = "LONG" if row["position"] > 0 else "SHORT"
                    st.markdown(f"<div class='open-trade-title'>{row['symbol']} &middot; {side} &middot; {abs(row['position'])} lots</div>", unsafe_allow_html=True)
                    pnl_text = str(row["pnl"]) if row["pnl"] is not None else "N/A"
                    mark_price_text = f"{float(row['mark_price']):.2f} USD" if row.get("mark_price") is not None else "Unavailable"
                    delta_stop_text = f"{float(row['stop']):.2f}" if row["stop"] else "Not set"
                    st.markdown(f"<div class='open-trade-detail'>Running price (mark): {mark_price_text}<br>Running P&amp;L: {pnl_text}<br>Fixed SL: {delta_stop_text}</div>", unsafe_allow_html=True)
                    pending = row["pending"]
                    if pending:
                        st.caption(f"Pending: {pending.get('side', '').upper()} | {pending.get('unfilled_size', pending.get('size', 0))} lots | limit {pending.get('limit_price', 'N/A')}")
                    symbol = row["symbol"]
                    manual_close = row.get("manual_close")
                    close_label = "Cancel maker close" if manual_close else "Close trade"
                    if st.button(close_label, key=f"close_trade_{symbol}"):
                        st.session_state["confirm_close_symbol"] = symbol
                        st.rerun()
                    if st.session_state.get("confirm_close_symbol") == symbol:
                        if manual_close:
                            st.warning("Cancel the pending reduce-only maker close order?")
                        else:
                            st.warning("This submits a reduce-only post-only maker close. It is repriced every 2 seconds up to 10 times, then stays pending as a maker order; it will not switch to market.")
                        confirm_col, cancel_col = st.columns(2)
                        confirm_label = "Confirm cancel" if manual_close else "Confirm maker close"
                        if confirm_col.button(confirm_label, key=f"confirm_close_{symbol}", type="primary"):
                            try:
                                st.success(_close_position(symbol))
                                st.session_state.pop("confirm_close_symbol", None)
                            except Exception as exc:
                                st.error(str(exc))
                        if cancel_col.button("Cancel", key=f"cancel_close_{symbol}"):
                            st.session_state.pop("confirm_close_symbol", None)
                            st.rerun()

    with st.container(border=True):
        st.subheader("Recent bot activity")
        st.write(_latest_activity())

    time.sleep(2)
    st.rerun()


if __name__ == "__main__":
    run()
