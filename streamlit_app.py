"""Streamlit version of the Delta BTC/ETH options EMA dashboard."""
from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
from pathlib import Path

import streamlit as st
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent
BOT = ROOT / "options_ema_bot.py"
STATE = ROOT / ".options_ema_state.json"
load_dotenv()

for key in ("DELTA_API_KEY", "DELTA_API_SECRET", "DELTA_API_BASE", "ENABLE_LIVE_TRADING"):
    try:
        if key in st.secrets:
            os.environ[key] = str(st.secrets[key])
    except Exception:
        pass

st.set_page_config(page_title="Delta BTC/ETH Options EMA Strategy", layout="wide")
st.markdown("""
<style>
.stApp { background:#e8c96f; color:#3d300e; }
[data-testid="stHeader"] { background:transparent; }
div[data-testid="stVerticalBlockBorderWrapper"] { background:#fff8e5; border:1px solid #d6b858; border-radius:14px; }
</style>
""", unsafe_allow_html=True)

if "options_bot" not in st.session_state:
    st.session_state.options_bot = None

st.title("Delta BTC/ETH Options EMA Strategy")
st.caption("BTC and ETH options with futures hedging · completed EMA 9/21 trend · nearest expiry")

live = os.getenv("ENABLE_LIVE_TRADING", "false").lower() == "true"
key_ready = bool(os.getenv("DELTA_API_KEY") and os.getenv("DELTA_API_SECRET"))
left, right = st.columns([1, 1])
with left:
    with st.container(border=True):
        st.subheader("Strategy controls")
        timeframe = st.selectbox("EMA trend timeframe", ["10m", "15m", "1h", "4h"], index=2)
        segments = st.multiselect("Trading segments", ["BTC", "ETH"], default=["BTC", "ETH"])
        lots = st.number_input("Lots for each selected segment", min_value=1, max_value=10000, value=1, step=1)
        st.info("Bullish EMA 9/21 sells an OTM put; bearish sells an OTM call. Uses nearest expiry, at least 1% OTM, ETH premium > $3 / BTC > $100. Ten seconds after the option sale fills, it places a GTC futures stop-limit (ETH trigger/limit gap $1; BTC gap $10). If 80% premium decay hits first, it cancels the stop and buys back the option. If the futures stop-limit fills, it buys the same-strike opposite option at market. Hedged positions are held to expiry; futures are closed at 5:30 PM IST.")
        if not live:
            st.warning("Live trading is disabled in the environment. No orders can be placed.")
        if not key_ready:
            st.error("Delta API credentials are missing.")
        c1, c2 = st.columns(2)
        with c1:
            if st.button("Start live strategy", type="primary", disabled=not live or not key_ready or not segments, use_container_width=True):
                env = os.environ.copy()
                env["TIMEFRAME"] = timeframe
                env["TRADE_SYMBOLS"] = ",".join(segments)
                env["LOTS_PER_SEGMENT"] = str(lots)
                st.session_state.options_bot = subprocess.Popen([sys.executable, "-u", str(BOT)], cwd=str(ROOT), env=env)
                st.rerun()
        with c2:
            running = st.session_state.options_bot is not None and st.session_state.options_bot.poll() is None
            if st.button("Stop strategy", disabled=not running, use_container_width=True):
                st.session_state.options_bot.send_signal(signal.SIGTERM)
                st.session_state.options_bot = None
                st.rerun()
        running = st.session_state.options_bot is not None and st.session_state.options_bot.poll() is None
        st.markdown(f"**Status:** {'RUNNING' if running else 'STOPPED'}")
        st.caption("Entries, option hedges, targets, and expiry closes use market IOC orders. Futures risk protection is a stop-limit: it can trigger and remain unfilled if price moves beyond its limit. Market trades may incur taker fees and slippage.")

with right:
    with st.container(border=True):
        st.subheader("Open strategy trades and EMA trend")
        try:
            saved = json.loads(STATE.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            saved = {}
        trends = saved.get("trends") or {}
        if trends:
            for asset, trend in trends.items():
                st.write(f"**{asset}: {str(trend.get('direction', 'unknown')).upper()}** · EMA 9 `{trend.get('ema9', '—')}` · EMA 21 `{trend.get('ema21', '—')}`")
        else:
            st.caption("EMA direction appears after the strategy reads completed candles.")
        trades = saved.get("trades") or {}
        if trades:
            for asset, trade in trades.items():
                option = trade.get("option") or {}
                if trade.get("phase") == "entry_pending":
                    st.warning(f"{asset}: entry order is pending; no filled position is confirmed yet.")
                    continue
                stop_order = trade.get("hedge_stop_order") or {}
                st.markdown(f"**{asset} · SHORT {'PUT' if trade.get('direction') == 'bullish' else 'CALL'} · {trade.get('lots', 0)} lots**")
                st.write(f"Option `{option.get('symbol', '—')}` · strike `{option.get('strike', '—')}` · entry premium `{trade.get('entry_premium', '—')}`")
                st.write(f"80% decay target `{float(trade.get('entry_premium', 0)) * 0.2:.2f}` · futures stop `{trade.get('hedge_stop_price', 'waiting')} trigger / {trade.get('hedge_limit_price', 'waiting')} limit` · hedge `{ 'OPEN' if trade.get('hedge_open') else 'not filled' }` · expiry `{option.get('expiry', '—')}`")
        else:
            st.caption("No saved open strategy trades.")

with st.expander("Public IP and account connection"):
    st.write("Delta API credentials are read from the local `.env` file or Streamlit app secrets. Whitelist the runtime's public egress IP in Delta before enabling live orders.")

st.caption("Stop leaves open positions as they are. Market orders execute immediately when submitted. Restart only after checking any open options/futures manually.")
