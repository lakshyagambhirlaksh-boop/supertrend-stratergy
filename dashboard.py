"""Local web dashboard for the Delta BTC/ETH options EMA strategy."""

from __future__ import annotations

import os
import json
import re
import signal
import logging
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from itertools import combinations
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from flask import Flask, jsonify, request
import requests

load_dotenv()

from options_ema_bot import (  # noqa: E402
    API_KEY,
    API_SECRET,
    API_BASE,
    LIVE_TRADING,
    current_price,
    expiry_value,
    get_products_and_tickers,
    request_api,
    signed_request,
)

ROOT = Path(__file__).resolve().parent
BOT_PATH = ROOT / "options_ema_bot.py"
OPTIONS_STATE_PATH = ROOT / ".options_ema_state.json"
STRIKE_SELECTION_PATH = ROOT / ".options_strike_selection.json"
ENTRY_REQUEST_PATH = ROOT / ".options_entry_requests.json"
LOG_PATH = ROOT / "strategy.log"
BOT_SERVICE = os.getenv("OPTIONS_BOT_SERVICE", "supertrend-options-bot.service")
USE_SYSTEMD_BOT = os.name == "posix" and Path("/run/systemd/system").exists()
HOST = os.getenv("DASHBOARD_HOST", "127.0.0.1")
PORT = int(os.getenv("DASHBOARD_PORT", "8765"))
SUPPORTED_SYMBOLS = ("BTC", "ETH")
SUPPORTED_SEGMENTS = {",".join(c) for size in range(1, len(SUPPORTED_SYMBOLS) + 1) for c in combinations(SUPPORTED_SYMBOLS, size)}
SUPPORTED_TIMEFRAMES = ("10m", "15m", "30m", "1h", "4h")

app = Flask(__name__)
log = logging.getLogger("delta-options-ema-dashboard")
state_lock = threading.Lock()
bot_process: subprocess.Popen[str] | None = None
bot_pid: int | None = None
strategy_requested_running = False
stopping_requested = False
strategy_environment: dict[str, str] | None = None
restart_delay_seconds = 5
restart_at = 0.0
last_bot_launch_at = 0.0
active_timeframe: str | None = None
active_segment: str | None = None
selected_timeframe = os.getenv("TIMEFRAME", "1h").strip().lower()
if selected_timeframe not in SUPPORTED_TIMEFRAMES:
    selected_timeframe = "1h"
selected_segment = os.getenv("TRADE_SYMBOLS", "BTC,ETH").strip().upper()
selected_sizes = {
    "ETH_SIZE": int(os.getenv("ETH_SIZE", "1")),
    "SOL_SIZE": int(os.getenv("SOL_SIZE", "1")),
    "XRP_SIZE": int(os.getenv("XRP_SIZE", "1")),
    "BNB_SIZE": int(os.getenv("BNB_SIZE", "1")),
    "SNDKB_SIZE": int(os.getenv("SNDKB_SIZE", "1")),
    "SOXLB_SIZE": int(os.getenv("SOXLB_SIZE", "1")),
    "MVLL_SIZE": int(os.getenv("MVLL_SIZE", "1")),
    "LOTS_PER_SEGMENT": int(os.getenv("LOTS_PER_SEGMENT", os.getenv("ETH_SIZE", "1"))),
}
last_error: str | None = None
ip_cache: dict[str, Any] = {"address": None, "checked_at": 0.0, "error": None}
ip_lock = threading.Lock()
status_snapshot_lock = threading.Lock()
status_snapshot: dict[str, Any] | None = None
trade_activity_lock = threading.Lock()
trade_activity_cache: dict[str, Any] = {"checked_at": 0.0, "rows": [], "error": None}
TRADE_ACTIVITY_CACHE_SECONDS = 10
CALCULATOR_EXPIRY_CACHE_SECONDS = 30
calculator_expiry_lock = threading.Lock()
calculator_expiry_cache: dict[str, dict[str, Any]] = {}
TRADE_TIMEZONE = timezone(timedelta(hours=5, minutes=30))
inr_balance_lock = threading.Lock()
inr_balance_cache: dict[str, Any] = {"checked_at": 0.0, "value": None, "error": None}
INR_BALANCE_CACHE_SECONDS = 10
PAGE = r'''<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Naked Sell Hedge</title>
  <style>
    :root { color-scheme: light; --bg:#e8c96f; --panel:#fff8e5; --line:#d6b858; --muted:#75602b; --text:#3d300e; --green:#08784f; --red:#c62848; --blue:#315fba; }
    * { box-sizing:border-box; } body { margin:0; font:15px/1.5 system-ui,Segoe UI,sans-serif; background:var(--bg); color:var(--text); }
    main { width:min(980px,94vw); margin:42px auto; } h1 { margin:0; font-size:29px; } .sub { color:var(--muted); margin:5px 0 24px; }
    .topbar { display:flex; align-items:center; justify-content:space-between; gap:18px; }
    .api-badge { flex:0 0 auto; text-align:right; background:var(--panel); border:1px solid var(--line); border-radius:12px; padding:8px 14px; }
    .api-badge .connection-value { font-size:15px; margin-top:0; }
    .grid { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:16px; } .card { background:var(--panel); border:1px solid var(--line); border-radius:14px; padding:20px; }
    .wide { grid-column:1/-1; } .label { color:var(--muted); font-size:13px; } .state { font-size:20px; font-weight:700; margin-top:5px; } .on { color:var(--green); } .off { color:var(--muted); } .error { color:var(--red); }
    .positions-card { padding:14px 18px; } .positions-card .open-trade-card { margin-top:10px; padding:14px 16px; border:1px solid var(--line); border-radius:12px; background:#fffdf5; }
    .ema-card { padding:14px 18px; } .ema-table { width:100%; border-collapse:collapse; margin-top:8px; font-size:14px; }
    .ema-table th,.ema-table td { text-align:left; padding:8px 10px; border-bottom:1px solid var(--line); white-space:nowrap; }
    .ema-table th { color:var(--muted); font-size:12px; font-weight:650; } .ema-value { font-weight:700; font-variant-numeric:tabular-nums; }
    .open-trade-head { display:flex; align-items:center; justify-content:space-between; gap:12px; } .open-trade-title { font-size:18px; font-weight:750; }
    .open-trade-details { margin-top:7px; color:var(--muted); font-size:15px; } .close-trade { color:#fff; padding:8px 14px; font-size:15px; }
    .trade-summary-grid { display:grid; grid-template-columns:minmax(125px,.7fr) minmax(0,1.5fr); gap:14px; margin-top:10px; align-items:start; }
    .trade-hedge { padding:10px 12px; border:1px solid var(--line); border-radius:9px; background:#fff; }
    .trade-hedge-label,.trade-field-label { color:var(--muted); font-size:12px; }
    .trade-hedge-value { margin-top:3px; font-weight:750; }
    .trade-right { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:8px 14px; }
    .trade-field-value { font-weight:700; overflow-wrap:anywhere; }
    .trade-legs { grid-column:1/-1; margin-top:4px; padding-top:9px; border-top:1px solid var(--line); color:var(--muted); font-size:13px; }
    .strike-selection { margin-top:16px; padding:12px; border:1px solid var(--line); border-radius:10px; background:#fffdf5; }
    .strike-selection-row { display:grid; grid-template-columns:55px repeat(2,minmax(0,1fr)) auto; gap:8px; align-items:center; margin-top:8px; }
    .strike-selection-row select { width:100%; min-width:0; }
    .pnl-positive { color:#07804b; font-weight:700; } .pnl-negative { color:#d21f3c; font-weight:700; } .pnl-flat { color:var(--muted); font-weight:700; }
    .close-trade.close-long { background:#c62848; border-color:#c62848; } .close-trade.close-long:hover { background:#a51f3b; }
    .close-trade.close-short { background:#075d40; border-color:#075d40; } .close-trade.close-short:hover { background:#064b34; }
    .position-main { display:flex; flex-direction:column; gap:2px; } .risk-detail { color:var(--muted); font-size:14px; }
    .connection-card { grid-column:1/-1; } .connection-grid { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:18px; margin-top:12px; }
    .connection-value { font-weight:750; font-size:18px; margin-top:4px; overflow-wrap:anywhere; }
    .trend-status { display:flex; gap:9px; flex-wrap:wrap; margin-top:12px; }
    .trend-badge { min-width:225px; padding:10px 12px; border:2px solid var(--line); border-radius:9px; background:#fffdf5; display:flex; flex-direction:column; gap:2px; }
    .trend-badge strong { font-size:16px; font-weight:800; letter-spacing:.25px; }
    .trend-badge span { color:var(--muted); font-size:12px; font-variant-numeric:tabular-nums; }
    .trend-bullish { border-color:#13845a; background:#e4f5e9; color:#075d40; }
    .trend-bearish { border-color:#c62848; background:#fff0ed; color:#971b35; }
    .trend-neutral { border-color:var(--line); color:var(--muted); }
    .pending-order { color:#8b5a00; font-size:12px; font-weight:700; }
    select,button,input { font:inherit; border-radius:9px; padding:10px 13px; border:1px solid var(--line); color:var(--text); background:#fffafd; }
    select { min-width:150px; } input { width:100px; } #lotsPerSegment { appearance:textfield; -moz-appearance:textfield; } #lotsPerSegment::-webkit-inner-spin-button,#lotsPerSegment::-webkit-outer-spin-button { -webkit-appearance:none; margin:0; } button { cursor:pointer; font-weight:650; } button:disabled,select:disabled,input:disabled { opacity:.45; cursor:not-allowed; }
    .start { background:#078b60; border-color:#078b60; color:white; } .stop { background:#c62848; border-color:#c62848; color:white; margin-left:8px; }
    .trade-row { display:flex; justify-content:space-between; padding:12px 0; border-bottom:1px solid var(--line); } .trade-row:last-child { border:0; }
    .chip { border-radius:999px; padding:3px 10px; font-size:12px; font-weight:700; } .long { color:#075d40; background:#c7f3df; } .short { color:#971b35; background:#ffd7e1; } .flat { color:#5b5260; background:#e9e0e8; }
    .note { color:var(--muted); font-size:13px; margin:12px 0 0; }
    .activity-table-wrap { overflow-x:auto; margin-top:10px; }
    .activity-table { width:100%; min-width:720px; border-collapse:collapse; font-size:13px; }
    .activity-table th,.activity-table td { text-align:left; padding:9px 10px; border-bottom:1px solid var(--line); white-space:nowrap; }
    .activity-table th { color:var(--muted); font-weight:650; }
    .activity-entry { color:#087a53; font-weight:700; } .activity-exit { color:#b12d4b; font-weight:700; }
    .calc-grid { display:grid; grid-template-columns:repeat(3,minmax(0,1fr)); gap:12px; margin-top:14px; }
    .calc-grid label { display:block; color:var(--muted); font-size:13px; }
    .calc-grid input,.calc-grid select { display:block; width:100%; margin-top:5px; }
    .calc-result { margin-top:14px; padding:13px; border:1px solid var(--line); border-radius:10px; background:#fffdf5; }
    .calc-result-grid { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:9px 16px; }
    .calc-payoff { display:grid; grid-template-columns:repeat(4,minmax(0,1fr)); gap:10px; margin-top:12px; }
    .calc-payoff-box { padding:11px 12px; border:1px solid var(--line); border-radius:9px; background:#fff; }
    .calc-payoff-box strong { display:block; font-size:18px; margin-top:3px; }
    .calc-result strong { overflow-wrap:anywhere; }
    @media(max-width:760px) { .calc-payoff { grid-template-columns:1fr; } }
    @media(max-width:650px) { .calc-grid,.calc-result-grid { grid-template-columns:1fr; } }
    @media(max-width:760px) { .strike-selection-row { grid-template-columns:45px repeat(2,minmax(0,1fr)); } .strike-selection-row button { grid-column:2/-1; } }
    @media(max-width:650px) { .grid { grid-template-columns:1fr; } .wide,.connection-card { grid-column:auto; } .connection-grid { grid-template-columns:1fr; } .trade-summary-grid { grid-template-columns:1fr; } .trade-right { grid-template-columns:repeat(2,minmax(0,1fr)); } .topbar { align-items:flex-start; flex-direction:column; } .api-badge { text-align:left; } }
  </style>
</head>
<body><main>
  <div class="topbar">
    <div><h1>Naked Sell Hedge</h1><p class="sub">BTC and ETH options with futures hedging Â· completed EMA 9/21 trend Â· save-triggered entry or expiry-cycle entry at 5:31 PM IST</p></div>
    <div class="api-badge"><div class="label">Delta API key</div><div id="apiConnection" class="connection-value">Checkingâ€¦</div></div>
  </div>
  <div class="grid">
    <section class="card">
      <div class="label">Strategy status</div><div id="status" class="state off">Loadingâ€¦</div>
      <p id="live" class="note"></p>
      <div style="margin-top:18px">
        <label for="timeframe" class="label">EMA trend timeframe</label><br>
        <select id="timeframe"><option value="10m">10 minutes</option><option value="15m">15 minutes</option><option value="30m">30 minutes</option><option value="1h">1 hour</option><option value="4h">4 hours</option></select>
        <div class="label" style="margin-top:10px">Trading segments</div>
        <div style="display:flex;gap:16px;flex-wrap:wrap;margin-top:6px">
          <label><input id="selectAllSegments" type="checkbox" style="width:16px"> Select all</label>
          <label><input class="segment-check" type="checkbox" value="BTC" style="width:16px"> BTC options + futures</label>
          <label><input class="segment-check" type="checkbox" value="ETH" style="width:16px"> ETH options + futures</label>
        </div>
        <button id="submitSegments" onclick="submitSegments()">Submit segments</button>
        <div class="strike-selection">
          <div class="label">Expiry to sell (applies to BTC and ETH)</div>
          <div class="strike-selection-row"><select id="sale-expiry" aria-label="Shared option sale expiry"><option value="AUTO">Nearest available sale expiry</option></select><button id="save-sale-expiry" onclick="saveSaleExpiry()">Save sale expiry</button></div>
          <div class="label" style="margin-top:10px">Manual option strike selection (OTM only)</div>
          <div class="strike-selection-row"><strong>BTC</strong><select id="BTC-strike" aria-label="BTC manual OTM option strike or automatic" onfocus="ensureOtmStrikes('BTC')" onpointerdown="ensureOtmStrikes('BTC')"><option value="AUTO">Automatic selection</option></select><button id="BTC-save-strike" onclick="saveStrikeSelection('BTC')">Save BTC</button></div>
          <div class="strike-selection-row"><strong>ETH</strong><select id="ETH-strike" aria-label="ETH manual OTM option strike or automatic" onfocus="ensureOtmStrikes('ETH')" onpointerdown="ensureOtmStrikes('ETH')"><option value="AUTO">Automatic selection</option></select><button id="ETH-save-strike" onclick="saveStrikeSelection('ETH')">Save ETH</button></div>
          <p id="strikeSelectionSummary" class="note">Choose one sale expiry for both assets. A saved manual call or put uses its exact strike and overrides the EMA direction; Automatic follows the EMA.</p>
        </div>
        <p id="segmentSummary" class="note"></p>
        <div id="trendStatus" class="trend-status"><div class="trend-badge trend-neutral"><strong>EMA trend</strong><span>Waiting for completed Delta candles.</span></div></div>
        <div style="display:flex;gap:10px;flex-wrap:wrap;margin:12px 0">
          <label id="lotsField" class="label">Lots for each selected segment<br><input id="lotsPerSegment" type="number" min="1" max="10000" step="1" value="1"></label>
        </div>
        <button id="submitLots" onclick="submitLotSize()">Submit lot size</button>
        <p id="lotSummary" class="note"></p>
        <button id="start" class="start" onclick="startBot()">Start live strategy</button>
        <button id="stop" class="stop" onclick="stopBot()">Stop strategy</button>
      </div>
    </section>
    <section class="card positions-card">
      <div class="label">Open strategy trades</div>
      <div id="positions"><p class="note">Loading positionsâ€¦</p></div>
    </section>
    <section class="card connection-card">
      <div class="connection-grid">
        <div><div class="label">Public IP address used for Delta</div><div id="publicIp" class="connection-value">Checkingâ€¦</div></div>
        <div><div class="label">Delta account balance (INR)</div><div id="accountBalance" class="connection-value">LoadingÃ¢â‚¬Â¦</div></div>
      </div>
    </section>
    <section class="card wide">
      <div class="label">Recent trade activity</div>
      <p class="note">Recent trades from this dashboard strategy.</p>
      <div id="tradeActivity" class="activity-table-wrap">Loading trade historyÃ¢â‚¬Â¦</div>
    </section>
    <section class="card wide">
      <div class="label">Naked Sell Hedge calculator</div>
      <p class="note">Preview the legs and stop levels from the saved strategy rules. This calculator does not place orders.</p>
      <div class="calc-grid">
        <label for="calcAsset">Segment<select id="calcAsset"><option value="ETH">Ethereum (ETH)</option><option value="BTC">Bitcoin (BTC)</option></select></label>
        <label for="calcOption">Option to sell<select id="calcOption"><option value="call">Call</option><option value="put">Put</option></select></label>
        <label for="calcStrike">Strike (USD)<input id="calcStrike" type="number" min="0" step="any" placeholder="Example: 1700"></label>
        <label for="calcLots">Lots<input id="calcLots" type="number" min="1" step="1" value="1"></label>
        <label for="calcPremium">Sale premium (USD; needed for payoff)<input id="calcPremium" type="number" min="0" step="any" placeholder="Example: 94"></label>
        <label for="calcHedgePremium">Hedge option premium (USD; optional)<input id="calcHedgePremium" type="number" min="0" step="any" placeholder="Premium when hedge is bought"></label>
      </div>
      <button type="button" onclick="calculateHedge()" style="margin-top:12px">Calculate hedge</button>
      <div id="calcResult" class="calc-result" aria-live="polite"><span class="note">Enter a strike and sale premium, then calculate.</span></div>
    </section>
  </div>
</main>
<script>
const $ = id => document.getElementById(id);
let refreshing = false;
let lotSizeDirty = false;
let submittingLotSize = false;
let segmentSelectionDirty = false;
let submittingSegments = false;
const calculatorExpiryData = {};
const calculatorExpiryPromises = {};
const strikeChoicesLoaded = {BTC:false, ETH:false};
const strikeLoadPromises = {BTC:null, ETH:null};
async function loadCalculatorExpiryData(asset) {
  const cached = calculatorExpiryData[asset];
  if (cached && Date.now() - cached.loadedAt < 30000) return cached.data;
  if (calculatorExpiryPromises[asset]) return calculatorExpiryPromises[asset];
  calculatorExpiryPromises[asset] = (async () => {
    const response = await fetch(`/api/calculator-expiries?asset=${encodeURIComponent(asset)}`, {cache:'no-store'});
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'Could not load expiry information from Delta.');
    calculatorExpiryData[asset] = {data, loadedAt:Date.now()};
    return data;
  })();
  try { return await calculatorExpiryPromises[asset]; }
  finally { calculatorExpiryPromises[asset] = null; }
}
async function refresh() {
  if (refreshing) return;
  refreshing = true;
  try {
    const r = await fetch('/api/status', {cache:'no-store'}); const d = await r.json();
    const healthSuffix = d.bot_health === 'RETRYING' ? ' Â· RETRYING' : d.bot_health === 'RESTARTING' ? ' Â· RESTARTING' : d.bot_health === 'STOPPING' ? ' Â· STOPPING' : ` Â· ${d.timeframe}`;
    $('status').textContent = d.running ? `RUNNING${healthSuffix}` : 'STOPPED';
    $('status').className = `state ${d.running ? 'on' : 'off'}`;
    $('live').textContent = d.running && d.bot_health === 'STOPPING'
      ? 'Stopping the strategy and cancelling pending bot orders. Open positions remain open.'
      : d.running && (d.bot_health === 'RETRYING' || d.bot_health === 'RESTARTING')
      ? `Bot remains active and will retry; trading is paused during recovery: ${d.bot_message || 'retrying'}`
      : d.live_enabled ? 'Live order placement is enabled.' : 'Live order placement is disabled in .env.';
    $('live').className = `note ${d.live_enabled ? 'error' : ''}`;
    $('start').disabled = d.running || !d.live_enabled;
    $('stop').disabled = !d.running || d.bot_health === 'STOPPING';
    $('timeframe').disabled = d.running;
    document.querySelectorAll('.segment-check').forEach(el => el.disabled = d.running);
    $('selectAllSegments').disabled = d.running;
    $('submitSegments').disabled = d.running || submittingSegments;
    $('lotsPerSegment').disabled = false;
    $('submitLots').disabled = submittingLotSize;
    if (!lotSizeDirty && !submittingLotSize) $('lotsPerSegment').value = d.sizes.LOTS_PER_SEGMENT;
    if (d.timeframe) $('timeframe').value = d.timeframe;
    if (d.segment && !segmentSelectionDirty) {
      const active = d.segment.split(',');
      document.querySelectorAll('.segment-check').forEach(el => el.checked = active.includes(el.value));
      const segmentCount = document.querySelectorAll('.segment-check').length;
      $('selectAllSegments').checked = active.length === segmentCount;
      $('selectAllSegments').indeterminate = active.length > 0 && active.length < segmentCount;
    }
    updateLotVisibility();
    const trendRows = Object.entries(d.trends || {});
    $('trendStatus').innerHTML = trendRows.length
      ? trendRows.map(([asset, t]) => {
          const direction = String(t.direction || 'unknown').toUpperCase();
          const trendClass = direction === 'BULLISH' ? 'trend-bullish' : direction === 'BEARISH' ? 'trend-bearish' : 'trend-neutral';
          return `<div class="trend-badge ${trendClass}"><strong>${escapeHtml(asset)} · ${escapeHtml(direction)}</strong><span>EMA 9 ${formatPrice(t.ema9)} / EMA 21 ${formatPrice(t.ema21)}</span></div>`;
        }).join('')
      : '<div class="trend-badge trend-neutral"><strong>EMA trend</strong><span>Waiting for the strategy to read completed candles.</span></div>';
    if (d.positions_error) $('positions').innerHTML = `<p class="error">Could not read Delta positions: ${escapeHtml(d.positions_error)}</p>`;
    else {
      const openPositions = d.positions.filter(p => Number(p.size) !== 0 && p.phase !== 'entry_pending' && p.confirmed_open !== false);
      $('positions').innerHTML = openPositions.length ? openPositions.map(p => {
      const riskTargetText = p.risk_reward_target == null ? 'Unavailable' : `${formatPrice(p.risk_reward_target)} USD`;
      const strikeValue = Number(p.strike);
      const optionLetter = ['hedge_only', 'carry_hedge'].includes(p.phase)
        ? (p.hedge_option_type === 'put_options' ? 'P' : 'C')
        : (p.direction === 'bullish' ? 'P' : 'C');
      const strikeText = `${optionLetter} ${Number.isInteger(strikeValue) ? strikeValue.toFixed(0) : formatPrice(p.strike)} USD`;
      const entryText = p.entry_price == null ? 'Unavailable' : `${formatPrice(p.entry_price)} USD`;
      const pnlValue = p.unrealized_pnl == null ? NaN : Number(p.unrealized_pnl);
      const pnlText = Number.isFinite(pnlValue) ? formatPnl(pnlValue) : 'unavailable';
      const pnlClass = !Number.isFinite(pnlValue) || pnlValue === 0 ? 'pnl-flat' : pnlValue > 0 ? 'pnl-positive' : 'pnl-negative';
      const hedgeStatus = p.hedge_status || 'NOT FILLED';
      const hedgeLegs = ['FILLED', 'PARTIAL', 'SELECTED EXPIRY OPEN'].includes(hedgeStatus) && (p.hedge_legs || []).length
        ? `<div class="trade-legs"><strong>Hedge positions</strong><br>${p.hedge_legs.map(leg => {
            const legPnl = leg.unrealized_pnl == null ? 'unavailable' : formatPnl(leg.unrealized_pnl);
            const legValue = leg.unrealized_pnl == null ? NaN : Number(leg.unrealized_pnl);
            const legClass = !Number.isFinite(legValue) || legValue === 0 ? 'pnl-flat' : legValue > 0 ? 'pnl-positive' : 'pnl-negative';
            const exitText = leg.exit_quote == null ? 'quote unavailable' : `${escapeHtml(leg.quote_side)} ${formatPrice(leg.exit_quote)}`;
            return `${escapeHtml(leg.label)}: ${escapeHtml(leg.side)} ${escapeHtml(leg.size)} · ${escapeHtml(leg.symbol)} · exit ${exitText} · <span class="${legClass}">${escapeHtml(legPnl)}</span>`;
          }).join('<br>')}</div>` : '';
      const isCarryHedge = ['hedge_only', 'carry_hedge'].includes(p.phase);
      const entryLabel = isCarryHedge ? 'Hedge entry price' : 'Entry price';
      return `<div class="open-trade-card"><div class="open-trade-head"><strong class="open-trade-title">${escapeHtml(p.asset || p.symbol)}</strong></div><div class="trade-summary-grid"><div class="trade-hedge"><div class="trade-hedge-label">Hedge</div><div class="trade-hedge-value">${escapeHtml(hedgeStatus)}</div></div><div class="trade-right"><div><div class="trade-field-label">Strike</div><div class="trade-field-value">${strikeText}</div></div><div><div class="trade-field-label">${entryLabel}</div><div class="trade-field-value">${entryText}</div></div><div><div class="trade-field-label">Target</div><div class="trade-field-value">${isCarryHedge ? '—' : riskTargetText}</div></div><div><div class="trade-field-label">Running P&amp;L (bid/ask)</div><div class="trade-field-value ${pnlClass}">${escapeHtml(pnlText)}</div></div></div>${hedgeLegs}</div></div>`;
      }).join('') : '<p class="note">No confirmed open strategy trades.</p>';
    }
    $('apiConnection').textContent = d.api_error ? 'DISCONNECTED' : 'CONNECTED';
    $('apiConnection').className = `connection-value ${d.api_error ? 'error' : 'on'}`;
    $('publicIp').textContent = d.public_ip || 'Unavailable';
    $('publicIp').className = `connection-value ${d.public_ip ? '' : 'error'}`;
    const inrBalance = Number(d.inr_balance);
    const hasInrBalance = d.inr_balance !== null && d.inr_balance !== undefined && Number.isFinite(inrBalance);
    $('accountBalance').textContent = hasInrBalance
      ? new Intl.NumberFormat('en-IN', {style:'currency', currency:'INR', minimumFractionDigits:2, maximumFractionDigits:2}).format(inrBalance)
      : 'Unavailable';
    $('accountBalance').className = `connection-value ${hasInrBalance ? '' : 'error'}`;
    $('accountBalance').title = d.balance_error || 'Delta USD wallet balance converted at the fixed rate of â‚¹85 per USD.';
    const tradeRows = d.trade_activity || [];
    if (d.trade_activity_error && !tradeRows.length) {
      $('tradeActivity').innerHTML = `<p class="error">Could not read Delta fills: ${escapeHtml(d.trade_activity_error)}</p>`;
    } else if (!tradeRows.length) {
      $('tradeActivity').innerHTML = '<p class="note">No Delta fills found for these segments yet.</p>';
    } else {
      const staleTradeNote = d.trade_activity_error
        ? `<p class="note">Trade history refresh is retrying. Showing the last successful update.</p>` : '';
      $('tradeActivity').innerHTML = `${staleTradeNote}<table class="activity-table"><thead><tr><th>Time (IST)</th><th>Segment</th><th>Entry</th><th>Side</th><th>Reason</th><th>Entry price</th><th>Exit price</th><th>Realized P&amp;L</th></tr></thead><tbody>${tradeRows.map(t => {
        const stopHit = String(t.event).includes('SL HIT');
        const isExit = stopHit || String(t.event).includes('EXIT') || String(t.event).includes('CLOSE');
        const side = String(t.event).includes('LONG') ? 'LONG' : String(t.event).includes('SHORT') ? 'SHORT' : 'â€”';
        const pnl = t.realized_pnl === null || t.realized_pnl === undefined ? 'â€”' : formatActivityPnl(t.realized_pnl, t.currency);
        return `<tr><td>${escapeHtml(t.time)}</td><td>${escapeHtml(t.symbol)}</td><td class="${isExit ? 'activity-exit' : 'activity-entry'}">${stopHit ? 'SL HIT' : isExit ? 'CLOSE' : 'OPEN'}</td><td>${side}</td><td>${t.entry_price == null ? 'â€”' : formatPrice(t.entry_price)}</td><td>${t.exit_price == null ? 'â€”' : formatPrice(t.exit_price)}</td><td>${escapeHtml(pnl)}</td></tr>`;
      }).join('')}</tbody></table>`;
      $('tradeActivity').querySelectorAll('tbody tr').forEach((row, index) => {
        const reasonCell = document.createElement('td');
        reasonCell.textContent = tradeRows[index].reason || 'Reason unavailable';
        row.insertBefore(reasonCell, row.children[4]);
      });
    }
  } catch (e) { $('status').textContent = 'Dashboard connection error'; $('status').className='state error'; }
  finally { refreshing = false; }
}
function escapeHtml(s) { return String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])); }
function formatPrice(value) { const price = Number(value); return Number.isFinite(price) ? price.toFixed(2) : 'unavailable'; }
function formatPnl(value) { const pnl = Number(value); return Number.isFinite(pnl) ? `${pnl >= 0 ? '+' : ''}$${pnl.toFixed(2)}` : 'unavailable'; }
function formatActivityPnl(value, currency) { const pnl = Number(value); return Number.isFinite(pnl) ? `${pnl >= 0 ? '+' : ''}${pnl.toFixed(2)} ${currency || 'USD'}` : 'â€”'; }
function selectedSymbols() {
  return ['BTC','ETH'].filter(symbol =>
    document.querySelector(`.segment-check[value="${symbol}"]`).checked);
}
function strikeSelectId(asset) { return `${asset}-strike`; }
function strikeChoiceLabel(asset) {
  const select = $(strikeSelectId(asset));
  const value = select.value || select.dataset.saved || 'AUTO';
  if (value === 'AUTO') return `${asset}: Automatic`;
  const [kind, strike] = value.split(':');
  return `${asset}: ${kind === 'put' ? 'P' : 'C'} ${formatPrice(strike)} USD`;
}
let sharedSaleExpiries = {BTC:[], ETH:[]};
function setSharedSaleExpiryOptions(saved = 'AUTO') {
  const common = sharedSaleExpiries.BTC.filter(expiry => sharedSaleExpiries.ETH.includes(expiry));
  const select = $('sale-expiry');
  select.replaceChildren(new Option('Nearest available sale expiry', 'AUTO'));
  for (const expiry of common) {
    const label = new Date(`${expiry}T00:00:00Z`).toLocaleDateString('en-IN', {day:'2-digit', month:'short', year:'numeric', timeZone:'UTC'});
    select.add(new Option(label, expiry));
  }
  select.value = saved && [...select.options].some(option => option.value === saved) ? saved : 'AUTO';
}
function setStrikeOptions(asset, puts, calls, selected) {
  const select = $(strikeSelectId(asset));
  select.replaceChildren();
  const putGroup = document.createElement('optgroup');
  putGroup.label = 'OTM puts';
  for (const strike of puts) putGroup.append(new Option(`P ${formatPrice(strike)} USD · OTM`, `put:${strike}`));
  select.add(putGroup);
  select.add(new Option('Automatic selection', 'AUTO'));
  const callGroup = document.createElement('optgroup');
  callGroup.label = 'OTM calls';
  for (const strike of calls) callGroup.append(new Option(`C ${formatPrice(strike)} USD · OTM`, `call:${strike}`));
  select.add(callGroup);
  select.value = selected && [...select.options].some(option => option.value === selected) ? selected : 'AUTO';
  select.disabled = false;
}
async function loadOtmStrikes(asset, requestedExpiry = ($('sale-expiry').dataset.saved || $('sale-expiry').value)) {
  if (strikeChoicesLoaded[asset]) return true;
  $('strikeSelectionSummary').className = 'note';
  $('strikeSelectionSummary').textContent = `Loading live ${asset} OTM strikes and shared expiry choices…`;
  try {
    const expiryParam = `&sale_expiry=${encodeURIComponent(requestedExpiry || 'AUTO')}`;
    const r = await fetch(`/api/otm-strikes?asset=${encodeURIComponent(asset)}${expiryParam}`, {cache:'no-store'});
    const d = await r.json();
    if (!r.ok) throw new Error(d.error || `Could not load ${asset} strikes.`);
    sharedSaleExpiries[asset] = d.sale_expiries || [];
    const selectedExpiry = $('sale-expiry').dataset.saved || 'AUTO';
    setSharedSaleExpiryOptions(selectedExpiry);
    const saved = d.selection || {};
    const savedValue = saved.kind && saved.kind !== 'auto' && saved.strike != null ? `${saved.kind}:${saved.strike}` : 'AUTO';
    const select = $(strikeSelectId(asset));
    const selected = select.value !== 'AUTO' ? select.value : (select.dataset.saved || savedValue);
    setStrikeOptions(asset, d.puts || [], d.calls || [], selected);
    strikeChoicesLoaded[asset] = true;
    $('strikeSelectionSummary').textContent = `One sale expiry applies to both BTC and ETH. The following expiry is paired automatically for the same-strike hedge.`;
    return true;
  } catch (e) {
    $('strikeSelectionSummary').className = 'note error';
    $('strikeSelectionSummary').textContent = e.message || `Could not load ${asset} OTM strikes.`;
    return false;
  }
}
async function ensureOtmStrikes(asset) {
  if (strikeChoicesLoaded[asset]) return true;
  if (!strikeLoadPromises[asset]) strikeLoadPromises[asset] = loadOtmStrikes(asset).finally(() => { strikeLoadPromises[asset] = null; });
  return await strikeLoadPromises[asset];
}
async function changeSaleExpiry() {
  $('sale-expiry').dataset.saved = $('sale-expiry').value;
  for (const asset of ['BTC','ETH']) strikeChoicesLoaded[asset] = false;
  await Promise.all(['BTC','ETH'].map(asset => ensureOtmStrikes(asset)));
  $('sale-expiry').dataset.saved = $('sale-expiry').value;
  $('strikeSelectionSummary').textContent = `Selected sale expiry ${$('sale-expiry').value === 'AUTO' ? 'nearest available' : $('sale-expiry').selectedOptions[0].text}. This applies to BTC and ETH; each hedge uses the following expiry automatically.`;
}
async function loadSavedStrikeSelections() {
  try {
    const r = await fetch('/api/strike-selection', {cache:'no-store'});
    const d = await r.json();
    if (!r.ok) throw new Error(d.error || 'Could not read saved strike selections.');
    $('sale-expiry').dataset.saved = d.sale_expiry || 'AUTO';
    for (const asset of ['BTC','ETH']) {
      const selection = d.selection?.[asset] || {};
      $(strikeSelectId(asset)).dataset.saved = selection.kind && selection.kind !== 'auto' && selection.strike != null ? `${selection.kind}:${selection.strike}` : 'AUTO';
    }
    await Promise.all(['BTC','ETH'].map(asset => ensureOtmStrikes(asset)));
    setSharedSaleExpiryOptions(d.sale_expiry || 'AUTO');
  } catch (e) {
    $('strikeSelectionSummary').className = 'note error';
    $('strikeSelectionSummary').textContent = e.message || 'Could not load saved strike settings.';
  }
}
async function saveSaleExpiry() {
  const button = $('save-sale-expiry');
  button.disabled = true;
  try {
    const selected = $('sale-expiry').value === 'AUTO' ? null : $('sale-expiry').value;
    const r = await fetch('/api/sale-expiry', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({sale_expiry:selected})});
    const d = await r.json();
    if (!r.ok) throw new Error(d.error || 'Could not save sale expiry.');
    $('sale-expiry').dataset.saved = d.sale_expiry || 'AUTO';
    const queued = Object.entries(d.entry_requests || {}).map(([asset, message]) => `${asset}: ${message}`).join('; ');
    const strikes = `${strikeChoiceLabel('BTC')}; ${strikeChoiceLabel('ETH')}`;
    $('strikeSelectionSummary').textContent = `Sale expiry ${d.sale_expiry || 'nearest available'} saved for both BTC and ETH. ${strikes}. Each hedge uses the following expiry automatically. ${queued || (d.strategy_running ? 'No selected assets were queued.' : 'Strategy is stopped, so saving did not place an order.')}`;
  } catch (e) {
    $('strikeSelectionSummary').className = 'note error';
    $('strikeSelectionSummary').textContent = e.message || 'Could not save sale expiry.';
  } finally { button.disabled = false; }
}
async function saveStrikeSelection(asset) {
  if (!strikeChoicesLoaded[asset] && !(await ensureOtmStrikes(asset))) return;
  const button = $(`${asset}-save-strike`);
  button.disabled = true;
  const raw = $(strikeSelectId(asset)).value;
  const [kind, strike] = raw === 'AUTO' ? ['auto', null] : raw.split(':');
  try {
    const r = await fetch('/api/strike-selection', {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({asset, kind, strike: strike == null ? null : Number(strike)})});
    const d = await r.json();
    if (!r.ok) throw new Error(d.error || `Could not save ${asset} strike selection.`);
    $(strikeSelectId(asset)).dataset.saved = raw;
    const detail = kind === 'auto' ? 'Automatic selection.' : `${kind === 'put' ? 'Bullish put' : 'Bearish call'}: ${formatPrice(strike)} USD.`;
    const queued = d.entry_requests?.[asset];
    $('strikeSelectionSummary').textContent = `${asset} strike saved. ${detail} The shared sale expiry applies to both assets. ${queued || (d.strategy_running ? 'No live entry was queued.' : 'Strategy is stopped, so saving did not place an order.')}`;
  } catch (e) {
    $('strikeSelectionSummary').className = 'note error';
    $('strikeSelectionSummary').textContent = e.message || `Could not save ${asset} strike selection.`;
  } finally { button.disabled = false; }
}
async function submitSegments() {
  const symbols = selectedSymbols();
  if (!symbols.length) {
    $('segmentSummary').className = 'note error';
    $('segmentSummary').textContent = 'Select at least one trading segment.';
    return;
  }
  submittingSegments = true;
  $('submitSegments').disabled = true;
  $('segmentSummary').className = 'note';
  $('segmentSummary').textContent = 'Saving selected segmentsâ€¦';
  try {
    const r = await fetch('/api/settings', {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({timeframe:$('timeframe').value,segment:symbols.join(',')})});
    const d = await r.json();
    if (!r.ok) throw new Error(d.error || 'Could not save trading segments.');
    segmentSelectionDirty = false;
    $('segmentSummary').textContent = `Saved for next start: ${symbols.map(s => s.replace('USD','')).join(', ')}.`;
    refresh();
  } catch (e) {
    $('segmentSummary').className = 'note error';
    $('segmentSummary').textContent = e.message || 'Could not reach the dashboard to save segments.';
  } finally {
    submittingSegments = false;
    $('submitSegments').disabled = false;
  }
}
function updateLotVisibility() {}
function updateLotSummary(message) {
  $('lotSummary').textContent = message || '';
}
async function submitLotSize() {
  const symbols = selectedSymbols();
  const lots = Number($('lotsPerSegment').value);
  if (!Number.isInteger(lots) || lots < 1 || lots > 10000) {
    $('lotSummary').className = 'note error';
    updateLotSummary('Enter a whole-number lot size from 1 to 10000.');
    return;
  }
  submittingLotSize = true;
  $('lotSummary').className = 'note';
  $('submitLots').disabled = true;
  try {
    const r = await fetch('/api/lot-size', {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({lots_per_segment:lots})});
    const d = await r.json();
    if (!r.ok) {
      $('lotSummary').className = 'note error';
      updateLotSummary(d.error || 'Could not save lot size.');
      return;
    }
    lotSizeDirty = false;
    $('lotsPerSegment').value = d.lots_per_segment;
    updateLotSummary(`Lot size saved: ${lots}.`);
  } catch (e) {
    $('lotSummary').className = 'note error';
    updateLotSummary('Could not reach the dashboard to save the lot size.');
  } finally {
    submittingLotSize = false;
    $('submitLots').disabled = false;
  }
}
async function startBot() {
  const timeframe = $('timeframe').value;
  const symbols = selectedSymbols();
  if (!symbols.length) { alert('Select at least one trading segment.'); return; }
  const segment = symbols.join(',');
  const lots = Number($('lotsPerSegment').value);
  if (!Number.isInteger(lots) || lots < 1 || lots > 10000) { alert('Lots must be a whole number from 1 to 10000.'); return; }
  const sizes = {lots_per_segment:lots};
  const sizeText = `${lots} lots per selected segment`;
  if (!confirm(`Start LIVE trading on ${symbols.join(' + ')} using completed ${timeframe} EMA 9/21 candles? Starting or saving a sale expiry/strike requests an immediate entry for each selected asset with no live open trade; an asset with a live trade waits until its next 5:31 PM IST expiry cycle. Size: ${sizeText}. Automatic sells a put when bullish and a call when bearish; a saved manual call or put overrides the EMA and uses its exact strike. It sells on the selected sale expiry and uses the following available expiry automatically for the same-strike opposite-option hedge. Ten seconds after the option sale fills, it places a GTC futures stop-limit with the hedge level 7 ETH points or 50 BTC points from strike, and a trigger-to-limit gap of $1 for ETH or $10 for BTC. If the 55% decay target hits before the futures hedge fills, it cancels the stop and buys back the option. At 5:30 PM IST on the sale expiry, it leaves the expiring short option for Delta settlement and market-closes any futures and hedge. Market orders can incur taker fees and slippage.`)) return;
  $('status').textContent = 'RUNNING Â· STARTING';
  $('status').className = 'state on';
  $('live').textContent = 'Starting the strategy and connecting to Deltaâ€¦';
  $('start').disabled = true;
  $('stop').disabled = false;
  try {
    const r = await fetch('/api/start', {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({timeframe,segment,...sizes})});
    const d = await r.json();
    if (!r.ok) { alert(d.error || 'Could not start strategy.'); refresh(); return; }
    if (d.entry_request_error) $('live').textContent = `Strategy started, but could not confirm the immediate entry: ${d.entry_request_error}`;
    else {
      const entries = Object.entries(d.entry_requests || {}).map(([asset, message]) => `${asset}: ${message}`).join('; ');
      if (entries) $('live').textContent = `Strategy started. ${entries}`;
    }
    // Refresh runs in the background; Delta's position endpoints can respond
    // more slowly than the local process launch, so don't delay this feedback.
    refresh();
  } catch (e) {
    alert('Could not reach the local dashboard. Check that it is running, then refresh this page.');
    refresh();
  }
}
async function stopBot() {
  if (!confirm('Stop the strategy and cancel its pending orders? Any open Delta positions will remain open.')) return;
  $('status').textContent = 'STOPPING';
  $('status').className = 'state on';
  $('live').textContent = 'Stopping the strategy. Open positions remain open; accepted market orders execute immediately.';
  $('stop').disabled = true;
  try {
    const r = await fetch('/api/stop', {method:'POST'}); const d = await r.json();
    if (!r.ok) alert(d.error || 'Could not stop strategy.');
  } catch (e) { alert('Could not reach the local dashboard. Check that it is running, then refresh this page.'); }
  refresh();
}
async function rememberTimeframe() {
  await saveSettings();
}
async function saveSettings() {
  const symbols = selectedSymbols();
  if (!symbols.length) return;
  const r = await fetch('/api/settings', {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({timeframe:$('timeframe').value,segment:symbols.join(',')})});
  if (!r.ok) { const d=await r.json(); alert(d.error || 'Could not save settings.'); }
  else segmentSelectionDirty = false;
}
$("timeframe").addEventListener('change', rememberTimeframe);
function onSegmentCheckboxChange() {
  segmentSelectionDirty = true;
  const count = selectedSymbols().length;
  const segmentCount = document.querySelectorAll('.segment-check').length;
  $('selectAllSegments').checked = count === segmentCount;
  $('selectAllSegments').indeterminate = count > 0 && count < segmentCount;
  updateLotSummary();
  updateLotVisibility();
}
document.querySelectorAll('.segment-check').forEach(el => el.addEventListener('change', onSegmentCheckboxChange));
$('selectAllSegments').addEventListener('change', () => {
  segmentSelectionDirty = true;
  document.querySelectorAll('.segment-check').forEach(el => el.checked = $('selectAllSegments').checked);
  updateLotSummary();
  updateLotVisibility();
});
$("lotsPerSegment").addEventListener('input', () => { lotSizeDirty = true; updateLotSummary(); });
$('sale-expiry').addEventListener('change', changeSaleExpiry);
async function calculateHedge() {
  const asset = $('calcAsset').value;
  const option = $('calcOption').value;
  const strike = Number($('calcStrike').value);
  const lots = Number($('calcLots').value);
  const premiumRaw = $('calcPremium').value;
  const result = $('calcResult');
  if (!Number.isFinite(strike) || strike <= 0 || !Number.isInteger(lots) || lots < 1) {
    result.innerHTML = '<span class="error">Enter a valid strike and a whole number of lots.</span>';
    return;
  }
  result.innerHTML = '<span class="note">Loading nearest available expiry pair from Delta…</span>';
  let saleExpiry, hedgeExpiry, expiryData;
  try {
    expiryData = await loadCalculatorExpiryData(asset);
    saleExpiry = expiryData.sale_expiry;
    hedgeExpiry = expiryData.hedge_expiry;
    if (!saleExpiry || !hedgeExpiry) throw new Error('Delta did not return both the nearest sale expiry and the following hedge expiry.');
  } catch (error) {
    result.innerHTML = `<span class="error">${escapeHtml(error.message || 'Could not load expiries from Delta.')}</span>`;
    return;
  }
  const futureSide = option === 'call' ? 'BUY futures' : 'SELL futures';
  const hedgeType = option === 'call' ? 'BUY put' : 'BUY call';
  const distance = asset === 'ETH' ? 7 : 50;
  const gap = asset === 'ETH' ? 1 : 10;
  const limit = option === 'call' ? strike - distance : strike + distance;
  const trigger = option === 'call' ? limit - gap : limit + gap;
  if (trigger <= 0 || limit <= 0) {
    result.innerHTML = '<span class="error">The entered strike is too low for these strategy stop offsets.</span>';
    return;
  }
  let targetLine = 'Enter the sale premium to calculate the automatic 55% decay target.';
  if (premiumRaw !== '') {
    const premium = Number(premiumRaw);
    if (!Number.isFinite(premium) || premium <= 0) {
      result.innerHTML = '<span class="error">Premium must be greater than zero, or left blank.</span>';
      return;
    }
    targetLine = `55% decay target premium: $${(premium * 0.45).toFixed(2)} per option`;
  }
  const fmt = value => Number.isInteger(value) ? value.toFixed(0) : value.toFixed(2);
  const contractValues = expiryData.contract_values?.[option] || {};
  const contractValueEntry = Object.entries(contractValues).find(([key]) => Math.abs(Number(key) - strike) < 1e-9);
  const contractValue = contractValueEntry ? Number(contractValueEntry[1]) : NaN;
  let payoffMarkup = '<div class="calc-payoff"><div class="calc-payoff-box"><span class="label">Max profit if option expires worthless</span><strong>Enter sale premium</strong></div><div class="calc-payoff-box"><span class="label">Profit at 55% decay target</span><strong>Enter sale premium</strong></div><div class="calc-payoff-box"><span class="label">Conditional max loss after both hedges fill</span><strong>Enter both premiums</strong></div><div class="calc-payoff-box"><span class="label">Hedge option cost if futures fills</span><strong>Enter hedge premium</strong></div></div>';
  if (premiumRaw !== '' && Number.isFinite(contractValue) && contractValue > 0) {
    const premium = Number(premiumRaw);
    const scale = lots * contractValue;
    const fullPremiumProfit = premium * scale;
    const targetProfit = premium * 0.55 * scale;
    const hedgeKind = option === 'call' ? 'put' : 'call';
    const hedgeValues = expiryData.hedge_contract_values?.[hedgeKind] || {};
    const hedgeValueEntry = Object.entries(hedgeValues).find(([key]) => Math.abs(Number(key) - strike) < 1e-9);
    const hedgeContractValue = hedgeValueEntry ? Number(hedgeValueEntry[1]) : NaN;
    const futureContractValue = Number(expiryData.future_contract_value);
    const hedgePremiumRaw = $('calcHedgePremium').value;
    const hedgePremium = hedgePremiumRaw === '' ? null : Number(hedgePremiumRaw);
    const hedgeCost = hedgePremium === null || !Number.isFinite(hedgePremium) || hedgePremium < 0 || !Number.isFinite(hedgeContractValue)
      ? null : hedgePremium * lots * hedgeContractValue;
    const formatUsd = value => `$${value.toLocaleString(undefined, {minimumFractionDigits:2, maximumFractionDigits:2})}`;
    const hedgeCostText = hedgeCost === null ? 'Enter hedge premium' : formatUsd(hedgeCost);
    let hedgedMaxLossText = 'Enter hedge option premium';
    if (hedgePremium !== null && Number.isFinite(hedgePremium) && hedgePremium >= 0 &&
        Number.isFinite(hedgeContractValue) && hedgeContractValue > 0 &&
        Number.isFinite(futureContractValue) && futureContractValue > 0) {
      const futureEntry = limit;
      const dangerNotionalMismatch = option === 'call'
        ? futureContractValue < contractValue - 1e-9
        : hedgeContractValue < futureContractValue - 1e-9;
      if (dangerNotionalMismatch) {
        hedgedMaxLossText = 'Not capped: hedge contract size is smaller';
      } else {
        const atZero = option === 'call'
          ? premium * contractValue - hedgePremium * hedgeContractValue - futureEntry * futureContractValue + strike * hedgeContractValue
          : premium * contractValue - hedgePremium * hedgeContractValue - strike * contractValue + futureEntry * futureContractValue;
        const atStrike = premium * contractValue - hedgePremium * hedgeContractValue +
          (option === 'call' ? strike - futureEntry : futureEntry - strike) * futureContractValue;
        hedgedMaxLossText = formatUsd(Math.max(0, -Math.min(atZero, atStrike) * lots));
      }
    }
    payoffMarkup = `<div class="calc-payoff"><div class="calc-payoff-box"><span class="label">Max profit if option expires worthless</span><strong>${formatUsd(fullPremiumProfit)}</strong></div><div class="calc-payoff-box"><span class="label">Profit at 55% decay target</span><strong>${formatUsd(targetProfit)}</strong></div><div class="calc-payoff-box"><span class="label">Conditional max loss after both hedges fill</span><strong>${escapeHtml(hedgedMaxLossText)}</strong></div><div class="calc-payoff-box"><span class="label">Hedge option cost if futures fills</span><strong>${escapeHtml(hedgeCostText)}</strong></div></div>`;
  } else if (premiumRaw !== '' && !Number.isFinite(contractValue)) {
    payoffMarkup = '<div class="calc-payoff"><div class="calc-payoff-box"><span class="label">Payoff estimate</span><strong>Contract value unavailable</strong></div></div>';
  }
  result.innerHTML = `<div class="calc-result-grid">
    <div><span class="label">Option entry</span><br><strong>SELL ${option.toUpperCase()} · ${escapeHtml(asset)} ${fmt(strike)} · nearest expiry ${escapeHtml(saleExpiry)} · ${lots} lot(s)</strong></div>
    <div><span class="label">Futures hedge</span><br><strong>${futureSide} · stop trigger $${fmt(trigger)} · limit $${fmt(limit)}</strong></div>
    <div><span class="label">Option hedge after confirmed futures fill</span><br><strong>${hedgeType} · ${escapeHtml(asset)} ${fmt(strike)} · next expiry ${escapeHtml(hedgeExpiry)} · match filled futures lots</strong></div>
    <div><span class="label">Premium target</span><br><strong>${escapeHtml(targetLine)}</strong></div>
  </div>${payoffMarkup}<p class="note">Conditional max loss assumes the futures stop-limit fills at its limit, the same-strike next-expiry option hedge fills at the premium entered above, and both hedge legs are closed at sale expiry. The 55% decay target exits the sold option only if the futures stop has not filled. Fees, slippage, gaps, and an unfilled stop are not included in this conditional estimate.</p>`;
}
$('calcAsset').addEventListener('change', () => { loadCalculatorExpiryData($('calcAsset').value).catch(() => {}); });
loadCalculatorExpiryData($('calcAsset').value).catch(() => {});
refresh(); loadSavedStrikeSelections(); setInterval(refresh, 2000);
</script>
</body></html>'''


def process_is_running() -> bool:
    global bot_pid
    if USE_SYSTEMD_BOT:
        bot_pid = find_existing_bot_pid()
        return bot_pid is not None
    if bot_process is not None:
        return bot_process.poll() is None
    if bot_pid is None:
        return False
    if os.name == "nt":
        return False
    try:
        cmdline = Path(f"/proc/{bot_pid}/cmdline").read_bytes().replace(b"\0", b" ").decode(errors="replace")
        return str(BOT_PATH) in cmdline
    except (OSError, ValueError):
        return False


def find_existing_bot_pid() -> int | None:
    """Find a detached strategy process so a dashboard restart can reattach safely."""
    if os.name == "nt":
        return None
    proc_root = Path("/proc")
    try:
        entries = list(proc_root.iterdir())
    except OSError:
        return None
    for entry in entries:
        if not entry.name.isdigit() or int(entry.name) == os.getpid():
            continue
        try:
            cmdline = (entry / "cmdline").read_bytes().replace(b"\0", b" ").decode(errors="replace")
            if str(BOT_PATH) in cmdline:
                return int(entry.name)
        except OSError:
            continue
    return None


def adopt_existing_bot() -> None:
    """Restore dashboard control of a bot that outlived a dashboard restart."""
    global bot_pid, strategy_requested_running, strategy_environment
    global active_timeframe, active_segment, selected_timeframe, selected_segment
    existing_pid = find_existing_bot_pid()
    if existing_pid is None:
        return
    bot_pid = existing_pid
    strategy_requested_running = True
    strategy_environment = os.environ.copy()
    active_timeframe = selected_timeframe = os.getenv("TIMEFRAME", "1h")
    active_segment = selected_segment = strategy_environment.get(
        "TRADE_SYMBOLS", selected_segment
    ).strip().upper()
    log.warning("Reattached to existing strategy process PID %d after dashboard restart", existing_pid)


def read_bot_status() -> tuple[str, str]:
    if not LOG_PATH.exists():
        return "STARTING", "Waiting for the bot process."
    try:
        for line in reversed(LOG_PATH.read_text(encoding="utf-8", errors="replace").splitlines()):
            marker = "BOT_STATUS|"
            if marker in line:
                parts = line.split(marker, 1)[1].split("|", 1)
                if len(parts) == 2:
                    return parts[0], parts[1]
    except OSError as exc:
        return "RETRYING", f"Could not read bot status: {exc}"
    return "STARTING", "Waiting for the bot process."


def launch_bot(environment: dict[str, str]) -> subprocess.Popen[str]:
    global bot_pid
    with LOG_PATH.open("a", encoding="utf-8") as log_file:
        process = subprocess.Popen(
            [sys.executable, "-u", str(BOT_PATH)],
            cwd=str(ROOT),
            env=environment,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0,
        )
    bot_pid = process.pid
    return process


def bot_watchdog() -> None:
    """Restart an unexpectedly exited bot until the dashboard Stop button is used."""
    global bot_process, bot_pid, restart_delay_seconds, restart_at, last_bot_launch_at, last_error
    while True:
        time.sleep(1)
        with state_lock:
            if not strategy_requested_running:
                continue
            if USE_SYSTEMD_BOT:
                # The independent systemd unit restarts crashed bots and
                # starts enabled bots again after a VPS reboot.
                if not process_is_running():
                    last_error = "Trading bot is restarting under systemd."
                else:
                    last_error = None
                continue
            now = time.monotonic()
            if process_is_running():
                continue
            if bot_process is not None or bot_pid is not None:
                exit_code = bot_process.returncode if bot_process is not None else "unknown"
                runtime = now - last_bot_launch_at
                bot_process = None
                bot_pid = None
                restart_delay_seconds = 5 if runtime >= 60 else min(max(restart_delay_seconds * 2, 5), 60)
                restart_at = now + restart_delay_seconds
                last_error = f"Bot process exited with code {exit_code}; restarting automatically."
                log.error("%s Next restart in %d seconds.", last_error, restart_delay_seconds)
            if strategy_environment is None or now < restart_at:
                continue
            try:
                bot_process = launch_bot(strategy_environment)
                last_bot_launch_at = now
                restart_at = 0.0
                log.warning("Restarted strategy process automatically; requested running state remains on.")
            except OSError as exc:
                last_error = f"Could not restart bot process: {exc}"
                restart_delay_seconds = min(max(restart_delay_seconds * 2, 5), 60)
                restart_at = now + restart_delay_seconds
                log.exception("%s Retrying in %d seconds.", last_error, restart_delay_seconds)


def parse_fill_time(value: Any) -> tuple[float, str]:
    """Return a sortable timestamp and readable India time for a Delta fill."""
    try:
        if isinstance(value, (int, float)) or str(value).isdigit():
            raw = float(value)
            seconds = raw / 1_000_000 if raw > 10_000_000_000_000 else raw / 1_000 if raw > 10_000_000_000 else raw
            moment = datetime.fromtimestamp(seconds, tz=timezone.utc)
        else:
            moment = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            if moment.tzinfo is None:
                moment = moment.replace(tzinfo=timezone.utc)
        moment = moment.astimezone(TRADE_TIMEZONE)
        return moment.timestamp(), moment.strftime("%d-%b %H:%M:%S")
    except (TypeError, ValueError, OverflowError, OSError):
        return 0.0, "â€”"


def read_strategy_reason_events() -> list[tuple[str, str]]:
    """Read recent structured bot events so legacy Delta orders still get reasons."""
    try:
        lines = LOG_PATH.read_text(encoding="utf-8", errors="replace").splitlines()[-5000:]
    except OSError:
        return []
    events: list[tuple[str, str]] = []
    for line in lines:
        if "TRADE_EVENT|" not in line:
            continue
        try:
            _, event = line.split("TRADE_EVENT|", 1)
            clock, message = event.split("|", 1)
            datetime.strptime(clock.strip(), "%H:%M:%S")
            events.append((clock.strip(), message.strip()))
        except ValueError:
            continue
    return events


def infer_trade_reason(symbol: str, event_epoch: float,
                       reason_events: list[tuple[str, str]]) -> str | None:
    """Match a fill to the closest same-segment strategy event in its log."""
    instrument = symbol.removesuffix("USD").lower()
    fill_moment = datetime.fromtimestamp(event_epoch, TRADE_TIMEZONE)
    matches: list[tuple[float, str]] = []
    for clock, message in reason_events:
        if not message.lower().startswith(instrument + " "):
            continue
        lower_message = message.lower()
        if "55% premium decay" in lower_message:
            reason = "55% option premium decay target"
        elif "ema 9/21" in lower_message:
            reason = "EMA 9/21 option entry"
        elif "hedge trigger" in lower_message:
            reason = "Strike-triggered futures and option hedge"
        else:
            continue
        event_time = datetime.strptime(clock, "%H:%M:%S").time()
        for day_offset in (-1, 0, 1):
            day = (fill_moment + timedelta(days=day_offset)).date()
            event_moment = datetime.combine(day, event_time).replace(tzinfo=TRADE_TIMEZONE)
            distance = abs((event_moment - fill_moment).total_seconds())
            if distance <= 90:
                matches.append((distance, reason))
    if matches:
        return min(matches, key=lambda item: item[0])[1]
    return None


def is_supported_history_fill(fill: dict[str, Any]) -> bool:
    product = fill.get("product") or {}
    underlying = str(
        fill.get("underlying_asset_symbol")
        or product.get("underlying_asset_symbol")
        or (product.get("underlying_asset") or {}).get("symbol", "")
    ).upper()
    symbol = str(fill.get("product_symbol") or product.get("symbol") or "").upper()
    if underlying in SUPPORTED_SYMBOLS:
        return True
    return any(
        symbol.startswith((asset, f"{asset}-", f"C-{asset}-", f"P-{asset}-"))
        for asset in SUPPORTED_SYMBOLS
    )


def fetch_delta_history(path: str, max_pages: int = 5) -> list[dict[str, Any]]:
    """Read recent pages across all products, then filter BTC/ETH locally."""
    rows: list[dict[str, Any]] = []
    cursor: str | None = None
    for _ in range(max_pages):
        params: dict[str, Any] = {"page_size": 50}
        if cursor:
            params["after"] = cursor
        payload = signed_request("GET", path, params)
        rows.extend(payload.get("result") or [])
        next_cursor = str((payload.get("meta") or {}).get("after") or "")
        if not next_cursor or next_cursor == cursor:
            break
        cursor = next_cursor
    return rows


def summarize_fills(
    fills: list[dict[str, Any]], stop_order_ids: set[str] | None = None,
    order_reasons: dict[str, str] | None = None,
    reason_events: list[tuple[str, str]] | None = None,
) -> list[dict[str, Any]]:
    """Turn Delta fills into entry/exit rows using the position snapshot on each fill."""
    stop_order_ids = stop_order_ids or set()
    order_reasons = order_reasons or {}
    reason_events = reason_events or []
    ordered = sorted(fills, key=lambda fill: parse_fill_time(fill.get("created_at"))[0])
    states: dict[str, dict[str, Any]] = {}
    activity: list[dict[str, Any]] = []
    for fill in ordered:
        symbol = str(fill.get("product_symbol") or (fill.get("product") or {}).get("symbol") or "")
        if not symbol:
            continue
        side = str(fill.get("side", "")).lower()
        is_stop_fill = str(fill.get("order_id", "")) in stop_order_ids
        reason = order_reasons.get(str(fill.get("order_id", "")))
        if is_stop_fill:
            reason = "Two-candle stop"
        elif not reason or reason == "Reason not found in strategy log":
            reason = infer_trade_reason(symbol, parse_fill_time(fill.get("created_at"))[0], reason_events)
            if not reason:
                reason = "Reason not found in strategy log"
        try:
            fill_size = abs(int(float(fill.get("size", 0))))
            fill_price = float(fill.get("price"))
        except (TypeError, ValueError):
            continue
        if side not in {"buy", "sell"} or fill_size <= 0:
            continue

        signed_fill = fill_size if side == "buy" else -fill_size
        metadata = fill.get("meta_data") or {}
        new_position = metadata.get("new_position") or {}
        prior_state = states.get(symbol, {"size": 0, "entry_price": None, "realized_pnl": None})
        try:
            new_size = int(new_position.get("size")) if new_position.get("size") is not None else int(prior_state["size"]) + signed_fill
        except (TypeError, ValueError):
            new_size = int(prior_state["size"]) + signed_fill
        prior_size = new_size - signed_fill
        if prior_state["size"] != 0:
            prior_size = int(prior_state["size"])

        entry_price = prior_state.get("entry_price")
        reported_entry = new_position.get("entry_price")
        try:
            reported_entry = float(reported_entry) if reported_entry not in (None, "") else None
        except (TypeError, ValueError):
            reported_entry = None
        new_sign = 1 if new_size > 0 else -1 if new_size < 0 else 0
        old_sign = 1 if prior_size > 0 else -1 if prior_size < 0 else 0
        event_epoch, event_time = parse_fill_time(fill.get("created_at"))
        realized = new_position.get("realized_pnl")
        try:
            realized = float(realized) if realized not in (None, "") else None
        except (TypeError, ValueError):
            realized = None
        previous_realized = prior_state.get("realized_pnl")
        currency = str(fill.get("settling_asset_symbol") or "USD")

        def add_row(event: str, entry: Any, exit_price: Any, pnl: Any = None) -> None:
            row_reason = reason
            if event.startswith(("EXIT ", "SL HIT", "REVERSE: CLOSE")) and (
                not row_reason or row_reason == "Reason not found in strategy log"
            ):
                row_reason = "Dashboard strategy exit"
            activity.append({
                "time": event_time,
                "sort_time": event_epoch,
                "symbol": symbol,
                "event": event,
                "reason": row_reason,
                "entry_price": entry,
                "exit_price": exit_price,
                "realized_pnl": pnl,
                "currency": currency,
            })

        if old_sign == 0 and new_sign != 0:
            entry_price = reported_entry or fill_price
            add_row("LONG ENTRY" if new_sign > 0 else "SHORT ENTRY", entry_price, None)
        elif old_sign == new_sign and abs(new_size) > abs(prior_size):
            entry_price = reported_entry or entry_price or fill_price
            add_row("ADD LONG" if new_sign > 0 else "ADD SHORT", entry_price, None)
        elif old_sign != 0 and (new_sign == 0 or old_sign != new_sign or abs(new_size) < abs(prior_size)):
            entry_price = entry_price or reported_entry
            event = "EXIT LONG" if old_sign > 0 else "EXIT SHORT"
            if new_sign != 0 and new_sign != old_sign:
                event = "REVERSE: CLOSE LONG" if old_sign > 0 else "REVERSE: CLOSE SHORT"
            if is_stop_fill:
                event = "SL HIT LONG" if old_sign > 0 else "SL HIT SHORT"
            fill_realized = realized
            if realized is not None and previous_realized is not None and new_sign == old_sign:
                fill_realized = realized - float(previous_realized)
            add_row(event, entry_price, fill_price, fill_realized)
            if new_sign != 0 and new_sign != old_sign:
                entry_price = reported_entry or fill_price
                add_row("OPEN LONG" if new_sign > 0 else "OPEN SHORT", entry_price, None)
        else:
            entry_price = reported_entry or entry_price

        states[symbol] = {
            "size": new_size,
            "entry_price": entry_price if new_size != 0 else None,
            "realized_pnl": realized if new_size != 0 else None,
        }

    return sorted(activity, key=lambda row: row["sort_time"], reverse=True)[:15]


def get_recent_trade_activity() -> tuple[list[dict[str, Any]], str | None]:
    """Fetch account fills and order metadata, then retain BTC/ETH history."""
    now = time.monotonic()
    with trade_activity_lock:
        if now - trade_activity_cache["checked_at"] < TRADE_ACTIVITY_CACHE_SECONDS:
            return list(trade_activity_cache["rows"]), trade_activity_cache["error"]
    try:
        fills = fetch_delta_history("/v2/fills")
        history = fetch_delta_history("/v2/orders/history")
        dashboard_order_ids: set[str] = set()
        dashboard_symbols: set[str] = set()
        stop_order_ids: set[str] = set()
        order_reasons: dict[str, str] = {}
        related_manual_close_ids: set[str] = set()
        for order in history:
            order_id = order.get("id")
            if order_id is None:
                continue
            order_id = str(order_id)
            client_id = str(order.get("client_order_id", "")).lower()
            if not (client_id.startswith("optbot-") or client_id.startswith("manualclose-")):
                continue
            dashboard_order_ids.add(order_id)
            if order.get("stop_order_type") == "stop_loss_order":
                stop_order_ids.add(order_id)
            if client_id.startswith("manualclose-"):
                order_reasons[order_id] = "Manual dashboard close"
            elif client_id.startswith("optbot-entry-"):
                order_reasons[order_id] = "EMA 9/21 option entry"
            elif client_id.startswith("optbot-target-"):
                order_reasons[order_id] = "55% option premium decay target"
            elif client_id.startswith("optbot-hedge-option-"):
                order_reasons[order_id] = "Futures hedge protection"
            elif client_id.startswith("optbot-"):
                order_reasons[order_id] = "Automated strategy order"
        for fill in fills:
            if str(fill.get("order_id", "")) in dashboard_order_ids and is_supported_history_fill(fill):
                symbol = str(fill.get("product_symbol") or (fill.get("product") or {}).get("symbol") or "")
                if symbol:
                    dashboard_symbols.add(symbol)
        for order in history:
            order_id = order.get("id")
            if order_id is None:
                continue
            order_id = str(order_id)
            if bool(order.get("reduce_only")) and str(order.get("product_symbol", "")) in dashboard_symbols:
                # Include a Delta UI close only as the exit leg of a contract
                # previously opened by this dashboard's strategy.
                related_manual_close_ids.add(order_id)
                order_reasons[order_id] = "Manual close on Delta"
        dashboard_order_ids.update(related_manual_close_ids)
        fills = [
            fill for fill in fills
            if is_supported_history_fill(fill)
            and str(fill.get("order_id", "")) in dashboard_order_ids
        ]
        rows = summarize_fills(
            fills, stop_order_ids, order_reasons,
            read_strategy_reason_events(),
        )
        error = None
    except Exception as exc:
        error = str(exc)
        with trade_activity_lock:
            rows = list(trade_activity_cache["rows"])
    with trade_activity_lock:
        trade_activity_cache.update(checked_at=time.monotonic(), rows=rows, error=error)
    return list(rows), error


def persist_settings(values: dict[str, str]) -> None:
    """Update only the requested .env values, preserving the credential lines."""
    env_path = ROOT / ".env"
    text = env_path.read_text(encoding="utf-8") if env_path.exists() else ""
    for key, value in values.items():
        pattern = re.compile(rf"(?m)^{re.escape(key)}=.*$")
        if pattern.search(text):
            text = pattern.sub(f"{key}={value}", text)
        else:
            if text and not text.endswith("\n"):
                text += "\n"
            text += f"{key}={value}\n"
    env_path.write_text(text, encoding="utf-8")


def read_strike_selections() -> dict[str, dict[str, Any]]:
    try:
        saved = json.loads(STRIKE_SELECTION_PATH.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        saved = {}
    result: dict[str, dict[str, Any]] = {}
    for asset in ("BTC", "ETH"):
        row = saved.get(asset, {}) if isinstance(saved, dict) else {}
        if row.get("kind") in ("put", "call") and row.get("strike") not in (None, ""):
            result[asset] = {"kind": row["kind"], "strike": float(row["strike"])}
            continue
        # Read the previous two-selector format without keeping two choices.
        old_put = row.get("put")
        old_call = row.get("call")
        if old_put not in (None, "") and old_call in (None, ""):
            result[asset] = {"kind": "put", "strike": float(old_put)}
        elif old_call not in (None, "") and old_put in (None, ""):
            result[asset] = {"kind": "call", "strike": float(old_call)}
        else:
            result[asset] = {"kind": "auto", "strike": None}
    return result


def write_strike_selections(selections: dict[str, dict[str, Any]]) -> None:
    try:
        saved = json.loads(STRIKE_SELECTION_PATH.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        saved = {}
    saved.update(selections)
    temporary = STRIKE_SELECTION_PATH.with_suffix(".tmp")
    temporary.write_text(json.dumps(saved, separators=(",", ":")), encoding="utf-8")
    temporary.replace(STRIKE_SELECTION_PATH)


def read_sale_expiry() -> str | None:
    try:
        saved = json.loads(STRIKE_SELECTION_PATH.read_text(encoding="utf-8"))
        value = saved.get("sale_expiry") if isinstance(saved, dict) else None
        return str(value) if value not in (None, "", "AUTO") else None
    except (OSError, ValueError, TypeError, AttributeError):
        return None


def write_sale_expiry(value: str | None) -> None:
    try:
        saved = json.loads(STRIKE_SELECTION_PATH.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        saved = {}
    saved["sale_expiry"] = value
    temporary = STRIKE_SELECTION_PATH.with_suffix(".tmp")
    temporary.write_text(json.dumps(saved, separators=(",", ":")), encoding="utf-8")
    temporary.replace(STRIKE_SELECTION_PATH)


def request_entries_after_save(assets: list[str]) -> dict[str, str]:
    """Queue a live entry now, or at the open trade's 5:31 PM expiry cycle."""
    if not (strategy_requested_running or process_is_running()):
        return {}
    now = datetime.now(TRADE_TIMEZONE)
    try:
        state = json.loads(OPTIONS_STATE_PATH.read_text(encoding="utf-8"))
        trades = state.get("trades", {}) if isinstance(state, dict) else {}
    except (OSError, ValueError, TypeError):
        trades = {}
    try:
        requests = json.loads(ENTRY_REQUEST_PATH.read_text(encoding="utf-8"))
        if not isinstance(requests, dict):
            requests = {}
    except (OSError, ValueError):
        requests = {}

    result: dict[str, str] = {}
    for asset in assets:
        if asset not in ("BTC", "ETH"):
            continue
        trade = trades.get(asset) if isinstance(trades, dict) else None
        live_trade = False
        if trade:
            option = trade.get("option") if isinstance(trade, dict) else None
            try:
                product_id = int((option or {}).get("product_id"))
                product_symbol = str((option or {}).get("symbol", ""))
                positions = get_margined_positions([product_id])
                live_trade = abs(int(float((positions.get(product_symbol) or {}).get("size", 0) or 0))) > 0
            except Exception as exc:
                raise RuntimeError(f"Could not confirm whether {asset} has an open Delta option position: {exc}") from exc
        if live_trade:
            expiry_text = ((trade.get("option") or {}).get("expiry")
                           if isinstance(trade, dict) else None)
            try:
                expiry = datetime.fromisoformat(str(expiry_text))
                if expiry.tzinfo is None:
                    expiry = expiry.replace(tzinfo=TRADE_TIMEZONE)
                else:
                    expiry = expiry.astimezone(TRADE_TIMEZONE)
                not_before = datetime.combine(expiry.date(), datetime.min.time(), tzinfo=TRADE_TIMEZONE).replace(hour=17, minute=31)
            except (TypeError, ValueError):
                cycle_date = now.date() if (now.hour, now.minute) < (17, 31) else now.date() + timedelta(days=1)
                not_before = datetime.combine(cycle_date, datetime.min.time(), tzinfo=TRADE_TIMEZONE).replace(hour=17, minute=31)
            if not_before < now:
                not_before = now
            result[asset] = f"queued for {not_before.strftime('%d %b %Y %I:%M %p')} IST after its current trade"
        else:
            not_before = now
            result[asset] = "requested immediately; no open strategy trade"
        requests[asset] = {"not_before": not_before.isoformat(), "requested_at": now.isoformat()}

    if result:
        temporary = ENTRY_REQUEST_PATH.with_suffix(".tmp")
        temporary.write_text(json.dumps(requests, separators=(",", ":")), encoding="utf-8")
        temporary.replace(ENTRY_REQUEST_PATH)
    return result


def live_otm_strikes(asset: str, selected_sale_expiry: str | None = None,
                     strict_sale_expiry: bool = False) -> dict[str, Any]:
    products, tickers = get_products_and_tickers(asset)
    spot = current_price(asset, tickers)
    now = datetime.now().astimezone()
    expiring = [(expiry_value(product), product) for product in products]
    expiring = [(expiry, product) for expiry, product in expiring if expiry and expiry > now]
    if not expiring:
        raise RuntimeError(f"Delta returned no live option expiries for {asset}.")
    all_expiries = sorted({expiry.date() for expiry, _ in expiring})
    sale_dates = all_expiries[:-1]
    if not sale_dates:
        raise RuntimeError(f"Delta returned no sale expiry with a later expiry available to hedge {asset}.")
    nearest_date = sale_dates[0]
    sale_expiries = [expiry_date.isoformat() for expiry_date in sale_dates]
    if selected_sale_expiry:
        try:
            requested_date = datetime.fromisoformat(selected_sale_expiry[:10]).date().isoformat()
        except ValueError:
            requested_date = ""
        if requested_date in sale_expiries:
            sale_date = datetime.fromisoformat(requested_date).date()
        elif strict_sale_expiry:
            raise RuntimeError("Selected sale expiry is no longer available. Choose an available sale expiry.")
        else:
            sale_date = datetime.fromisoformat(nearest_date.isoformat()).date()
    else:
        sale_date = nearest_date
    later_dates = [expiry.date() for expiry, _ in expiring if expiry.date() > sale_date]
    if not later_dates:
        raise RuntimeError(f"Delta returned no later expiry to hedge selected {asset} sale expiry {sale_date.isoformat()}.")
    hedge_date = min(later_dates)
    next_call_strikes: set[float] = set()
    next_put_strikes: set[float] = set()
    for expiry, product in expiring:
        if expiry.date() != hedge_date:
            continue
        try:
            strike = float(product.get("strike_price"))
        except (TypeError, ValueError):
            continue
        if product.get("contract_type") == "call_options":
            next_call_strikes.add(strike)
        elif product.get("contract_type") == "put_options":
            next_put_strikes.add(strike)
    puts: set[float] = set()
    calls: set[float] = set()
    for expiry, product in expiring:
        if expiry.date() != sale_date:
            continue
        try:
            strike = float(product.get("strike_price"))
        except (TypeError, ValueError):
            continue
        kind = product.get("contract_type")
        if kind == "put_options" and strike < spot and strike in next_call_strikes:
            puts.add(strike)
        elif kind == "call_options" and strike > spot and strike in next_put_strikes:
            calls.add(strike)
    if not puts and not calls:
        raise RuntimeError(f"Delta returned no OTM strikes shared by the selected sale expiry and its following expiry for {asset}.")
    contract_values: dict[str, dict[str, str]] = {"call": {}, "put": {}}
    for expiry, product in expiring:
        if expiry.date() != sale_date or product.get("contract_type") not in ("call_options", "put_options"):
            continue
        try:
            strike_key = format(float(product.get("strike_price")), "g")
        except (TypeError, ValueError):
            continue
        contract_value = product.get("contract_value")
        if contract_value not in (None, ""):
            kind_key = "call" if product.get("contract_type") == "call_options" else "put"
            contract_values[kind_key][strike_key] = str(contract_value)
    return {
        "spot": spot,
        "sale_expiries": sale_expiries,
        "sale_expiry": sale_date.isoformat(),
        "hedge_expiry": hedge_date.isoformat(),
        "contract_values": contract_values,
        "puts": sorted(puts),
        "calls": sorted(calls),
    }


def calculator_expiry_details(asset: str) -> dict[str, Any]:
    """Return nearest calculator expiries and contract values without paging tickers."""
    now_mono = time.monotonic()
    with calculator_expiry_lock:
        cached = calculator_expiry_cache.get(asset)
        if cached and now_mono - float(cached.get("checked_at", 0)) < CALCULATOR_EXPIRY_CACHE_SECONDS:
            return cached["value"]

    products: list[dict[str, Any]] = []
    cursor = None
    for _ in range(10):
        params: dict[str, Any] = {
            "contract_types": "call_options,put_options", "states": "live",
            "underlying_asset_symbols": asset, "page_size": 100,
        }
        if cursor:
            params["after"] = cursor
        data = request_api("GET", "/v2/products", params)
        batch = data.get("result") or []
        products.extend(
            product for product in batch
            if str(product.get("underlying_asset_symbol") or
                   (product.get("underlying_asset") or {}).get("symbol", "")).upper() == asset
        )
        cursor = (data.get("meta") or {}).get("after")
        if not cursor or not batch:
            break

    now = datetime.now().astimezone()
    expiring = [(expiry_value(product), product) for product in products]
    expiring = [(expiry, product) for expiry, product in expiring if expiry and expiry > now]
    all_expiries = sorted({expiry.date() for expiry, _ in expiring})
    sale_dates = all_expiries[:-1]
    if not sale_dates:
        raise RuntimeError(f"Delta returned no sale expiry with a following hedge expiry for {asset}.")
    sale_date = sale_dates[0]
    hedge_date = min(expiry.date() for expiry, _ in expiring if expiry.date() > sale_date)
    contract_values: dict[str, dict[str, str]] = {"call": {}, "put": {}}
    hedge_contract_values: dict[str, dict[str, str]] = {"call": {}, "put": {}}
    for expiry, product in expiring:
        if expiry.date() not in (sale_date, hedge_date):
            continue
        kind = product.get("contract_type")
        if kind not in ("call_options", "put_options"):
            continue
        contract_value = product.get("contract_value")
        if contract_value in (None, ""):
            continue
        try:
            strike_key = format(float(product.get("strike_price")), "g")
        except (TypeError, ValueError):
            continue
        target_values = contract_values if expiry.date() == sale_date else hedge_contract_values
        target_values["call" if kind == "call_options" else "put"][strike_key] = str(contract_value)
    future_product = request_api("GET", f"/v2/products/{asset}USD").get("result") or {}
    future_contract_value = future_product.get("contract_value")
    value = {
        "sale_expiry": sale_date.isoformat(),
        "hedge_expiry": hedge_date.isoformat(),
        "contract_values": contract_values,
        "hedge_contract_values": hedge_contract_values,
        "future_contract_value": str(future_contract_value) if future_contract_value not in (None, "") else None,
    }
    with calculator_expiry_lock:
        calculator_expiry_cache[asset] = {"checked_at": time.monotonic(), "value": value}
    return value


def get_public_ip() -> tuple[str | None, str | None]:
    """Return the server's current public egress IP, caching the lookup for a minute."""
    with ip_lock:
        if time.monotonic() - ip_cache["checked_at"] < 60:
            return ip_cache["address"], ip_cache["error"]
        try:
            response = requests.get("https://api.ipify.org", timeout=5)
            response.raise_for_status()
            address = response.text.strip()
            if not address:
                raise ValueError("IP lookup returned an empty response")
            ip_cache.update(address=address, checked_at=time.monotonic(), error=None)
        except Exception as exc:
            ip_cache.update(address=None, checked_at=time.monotonic(), error=str(exc))
        return ip_cache["address"], ip_cache["error"]


def get_inr_account_balance() -> tuple[str | None, str | None]:
    """Read the USD wallet balance and convert it to INR at the configured fixed rate."""
    now = time.monotonic()
    with inr_balance_lock:
        if now - inr_balance_cache["checked_at"] < INR_BALANCE_CACHE_SECONDS:
            return inr_balance_cache["value"], inr_balance_cache["error"]
    try:
        payload = signed_request("GET", "/v2/wallet/balances")
        wallets = payload.get("result", [])
        usd_wallet = next(
            (item for item in wallets if str(item.get("asset_symbol", "")).upper() == "USD"),
            None,
        )
        if usd_wallet is not None and usd_wallet.get("balance") not in (None, ""):
            usd_balance = Decimal(str(usd_wallet["balance"]))
            value, error = format(usd_balance * Decimal("85"), "f"), None
        else:
            inr_wallet = next(
                (item for item in wallets if str(item.get("asset_symbol", "")).upper() == "INR"),
                None,
            )
            if inr_wallet is None or inr_wallet.get("balance") in (None, ""):
                raise RuntimeError("Delta did not return a USD or INR wallet balance.")
            value, error = str(inr_wallet["balance"]), None
    except (InvalidOperation, ValueError) as exc:
        value, error = None, f"Delta returned an invalid wallet balance: {exc}"
    except Exception as exc:
        value, error = None, str(exc)
    with inr_balance_lock:
        inr_balance_cache.update(checked_at=time.monotonic(), value=value, error=error)
    return value, error


def get_margined_positions(product_ids: list[int]) -> dict[str, dict[str, Any]]:
    data = signed_request("GET", "/v2/positions/margined", {
        "product_ids": ",".join(str(product_id) for product_id in product_ids),
    })
    return {
        str(position.get("product_symbol")): position
        for position in data.get("result", [])
    }


def get_live_tickers(symbols: list[str]) -> dict[str, dict[str, Any]]:
    """Read one live L1 ticker batch for the active strategy legs."""
    clean_symbols = sorted({str(symbol) for symbol in symbols if symbol})
    if not clean_symbols:
        return {}
    if len(clean_symbols) > 10:
        raise ValueError("Delta ticker requests support at most ten symbols.")
    data = signed_request("GET", "/v2/tickers/" + ",".join(clean_symbols))
    result = data.get("result") or []
    rows = [result] if isinstance(result, dict) else result
    return {str(row.get("symbol")): row for row in rows if row.get("symbol")}


def executable_leg_pnl(position: dict[str, Any], ticker: dict[str, Any]) -> tuple[float, float]:
    """Estimate P&L at the executable top-of-book price: ask to close shorts, bid to close longs."""
    size = int(float(position.get("size", 0) or 0))
    if not size:
        return 0.0, 0.0
    product = position.get("product") or {}
    if str(product.get("notional_type", "")).lower() != "vanilla":
        raise ValueError("Executable P&L display currently supports USD-quoted vanilla contracts only.")
    if product.get("contract_value") in (None, ""):
        raise ValueError("Delta did not return the product contract value.")
    contract_value = float(product["contract_value"])
    entry_price = float(position.get("entry_price"))
    quotes = ticker.get("quotes") or {}
    quote_key = "best_ask" if size < 0 else "best_bid"
    exit_price = quotes.get(quote_key)
    if exit_price in (None, "", 0, "0"):
        raise ValueError(f"Delta has no {quote_key.replace('_', ' ')} for {ticker.get('symbol', 'position')}.")
    exit_price = float(exit_price)
    return (exit_price - entry_price) * size * contract_value, exit_price


@app.get("/")
def index():
    return PAGE


def build_status_snapshot() -> dict[str, Any]:
    global last_error
    with state_lock:
        process_alive = process_is_running()
        running = strategy_requested_running or process_alive
        bot_health, bot_message = read_bot_status()
        if stopping_requested and process_alive:
            bot_health, bot_message = "STOPPING", "Stopping the strategy; open positions are left as they are."
        elif running and not process_alive:
            bot_health, bot_message = "RESTARTING", last_error or "Bot process exited; waiting for automatic restart."
        elif running and bot_health == "STOPPED":
            bot_health, bot_message = "STARTING", "Starting the options strategy."
        if running and bot_health == "OK":
            last_error = None

    positions: list[dict[str, Any]] = []
    live_position_ids: set[int] = set()
    trends: dict[str, Any] = {}
    positions_error = None if API_KEY and API_SECRET else "Add Delta API credentials to .env."
    try:
        saved = json.loads(OPTIONS_STATE_PATH.read_text(encoding="utf-8"))
        trends = saved.get("trends") or {}
        for asset, trade in (saved.get("trades") or {}).items():
            option = trade.get("option") or {}
            for product_id in (option.get("product_id"), (trade.get("future") or {}).get("product_id"),
                               (trade.get("hedge_option") or {}).get("product_id")):
                if product_id is not None:
                    live_position_ids.add(int(product_id))
            positions.append({
                "symbol": option.get("symbol", asset), "asset": asset,
                "size": -int(trade.get("lots", 0)),
                "direction": trade.get("direction", ""),
                "entry_price": trade.get("entry_premium"),
                "mark_price": trade.get("last_premium"),
                "risk_reward_target": float(trade.get("entry_premium", 0)) * 0.45,
                "phase": trade.get("phase", ""), "strike": option.get("strike"),
                "hedge_option_type": trade.get("hedge_option_type"),
                "confirmed_open": None,
                "hedge_open": bool(trade.get("hedge_open")), "expiry": option.get("expiry"),
                "hedge_filled_size": max(int(trade.get("future_filled_size", 0)),
                                          int(trade.get("option_hedge_filled_size", 0))),
                "future_filled_size": int(trade.get("future_filled_size", 0)),
                "option_hedge_filled_size": int(trade.get("option_hedge_filled_size", 0)),
                "future_symbol": (trade.get("future") or {}).get("symbol"),
                "future_side": trade.get("future_side"),
                "hedge_option_symbol": (trade.get("hedge_option") or {}).get("symbol"),
                "hedge_stop_price": trade.get("hedge_stop_price"),
                "hedge_limit_price": trade.get("hedge_limit_price"),
                "hedge_stop_state": (trade.get("hedge_stop_order") or {}).get("state"),
                "unrealized_pnl": None,
                "hedge_status": "NOT FILLED",
                "hedge_legs": [],
            })
        for carry in (saved.get("carry_hedges") or []):
            option = carry.get("option") or {}
            if not option.get("symbol"):
                continue
            if option.get("product_id") is not None:
                live_position_ids.add(int(option["product_id"]))
            positions.append({
                "symbol": option["symbol"], "asset": carry.get("asset"),
                "size": int(carry.get("lots", 0)), "direction": "",
                "entry_price": carry.get("entry_price"), "mark_price": None,
                "risk_reward_target": None, "phase": "carry_hedge",
                "strike": option.get("strike"),
                "hedge_option_type": option.get("contract_type"),
                "confirmed_open": None,
                "hedge_open": False, "expiry": option.get("expiry"),
                "hedge_filled_size": int(carry.get("lots", 0)),
                "future_filled_size": 0, "option_hedge_filled_size": int(carry.get("lots", 0)),
                "future_symbol": None, "future_side": None,
                "hedge_option_symbol": option["symbol"],
                "hedge_stop_price": None, "hedge_limit_price": None,
                "hedge_stop_state": None, "unrealized_pnl": None,
                "hedge_status": "SELECTED EXPIRY OPEN", "hedge_legs": [],
            })
    except FileNotFoundError:
        pass
    except (OSError, ValueError, TypeError) as exc:
        positions_error = f"Could not read saved strategy state: {exc}"

    if API_KEY and API_SECRET and live_position_ids and not positions_error:
        try:
            delta_positions = get_margined_positions(sorted(live_position_ids))
            for position in positions:
                position["confirmed_open"] = any(
                    int(float(delta_positions.get(str(symbol), {}).get("size", 0) or 0)) != 0
                    for symbol in (position.get("symbol"), position.get("future_symbol"), position.get("hedge_option_symbol"))
                    if symbol
                )
            leg_symbols = [symbol for position in positions for symbol in (
                position.get("symbol"), position.get("future_symbol"),
                position.get("hedge_option_symbol")) if symbol]
            tickers = get_live_tickers(leg_symbols)
            for position in positions:
                if position.get("phase") == "carry_hedge":
                    leg_specs = [("Selected-expiry hedge", position.get("symbol"), True)]
                else:
                    leg_specs = [
                        ("Sold option", position.get("symbol"), position.get("phase") not in ("entry_pending", "hedge_only")),
                        ("Futures", position.get("future_symbol"), position.get("future_filled_size", 0) > 0),
                        ("Hedge option", position.get("hedge_option_symbol"),
                         position.get("option_hedge_filled_size", 0) > 0),
                    ]
                pnl_values = []
                live_legs = []
                pnl_complete = True
                for label, symbol, expected_open in leg_specs:
                    if not symbol:
                        continue
                    delta_position = delta_positions.get(str(symbol))
                    if not delta_position or not int(float(delta_position.get("size", 0) or 0)):
                        if expected_open:
                            pnl_complete = False
                        continue
                    size = int(float(delta_position.get("size", 0) or 0))
                    ticker = tickers.get(str(symbol))
                    try:
                        if not ticker:
                            raise ValueError(f"No current ticker for {symbol}.")
                        leg_pnl, exit_quote = executable_leg_pnl(delta_position, ticker)
                        pnl_values.append(leg_pnl)
                    except (TypeError, ValueError) as exc:
                        leg_pnl = None
                        exit_quote = None
                        pnl_complete = False
                        log.debug("Could not price %s P&L at bid/ask: %s", symbol, exc)
                    live_legs.append({
                        "label": label, "symbol": str(symbol),
                        "side": "LONG" if size > 0 else "SHORT", "size": abs(size),
                        "unrealized_pnl": leg_pnl, "exit_quote": exit_quote,
                        "quote_side": "ASK" if size < 0 else "BID",
                    })
                if pnl_values and pnl_complete:
                    position["unrealized_pnl"] = sum(pnl_values)
                else:
                    position["unrealized_pnl"] = None
                position["hedge_legs"] = live_legs
                if position.get("phase") in ("hedge_only", "carry_hedge"):
                    hedge_position = delta_positions.get(str(position.get("hedge_option_symbol"))) or {}
                    hedge_product = saved.get("trades", {}).get(position.get("asset"), {}).get("hedge_option") or {}
                    if position.get("phase") == "carry_hedge":
                        hedge_product = next((item.get("option") or {} for item in saved.get("carry_hedges", [])
                                              if item.get("asset") == position.get("asset") and
                                              (item.get("option") or {}).get("symbol") == position.get("symbol")), {})
                    position["strike"] = hedge_product.get("strike", position.get("strike"))
                    hedge_entry = hedge_position.get("entry_price")
                    position["entry_price"] = float(hedge_entry) if hedge_entry not in (None, "") else None
                    position["risk_reward_target"] = None
                    position["hedge_status"] = "SELECTED EXPIRY OPEN"
                hedge_filled_size = int(position.get("hedge_filled_size", 0))
                if position.get("phase") in ("hedge_only", "carry_hedge"):
                    position["hedge_status"] = "SELECTED EXPIRY OPEN"
                elif position.get("hedge_open"):
                    position["hedge_status"] = "FILLED"
                elif hedge_filled_size > 0:
                    position["hedge_status"] = "PARTIAL"
        except Exception as exc:
            log.warning("Could not refresh live bid/ask strategy P&L from Delta: %s", exc)
            for position in positions:
                position["unrealized_pnl"] = None

    if API_KEY and API_SECRET:
        trade_activity, trade_activity_error = get_recent_trade_activity()
        inr_balance, balance_error = get_inr_account_balance()
    else:
        trade_activity, trade_activity_error = [], "Add Delta API credentials to show recent trade history."
        inr_balance, balance_error = None, "Add Delta API credentials to .env to read the account balance."
    public_ip, public_ip_error = get_public_ip()
    return {
        "running": running, "process_alive": process_alive, "bot_health": bot_health,
        "bot_message": bot_message,
        "timeframe": active_timeframe if running else selected_timeframe,
        "segment": active_segment if running else selected_segment,
        "sizes": selected_sizes, "live_enabled": LIVE_TRADING,
        "positions": positions, "positions_error": positions_error, "trends": trends,
        "public_ip": public_ip, "public_ip_error": public_ip_error, "api_error": balance_error,
        "inr_balance": inr_balance, "balance_error": balance_error,
        "trade_activity": trade_activity, "trade_activity_error": trade_activity_error,
        "last_error": last_error, "supported_timeframes": list(SUPPORTED_TIMEFRAMES),
    }


def refresh_status_cache() -> None:
    """Fetch slow Delta account data off the request path for a responsive UI."""
    global status_snapshot
    while True:
        try:
            snapshot = build_status_snapshot()
            with status_snapshot_lock:
                status_snapshot = snapshot
        except Exception:
            log.exception("Could not refresh dashboard status snapshot")
        time.sleep(2)


@app.get("/api/status")
def status():
    with status_snapshot_lock:
        snapshot = dict(status_snapshot) if status_snapshot is not None else {
            "running": strategy_requested_running or process_is_running(),
            "process_alive": process_is_running(),
            "bot_health": "STARTING" if strategy_requested_running else "STOPPED",
            "bot_message": "Loading the latest Delta account data.",
            "timeframe": active_timeframe or selected_timeframe,
            "segment": active_segment or selected_segment,
            "sizes": selected_sizes,
            "live_enabled": LIVE_TRADING,
            "positions": [],
            "positions_error": "Loading live data from Deltaâ€¦",
            "public_ip": None,
            "public_ip_error": None,
            "api_error": "Loading Delta account connectionâ€¦" if API_KEY and API_SECRET else "Add Delta API credentials to .env.",
            "inr_balance": None,
            "balance_error": "Loading INR account balance from Deltaâ€¦" if API_KEY and API_SECRET else "Add Delta API credentials to .env to read the account balance.",
            "trade_activity": [],
            "trade_activity_error": "Loading recent fills from Deltaâ€¦" if API_KEY and API_SECRET else "Add Delta API credentials to show recent trade history.",
            "last_error": last_error,
            "supported_timeframes": list(SUPPORTED_TIMEFRAMES),
            "trends": {},
        }
    with state_lock:
        process_alive = process_is_running()
        running = strategy_requested_running or process_alive
        snapshot.update(
            running=running,
            process_alive=process_alive,
            timeframe=active_timeframe if running and active_timeframe else selected_timeframe,
            segment=active_segment if running and active_segment else selected_segment,
            sizes=selected_sizes,
            live_enabled=LIVE_TRADING,
        )
        if stopping_requested and process_alive:
            snapshot.update(
                bot_health="STOPPING",
                bot_message="Cancelling pending bot orders; open positions remain open.",
            )
        elif running and not process_alive:
            snapshot.update(
                bot_health="RESTARTING",
                bot_message=last_error or "Bot process exited; waiting for automatic restart.",
            )
        elif not running:
            snapshot.update(bot_health="STOPPED", bot_message="Stopped by request.")
    return jsonify(snapshot)


@app.get("/api/strike-selection")
def get_strike_selection():
    return jsonify(ok=True, selection=read_strike_selections(), sale_expiry=read_sale_expiry())


@app.get("/api/otm-strikes")
def get_otm_strikes():
    asset = str(request.args.get("asset", "")).upper()
    if asset not in ("BTC", "ETH"):
        return jsonify(error="Choose BTC or ETH."), 400
    try:
        explicit_expiry = request.args.get("sale_expiry")
        requested_expiry = explicit_expiry
        if explicit_expiry == "AUTO":
            requested_expiry = None
        elif explicit_expiry is None:
            requested_expiry = read_sale_expiry()
        chain = live_otm_strikes(asset, requested_expiry,
                                 strict_sale_expiry=explicit_expiry not in (None, "", "AUTO"))
    except Exception as exc:
        log.warning("Could not load %s OTM strikes: %s", asset, exc)
        return jsonify(error=f"Could not load live {asset} OTM strikes: {exc}"), 502
    return jsonify(ok=True, asset=asset, selection=read_strike_selections().get(asset, {}), **chain)


@app.get("/api/calculator-expiries")
def get_calculator_expiries():
    asset = str(request.args.get("asset", "")).upper()
    if asset not in ("BTC", "ETH"):
        return jsonify(error="Choose BTC or ETH."), 400
    try:
        details = calculator_expiry_details(asset)
    except Exception as exc:
        log.warning("Could not load calculator expiry details for %s: %s", asset, exc)
        return jsonify(error=f"Could not load expiry details from Delta: {exc}"), 502
    return jsonify(ok=True, asset=asset, **details)


@app.post("/api/sale-expiry")
def save_shared_sale_expiry():
    body = request.get_json(silent=True) or {}
    selected_expiry = body.get("sale_expiry")
    if selected_expiry in (None, "", "AUTO"):
        write_sale_expiry(None)
        assets = [asset for asset in (active_segment or selected_segment).split(",")
                  if asset in ("BTC", "ETH")]
        return jsonify(ok=True, sale_expiry=None,
                       strategy_running=strategy_requested_running or process_is_running(),
                       entry_requests=request_entries_after_save(assets))
    try:
        # Validate that the same sale expiry and a following hedge expiry exist for both assets.
        for asset in ("BTC", "ETH"):
            live_otm_strikes(asset, str(selected_expiry), strict_sale_expiry=True)
    except Exception as exc:
        return jsonify(error=f"That sale expiry is not available for both BTC and ETH: {exc}"), 400
    try:
        write_sale_expiry(str(selected_expiry)[:10])
    except OSError as exc:
        log.exception("Could not save shared sale expiry")
        return jsonify(error=f"Could not save sale expiry: {exc}"), 500
    assets = [asset for asset in (active_segment or selected_segment).split(",")
              if asset in ("BTC", "ETH")]
    return jsonify(ok=True, sale_expiry=str(selected_expiry)[:10],
                   strategy_running=strategy_requested_running or process_is_running(),
                   entry_requests=request_entries_after_save(assets))


@app.post("/api/strike-selection")
def save_strike_selection():
    body = request.get_json(silent=True) or {}
    asset = str(body.get("asset", "")).upper()
    if asset not in ("BTC", "ETH"):
        return jsonify(error="Choose BTC or ETH."), 400
    try:
        selected_expiry = read_sale_expiry()
        chain = live_otm_strikes(asset, selected_expiry)
        kind = str(body.get("kind", "auto")).lower()
        if kind == "auto":
            selection = {"kind": "auto", "strike": None}
        elif kind in ("put", "call"):
            strike = float(body.get("strike"))
            allowed = {float(value) for value in chain[f"{kind}s"]}
            if strike not in allowed:
                raise ValueError(f"{strike:g} is no longer an available shared OTM {kind} strike. Refresh the strike list and choose an available strike.")
            selection = {"kind": kind, "strike": strike}
        else:
            raise ValueError("Choose an OTM put, Automatic selection, or an OTM call.")
    except (TypeError, ValueError) as exc:
        return jsonify(error=str(exc)), 400
    except Exception as exc:
        log.warning("Could not validate %s strike selection: %s", asset, exc)
        return jsonify(error=f"Could not validate live {asset} OTM strikes: {exc}"), 502
    saved = read_strike_selections()
    saved[asset] = selection
    try:
        write_strike_selections(saved)
    except OSError as exc:
        log.exception("Could not save %s strike selection", asset)
        return jsonify(error=f"Could not save strike selection: {exc}"), 500
    return jsonify(ok=True, asset=asset, selection=selection, sale_expiry=chain["sale_expiry"],
                   strategy_running=strategy_requested_running or process_is_running(),
                   entry_requests=request_entries_after_save([asset]))


@app.post("/api/timeframe")
def set_timeframe():
    global selected_timeframe
    body = request.get_json(silent=True) or {}
    timeframe = str(body.get("timeframe", "")).lower()
    if timeframe not in SUPPORTED_TIMEFRAMES:
        return jsonify(error="Choose 10m, 15m, 30m, 1h or 4h."), 400
    with state_lock:
        if strategy_requested_running or process_is_running():
            return jsonify(error="Stop the strategy before changing timeframe."), 409
        selected_timeframe = timeframe
    return jsonify(ok=True, timeframe=timeframe)


@app.post("/api/settings")
def set_settings():
    global selected_timeframe, selected_segment, selected_sizes
    body = request.get_json(silent=True) or {}
    timeframe = str(body.get("timeframe", selected_timeframe)).lower()
    segment = str(body.get("segment", selected_segment)).upper()
    try:
        lots = int(body.get("lots_per_segment", selected_sizes["LOTS_PER_SEGMENT"]))
    except (TypeError, ValueError):
        return jsonify(error="Lot sizes must be whole numbers."), 400
    if timeframe not in SUPPORTED_TIMEFRAMES:
        return jsonify(error="Choose 10m, 15m, 30m, 1h or 4h."), 400
    if segment not in SUPPORTED_SEGMENTS:
        return jsonify(error="Choose BTC, ETH, or both."), 400
    if not (1 <= lots <= 10000):
        return jsonify(error="Lot sizes must be from 1 to 10000."), 400
    with state_lock:
        if strategy_requested_running or process_is_running():
            return jsonify(error="Stop the strategy before changing settings."), 409
        selected_timeframe = timeframe
        selected_segment = segment
        selected_sizes = {"LOTS_PER_SEGMENT": lots}
        persist_settings({"TIMEFRAME": timeframe, "TRADE_SYMBOLS": segment, "LOTS_PER_SEGMENT": str(lots)})
    return jsonify(ok=True, timeframe=timeframe, segment=segment, sizes=selected_sizes)


@app.post("/api/start")
def start():
    global bot_process, bot_pid, active_timeframe, active_segment, selected_timeframe, selected_segment, selected_sizes, last_error
    global strategy_requested_running, strategy_environment, restart_delay_seconds, restart_at, last_bot_launch_at, stopping_requested
    if not LIVE_TRADING:
        return jsonify(error="Live trading is disabled. Set ENABLE_LIVE_TRADING=true in .env, then restart the dashboard."), 409
    body = request.get_json(silent=True) or {}
    timeframe = str(body.get("timeframe", selected_timeframe)).lower()
    segment = str(body.get("segment", selected_segment)).upper()
    if timeframe not in SUPPORTED_TIMEFRAMES:
        return jsonify(error="Choose 10m, 15m, 30m, 1h or 4h."), 400
    if segment not in SUPPORTED_SEGMENTS:
        return jsonify(error="Choose BTC, ETH, or both."), 400
    try:
        lots = int(body.get("lots_per_segment", selected_sizes["LOTS_PER_SEGMENT"]))
    except (TypeError, ValueError):
        return jsonify(error="Lot sizes must be whole numbers."), 400
    if not (1 <= lots <= 10000):
        return jsonify(error="Lot sizes must be from 1 to 10000."), 400

    with state_lock:
        if strategy_requested_running or process_is_running():
            return jsonify(error="Strategy is already running."), 409
        env = os.environ.copy()
        env["TIMEFRAME"] = timeframe
        env["TRADE_SYMBOLS"] = segment
        env["LOTS_PER_SEGMENT"] = str(lots)
        try:
            persist_settings({"TIMEFRAME": timeframe, "TRADE_SYMBOLS": segment,
                              "LOTS_PER_SEGMENT": str(lots)})
            if USE_SYSTEMD_BOT:
                subprocess.run(["systemctl", "enable", "--now", BOT_SERVICE],
                               check=True, capture_output=True, text=True, timeout=30)
                strategy_environment = None
                bot_process = None
                bot_pid = find_existing_bot_pid()
            else:
                strategy_environment = env.copy()
                bot_process = launch_bot(strategy_environment)
            strategy_requested_running = True
            stopping_requested = False
            restart_delay_seconds = 5
            restart_at = 0.0
            last_bot_launch_at = time.monotonic()
            active_timeframe = timeframe
            active_segment = segment
            selected_timeframe = timeframe
            selected_segment = segment
            selected_sizes = {"LOTS_PER_SEGMENT": lots}
            last_error = None
        except (OSError, subprocess.SubprocessError) as exc:
            bot_process = None
            bot_pid = None
            strategy_requested_running = False
            strategy_environment = None
            return jsonify(error=f"Could not launch strategy: {exc}"), 500
    entry_requests = {}
    entry_request_error = None
    try:
        entry_requests = request_entries_after_save(
            [asset for asset in segment.split(",") if asset in ("BTC", "ETH")]
        )
    except Exception as exc:
        entry_request_error = str(exc)
        log.exception("Could not queue selected live entries after strategy start")
    return jsonify(ok=True, timeframe=timeframe, entry_requests=entry_requests,
                   entry_request_error=entry_request_error)


@app.post("/api/lot-size")
def set_lot_size():
    """Save a shared lot size for the next start without altering the live bot."""
    global selected_sizes
    body = request.get_json(silent=True) or {}
    try:
        lots = int(body.get("lots_per_segment", selected_sizes["LOTS_PER_SEGMENT"]))
    except (TypeError, ValueError):
        return jsonify(error="Lot size must be a whole number."), 400
    if not (1 <= lots <= 10000):
        return jsonify(error="Lot size must be from 1 to 10000."), 400

    with state_lock:
        selected_sizes = {"LOTS_PER_SEGMENT": lots}
        sizes_to_return = selected_sizes.copy()
        persist_settings({"LOTS_PER_SEGMENT": str(lots)})
    return jsonify(ok=True, lots_per_segment=lots, sizes=sizes_to_return, applies_next_start=True)


@app.post("/api/stop")
def stop():
    global bot_process, bot_pid, active_timeframe, active_segment, last_error, stopping_requested
    global strategy_requested_running, strategy_environment, restart_at
    with state_lock:
        was_requested = strategy_requested_running
        strategy_requested_running = False
        strategy_environment = None
        restart_at = 0.0
        if USE_SYSTEMD_BOT:
            pid = find_existing_bot_pid()
            try:
                subprocess.run(["systemctl", "disable", "--now", BOT_SERVICE],
                               check=True, capture_output=True, text=True, timeout=45)
            except (OSError, subprocess.SubprocessError) as exc:
                strategy_requested_running = was_requested
                return jsonify(error=f"Could not stop the systemd strategy service: {exc}"), 500
            bot_process = None
            bot_pid = pid
            stopping_requested = pid is not None
            if pid is None:
                active_timeframe = None
                active_segment = None
                last_error = None
                stopping_requested = False
                return jsonify(ok=True, stopped=was_requested, stopping=False)
            threading.Thread(target=finish_stop, args=(None, pid),
                             name="strategy-stop-cleanup", daemon=True).start()
            return jsonify(ok=True, stopping=True, positions_left_open=True)
        if not process_is_running():
            bot_process = None
            bot_pid = None
            active_timeframe = None
            active_segment = None
            last_error = None
            stopping_requested = False
            return jsonify(ok=True, stopped=was_requested, stopping=False)
        process = bot_process
        pid = bot_pid
        try:
            if process is not None:
                process.send_signal(signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGTERM)
            elif pid is not None:
                os.kill(pid, signal.SIGTERM)
            else:
                return jsonify(error="The strategy process could not be located safely."), 409
        except ProcessLookupError:
            pass
        except OSError as exc:
            return jsonify(error=f"Could not signal the strategy process: {exc}"), 500
        stopping_requested = True

    threading.Thread(
        target=finish_stop,
        args=(process, pid),
        name="strategy-stop-cleanup",
        daemon=True,
    ).start()
    return jsonify(ok=True, stopping=True, positions_left_open=True)


@app.post("/api/close-position")
def close_position():
    return jsonify(error="Manual close is not available in this strategy dashboard yet."), 409


def finish_stop(process: subprocess.Popen[str] | None, pid: int | None) -> None:
    """Wait for graceful order cancellation without holding up the Stop request."""
    global bot_process, bot_pid, active_timeframe, active_segment, last_error, stopping_requested
    if process is not None:
        process.wait()
    else:
        while pid is not None and process_is_running():
            time.sleep(0.5)
    with state_lock:
        if pid is None or bot_pid == pid:
            bot_process = None
            bot_pid = None
            active_timeframe = None
            active_segment = None
            last_error = None
            stopping_requested = False


if __name__ == "__main__":
    print(f"Dashboard listening locally at http://{HOST}:{PORT}")
    adopt_existing_bot()
    threading.Thread(target=bot_watchdog, name="strategy-watchdog", daemon=True).start()
    threading.Thread(target=refresh_status_cache, name="delta-status-cache", daemon=True).start()
    app.run(host=HOST, port=PORT, debug=False, threaded=True, use_reloader=False)
