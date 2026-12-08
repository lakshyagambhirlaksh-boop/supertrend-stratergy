"""Local web dashboard for starting/stopping the Delta MACD bot."""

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
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from itertools import combinations
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from flask import Flask, jsonify, request
import requests

load_dotenv()

from macd_delta_bot import (  # noqa: E402
    API_KEY,
    API_SECRET,
    API_BASE,
    LIVE_TRADING,
    SUPPORTED_TIMEFRAMES,
    cancel_order,
    get_position,
    get_position_details,
    get_product_id,
    get_mark_price,
    get_mark_candles,
    get_strategy_open_orders,
    order_age_seconds,
    place_post_only_limit_order,
    reprice_post_only_order,
    signed_request,
)

ROOT = Path(__file__).resolve().parent
BOT_PATH = ROOT / "macd_delta_bot.py"
LOG_PATH = ROOT / "strategy.log"
HOST = os.getenv("DASHBOARD_HOST", "127.0.0.1")
PORT = int(os.getenv("DASHBOARD_PORT", "8765"))
SUPPORTED_SYMBOLS = ("BTCUSD", "ETHUSD", "SOLUSD", "XRPUSD", "BNBUSD", "XAUTUSD", "SNDKBUSD", "SOXLBUSD", "MVLLBUSD")
SUPPORTED_SEGMENTS = {",".join(c) for size in range(1, len(SUPPORTED_SYMBOLS) + 1) for c in combinations(SUPPORTED_SYMBOLS, size)}

app = Flask(__name__)
log = logging.getLogger("delta-macd-dashboard")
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
selected_timeframe = os.getenv("TIMEFRAME", "5m").strip().lower()
if selected_timeframe not in SUPPORTED_TIMEFRAMES:
    selected_timeframe = "5m"
selected_segment = os.getenv("TRADE_SYMBOLS", "BTCUSD,ETHUSD,SOLUSD,XRPUSD,BNBUSD,XAUTUSD,SNDKBUSD,SOXLBUSD,MVLLBUSD").strip().upper()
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
product_id_cache: dict[str, int] = {}
product_id_cache_lock = threading.Lock()
status_snapshot_lock = threading.Lock()
status_snapshot: dict[str, Any] | None = None
target_candle_cache_lock = threading.Lock()
target_candle_cache: dict[tuple[str, str], tuple[float, float, float]] = {}
TARGET_CANDLE_CACHE_SECONDS = 15
trade_activity_lock = threading.Lock()
trade_activity_cache: dict[str, Any] = {"checked_at": 0.0, "rows": [], "error": None}
TRADE_ACTIVITY_CACHE_SECONDS = 10
TRADE_TIMEZONE = timezone(timedelta(hours=5, minutes=30))
inr_balance_lock = threading.Lock()
inr_balance_cache: dict[str, Any] = {"checked_at": 0.0, "value": None, "error": None}
INR_BALANCE_CACHE_SECONDS = 10
MANUAL_CLOSE_REPRICE_SECONDS = 2
MANUAL_CLOSE_REPRICE_LIMIT = 10
manual_close_reprice_lock = threading.Lock()
manual_close_reprice_state_path = ROOT / ".manual_close_reprice_state.json"


def load_manual_close_reprice_state() -> dict[str, int]:
    try:
        saved = json.loads(manual_close_reprice_state_path.read_text(encoding="utf-8"))
        return {str(key): max(0, int(value)) for key, value in saved.items()}
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        return {}


manual_close_reprice_attempts = load_manual_close_reprice_state()


def manage_manual_close_reprice(product_id: int, symbol: str, order: dict[str, Any]) -> int:
    """Reprice a manual maker close every two seconds, at most ten times."""
    order_id = str(order.get("id") or order.get("client_order_id") or "")
    age = order_age_seconds(order)
    if not order_id or age is None:
        return 0
    due_attempts = min(MANUAL_CLOSE_REPRICE_LIMIT, int(age // MANUAL_CLOSE_REPRICE_SECONDS))
    with manual_close_reprice_lock:
        completed = manual_close_reprice_attempts.get(order_id, 0)
        if due_attempts > completed:
            # One dashboard poll can catch up by more than one slot after a slow
            # API response, while still enforcing the ten-attempt maximum.
            try:
                reprice_post_only_order(product_id, symbol, order)
            except Exception as exc:
                log.warning("Could not reprice manual maker close %s for %s: %s", order_id, symbol, exc)
            manual_close_reprice_attempts[order_id] = due_attempts
            # Keep this state across dashboard restarts so the ten attempts
            # cannot silently reset while an order remains open.
            try:
                temporary = manual_close_reprice_state_path.with_suffix(".tmp")
                temporary.write_text(json.dumps(manual_close_reprice_attempts), encoding="utf-8")
                temporary.replace(manual_close_reprice_state_path)
            except OSError as exc:
                log.warning("Could not save manual close retry state: %s", exc)
        return manual_close_reprice_attempts.get(order_id, 0)


def get_dashboard_product_ids(symbols: tuple[str, ...]) -> dict[str, int]:
    """Resolve missing product IDs concurrently and cache them for dashboard refreshes."""
    with product_id_cache_lock:
        missing = [symbol for symbol in symbols if symbol not in product_id_cache]
    if missing:
        with ThreadPoolExecutor(max_workers=min(6, len(missing))) as pool:
            resolved = dict(zip(missing, pool.map(get_product_id, missing)))
        with product_id_cache_lock:
            product_id_cache.update(resolved)
    with product_id_cache_lock:
        return {symbol: product_id_cache[symbol] for symbol in symbols}


PAGE = r'''<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Delta MACD Strategy (748)</title>
  <style>
    :root { color-scheme: light; --bg:#f7c8df; --panel:#fff4f9; --line:#e7a9c7; --muted:#79556a; --text:#321d2b; --green:#08784f; --red:#c62848; --blue:#315fba; }
    * { box-sizing:border-box; } body { margin:0; font:15px/1.5 system-ui,Segoe UI,sans-serif; background:var(--bg); color:var(--text); }
    main { width:min(980px,94vw); margin:42px auto; } h1 { margin:0; font-size:29px; } .sub { color:var(--muted); margin:5px 0 24px; }
    .topbar { display:flex; align-items:center; justify-content:space-between; gap:18px; }
    .api-badge { flex:0 0 auto; text-align:right; background:var(--panel); border:1px solid var(--line); border-radius:12px; padding:8px 14px; }
    .api-badge .connection-value { font-size:15px; margin-top:0; }
    .grid { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:16px; } .card { background:var(--panel); border:1px solid var(--line); border-radius:14px; padding:20px; }
    .wide { grid-column:1/-1; } .label { color:var(--muted); font-size:13px; } .state { font-size:20px; font-weight:700; margin-top:5px; } .on { color:var(--green); } .off { color:var(--muted); } .error { color:var(--red); }
    .positions-card { padding:14px 18px; } .positions-card .open-trade-card { margin-top:10px; padding:14px 16px; border:1px solid var(--line); border-radius:12px; background:#fff9fc; }
    .ema-card { padding:14px 18px; } .ema-table { width:100%; border-collapse:collapse; margin-top:8px; font-size:14px; }
    .ema-table th,.ema-table td { text-align:left; padding:8px 10px; border-bottom:1px solid var(--line); white-space:nowrap; }
    .ema-table th { color:var(--muted); font-size:12px; font-weight:650; } .ema-value { font-weight:700; font-variant-numeric:tabular-nums; }
    .open-trade-head { display:flex; align-items:center; justify-content:space-between; gap:12px; } .open-trade-title { font-size:18px; font-weight:750; }
    .open-trade-details { margin-top:7px; color:var(--muted); font-size:15px; } .close-trade { color:#fff; padding:8px 14px; font-size:15px; }
    .close-trade.close-long { background:#c62848; border-color:#c62848; } .close-trade.close-long:hover { background:#a51f3b; }
    .close-trade.close-short { background:#075d40; border-color:#075d40; } .close-trade.close-short:hover { background:#064b34; }
    .position-main { display:flex; flex-direction:column; gap:2px; } .risk-detail { color:var(--muted); font-size:14px; }
    .connection-card { grid-column:1/-1; } .connection-grid { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:18px; margin-top:12px; }
    .connection-value { font-weight:750; font-size:18px; margin-top:4px; overflow-wrap:anywhere; }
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
    @media(max-width:650px) { .grid { grid-template-columns:1fr; } .wide,.connection-card { grid-column:auto; } .connection-grid { grid-template-columns:1fr; } .topbar { align-items:flex-start; flex-direction:column; } .api-badge { text-align:left; } }
  </style>
</head>
<body><main>
  <div class="topbar">
    <div><h1>Delta MACD Strategy (748)</h1><p class="sub">BTC, ETH, SOL, XRP, BNB, XAUT, SNDKB, SOXL and MVLL perpetuals · MACD 12/26/9 crossover · Bollinger 20 midline confirmation</p></div>
    <div class="api-badge"><div class="label">Delta API key</div><div id="apiConnection" class="connection-value">Checking…</div></div>
  </div>
  <div class="grid">
    <section class="card">
      <div class="label">Strategy status</div><div id="status" class="state off">Loading…</div>
      <p id="live" class="note"></p>
      <div style="margin-top:18px">
        <label for="timeframe" class="label">Timeframe</label><br>
        <select id="timeframe"><option>5m</option><option>10m</option><option>15m</option><option>30m</option><option>1h</option></select>
        <div class="label" style="margin-top:10px">Trading segments</div>
        <div style="display:flex;gap:16px;flex-wrap:wrap;margin-top:6px">
          <label><input id="selectAllSegments" type="checkbox" style="width:16px"> Select all</label>
          <label><input class="segment-check" type="checkbox" value="SOXLBUSD" style="width:16px"> SOXLBUSD</label>
          <label><input class="segment-check" type="checkbox" value="MVLLBUSD" style="width:16px"> MVLLBUSD</label>
          <label><input class="segment-check" type="checkbox" value="BTCUSD" style="width:16px"> BTC</label>
          <label><input class="segment-check" type="checkbox" value="ETHUSD" style="width:16px"> ETH</label>
          <label><input class="segment-check" type="checkbox" value="SOLUSD" style="width:16px"> SOL</label>
          <label><input class="segment-check" type="checkbox" value="XRPUSD" style="width:16px"> XRP</label>
          <label><input class="segment-check" type="checkbox" value="BNBUSD" style="width:16px"> BNB</label>
          <label><input class="segment-check" type="checkbox" value="XAUTUSD" style="width:16px"> XAUT</label>
          <label><input class="segment-check" type="checkbox" value="SNDKBUSD" style="width:16px"> SNDKBUSD</label>
        </div>
        <button id="submitSegments" onclick="submitSegments()">Submit segments</button>
        <p id="segmentSummary" class="note">Selected segments apply the next time you start the strategy.</p>
        <div style="display:flex;gap:10px;flex-wrap:wrap;margin:12px 0">
          <label id="lotsField" class="label">Lots for each selected segment<br><input id="lotsPerSegment" type="number" min="1" max="10000" step="1" value="1"></label>
        </div>
        <button id="submitLots" onclick="submitLotSize()">Submit lot size</button>
        <p id="lotSummary" class="note">Each selected segment: 1 lot. Saved lot size applies on the next start and does not change open positions.</p>
        <button id="start" class="start" onclick="startBot()">Start live strategy</button>
        <button id="stop" class="stop" onclick="stopBot()">Stop strategy</button>
      </div>
      <p class="note">On errors, the strategy stays running and retries; it pauses order placement while recovering. Stop cancels pending bot orders and leaves open positions as they are.</p>
    </section>
    <section class="card positions-card">
      <div class="label">Open strategy trades</div>
      <div id="positions"><p class="note">Loading positions…</p></div>
    </section>
    <section class="card wide">
      <div class="label">MACD entry rule</div>
      <p class="note">A MACD 12/26/9 crossover needs a matching Bollinger 20 middle-line close cross in any of five candles: the two before, the crossover candle, or the next two. The fixed stop is 0.15% beyond the last two closed candles’ low for a long or high for a short.</p>
    </section>
    <section class="card connection-card">
      <div class="connection-grid">
        <div><div class="label">Public IP address used for Delta</div><div id="publicIp" class="connection-value">Checking…</div></div>
        <div><div class="label">Delta account balance (INR)</div><div id="accountBalance" class="connection-value">Loadingâ€¦</div></div>
      </div>
      <p class="note">If your Delta API key has an IP whitelist, add this public IP address there.</p>
    </section>
    <section class="card wide">
      <div class="label">Recent trade activity</div>
      <p class="note">Latest Delta fills for the supported segments.</p>
      <div id="tradeActivity" class="activity-table-wrap">Loading trade historyâ€¦</div>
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
async function refresh() {
  if (refreshing) return;
  refreshing = true;
  try {
    const r = await fetch('/api/status'); const d = await r.json();
    const healthSuffix = d.bot_health === 'RETRYING' ? ' · RETRYING' : d.bot_health === 'RESTARTING' ? ' · RESTARTING' : d.bot_health === 'STOPPING' ? ' · STOPPING' : ` · ${d.timeframe}`;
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
    updateLotSummary();
    updateLotVisibility();
    if (d.positions_error) $('positions').innerHTML = `<p class="error">Could not read Delta positions: ${escapeHtml(d.positions_error)}</p>`;
    else {
      const openPositions = d.positions.filter(p => Number(p.size) !== 0);
      $('positions').innerHTML = openPositions.length ? openPositions.map(p => {
      const pending = p.pending_order;
      const pendingText = pending ? `<small class="pending-order">ORDER PENDING · ${escapeHtml(pending.side.toUpperCase())} ${pending.remaining_lots} lots @ ${formatPrice(pending.limit_price)}</small>` : '';
      const manualClose = p.manual_close_order;
      const manualCloseText = manualClose ? `<small class="pending-order">MAKER CLOSE · REPRICE ${manualClose.reprice_attempts}/10 · ${formatPrice(manualClose.limit_price)} USD</small>` : '';
      const pnlText = formatPnl(p.unrealized_pnl);
      const currentPriceText = p.mark_price == null ? 'Unavailable' : `${formatPrice(p.mark_price)} USD`;
      const entryPriceText = p.entry_price == null ? 'Unavailable' : `${formatPrice(p.entry_price)} USD`;
      const targetText = p.target_price == null ? 'Unavailable' : `${p.target_type} ? ${formatPrice(p.target_price)} USD`;
      const stopText = p.stop_loss === 'unavailable' ? 'unavailable' : p.stop_loss ? `${formatPrice(p.stop_loss)} USD` : 'Not set';
      const closeColor = p.size > 0 ? 'close-long' : 'close-short';
      const closeLabel = manualClose ? 'Cancel maker close' : 'Close trade';
      return `<div class="open-trade-card"><div class="open-trade-head"><strong class="open-trade-title">${p.symbol} · ${p.size > 0 ? 'LONG' : 'SHORT'} · ${Math.abs(p.size)} lots</strong><button class="close-trade ${closeColor}" onclick="closeTrade('${p.symbol}', ${Boolean(manualClose)})">${closeLabel}</button></div><div class="open-trade-details">Entry price: ${entryPriceText}<br>Running price (mark): ${currentPriceText}<br>Running P&amp;L: ${pnlText}<br>Fixed SL: ${stopText}<br>Target (nearest): ${targetText}</div>${pendingText}${manualCloseText}</div>`;
      }).join('') : '<p class="note">No open strategy trades.</p>';
    }
    $('apiConnection').textContent = d.positions_error ? 'DISCONNECTED' : 'CONNECTED';
    $('apiConnection').className = `connection-value ${d.positions_error ? 'error' : 'on'}`;
    $('publicIp').textContent = d.public_ip || 'Unavailable';
    $('publicIp').className = `connection-value ${d.public_ip ? '' : 'error'}`;
    const inrBalance = Number(d.inr_balance);
    const hasInrBalance = d.inr_balance !== null && d.inr_balance !== undefined && Number.isFinite(inrBalance);
    $('accountBalance').textContent = hasInrBalance
      ? new Intl.NumberFormat('en-IN', {style:'currency', currency:'INR', minimumFractionDigits:2, maximumFractionDigits:2}).format(inrBalance)
      : 'Unavailable';
    $('accountBalance').className = `connection-value ${hasInrBalance ? '' : 'error'}`;
    $('accountBalance').title = d.balance_error || 'Delta USD wallet balance converted at the fixed rate of ₹85 per USD.';
    const tradeRows = d.trade_activity || [];
    if (d.trade_activity_error) {
      $('tradeActivity').innerHTML = `<p class="error">Could not read Delta fills: ${escapeHtml(d.trade_activity_error)}</p>`;
    } else if (!tradeRows.length) {
      $('tradeActivity').innerHTML = '<p class="note">No Delta fills found for these segments yet.</p>';
    } else {
      $('tradeActivity').innerHTML = `<table class="activity-table"><thead><tr><th>Time (IST)</th><th>Segment</th><th>Entry</th><th>Side</th><th>Maker/Taker</th><th>Reason</th><th>Entry price</th><th>Exit price</th><th>Realized P&amp;L</th></tr></thead><tbody>${tradeRows.map(t => {
        const stopHit = String(t.event).includes('SL HIT');
        const isExit = stopHit || String(t.event).includes('EXIT') || String(t.event).includes('CLOSE');
        const side = String(t.event).includes('LONG') ? 'LONG' : String(t.event).includes('SHORT') ? 'SHORT' : '—';
        const pnl = t.realized_pnl === null || t.realized_pnl === undefined ? '—' : formatActivityPnl(t.realized_pnl, t.currency);
        const liquidityRole = ['maker', 'taker'].includes(String(t.role).toLowerCase()) ? String(t.role).toUpperCase() : 'Unknown';
        return `<tr><td>${escapeHtml(t.time)}</td><td>${escapeHtml(t.symbol)}</td><td class="${isExit ? 'activity-exit' : 'activity-entry'}">${stopHit ? 'SL HIT' : isExit ? 'CLOSE' : 'OPEN'}</td><td>${side}</td><td>${liquidityRole}</td><td>${t.entry_price == null ? '—' : formatPrice(t.entry_price)}</td><td>${t.exit_price == null ? '—' : formatPrice(t.exit_price)}</td><td>${escapeHtml(pnl)}</td></tr>`;
      }).join('')}</tbody></table>`;
      $('tradeActivity').querySelectorAll('tbody tr').forEach((row, index) => {
        const reasonCell = document.createElement('td');
        reasonCell.textContent = tradeRows[index].reason || 'Reason unavailable';
        row.insertBefore(reasonCell, row.children[5]);
      });
    }
  } catch (e) { $('status').textContent = 'Dashboard connection error'; $('status').className='state error'; }
  finally { refreshing = false; }
}
function escapeHtml(s) { return String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])); }
function formatPrice(value) { const price = Number(value); return Number.isFinite(price) ? price.toFixed(2) : 'unavailable'; }
function formatPnl(value) { const pnl = Number(value); return Number.isFinite(pnl) ? `${pnl >= 0 ? '+' : ''}$${pnl.toFixed(2)}` : 'unavailable'; }
function formatActivityPnl(value, currency) { const pnl = Number(value); return Number.isFinite(pnl) ? `${pnl >= 0 ? '+' : ''}${pnl.toFixed(2)} ${currency || 'USD'}` : '—'; }
function selectedSymbols() {
  return ['BTCUSD','ETHUSD','SOLUSD','XRPUSD','BNBUSD','XAUTUSD','SNDKBUSD','SOXLBUSD','MVLLBUSD'].filter(symbol =>
    document.querySelector(`.segment-check[value="${symbol}"]`).checked);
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
  $('segmentSummary').textContent = 'Saving selected segments…';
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
  const lots = Number($('lotsPerSegment').value);
  const count = selectedSymbols().length;
  $('lotSummary').textContent = message || `Each selected segment: ${Number.isInteger(lots) && lots > 0 ? lots : '—'} lot${lots === 1 ? '' : 's'} (${count} segment${count === 1 ? '' : 's'} selected). This setting applies when you next start the strategy.`;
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
    updateLotSummary(`Saved: ${lots} lot${lots === 1 ? '' : 's'} per selected segment. Applies on the next start; current positions and the running bot are unchanged.`);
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
  if (!confirm(`Start LIVE trading on ${symbols.map(s => s.replace('USD','')).join(' + ')} using ${timeframe}? Size: ${sizeText}. Entry: MACD 12/26/9 crossover plus same-direction Bollinger 20 middle-line cross in the two candles before, the crossover candle, or the next two candles. Exits: RSI, 1:3 target, or last-35-candle high/low. Stop: fixed two-candle high/low with a 0.15% buffer. Maker limits stay pending if unfilled.`)) return;
  $('status').textContent = 'RUNNING · STARTING';
  $('status').className = 'state on';
  $('live').textContent = 'Starting the strategy and connecting to Delta…';
  $('start').disabled = true;
  $('stop').disabled = false;
  try {
    const r = await fetch('/api/start', {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({timeframe,segment,...sizes})});
    const d = await r.json();
    if (!r.ok) { alert(d.error || 'Could not start strategy.'); refresh(); return; }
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
  $('live').textContent = 'Stopping the strategy and cancelling pending bot orders. Open positions remain open.';
  $('stop').disabled = true;
  try {
    const r = await fetch('/api/stop', {method:'POST'}); const d = await r.json();
    if (!r.ok) alert(d.error || 'Could not stop strategy.');
  } catch (e) { alert('Could not reach the local dashboard. Check that it is running, then refresh this page.'); }
  refresh();
}
async function closeTrade(symbol, hasMakerClose) {
  const prompt = hasMakerClose
    ? `Cancel the pending ${symbol} maker close order?`
    : `Place a reduce-only post-only maker limit close for ${symbol}? It will be checked and repriced every 2 seconds up to 10 times, and will remain a maker order without switching to market.`;
  if (!confirm(prompt)) return;
  try {
    const r = await fetch('/api/close-position', {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({symbol})});
    const d = await r.json();
    if (!r.ok) { alert(d.error || 'Could not close position.'); return; }
    alert(d.message || `${symbol} close order submitted.`);
    refresh();
  } catch (e) {
    alert('Could not reach the dashboard to close this trade.');
  }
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
refresh(); setInterval(refresh, 2000);
</script>
</body></html>'''


def process_is_running() -> bool:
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
    active_timeframe = strategy_environment.get("TIMEFRAME", "5m").strip().lower()
    selected_timeframe = active_timeframe if active_timeframe in SUPPORTED_TIMEFRAMES else "5m"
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
        return 0.0, "—"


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
    maker_timeout_distance: float | None = None
    for clock, message in reason_events:
        if not message.lower().startswith(instrument + " "):
            continue
        lower_message = message.lower()
        if "maker order timed out" in lower_message or "order placed after the 12-second maker timeout" in lower_message:
            reason = None
        elif "position closing: rsi" in lower_message:
            reason = "RSI exit threshold"
        elif "1:3 risk/reward target" in lower_message:
            reason = "1:3 risk/reward target"
        elif "last-35-candle" in lower_message:
            reason = "35-candle high/low target"
        elif "macd" in lower_message and "bollinger" in lower_message:
            reason = "MACD crossover with Bollinger confirmation"
        elif "breakout" in lower_message:
            reason = "Legacy candle breakout"
        elif "reversed to" in lower_message:
            reason = "Position reversed after MACD crossover"
        else:
            continue
        event_time = datetime.strptime(clock, "%H:%M:%S").time()
        for day_offset in (-1, 0, 1):
            day = (fill_moment + timedelta(days=day_offset)).date()
            event_moment = datetime.combine(day, event_time).replace(tzinfo=TRADE_TIMEZONE)
            distance = abs((event_moment - fill_moment).total_seconds())
            if distance <= 90 and reason is not None:
                matches.append((distance, reason))
            if distance <= 60 and reason is None:
                maker_timeout_distance = distance if maker_timeout_distance is None else min(maker_timeout_distance, distance)
    if matches:
        trigger_reason = min(matches, key=lambda item: item[0])[1]
        if maker_timeout_distance is not None:
            return f"{trigger_reason}; maker order timed out"
        return trigger_reason
    return "Maker order timed out" if maker_timeout_distance is not None else None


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
            activity.append({
                "time": event_time,
                "sort_time": event_epoch,
                "symbol": symbol,
                "event": event,
                "reason": reason,
                "role": str(fill.get("role") or "unknown").lower(),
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


def get_recent_trade_activity(product_ids: dict[str, int]) -> tuple[list[dict[str, Any]], str | None]:
    """Fetch recent account fills on the configured segments, cached between polls."""
    now = time.monotonic()
    with trade_activity_lock:
        if now - trade_activity_cache["checked_at"] < TRADE_ACTIVITY_CACHE_SECONDS:
            return list(trade_activity_cache["rows"]), trade_activity_cache["error"]
    try:
        params = {
            "product_ids": ",".join(str(value) for value in product_ids.values()),
            "page_size": 50,
        }
        payload = signed_request("GET", "/v2/fills", params)
        stop_order_ids: set[str] = set()
        order_reasons: dict[str, str] = {}
        try:
            history = signed_request("GET", "/v2/orders/history", params)
            for order in history.get("result", []):
                order_id = order.get("id")
                if order_id is None:
                    continue
                order_id = str(order_id)
                if order.get("stop_order_type") == "stop_loss_order":
                    stop_order_ids.add(order_id)
                    continue
                client_id = str(order.get("client_order_id", "")).lower()
                if client_id.startswith("manualclose-"):
                    order_reasons[order_id] = "Manual dashboard close"
                elif client_id.startswith("stbot-"):
                    order_reasons[order_id] = "Reason not found in strategy log"
        except Exception:
            log.exception("Could not read Delta order history to classify stop-loss fills")
        rows = summarize_fills(
            payload.get("result", []), stop_order_ids, order_reasons,
            read_strategy_reason_events(),
        )
        error = None
    except Exception as exc:
        rows, error = [], str(exc)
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


def get_open_orders(product_id: int) -> list[dict[str, Any]]:
    data = signed_request("GET", "/v2/orders", {
        "product_ids": product_id,
        "states": "open,pending",
    })
    return data.get("result", [])


def get_35_candle_target(symbol: str, timeframe: str, position_size: int,
                         entry_price: float | None) -> float | None:
    """Return the active favorable 35-candle extreme used by the bot."""
    if not position_size or entry_price is None:
        return None
    key = (symbol, timeframe)
    now = time.monotonic()
    with target_candle_cache_lock:
        cached = target_candle_cache.get(key)
    if cached is None or now - cached[0] >= TARGET_CANDLE_CACHE_SECONDS:
        try:
            candles = get_mark_candles(symbol, timeframe).tail(35)
            high = float(candles["high"].max())
            low = float(candles["low"].min())
        except Exception:
            return None
        cached = (now, high, low)
        with target_candle_cache_lock:
            target_candle_cache[key] = cached
    target = cached[1] if position_size > 0 else cached[2]
    if position_size > 0 and target > entry_price:
        return target
    if position_size < 0 and target < entry_price:
        return target
    return None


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
            bot_health = "STOPPING"
            bot_message = "Cancelling pending bot orders; open positions remain open."
        elif running and not process_alive:
            bot_health = "RESTARTING"
            bot_message = last_error or "Bot process exited; waiting for automatic restart."
        elif running and bot_health == "STOPPED":
            bot_health = "STARTING"
            bot_message = "Starting the strategy process."
        if running and bot_health == "OK":
            last_error = None

    positions: list[dict[str, Any]] = []
    positions_error = None
    trade_activity: list[dict[str, Any]] = []
    trade_activity_error = None
    if API_KEY and API_SECRET:
        try:
            symbols = ("BTCUSD", "ETHUSD", "SOLUSD", "XRPUSD", "BNBUSD", "XAUTUSD", "SNDKBUSD", "SOXLBUSD", "MVLLBUSD")
            # Product metadata is static and was being fetched again on every
            # two-second dashboard poll. Resolve once, in parallel, then reuse.
            product_ids = get_dashboard_product_ids(symbols)
            trade_activity, trade_activity_error = get_recent_trade_activity(product_ids)
            try:
                margined = get_margined_positions(list(product_ids.values()))
            except Exception:
                margined = {}
            target_timeframe = active_timeframe or selected_timeframe

            def read_symbol(symbol: str) -> dict[str, Any]:
                product_id = product_ids[symbol]
                position_size, entry_price = get_position_details(product_id)
                try:
                    mark_price = get_mark_price(symbol) if position_size else None
                except Exception:
                    mark_price = None
                try:
                    orders = get_open_orders(product_id)
                    bot_orders = [o for o in orders if str(o.get("client_order_id", "")).startswith("stbot-")]
                    order = bot_orders[0] if bot_orders else None
                    pending_order = ({
                        "side": str(order.get("side", "")),
                        "remaining_lots": int(order.get("unfilled_size", order.get("size", 0))),
                        "limit_price": str(order.get("limit_price", "0")),
                    } if order else None)
                except Exception:
                    orders = None
                    pending_order = None
                stop_loss = "unavailable" if orders is None else None
                manual_close_order = None
                if orders is not None:
                    for active_order in orders:
                        client_order_id = str(active_order.get("client_order_id", ""))
                        if client_order_id.startswith(f"manualclose-{symbol}-"):
                            if position_size == 0:
                                cancel_order(product_id, active_order)
                            else:
                                reprice_attempts = manage_manual_close_reprice(product_id, symbol, active_order)
                                manual_close_order = {
                                    "side": str(active_order.get("side", "")),
                                    "remaining_lots": int(active_order.get("unfilled_size", active_order.get("size", 0))),
                                    "limit_price": str(active_order.get("limit_price", "0")),
                                    "reprice_attempts": reprice_attempts,
                                }
                        bracket_sl = active_order.get("bracket_stop_loss_price")
                        stop_price = active_order.get("stop_price") if active_order.get("stop_order_type") == "stop_loss_order" else None
                        candidate = bracket_sl or stop_price
                        if candidate not in (None, "", "0", "0.0"):
                            stop_loss = str(candidate)
                            break
                risk_reward_target = None
                if position_size and entry_price is not None and stop_loss not in (None, "unavailable"):
                    try:
                        stop_value = float(stop_loss)
                        risk_distance = abs(entry_price - stop_value)
                        if risk_distance > 0:
                            risk_reward_target = entry_price + (3 * risk_distance * (1 if position_size > 0 else -1))
                    except (TypeError, ValueError):
                        pass
                candle_target = get_35_candle_target(symbol, target_timeframe, position_size, entry_price)
                available_targets = []
                if risk_reward_target is not None:
                    available_targets.append((risk_reward_target, "1:3"))
                if candle_target is not None:
                    available_targets.append((candle_target, "35-candle"))
                target_price, target_type = (None, None)
                if entry_price is not None and available_targets:
                    target_price, target_type = min(
                        available_targets, key=lambda item: abs(item[0] - entry_price)
                    )
                margin_position = margined.get(symbol, {})
                return {"symbol": symbol, "size": position_size,
                        "entry_price": entry_price,
                        "mark_price": mark_price,
                        "target_price": target_price,
                        "target_type": target_type,
                        "pending_order": pending_order,
                        "manual_close_order": manual_close_order,
                        "unrealized_pnl": margin_position.get("unrealized_pnl"),
                        "stop_loss": stop_loss,
                        }

            # These independent reads were sequential, so a slow Delta response
            # for one segment delayed the entire dashboard refresh/start display.
            with ThreadPoolExecutor(max_workers=len(symbols)) as pool:
                positions = list(pool.map(read_symbol, symbols))
        except Exception as exc:
            positions_error = str(exc)
            if trade_activity_error is None:
                trade_activity_error = str(exc)
    else:
        positions_error = "Add Delta API credentials to .env to show positions."
        trade_activity_error = positions_error

    if API_KEY and API_SECRET:
        inr_balance, balance_error = get_inr_account_balance()
    else:
        inr_balance, balance_error = None, "Add Delta API credentials to .env to read the account balance."

    delta_client_ip = None
    if positions_error:
        match = re.search(r"client_ip['\"]?\s*:\s*['\"]([^'\" ]+)", positions_error)
        if match:
            delta_client_ip = match.group(1)
    if delta_client_ip:
        public_ip, public_ip_error = delta_client_ip, None
    else:
        public_ip, public_ip_error = get_public_ip()

    return {
        "running": running,
        "process_alive": process_alive,
        "bot_health": bot_health,
        "bot_message": bot_message,
        "timeframe": active_timeframe if running else selected_timeframe,
        "segment": active_segment if running else selected_segment,
        "sizes": selected_sizes,
        "live_enabled": LIVE_TRADING,
        "positions": positions,
        "positions_error": positions_error,
        "public_ip": public_ip,
        "public_ip_error": public_ip_error,
        "inr_balance": inr_balance,
        "balance_error": balance_error,
        "trade_activity": trade_activity,
        "trade_activity_error": trade_activity_error,
        "last_error": last_error,
        "supported_timeframes": list(SUPPORTED_TIMEFRAMES),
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
            "positions_error": "Loading live data from Delta…",
            "public_ip": None,
            "public_ip_error": None,
            "inr_balance": None,
            "balance_error": "Loading INR account balance from Delta…" if API_KEY and API_SECRET else "Add Delta API credentials to .env to read the account balance.",
            "trade_activity": [],
            "trade_activity_error": "Loading recent fills from Delta…" if API_KEY and API_SECRET else "Add Delta API credentials to .env to show positions.",
            "last_error": last_error,
            "supported_timeframes": list(SUPPORTED_TIMEFRAMES),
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


@app.post("/api/timeframe")
def set_timeframe():
    global selected_timeframe
    body = request.get_json(silent=True) or {}
    timeframe = str(body.get("timeframe", "")).lower()
    if timeframe not in SUPPORTED_TIMEFRAMES:
        return jsonify(error=f"Choose one of: {', '.join(SUPPORTED_TIMEFRAMES)}."), 400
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
        eth_size = sol_size = xrp_size = bnb_size = sndkb_size = soxlb_size = mvll_size = lots
    except (TypeError, ValueError):
        return jsonify(error="Lot sizes must be whole numbers."), 400
    if timeframe not in SUPPORTED_TIMEFRAMES:
        return jsonify(error=f"Choose one of: {', '.join(SUPPORTED_TIMEFRAMES)}."), 400
    if segment not in SUPPORTED_SEGMENTS:
        return jsonify(error="Choose one or more supported ETH, SOL, XRP, BNB, XAUT, SNDKB, SOXLB, or MVLL segments."), 400
    if not (1 <= lots <= 10000):
        return jsonify(error="Lot sizes must be from 1 to 10000."), 400
    with state_lock:
        if strategy_requested_running or process_is_running():
            return jsonify(error="Stop the strategy before changing settings."), 409
        selected_timeframe = timeframe
        selected_segment = segment
        selected_sizes = {"ETH_SIZE": eth_size, "SOL_SIZE": sol_size, "XRP_SIZE": xrp_size, "BNB_SIZE": bnb_size, "SNDKB_SIZE": sndkb_size, "SOXLB_SIZE": soxlb_size, "MVLL_SIZE": mvll_size, "LOTS_PER_SEGMENT": lots}
        persist_settings({"TIMEFRAME": timeframe, "TRADE_SYMBOLS": segment, "ETH_SIZE": str(eth_size), "SOL_SIZE": str(sol_size), "XRP_SIZE": str(xrp_size), "BNB_SIZE": str(bnb_size), "SNDKB_SIZE": str(sndkb_size), "SOXLB_SIZE": str(soxlb_size), "MVLL_SIZE": str(mvll_size), "LOTS_PER_SEGMENT": str(lots)})
    return jsonify(ok=True, timeframe=timeframe, segment=segment, sizes=selected_sizes)


@app.post("/api/start")
def start():
    global bot_process, bot_pid, active_timeframe, active_segment, selected_timeframe, selected_segment, selected_sizes, last_error
    global strategy_requested_running, strategy_environment, restart_delay_seconds, restart_at, last_bot_launch_at, stopping_requested
    if not LIVE_TRADING:
        return jsonify(error="Live trading is disabled. Set ENABLE_LIVE_TRADING=true in .env, then restart the dashboard."), 409
    body = request.get_json(silent=True) or {}
    timeframe = str(body.get("timeframe", "5m")).lower()
    segment = str(body.get("segment", selected_segment)).upper()
    if timeframe not in SUPPORTED_TIMEFRAMES:
        return jsonify(error=f"Choose one of: {', '.join(SUPPORTED_TIMEFRAMES)}."), 400
    if segment not in SUPPORTED_SEGMENTS:
        return jsonify(error="Choose one or more supported ETH, SOL, XRP, BNB, XAUT, SNDKB, SOXLB, or MVLL segments."), 400
    try:
        lots = int(body.get("lots_per_segment", selected_sizes["LOTS_PER_SEGMENT"]))
        eth_size = sol_size = xrp_size = bnb_size = sndkb_size = soxlb_size = mvll_size = lots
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
        env["ETH_SIZE"] = str(eth_size)
        env["SOL_SIZE"] = str(sol_size)
        env["XRP_SIZE"] = str(xrp_size)
        env["BNB_SIZE"] = str(bnb_size)
        env["SNDKB_SIZE"] = str(sndkb_size)
        env["SOXLB_SIZE"] = str(soxlb_size)
        env["MVLL_SIZE"] = str(mvll_size)
        env["LOTS_PER_SEGMENT"] = str(lots)
        try:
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
            selected_sizes = {"ETH_SIZE": eth_size, "SOL_SIZE": sol_size, "XRP_SIZE": xrp_size, "BNB_SIZE": bnb_size, "SNDKB_SIZE": sndkb_size, "SOXLB_SIZE": soxlb_size, "MVLL_SIZE": mvll_size, "LOTS_PER_SEGMENT": lots}
            persist_settings({"TIMEFRAME": timeframe, "TRADE_SYMBOLS": segment, "ETH_SIZE": str(eth_size), "SOL_SIZE": str(sol_size), "XRP_SIZE": str(xrp_size), "BNB_SIZE": str(bnb_size), "SNDKB_SIZE": str(sndkb_size), "SOXLB_SIZE": str(soxlb_size), "MVLL_SIZE": str(mvll_size), "LOTS_PER_SEGMENT": str(lots)})
            last_error = None
        except OSError as exc:
            bot_process = None
            bot_pid = None
            strategy_requested_running = False
            strategy_environment = None
            return jsonify(error=f"Could not launch strategy: {exc}"), 500
    return jsonify(ok=True, timeframe=timeframe)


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
        selected_sizes = {
            "ETH_SIZE": lots,
            "SOL_SIZE": lots,
            "XRP_SIZE": lots,
            "BNB_SIZE": lots,
            "SNDKB_SIZE": lots,
            "SOXLB_SIZE": lots,
            "MVLL_SIZE": lots,
            "LOTS_PER_SEGMENT": lots,
        }
        sizes_to_return = selected_sizes.copy()
        persist_settings({
            "ETH_SIZE": str(lots),
            "SOL_SIZE": str(lots),
            "XRP_SIZE": str(lots),
            "BNB_SIZE": str(lots),
            "SNDKB_SIZE": str(lots),
            "SOXLB_SIZE": str(lots),
            "MVLL_SIZE": str(lots),
            "LOTS_PER_SEGMENT": str(lots),
        })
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
    """Place or cancel an explicit reduce-only post-only maker close order."""
    if not LIVE_TRADING or not API_KEY or not API_SECRET:
        return jsonify(error="Live Delta trading is not configured."), 409
    body = request.get_json(silent=True) or {}
    symbol = str(body.get("symbol", "")).strip().upper()
    if symbol not in SUPPORTED_SYMBOLS:
        return jsonify(error="Choose a supported trading segment."), 400
    try:
        product_id = get_product_id(symbol)
        all_orders = get_open_orders(product_id)
        manual_order = next((order for order in all_orders
                             if str(order.get("client_order_id", "")).startswith(f"manualclose-{symbol}-")), None)
        if manual_order is not None:
            cancel_order(product_id, manual_order)
            return jsonify(ok=True, message=f"Pending {symbol} maker close cancelled.")

        position = get_position(product_id)
        if position == 0:
            return jsonify(ok=True, message=f"{symbol} is already flat.")

        # Cancel competing bot entry/exit limits but keep the protective stop
        # active while the maker close waits to fill.
        for order in get_strategy_open_orders(product_id):
            cancel_order(product_id, order)

        position = get_position(product_id)
        if position == 0:
            return jsonify(ok=True, message=f"{symbol} position is already closed.")
        side = "sell" if position > 0 else "buy"
        limit_price = place_post_only_limit_order(
            symbol, abs(position), side, reduce_only=True, client_order_prefix="manualclose"
        )
        return jsonify(ok=True, message=f"Reduce-only maker close placed for {symbol} at {limit_price} USD. It will remain pending until filled.")
    except Exception as exc:
        log.exception("Manual close failed for %s", symbol)
        return jsonify(error=f"Could not close {symbol}: {exc}"), 502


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
