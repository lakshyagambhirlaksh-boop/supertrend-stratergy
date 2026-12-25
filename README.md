# Delta BTC/ETH Options EMA Strategy

The dashboard keeps the existing gold layout and controls BTC and ETH options with a futures hedge.

## Rules

- Use completed candles on the selected 10m, 15m, 30m, 1h, or 4h timeframe for EMA 9/21.
- Open at most one new option trade per asset each day, at or after 5:31 PM India time, using the selected timeframe's latest completed EMA 9/21 direction.
- EMA 9 above EMA 21 is bullish: sell an OTM put. EMA 9 below EMA 21 is bearish: sell an OTM call.
- Use the nearest live expiry. Automatic strike selection requires at least 1% OTM and last traded premium above $3 for ETH or $100 for BTC. The dashboard can instead save a manual OTM put strike for bullish trend and/or OTM call strike for bearish trend; a manually selected strike bypasses both the 1% distance and premium minimum. Manual selections apply to the next new entry, do not change open positions, and are rechecked against the live underlying and nearest expiry before order placement.
- If the short option premium falls to 20% of its entry premium (80% decay), buy it back, unless a futures hedge has opened.
- Ten seconds after the short option fill, place a GTC futures stop-limit. For a short call, the buy stop is one point below the hedge level for ETH and ten points below for BTC; the limit is the hedge level (strike minus 10 ETH points or 100 BTC points). For a short put, mirror those levels above strike and use a sell stop.
- If the 80% premium-decay target hits before any futures fill, cancel the stop-limit and buy back the short option at market. If the futures stop-limit fills, buy the same-strike, same-expiry opposite option at market for the filled futures size.
- Once hedged, ignore the premium target. At the sold option's 5:30 PM India time expiry, close the futures position, keep tracking the next-expiry option hedge, and allow the next EMA-directed short option entry at 5:31 PM without overwriting that carried hedge.
- Starting 30 minutes after all three legs are confirmed open, compare combined executable bid/ask P&L with the worst-case expiry payoff calculated from live Delta position entries and contract values. If current P&L is at or below that payoff value, close all three legs with reduce-only market orders.
- The opposite-option hedge uses the next available expiry after the sold option, at the same strike. The max-loss payoff comparison uses one shared underlying price scenario for both option expiries, as specified. At the sold option's expiry, close the futures leg and keep the next-expiry option until its expiry.
- Automated option entries, option hedges, targets, and expiry closes use immediate market IOC orders. The futures hedge entry is a stop-limit GTC order. A stop-limit can trigger and remain unfilled if price moves past its limit. Market orders can incur taker fees and slippage; IOC orders can also fill partially when liquidity is limited.

The same lot count is used for the option and futures legs. Delta's contract sizes can differ by product, so verify the actual exposure and order sizes before enabling live trading.

## Run the local dashboard

Copy `.env.example` to `.env`, add the Delta key and secret, then keep `ENABLE_LIVE_TRADING=false` while reviewing the setup.

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python .\dashboard.py
```

Open `http://127.0.0.1:8765`. The dashboard uses the Flask page and keeps its controls on localhost by default. Use an SSH tunnel for VPS access.

The dashboard's Start button is gated by `ENABLE_LIVE_TRADING=true`. Starting a live strategy can submit real options and futures orders. The code does not start trading automatically on app launch.

On the VPS, `deploy/supertrend-options-bot.service` runs the trading process separately from the dashboard. Start enables the service for reboot and starts it; Stop disables it and stops it. Systemd restarts an unexpected bot exit, while the bot's saved trade state is retained for recovery. This reduces interruption risk but cannot prevent downtime from VPS, network, or Delta outages.

The dashboard polls every two seconds. Running P&L is estimated from Delta's current best ask to close short legs and best bid to close long legs, using each product's contract value. It is a top-of-book estimate before fees and may differ from a market fill if available depth changes.

## Streamlit

`streamlit_app.py` provides a matching gold-styled view. Add `DELTA_API_KEY`, `DELTA_API_SECRET`, `DELTA_API_BASE`, and `ENABLE_LIVE_TRADING` to Streamlit app secrets if using it there.
