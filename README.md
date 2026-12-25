# Delta BTC/ETH Options EMA Strategy

The dashboard keeps the existing gold layout and controls BTC and ETH options with a futures hedge.

## Rules

- Use completed candles on the selected 10m, 15m, 30m, 1h, or 4h timeframe for EMA 9/21.
- Open at most one new option trade per asset each day, at or after 5:31 PM India time, using the selected timeframe's latest completed EMA 9/21 direction.
- EMA 9 above EMA 21 is bullish: sell an OTM put. EMA 9 below EMA 21 is bearish: sell an OTM call.
- The dashboard defaults to the nearest live sale expiry and lets you select a farther sale expiry. The opposite-option hedge uses the first available expiry after the selected sale expiry, automatically, at the same strike. Automatic strike selection keeps the 1% OTM and premium filters ($3 ETH / $100 BTC). Each coin has one manual selector: choose an OTM put strike for bullish EMA signals, an OTM call strike for bearish EMA signals, or Automatic. A manual OTM strike bypasses the 1% and premium filters; if it is not shared by the selected sale expiry and its following expiry, use the closest shared OTM strike. Manual choices apply to the next entry and do not alter open trades; if the saved manual option type does not match the EMA direction, that entry uses Automatic.
- If the short option premium falls to 20% of its entry premium (80% decay), buy it back, unless a futures hedge has opened.
- Ten seconds after the short option fill, place a GTC futures stop-limit. The hedge level is 7 points from strike for ETH and 50 points for BTC; the trigger-to-limit gap remains $1 for ETH and $10 for BTC. For a short call, the buy stop is below strike; for a short put, mirror those levels above strike and use a sell stop.
- If the 80% premium-decay target hits before any futures fill, cancel the stop-limit and buy back the short option at market. If the futures stop-limit fills, buy the same-strike opposite option at the next available expiry at market for the filled futures size.
- At 5:30 PM India time on the selected sale expiry, cancel the futures stop, leave the expiring short option to Delta settlement, and market-close any open futures and following-expiry option hedge. The next scheduled EMA-directed option entry remains at or after 5:31 PM.
- The only strategy exits are the 80% premium-decay target before a futures hedge fills, and the 5:30 PM expiry handling above. There is no payoff-based or 30-minute exit.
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
