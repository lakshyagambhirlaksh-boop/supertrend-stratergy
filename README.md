# Delta BTC/ETH Options EMA Strategy

The dashboard keeps the existing gold layout and controls BTC and ETH options with a futures hedge.

## Rules

- Use completed candles on the selected 10m, 15m, 30m, 1h, or 4h timeframe for EMA 9/21.
- A newly saved sale expiry or strike requests an entry immediately for any selected asset without an open strategy trade, but only while the strategy is running. If that asset already has an open strategy trade, the saved entry waits for its expiry cycle and is queued for 5:31 PM India time after the current trade closes. With no manually saved expiry, the bot makes its normal daily entry at 5:31 PM IST using the earliest currently available sale expiry. A manually selected future sale expiry is scheduled for 5:31 PM IST on the calendar day before that expiry.
- EMA 9 above EMA 21 is bullish: sell an OTM put. EMA 9 below EMA 21 is bearish: sell an OTM call.
- The dashboard has one shared sale-expiry selector for BTC and ETH. It defaults to the nearest live sale expiry; selecting a later expiry applies to both assets. For each asset, the opposite-option hedge uses the first available expiry after that shared sale expiry at the same strike. Each asset keeps its own manual OTM strike selector. Saving an expiry or strike while the strategy is running requests an immediate entry if that asset has no open strategy trade; if it has an open trade, the request waits until 5:31 PM IST on that trade's expiry date. Saving while the strategy is stopped only stores the setting. Automatic selection follows EMA direction and keeps the 1% OTM and premium filters ($3 ETH / $100 BTC). A saved manual put or call overrides EMA direction and uses that exact strike, bypassing the distance and premium filters. If the exact strike is not OTM, quoted, or available in both the sale and following hedge expiry, the bot reports an error and does not substitute another strike.
- If the short option premium falls to 20% of its entry premium (80% decay), buy it back, unless a futures hedge has opened.
- Ten seconds after the short option fill, place a GTC futures stop-limit. The hedge level is 7 points from strike for ETH and 50 points for BTC; the trigger-to-limit gap remains $1 for ETH and $10 for BTC. For a short call, the buy stop is below strike; for a short put, mirror those levels above strike and use a sell stop.
- Reconcile saved trades with live Delta positions. If an option was closed manually on Delta, cancel its unfilled futures stop, close any remaining bot hedge legs, clear stale trade state, and then follow the next scheduled entry.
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
