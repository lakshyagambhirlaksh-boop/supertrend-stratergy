# Delta BTC/ETH Options EMA Strategy

The dashboard keeps the existing gold layout and controls BTC and ETH options with a futures hedge.

## Rules

- Use completed candles on the selected 10m, 15m, 1h, or 4h timeframe for EMA 9/21.
- EMA 9 above EMA 21 is bullish: sell an OTM put. EMA 9 below EMA 21 is bearish: sell an OTM call.
- Use the nearest live expiry. Strike must be at least 1% OTM. Select the farthest OTM strike whose last traded premium remains above $3 for ETH or $100 for BTC.
- If the short option premium falls to 20% of its entry premium (80% decay), buy it back, unless a futures hedge has opened.
- For a short call, when price reaches strike minus 10 points for ETH or 100 points for BTC, buy the matching futures quantity and buy the put at the same strike and expiry.
- For a short put, when price reaches strike plus 10 points for ETH or 100 points for BTC, sell the matching futures quantity and buy the call at the same strike and expiry.
- Once hedged, ignore the premium target. Hold the options to the selected expiry and close the futures position at 5:30 PM India time.
- Automated entries, hedges, targets, and expiry closes are submitted as immediate market IOC orders. There is no limit-order repricing loop. Market orders can incur taker fees and slippage; IOC orders can also fill partially when liquidity is limited.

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

## Streamlit

`streamlit_app.py` provides a matching gold-styled view. Add `DELTA_API_KEY`, `DELTA_API_SECRET`, `DELTA_API_BASE`, and `ENABLE_LIVE_TRADING` to Streamlit app secrets if using it there.
