# Delta EMA 9/21 Strategy

This bot trades Delta India perpetual futures using the **EMA 9/21 crossover** on completed mark-price candles. Choose `1m`, `3m`, `5m`, `15m`, `30m`, or `1h`.

- When EMA 9 crosses above EMA 21, the bot targets a long position.
- When EMA 9 crosses below EMA 21, the bot closes/reverses to short.
- Signals use completed candles, so the bot waits for the selected candle to close before acting.
- RSI(14) is calculated on the same timeframe. When RSI crosses up to 75, it submits a reduce-only profit close for a long; when RSI crosses down to 25, it closes a short. After a target or stop exit, that segment waits for an EMA crossover or five minutes, whichever comes first, before entering again.

The dashboard offers BTCUSD, ETHUSD, SOLUSD, XRPUSD, BNBUSD, XAUTUSD, SNDKBUSD, SOXLBUSD, and MVLLBUSD. **Select all** is on by default.

Set one shared `LOTS_PER_SEGMENT` value. That many contract lots are used for every selected instrument. Each product's contract size and exposure can differ.

Orders start as post-only limit orders. The bot checks pending orders every 2 seconds and reprices them at 2, 4, 6, 8, and 10 seconds. At 12 seconds, an unfilled remainder may fall back to a market order and incur taker fees. A reversal submits the reduce-only close and new-side entry orders in the same reconciliation cycle. Stopping the bot cancels its pending orders and leaves positions open.

## Setup

Copy `.env.example` to `.env`, then enter your Delta API credentials. Keep `.env` private and do not commit it. `ENABLE_LIVE_TRADING` defaults to `false`; set it to `true` only when you intend to place live orders.

Install and run on Windows PowerShell:

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python .\dashboard.py
```

Open `http://127.0.0.1:8765`. The dashboard is bound to localhost by default. For VPS access, use an SSH tunnel rather than exposing the unauthenticated control page publicly.

For an open long, the bot starts with a separate reduce-only stop-market order at the lowest low of the last 20 completed candles. For an open short, it starts at the highest high of those candles. The distance from entry to that initial stop becomes the trailing distance: as price moves favorably, the stop follows the best observed mark price by that same number of points and never loosens. Trailing state persists across bot restarts. After a target or stop exit, that segment waits for an EMA crossover or five minutes, whichever comes first, before entering again.

The dashboard saves timeframe, segment selection, and shared lot size into `.env`. It retries temporary bot errors, but trading pauses while the exchange or API is unavailable.

## Streamlit Cloud

Use `streamlit_app.py` as the main file. Add credentials in **App settings → Secrets** using TOML:

```toml
DELTA_API_KEY = "your-key"
DELTA_API_SECRET = "your-secret"
DELTA_API_BASE = "https://api.india.delta.exchange"
```

The Streamlit page starts live trading only after **Start live strategy** is clicked. Whitelist the app's outbound IP in Delta when required.
