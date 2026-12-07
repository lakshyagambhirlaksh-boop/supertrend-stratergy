# Delta Candle Breakout Strategy

This bot trades Delta India perpetual futures using a two-candle breakout setup on completed mark-price candles. Choose `5m`, `10m`, `15m`, `30m`, or `1h`. Delta does not provide native 10-minute candles, so the bot combines pairs of completed 5-minute candles for that selection.

- Compare each pair of consecutive completed candles. Their lows qualify for a long setup, or their highs qualify for a short setup, when the gap between them is no more than 10% of the smaller candle's high-to-low range.
- The smaller candle in the pair sets the breakout level. Within the next five candles, a live mark price crossing above its high triggers a long; crossing below its low triggers a short. The bot checks live mark price every two seconds.
- The stop starts at the lower low of the matched pair for a long, or the higher high for a short. The entry-to-initial-stop distance is 1R and is used for the existing fixed-distance trailing behavior. The bot exits on the RSI(14) threshold (long at RSI 75, short at RSI 25), and also has two price targets: 3R and the highest high (long) or lowest low (short) across the last 35 completed candles on the selected timeframe. The first exit condition reached submits a reduce-only close. A candle-extreme target is used only when it is on the profitable side of entry. After an exit, it waits for a new candle breakout or five minutes before entering again.

The dashboard offers BTCUSD, ETHUSD, SOLUSD, XRPUSD, BNBUSD, XAUTUSD, SNDKBUSD, SOXLBUSD, and MVLLBUSD. **Select all** is on by default.

Set one shared `LOTS_PER_SEGMENT` value. That many contract lots are used for every selected instrument. Each product's contract size and exposure can differ.

Regular entries, reversals, target closes, and manual closes use post-only limit orders. The bot checks pending strategy orders every 2 seconds and reprices them at 2, 4, 6, 8, and 10 seconds. If still unfilled, they stay pending as maker orders; they do not switch to market. The separate protective stop is a reduce-only stop-market order. A reversal submits the reduce-only close and new-side entry orders in the same reconciliation cycle. Stopping the bot cancels its pending orders and leaves positions open.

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

For an open long, the bot starts with a separate reduce-only stop-market order at the lower low of its matched pair; for a short, at the higher high. The distance from entry to that initial stop becomes the trailing distance: as price moves favorably, the stop follows the best observed mark price by that same number of points and never loosens. Trailing state persists across bot restarts. After a target or stop exit, that segment waits for a new qualifying candle breakout or five minutes, whichever comes first, before entering again.

The dashboard saves timeframe, segment selection, and shared lot size into `.env`. It retries temporary bot errors, but trading pauses while the exchange or API is unavailable.

## Streamlit Cloud

Use `streamlit_app.py` as the main file. Add credentials in **App settings → Secrets** using TOML:

```toml
DELTA_API_KEY = "your-key"
DELTA_API_SECRET = "your-secret"
DELTA_API_BASE = "https://api.india.delta.exchange"
```

The Streamlit page starts live trading only after **Start live strategy** is clicked. Whitelist the app's outbound IP in Delta when required.
