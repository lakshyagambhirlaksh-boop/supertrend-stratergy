# Delta MACD Strategy

This bot trades Delta India perpetual futures from completed mark-price candles. Choose `5m`, `10m`, `15m`, `30m`, or `1h`. Delta does not provide native 10-minute candles, so the bot combines pairs of completed 5-minute candles for that selection.

- MACD uses the standard 12/26/9 lengths. A bullish crossover is a long signal; a bearish crossover is a short signal.
- The signal also needs a Bollinger middle-line cross. Bollinger uses a 20-period simple moving average as its middle line. A matching-direction candle close cross may be in either of the two completed candles before the MACD crossover, the crossover candle, or either of the next two completed candles. If confirmation comes after the MACD cross, the bot waits for that candle to close before entering. Without confirmation in this five-candle window, it discards the signal.
- The stop is fixed at entry: 0.15% below the lowest low of the previous two completed candles for a long, or 0.15% above the highest high for a short. It does not trail. The buffered stop distance is used for the 3R target.
- RSI(14) remains an exit rule: a long exits on an upward RSI 75 cross and a short on a downward RSI 25 cross. The bot also has a 3R target and a price target at the highest high (long) or lowest low (short) across the last 35 completed candles on the selected timeframe. The first exit condition reached submits a reduce-only close. A candle-extreme target is used only when it is on the profitable side of entry. After an exit, it waits for a new confirmed MACD/BB signal or five minutes before entering again.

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

For an open long, the bot places a separate reduce-only stop-market order at the lower low of the prior two candles; for a short, at the higher high. The stop level is fixed for that position, and its entry-to-stop distance is used to calculate the 3R target. Stop state persists across bot restarts. After a target or stop exit, that segment waits for a new MACD/BB signal or five minutes, whichever comes first, before entering again.

The dashboard saves timeframe, segment selection, and shared lot size into `.env`. It retries temporary bot errors, but trading pauses while the exchange or API is unavailable.

## Streamlit Cloud

Use `streamlit_app.py` as the main file. Add credentials in **App settings → Secrets** using TOML:

```toml
DELTA_API_KEY = "your-key"
DELTA_API_SECRET = "your-secret"
DELTA_API_BASE = "https://api.india.delta.exchange"
```

The Streamlit page starts live trading only after **Start live strategy** is clicked. Whitelist the app's outbound IP in Delta when required.
