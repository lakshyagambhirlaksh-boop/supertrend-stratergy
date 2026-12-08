# Delta Trend Breakout Strategy

This bot trades Delta India perpetual futures using completed mark-price candles.

## Entry and exit rules

- **Trend filter:** On completed 1-hour candles, EMA 50 above EMA 200 allows long entries; EMA 50 below EMA 200 allows short entries. If the EMAs are equal, the bot takes no new entry.
- **Entry trigger:** On a completed 15-minute candle, the close must finish above the highest high of the previous 20 completed 15-minute candles for a long, or below their lowest low for a short. The entry must match the 1-hour EMA trend.
- **Stop:** A separate reduce-only stop-market order is placed at the low (long) or high (short) of the two latest completed 15-minute candles at the signal. The stop stays fixed for that position.
- **Target:** One target at 2 times the entry-to-stop distance (2R). The bot sends a reduce-only post-only limit close when the mark price reaches that level.
- **Reversal:** A new opposite breakout can submit the reduce-only close and the new-side entry together. Existing positions remain on Delta if the bot is stopped.
- **Order handling:** Entries and target closes use post-only limit orders. Pending orders are checked every 2 seconds and repriced at 2, 4, 6, 8, and 10 seconds. If still unfilled, they remain pending as maker orders; they do not switch to market. Protective stops are stop-market orders and can execute as takers.

The dashboard supports BTCUSD, ETHUSD, SOLUSD, XRPUSD, BNBUSD, XAUTUSD, SNDKBUSD, SOXLBUSD, and MVLLBUSD. The selected lot count is shared across selected products. Contract exposure varies by product, so one lot does not represent the same value or risk on every segment. Lot count is manual; the bot does not calculate a fixed account-risk percentage.

This is a rules-based strategy, not a promise of profit. Breakouts can fail, post-only orders may remain unfilled, and stop-market exits can incur slippage and taker fees. Review results after fees and funding before using live size.

## Setup

Copy `.env.example` to `.env`, then enter your Delta API credentials. Keep `.env` private and never commit it. `ENABLE_LIVE_TRADING` defaults to `false`; set it to `true` only when you intend to place real orders.

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python .\dashboard.py
```

Open `http://127.0.0.1:8765`. The dashboard binds to localhost by default. For VPS access, use an SSH tunnel instead of exposing the unauthenticated control page publicly.

The strategy runs at a fixed 15-minute entry timeframe with a 1-hour EMA filter. Press **Start live strategy** to start it; pressing **Stop strategy** cancels the bot's pending orders and leaves open positions on Delta.

## Streamlit Cloud

Use `streamlit_app.py` as the app's main file. Add credentials in **App settings → Secrets** using TOML:

```toml
DELTA_API_KEY = "your-key"
DELTA_API_SECRET = "your-secret"
DELTA_API_BASE = "https://api.india.delta.exchange"
```

The Streamlit page starts live trading only after **Start live strategy** is clicked. Whitelist the app's outbound IP in Delta when required.
