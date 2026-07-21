# Nifty Flash Scalping 50 — Trading Bot (Paper Mode)

Built on top of the existing `samev2` live-feed repo (kotak_connect.py /
kotak_websocket.py / nifty_atm_live.py). **Everything runs on live market
data** — real ticks, real quotes, real instrument master, real cost model.
Only the final order placement is simulated. Live order mode is intentionally
not implemented yet (build sequence: paper first, per blueprint v1.1).

## Run

```bash
# 1. credentials — same .env the repo already uses (ACCESS_TOKEN, MOBILE_NUMBER,
#    UCC, MPIN, TOTP_SECRET) in the repo root
# 2. deps
pip install pyyaml pyotp python-dotenv websocket-client requests numpy

# 3. paper mode on the LIVE feed (run during market hours)
python -m bot.main

# 4. replay a recorded session (recorder writes data/ticks/ automatically)
python -m bot.main --replay data/ticks/ticks_2026-07-21.jsonl.gz
python -m bot.main --replay <file> --speed 1     # real-time pacing

# 5. tests
python -m pytest tests/test_units.py tests/test_e2e_replay.py -q
python tests/replay_smoke.py                     # production replay path smoke
```

## What it does (pipeline)

```
live tick ──► candles (spot 1m/5m, futures 1m/5m, options 1m)
          ──► session VWAP (futures, basis-adjusted to spot terms)
          ──► straddle premium + its volume-weighted VWAP
   5m close ► REGIME GATE: session windows → ADX(14) → straddle-vs-VWAP → CPR
            ► SETUP 1: close vs EMA9 & VWAP, RSI(14), futures volume spike
   1m close ► confirmation (close beyond 5m signal bar extreme)
            ► RISK: limits, cooldowns, spread, structure stop ₹4–8, cost gate
            ► PAPER BUY at live ask (+1 tick slippage)
 every tick ► exits: structure / catastrophic 20% / target / time stop /
              momentum failure / 15:10 force-flat
            ► journal: events JSONL + trades.csv + session log
```

## Design guarantees (no fake values)

- Lot size (65) and freeze qty are read **from the scrip master daily** —
  config only holds a sanity value; master wins on mismatch.
- Paper fills require a **fresh live bid/ask** (≤5 s old) or the order is
  rejected. Exits may fall back to LTP (safety-critical), flagged in the log.
- VWAP/volume come from the current NIFTY future (index has no volume);
  futures VWAP is basis-adjusted to spot with a live EWMA of (fut − spot).
- CPR needs previous-day OHLC **recorded by this bot** — day 1 it reports
  UNKNOWN and does not gate. Indicators warm up from persisted real candles
  (`data/candles/`); day 1 is a warmup day.
- Every filtered signal and every regime block is journaled with reasons —
  that JSONL is the dataset that later proves or kills each setup.

## Files

```
bot/config.yaml      ALL tunables (session, indicators, regime, risk, costs)
bot/engine.py        orchestrator (tick routing, ATM switching, heartbeat)
bot/feed.py          live feed wrapper, instruments (+futures), recorder, replay
bot/candles.py       candle builder, session VWAP, straddle VWAP
bot/indicators.py    EMA / RSI / ADX (Wilder) / CPR — hand-verified in tests
bot/regime.py        regime gate with full reason trail
bot/strategies/setup1.py  VWAP+9EMA breakout, 1m confirmation
bot/risk.py          cost model + risk manager (stops, limits, cooldowns)
bot/paper.py         paper broker (live-quote fills only)
bot/journal.py       events JSONL + trades.csv + logs
bot/main.py          entrypoints (paper-live / replay)
```

## Path to "profitable"

Honesty first: **no code makes a strategy profitable — data does.** The path
(blueprint §7): run paper on live feed ≥ 2 weeks → ≥ 40 journaled trades →
positive net expectancy after full costs → only then 1 lot live for a month.
The journal (`logs/events_*.jsonl`, `logs/trades.csv`) is designed to make
that verdict measurable per setup. If Setup 1's edge doesn't survive costs,
the config lets you tighten windows/filters without touching code.
