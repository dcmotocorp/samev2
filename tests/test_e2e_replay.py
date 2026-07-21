"""End-to-end pipeline test with a SYNTHETIC tick tape (TEST-ONLY data).

Builds a scripted session: warmup history for indicators, a genuine
VWAP+EMA+RSI+volume breakout, 1m confirmation, and a premium rally through
target. Verifies: regime gate opens, Setup1 fires, risk approves, paper
broker fills at ask, target exit closes the trade with correct costed P&L.
This validates the *code path*; live behaviour is proven only on live data.
"""
import datetime as dt
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import yaml

from bot.config import Config, IST
from bot.engine import Engine, INDEX_KEY
from bot.journal import Journal
from bot.models import Candle, Tick

FUT = "nse_fo|61093"
CE = "nse_fo|90001"
PE = "nse_fo|90002"


def _cfg(tmp) -> Config:
    base = os.path.join(os.path.dirname(os.path.dirname(
        os.path.abspath(__file__))), "bot", "config.yaml")
    with open(base) as fh:
        d = yaml.safe_load(fh)
    d["candles"]["persist_dir"] = os.path.join(tmp, "candles")
    d["journal"]["dir"] = os.path.join(tmp, "logs")
    d["feed"]["record_dir"] = os.path.join(tmp, "ticks")
    d["regime"]["straddle_gate"] = True
    path = os.path.join(tmp, "config.yaml")
    with open(path, "w") as fh:
        yaml.safe_dump(d, fh)
    return Config.load(path)


def _seed_history(engine: Engine, day: dt.date):
    """Warmup 5m candles: mild uptrend so ADX>=20 & rising, RSI in 60s."""
    candles = []
    t0 = dt.datetime.combine(day, dt.time(9, 15), tzinfo=IST).timestamp()
    px = 24000.0
    for i in range(74):                       # a prior session of 5m bars
        drift = 3.0 if i % 7 else -2.0        # trending with pullbacks
        o = px
        px += drift
        candles.append(Candle(INDEX_KEY, 300, t0 - 86400 + i * 300,
                              o, max(o, px) + 2, min(o, px) - 2, px, 0, 10))
    engine.spot_5m.seed(candles)


def test_full_pipeline_synthetic():
    tmp = tempfile.mkdtemp()
    try:
        cfg = _cfg(tmp)
        j = Journal(cfg.path("journal.dir"))
        eng = Engine(cfg, j, replay=True)
        day = dt.date(2026, 7, 22)            # a Wednesday (non-expiry path)
        eng.attach_instruments(
            lot_size=65, expiry="28JUL2026", is_expiry_day=False,
            future_token=FUT,
            option_lookup=lambda s, e, t: {
                "ws_token": CE if t == "CE" else PE,
                "trd_symbol": f"NIFTY{s}{t}", "strike": s,
                "opt_type": t, "expiry": e},
            subscribe_cb=None)
        _seed_history(eng, day)

        base = dt.datetime.combine(day, dt.time(9, 30), tzinfo=IST).timestamp()
        spot, prem_ce, prem_pe, cumvol = 24200.0, 150.0, 150.0, 0
        ce_vol = pe_vol = 0

        def send(ts, spot_px, fut_vol_rate, ce_px, pe_px):
            nonlocal cumvol, ce_vol, pe_vol
            cumvol += fut_vol_rate
            ce_vol += 40
            pe_vol += 40
            eng.on_tick(Tick(INDEX_KEY, ts, ltp=spot_px))
            eng.on_tick(Tick(FUT, ts, ltp=spot_px + 15, volume=cumvol))
            eng.on_tick(Tick(CE, ts, ltp=ce_px, bid=ce_px - 0.15,
                             ask=ce_px + 0.15, volume=ce_vol))
            eng.on_tick(Tick(PE, ts, ltp=pe_px, bid=pe_px - 0.15,
                             ask=pe_px + 0.15, volume=pe_vol))

        # Phase 1 — 10 quiet 5m bars (VWAP forms below later breakout price;
        # straddle drifts UP so 'rising & above VWAP' gate is satisfied)
        ts = base
        for bar in range(10):
            for s in range(0, 300, 5):
                spot += 0.05
                prem_ce += 0.02
                prem_pe += 0.02              # both up → straddle rising
                send(ts, spot, 500, prem_ce, prem_pe)
                ts += 5
        # Phase 2 — breakout 5m bar: strong up move on 3x volume
        for s in range(0, 300, 5):
            spot += 0.55
            prem_ce += 0.28
            prem_pe -= 0.05
            send(ts, spot, 1500, prem_ce, prem_pe)
            ts += 5
        # breakout 5m bar CLOSES on the first tick of the next bucket:
        send(ts, spot + 0.4, 800, prem_ce + 0.2, prem_pe - 0.05)
        spot += 0.4
        prem_ce += 0.2
        prem_pe -= 0.05
        ts += 5
        assert eng.setup1.pending is not None, \
            "Setup1 should be pending once breakout bar closed"
        assert eng.setup1.pending.side == "CE"

        # Phase 3 — 1m confirmation bar closing above signal-bar high
        for s in range(0, 125, 5):
            spot += 0.40
            prem_ce += 0.20
            prem_pe -= 0.05
            send(ts, spot, 800, prem_ce, prem_pe)
            ts += 5
        assert eng.position is not None and eng.position.open, \
            "confirmed signal should have produced a paper position"
        pos = eng.position
        assert pos.side == "CE" and pos.qty == 65
        assert pos.structure_stop < pos.entry_premium < pos.target

        # Phase 4 — rally through target
        while eng.position is not None and prem_ce < pos.target + 3:
            spot += 0.3
            prem_ce += 0.25
            send(ts, spot, 600, prem_ce, prem_pe)
            ts += 5
        assert eng.position is None, "target should have closed the trade"
        assert eng.risk.trades_today == 1
        assert eng.risk.realized_pnl_today > 0
        # P&L sanity: ~12 pts x 65 minus ~₹70 costs & slippage
        assert 400 < eng.risk.realized_pnl_today < 900, eng.risk.realized_pnl_today
        # journal artefacts exist
        assert os.path.exists(os.path.join(cfg.path("journal.dir"), "trades.csv"))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
