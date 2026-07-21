"""Replay smoke test (run directly: python tests/replay_smoke.py)

Builds a tick file in the EXACT recorded format the live recorder writes,
using REAL instrument tokens resolved from the cached scrip master, plus a
synthetic prior session in the candle store (TEST-ONLY tape; the live path
records real ticks). Then runs bot.main.run_replay — the production replay
code path — and prints the session summary + trades.csv.
"""
import datetime as dt
import gzip
import json
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import yaml

from bot.config import Config, IST
from bot.daily_store import CandleStore
from bot.engine import INDEX_KEY
from bot.feed import Instruments
from bot.models import Candle

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def main():
    tmp = tempfile.mkdtemp(prefix="replay_smoke_")
    base_cfg = os.path.join(ROOT, "bot", "config.yaml")
    with open(base_cfg) as fh:
        d = yaml.safe_load(fh)
    d["candles"]["persist_dir"] = os.path.join(tmp, "candles")
    d["journal"]["dir"] = os.path.join(tmp, "logs")
    d["feed"]["record_dir"] = os.path.join(tmp, "ticks")
    cfg_path = os.path.join(tmp, "config.yaml")
    with open(cfg_path, "w") as fh:
        yaml.safe_dump(d, fh)
    cfg = Config.load(cfg_path)

    # real instruments from the cached master (offline)
    ins = Instruments(session={}, cfg=cfg)
    assert ins.load(), "scrip master cache load failed"
    expiry = ins.nearest_expiry()
    print(f"[fixture] lot={ins.lot_size} expiry={expiry} future={ins.future_symbol}")

    day = dt.datetime.now(IST).date()
    t0 = dt.datetime.combine(day, dt.time(9, 30), tzinfo=IST).timestamp()

    # ── warmup: synthetic prior 5m session into the candle store ─────────
    store = CandleStore(cfg.path("candles.persist_dir"))
    px = 24000.0
    for i in range(74):
        drift = 3.0 if i % 7 else -2.0
        o = px
        px += drift
        store.append(Candle(INDEX_KEY, 300, t0 - 86400 + i * 300,
                            o, max(o, px) + 2, min(o, px) - 2, px, 0, 10))

    # resolve REAL tokens for the strikes the tape will touch
    spot0 = 24200.0
    strikes = {24150, 24200, 24250, 24300}
    tok = {}
    for s in strikes:
        for ot in ("CE", "PE"):
            m = ins.option(s, expiry, ot)
            assert m, f"option {s}{ot} {expiry} missing from master"
            tok[(s, ot)] = m["ws_token"].split("|")[-1]

    # ── write the tape in recorder format {"ts":..,"d":raw} ──────────────
    path = os.path.join(tmp, "fixture_ticks.jsonl.gz")
    fh = gzip.open(path, "wt", encoding="utf-8")
    state = {"cum": 0, "cv": {}, "spot": spot0, "ce": 150.0, "pe": 150.0}

    def emit(ts):
        s = state
        atm = int(round(s["spot"] / 50) * 50)
        fh.write(json.dumps({"ts": ts, "d": {
            "e": "nse_cm", "tk": "Nifty 50", "iv": round(s["spot"], 2)}}) + "\n")
        s["cum"] += state.get("rate", 500)
        fh.write(json.dumps({"ts": ts, "d": {
            "e": "nse_fo", "tk": ins.future_token.split("|")[-1],
            "ltp": round(s["spot"] + 15, 2), "v": s["cum"]}}) + "\n")
        # ATM legs carry the scripted straddle prices (drives regime/signal).
        for k, p in ((("CE"), s["ce"]), (("PE"), s["pe"])):
            t = tok[(atm, k)]
            s["cv"][t] = s["cv"].get(t, 0) + 40
            fh.write(json.dumps({"ts": ts, "d": {
                "e": "nse_fo", "tk": t, "ltp": round(p, 2),
                "bp": round(p - 0.15, 2), "sp": round(p + 0.15, 2),
                "v": s["cv"][t]}}) + "\n")

    ts = t0
    state["rate"] = 500
    for bar in range(10):                       # quiet grind, straddle rising
        for _ in range(60):
            state["spot"] += 0.05
            state["ce"] += 0.02
            state["pe"] += 0.02
            emit(ts); ts += 5
    state["rate"] = 1500                        # breakout bar, 3x volume
    for _ in range(60):
        state["spot"] += 0.55
        state["ce"] += 0.28
        state["pe"] -= 0.05
        emit(ts); ts += 5
    state["rate"] = 800                         # confirmation + rally
    for _ in range(150):
        state["spot"] += 0.35
        state["ce"] += 0.22
        state["pe"] -= 0.04
        emit(ts); ts += 5
    fh.close()
    print(f"[fixture] tape written: {path}")

    # ── run the PRODUCTION replay path ───────────────────────────────────
    from bot.main import run_replay
    eng = run_replay(cfg, path, speed=0.0)

    # ── verify ATM-shift held-leg fix + drive the exit in-process ───────
    from bot.models import Tick
    assert eng.position is not None and eng.position.open, \
        "smoke expects an open position at tape end"
    pos = eng.position
    assert pos.trd_symbol.endswith("24250CE"), pos.trd_symbol
    # ATM moved above 24250 during the rally, yet the held leg must still be
    # tracked (engine fix): its 1m series exists and quotes keep working.
    assert pos.ws_token in eng.opt_1m, "held leg lost after ATM switch!"
    print(f"[smoke] open position confirmed: {pos.trd_symbol} "
          f"entry {pos.entry_premium} target {pos.target}")

    # continue the session: held leg rallies through target (in-process ticks
    # through the same engine.on_tick path the replay used)
    ts2 = t0 + 3240 / 4 * 5 + 5     # just after tape end
    px = pos.entry_premium
    vol = 999_000
    while eng.position is not None and px < pos.target + 3:
        px += 0.5
        vol += 40
        eng.on_tick(Tick(pos.ws_token, ts2, ltp=round(px, 2),
                         bid=round(px - 0.15, 2), ask=round(px + 0.15, 2),
                         volume=vol))
        ts2 += 1
    assert eng.position is None, "target exit did not close the position"
    assert eng.risk.trades_today == 1 and eng.risk.realized_pnl_today > 0
    print(f"[smoke] trade closed | net pnl today ₹{eng.risk.realized_pnl_today:+.2f} "
          f"capital ₹{eng.broker.capital:,.2f}")

    trades = os.path.join(cfg.path("journal.dir"), "trades.csv")
    if os.path.exists(trades):
        print("\n--- trades.csv ---")
        print(open(trades).read())
    else:
        print("NO TRADES FILE — inspect events log")
        ev = [f for f in os.listdir(cfg.path("journal.dir")) if f.startswith("events")]
        for line in open(os.path.join(cfg.path("journal.dir"), ev[0])).read().splitlines()[-12:]:
            print(line)
    shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
