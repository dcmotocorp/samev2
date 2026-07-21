"""Entrypoint.

  python -m bot.main                       # paper mode on LIVE Kotak feed
  python -m bot.main --replay data/ticks/ticks_2026-07-21.jsonl.gz
  python -m bot.main --replay <file> --speed 1   # real-time paced replay

Paper mode uses the LIVE feed end-to-end: real ticks, real quotes, real
costs — only the final order placement is simulated. Live order mode is
intentionally NOT implemented (build sequence: paper first).
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import signal
import sys
import time

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(_HERE))

from bot.config import Config, IST
from bot.engine import Engine
from bot.feed import LiveFeed, ReplayFeed
from bot.journal import Journal


def run_paper_live(cfg: Config) -> None:
    j = Journal(cfg.path("journal.dir"), str(cfg.require("journal.level")))
    if str(cfg.require("mode")) == "live":
        j.log.error("mode=live is not implemented by design — paper phase first. "
                    "Set mode: paper in config.yaml.")
        sys.exit(2)

    engine = Engine(cfg, j, replay=False)
    feed = LiveFeed(cfg, engine.on_tick)
    j.log.info("Starting LIVE feed (paper execution)...")
    feed.start()

    ins = feed.instruments
    expiry = ins.nearest_expiry()
    if not expiry:
        j.log.error("No expiry resolved from scrip master — aborting")
        sys.exit(1)
    engine.attach_instruments(
        lot_size=ins.lot_size, expiry=expiry,
        is_expiry_day=ins.is_expiry_today(expiry),
        future_token=ins.future_token,
        option_lookup=ins.option,
        subscribe_cb=feed.subscribe)
    if ins.future_token:
        feed.subscribe([ins.future_token])
    engine.warmup()

    stop = {"flag": False}
    signal.signal(signal.SIGINT, lambda *a: stop.update(flag=True))
    stale_s = float(cfg.require("feed.stale_feed_stand_down_s"))
    j.log.info("Bot running. Ctrl+C to stop.")
    while not stop["flag"]:
        time.sleep(0.5)
        now = dt.datetime.now(IST)
        in_mkt = cfg.t("session.market_open") <= now.time() <= cfg.t("session.market_close")
        if in_mkt and feed.last_index_tick_ts and \
                time.time() - feed.last_index_tick_ts > stale_s:
            j.log.warning(f"STALE FEED: no index tick for >{stale_s}s — standing down")
            engine.risk.halted_reason = engine.risk.halted_reason or "stale feed"
        elif engine.risk.halted_reason == "stale feed" and \
                feed.last_index_tick_ts and time.time() - feed.last_index_tick_ts <= stale_s:
            engine.risk.halted_reason = None
            j.log.info("Feed recovered — stand-down lifted")
    j.log.info("Shutting down...")
    feed.stop()


def run_replay(cfg: Config, path: str, speed: float) -> None:
    j = Journal(cfg.path("journal.dir"), str(cfg.require("journal.level")))
    engine = Engine(cfg, j, replay=True)
    # In replay, instruments come from the recorded universe: the engine still
    # needs lot size + expiry + option lookup. We reuse the cached scrip master
    # (offline) — real data recorded from the live master.
    from bot.feed import Instruments
    ins = Instruments(session={}, cfg=cfg)
    try:
        ok = ins.load()
    except Exception:
        ok = False
    if not ok:
        j.log.error("Replay needs the cached scrip master CSV in repo root")
        sys.exit(1)
    expiry = ins.nearest_expiry()
    engine.attach_instruments(
        lot_size=ins.lot_size, expiry=expiry or "",
        is_expiry_day=False, future_token=ins.future_token,
        option_lookup=ins.option, subscribe_cb=None)
    engine.warmup()
    n = ReplayFeed(path, engine.on_tick, speed=speed).run()
    if engine.position and engine.position.open:
        j.log.warning(f"Replay ended with OPEN position {engine.position.trd_symbol} "
                      f"(tape ended before an exit rule fired). In live trading "
                      f"the 15:10 force-flat guarantees closure.")
    j.log.info(f"Replay complete: {n} ticks | trades={engine.risk.trades_today} "
               f"pnl=₹{engine.risk.realized_pnl_today:+.2f} "
               f"capital=₹{engine.broker.capital:,.2f}")
    return engine


def main() -> None:
    ap = argparse.ArgumentParser(description="Nifty Flash Scalping 50 bot")
    ap.add_argument("--config", default=os.path.join(_HERE, "config.yaml"))
    ap.add_argument("--replay", help="recorded tick JSONL(.gz) to replay")
    ap.add_argument("--speed", type=float, default=0.0,
                    help="replay pacing: 0=max speed, 1=real-time")
    args = ap.parse_args()
    cfg = Config.load(args.config)
    if args.replay:
        run_replay(cfg, args.replay, args.speed)
    else:
        run_paper_live(cfg)


if __name__ == "__main__":
    main()
