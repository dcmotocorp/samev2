"""Journal — the dataset that later proves or kills each setup.

Three outputs per session:
  logs/bot_YYYY-MM-DD.log      human-readable log (std logging)
  logs/events_YYYY-MM-DD.jsonl every decision: signals fired AND filtered,
                               regime evaluations, rejections, fills, exits
  logs/trades.csv              one row per closed trade (append-only)
"""
from __future__ import annotations

import csv
import datetime as dt
import json
import logging
import os
from typing import Any, Optional

from .config import IST
from .models import Position


class Journal:
    def __init__(self, log_dir: str, level: str = "INFO"):
        os.makedirs(log_dir, exist_ok=True)
        self.dir = log_dir
        today = dt.datetime.now(IST).date().isoformat()
        self._events_path = os.path.join(log_dir, f"events_{today}.jsonl")
        self._trades_path = os.path.join(log_dir, "trades.csv")

        self.log = logging.getLogger("bot")
        self.log.setLevel(getattr(logging, level.upper(), logging.INFO))
        if not self.log.handlers:
            fmt = logging.Formatter(
                "%(asctime)s %(levelname)-7s %(message)s", "%H:%M:%S")
            fh = logging.FileHandler(
                os.path.join(log_dir, f"bot_{today}.log"), encoding="utf-8")
            sh = logging.StreamHandler()
            for h in (fh, sh):
                h.setFormatter(fmt)
                self.log.addHandler(h)

    def event(self, etype: str, **payload: Any) -> None:
        rec = {"ts": dt.datetime.now(IST).isoformat(timespec="milliseconds"),
               "type": etype, **payload}
        with open(self._events_path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, default=str) + "\n")

    def trade_closed(self, pos: Position) -> None:
        new = not os.path.exists(self._trades_path)
        with open(self._trades_path, "a", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            if new:
                w.writerow(["trade_id", "date", "setup", "side", "symbol",
                            "strike", "expiry", "qty", "entry_ts", "entry",
                            "exit_ts", "exit", "exit_reason", "gross_pnl",
                            "costs", "net_pnl", "spot_at_entry"])
            w.writerow([
                pos.trade_id,
                dt.datetime.fromtimestamp(pos.entry_ts, IST).date().isoformat(),
                pos.setup, pos.side, pos.trd_symbol, pos.strike, pos.expiry,
                pos.qty,
                dt.datetime.fromtimestamp(pos.entry_ts, IST).isoformat(timespec="seconds"),
                f"{pos.entry_premium:.2f}",
                dt.datetime.fromtimestamp(pos.exit_ts, IST).isoformat(timespec="seconds")
                if pos.exit_ts else "",
                f"{pos.exit_premium:.2f}" if pos.exit_premium is not None else "",
                pos.exit_reason or "",
                f"{pos.gross_pnl():.2f}",
                f"{pos.entry_costs + pos.exit_costs:.2f}",
                f"{pos.net_pnl():.2f}",
                f"{pos.spot_at_entry:.2f}",
            ])
        self.event("TRADE_CLOSED", trade_id=pos.trade_id, setup=pos.setup,
                   side=pos.side, symbol=pos.trd_symbol,
                   net_pnl=round(pos.net_pnl(), 2), reason=pos.exit_reason)
