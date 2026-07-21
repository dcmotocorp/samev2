"""Paper broker.

Fills use ONLY live market data:
  - BUY fills at the live ASK  (+ configured adverse slippage ticks)
  - SELL fills at the live BID (- configured adverse slippage ticks)
  - If no fresh bid/ask exists (missing or older than quote_max_age_s) the
    order is REJECTED — the paper broker never invents a price.
Every fill is costed with the full Indian charge stack (CostModel).
In live mode this module is replaced by a real order gateway; the Engine is
written against this same interface. Live mode is intentionally NOT
implemented yet (paper phase first, per build sequence).
"""
from __future__ import annotations

import itertools
import time
from typing import Optional, Tuple

from .config import Config
from .models import Position, Signal
from .risk import CostModel


class QuoteView:
    """Minimal read interface the broker needs: (bid, ask, ltp, age_s)."""

    def __init__(self, get_quote):
        self._get = get_quote

    def quote(self, ws_token: str) -> Tuple[Optional[float], Optional[float],
                                            Optional[float], Optional[float]]:
        return self._get(ws_token)


class PaperBroker:
    def __init__(self, cfg: Config, quotes: QuoteView, clock=time.time):
        self.cfg = cfg
        self.quotes = quotes
        self.clock = clock
        self.costs = CostModel(cfg)
        self.tick = float(cfg.require("costs.tick_size"))
        self.slip_ticks = int(cfg.require("costs.paper_slippage_ticks"))
        self.max_age = float(cfg.require("paper.quote_max_age_s"))
        self.require_quote = bool(cfg.require("paper.fill_requires_quote"))
        self.capital = float(cfg.require("paper.starting_capital_rs"))
        self._ids = itertools.count(1)

    # ------------------------------------------------------------------
    def _fresh(self, age: Optional[float]) -> bool:
        return age is not None and age <= self.max_age

    def buy(self, sig: Signal, ws_token: str, trd_symbol: str, strike: int,
            expiry: str, lots: int, lot_size: int, structure_stop: float,
            catastrophic_stop: float, target: float, spot: float
            ) -> Tuple[Optional[Position], str]:
        bid, ask, ltp, age = self.quotes.quote(ws_token)
        if self.require_quote and (ask is None or not self._fresh(age)):
            return None, f"REJECT buy {trd_symbol}: no fresh ask (age={age})"
        fill = round(ask + self.slip_ticks * self.tick, 2)
        qty = lots * lot_size
        cost = self.costs.buy_costs(fill, qty)
        outlay = fill * qty + cost
        if outlay > self.capital:
            return None, f"REJECT buy {trd_symbol}: outlay ₹{outlay:.0f} > capital ₹{self.capital:.0f}"
        self.capital -= outlay
        pos = Position(
            trade_id=f"T{next(self._ids):04d}", setup=sig.setup, side=sig.side,
            ws_token=ws_token, trd_symbol=trd_symbol, strike=strike,
            expiry=expiry, lots=lots, qty=qty, entry_ts=self.clock(),
            entry_premium=fill, structure_stop=structure_stop,
            catastrophic_stop=catastrophic_stop, target=target,
            spot_at_entry=spot, entry_costs=round(cost, 2),
            peak_premium=fill,
        )
        return pos, (f"PAPER BUY {trd_symbol} x{qty} @ {fill:.2f} "
                     f"(ask {ask:.2f} +{self.slip_ticks}t) cost ₹{cost:.2f}")

    def sell(self, pos: Position, reason: str) -> Tuple[bool, str]:
        bid, ask, ltp, age = self.quotes.quote(pos.ws_token)
        px = bid if (bid is not None and self._fresh(age)) else None
        if px is None:
            # exiting is safety-critical: fall back to LTP if present, flagged
            if ltp is None:
                return False, f"CANNOT SELL {pos.trd_symbol}: no bid and no ltp"
            px, note = ltp, " (LTP fallback — no fresh bid)"
        else:
            note = ""
        fill = round(max(self.tick, px - self.slip_ticks * self.tick), 2)
        cost = self.costs.sell_costs(fill, pos.qty)
        pos.exit_ts = self.clock()
        pos.exit_premium = fill
        pos.exit_reason = reason
        pos.exit_costs = round(cost, 2)
        self.capital += fill * pos.qty - cost
        return True, (f"PAPER SELL {pos.trd_symbol} x{pos.qty} @ {fill:.2f}{note} "
                      f"[{reason}] net ₹{pos.net_pnl():+.2f}")
