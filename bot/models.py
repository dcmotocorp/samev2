"""Core datatypes shared across the bot. Pure data — no behaviour."""
from __future__ import annotations

import dataclasses as dc
from typing import Optional


@dc.dataclass
class Tick:
    """Normalised tick for any instrument (index, future, option)."""
    key: str                     # ws token e.g. "nse_fo|42295" or "__NIFTY_INDEX__"
    ts: float                    # epoch seconds (receive time)
    ltp: Optional[float] = None
    volume: Optional[int] = None      # cumulative day volume (as feed sends it)
    bid: Optional[float] = None
    ask: Optional[float] = None
    oi: Optional[int] = None
    avg_price: Optional[float] = None  # exchange 'ap' — day VWAP for the scrip
    src: str = "LIVE"                  # LIVE | REST | REPLAY


@dc.dataclass
class Candle:
    key: str
    tf_s: int                    # timeframe in seconds
    start: float                 # bucket start epoch
    open: float
    high: float
    low: float
    close: float
    volume: int = 0              # per-candle volume (delta of cumulative)
    ticks: int = 0

    def update(self, price: float, vol_delta: int = 0) -> None:
        self.high = max(self.high, price)
        self.low = min(self.low, price)
        self.close = price
        self.volume += max(0, vol_delta)
        self.ticks += 1


@dc.dataclass
class Signal:
    setup: str                   # e.g. "SETUP1"
    side: str                    # "CE" or "PE" (we only BUY; side = option type)
    created_ts: float
    reason: str
    spot_ref: float              # spot at signal time
    signal_bar_high: float       # 5m signal bar extreme (for 1m confirmation)
    signal_bar_low: float
    confirmed: bool = False
    expired: bool = False


@dc.dataclass
class Position:
    trade_id: str
    setup: str
    side: str                    # CE / PE
    ws_token: str
    trd_symbol: str
    strike: int
    expiry: str
    lots: int
    qty: int                     # lots * lot_size
    entry_ts: float
    entry_premium: float
    structure_stop: float        # premium level
    catastrophic_stop: float     # premium level
    target: float                # premium level
    spot_at_entry: float
    entry_costs: float
    peak_premium: float = 0.0
    exit_ts: Optional[float] = None
    exit_premium: Optional[float] = None
    exit_reason: Optional[str] = None
    exit_costs: float = 0.0

    @property
    def open(self) -> bool:
        return self.exit_ts is None

    def gross_pnl(self) -> float:
        if self.exit_premium is None:
            return 0.0
        return (self.exit_premium - self.entry_premium) * self.qty

    def net_pnl(self) -> float:
        return self.gross_pnl() - self.entry_costs - self.exit_costs
