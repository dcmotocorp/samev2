"""Setup 1 — VWAP + 9EMA Momentum Breakout (research core setup).

LONG (buy ATM CE), evaluated on CLOSED spot 5m candle:
  - 5m close above BOTH EMA9 and session VWAP
  - EMA9 above VWAP (short-term trend confirmation)
  - RSI(14, 5m) > rsi_long_min (55)
  - Futures 5m volume >= vol_spike_mult * median(last N futures 5m volumes)
SHORT (buy ATM PE): exact mirror (close below EMA9 & VWAP, EMA9 < VWAP,
  RSI < rsi_short_max, same volume condition).

Entry timing (research): the 5m bar creates a PENDING signal; a subsequent
1m close beyond the 5m signal bar's extreme confirms it. Pending signals
expire after signal_ttl_s or on an opposite-condition 5m close.
"""
from __future__ import annotations

import time
from typing import List, Optional

from ..config import Config
from ..indicators import ema, median, rsi_wilder
from ..models import Candle, Signal


class Setup1VwapEma:
    NAME = "SETUP1"

    def __init__(self, cfg: Config, clock=time.time):
        self.cfg = cfg
        self.clock = clock
        self.pending: Optional[Signal] = None
        self.ema_fast = int(cfg.require("indicators.ema_fast"))
        self.rsi_period = int(cfg.require("indicators.rsi_period"))
        self.rsi_long_min = float(cfg.require("setup1.rsi_long_min"))
        self.rsi_short_max = float(cfg.require("setup1.rsi_short_max"))
        self.vol_lookback = int(cfg.require("indicators.vol_spike_lookback"))
        self.vol_mult = float(cfg.require("indicators.vol_spike_mult"))
        self.ttl_s = float(cfg.require("setup1.signal_ttl_s"))
        self.confirm_1m = bool(cfg.require("setup1.confirm_on_1m"))

    # -- 5m evaluation --------------------------------------------------------
    def on_spot_5m_close(self, spot_5m: List[Candle], fut_5m: List[Candle],
                         vwap_value: Optional[float]) -> Optional[str]:
        """Returns a log string when a pending signal is created/cleared."""
        if vwap_value is None or not spot_5m:
            return None
        closes = [c.close for c in spot_5m]
        e9 = ema(closes, self.ema_fast)
        rsi = rsi_wilder(closes, self.rsi_period)
        if e9 is None or rsi is None:
            return None
        bar = spot_5m[-1]

        # volume spike from FUTURES (index has no volume) — prior N bars,
        # excluding the bar being evaluated (which closed simultaneously).
        vols = [c.volume for c in fut_5m[:-1]][-self.vol_lookback:]
        med = median([float(v) for v in vols]) if vols else None
        cur_vol = fut_5m[-1].volume if fut_5m else None
        vol_ok = (med is not None and med > 0 and cur_vol is not None
                  and cur_vol >= self.vol_mult * med)

        long_ok = (bar.close > e9 and bar.close > vwap_value and e9 > vwap_value
                   and rsi > self.rsi_long_min and vol_ok)
        short_ok = (bar.close < e9 and bar.close < vwap_value and e9 < vwap_value
                    and rsi < self.rsi_short_max and vol_ok)

        # opposite-condition close invalidates a pending signal
        if self.pending and not self.pending.confirmed:
            if (self.pending.side == "CE" and bar.close < vwap_value) or \
               (self.pending.side == "PE" and bar.close > vwap_value):
                self.pending.expired = True
                self.pending = None
                return "SETUP1 pending signal invalidated by opposite 5m close"

        if long_ok or short_ok:
            side = "CE" if long_ok else "PE"
            self.pending = Signal(
                setup=self.NAME, side=side, created_ts=self.clock(),
                reason=(f"5m close {bar.close:.2f} {'>' if long_ok else '<'} "
                        f"EMA9 {e9:.2f} & VWAP {vwap_value:.2f}, RSI {rsi:.1f}, "
                        f"fut vol {cur_vol} vs {self.vol_mult}x med {med:.0f}"),
                spot_ref=bar.close,
                signal_bar_high=bar.high, signal_bar_low=bar.low,
                confirmed=not self.confirm_1m,   # if 1m confirm disabled, fire now
            )
            return f"SETUP1 pending {side}: {self.pending.reason}"
        return None

    # -- 1m confirmation ------------------------------------------------------
    def on_spot_1m_close(self, bar: Candle) -> Optional[Signal]:
        """Returns a CONFIRMED signal ready for risk checks, or None."""
        sig = self.pending
        if sig is None or sig.confirmed:
            return None
        if self.clock() - sig.created_ts > self.ttl_s:
            sig.expired = True
            self.pending = None
            return None
        if sig.side == "CE" and bar.close > sig.signal_bar_high:
            sig.confirmed = True
        elif sig.side == "PE" and bar.close < sig.signal_bar_low:
            sig.confirmed = True
        if sig.confirmed:
            self.pending = None
            return sig
        return None

    def clear(self) -> None:
        self.pending = None
