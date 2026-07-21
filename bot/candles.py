"""Candle construction from live ticks + session VWAP.

- Candles are bucketed on epoch boundaries aligned to IST session times.
- Volume per candle is derived from the feed's *cumulative* day volume field
  (delta between ticks). Resets/garbage (negative deltas) are clamped to 0.
- SessionVWAP is computed from futures ticks: sum(price*dVol)/sum(dVol).
  The exchange-provided 'ap' field (day average price) is kept alongside as a
  cross-check; if our computed VWAP and 'ap' diverge > 0.1% a warning flag is
  raised (feed gap detection). We PREFER exchange 'ap' when present because it
  covers volume traded before the bot connected.
"""
from __future__ import annotations

import math
from typing import Callable, Dict, List, Optional

from .models import Candle, Tick


class CandleSeries:
    """Fixed-timeframe candle series for one instrument key."""

    def __init__(self, key: str, tf_s: int, max_len: int = 2000):
        self.key = key
        self.tf_s = tf_s
        self.max_len = max_len
        self.closed: List[Candle] = []
        self.current: Optional[Candle] = None
        self._last_cum_vol: Optional[int] = None
        self.on_close: List[Callable[[Candle], None]] = []

    def _bucket(self, ts: float) -> float:
        return math.floor(ts / self.tf_s) * self.tf_s

    def add_tick(self, tick: Tick) -> Optional[Candle]:
        """Feed a tick; returns the candle that CLOSED on this tick, if any."""
        if tick.ltp is None:
            return None
        vol_delta = 0
        if tick.volume is not None:
            if self._last_cum_vol is not None:
                vol_delta = max(0, tick.volume - self._last_cum_vol)
            self._last_cum_vol = tick.volume

        bucket = self._bucket(tick.ts)
        closed: Optional[Candle] = None

        if self.current is None:
            self.current = Candle(self.key, self.tf_s, bucket,
                                  tick.ltp, tick.ltp, tick.ltp, tick.ltp)
        elif bucket > self.current.start:
            closed = self.current
            self.closed.append(closed)
            if len(self.closed) > self.max_len:
                self.closed = self.closed[-self.max_len:]
            self.current = Candle(self.key, self.tf_s, bucket,
                                  tick.ltp, tick.ltp, tick.ltp, tick.ltp)
        self.current.update(tick.ltp, vol_delta)

        if closed is not None:
            for cb in self.on_close:
                cb(closed)
        return closed

    def force_close(self) -> Optional[Candle]:
        """Close the in-progress candle (session end)."""
        if self.current is None:
            return None
        closed = self.current
        self.closed.append(closed)
        self.current = None
        for cb in self.on_close:
            cb(closed)
        return closed

    def seed(self, candles: List[Candle]) -> None:
        """Preload historical closed candles (warmup from disk)."""
        self.closed = (candles + self.closed)[-self.max_len:]

    # convenience -------------------------------------------------------------
    def closes(self, n: Optional[int] = None) -> List[float]:
        src = self.closed if n is None else self.closed[-n:]
        return [c.close for c in src]

    def last(self) -> Optional[Candle]:
        return self.closed[-1] if self.closed else None


class SessionVWAP:
    """Volume-weighted average price for the current session (one instrument)."""

    def __init__(self, divergence_warn_pct: float = 0.1):
        self.pv = 0.0
        self.v = 0
        self._last_cum_vol: Optional[int] = None
        self.exchange_ap: Optional[float] = None
        self.divergence_warn_pct = divergence_warn_pct
        self.diverged = False

    def reset(self) -> None:
        self.pv, self.v = 0.0, 0
        self._last_cum_vol = None
        self.exchange_ap = None
        self.diverged = False

    def add_tick(self, tick: Tick) -> None:
        if tick.avg_price:
            self.exchange_ap = tick.avg_price
        if tick.ltp is None or tick.volume is None:
            return
        if self._last_cum_vol is not None:
            dv = tick.volume - self._last_cum_vol
            if dv > 0:
                self.pv += tick.ltp * dv
                self.v += dv
        self._last_cum_vol = tick.volume
        own = self.computed()
        if own and self.exchange_ap:
            if abs(own - self.exchange_ap) / self.exchange_ap * 100 > self.divergence_warn_pct:
                self.diverged = True

    def computed(self) -> Optional[float]:
        return (self.pv / self.v) if self.v > 0 else None

    def value(self) -> Optional[float]:
        """Prefer exchange 'ap' (covers pre-connect volume); fall back to own calc."""
        return self.exchange_ap if self.exchange_ap else self.computed()


class WeightedSeriesVWAP:
    """VWAP of a *derived* series (e.g. ATM straddle premium), weighted by a
    caller-supplied volume delta (combined CE+PE traded volume)."""

    def __init__(self):
        self.pv = 0.0
        self.v = 0
        self.history: List[tuple] = []   # (ts, value) for rising-check

    def add(self, ts: float, value: float, vol_delta: int) -> None:
        if vol_delta > 0:
            self.pv += value * vol_delta
            self.v += vol_delta
        self.history.append((ts, value))
        if len(self.history) > 5000:
            self.history = self.history[-5000:]

    def vwap(self) -> Optional[float]:
        return (self.pv / self.v) if self.v > 0 else None

    def value_at_or_before(self, ts: float) -> Optional[float]:
        for t, v in reversed(self.history):
            if t <= ts:
                return v
        return None

    def latest(self) -> Optional[float]:
        return self.history[-1][1] if self.history else None
