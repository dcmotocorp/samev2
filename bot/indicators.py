"""Technical indicators. Pure functions over closed-candle lists.

Implementations follow the standard (Wilder) definitions so values match
common charting platforms. All return None until enough data exists — the
engine treats None as "warmup, do not trade", never substitutes a value.
"""
from __future__ import annotations

from typing import List, Optional, Sequence, Tuple

from .models import Candle


def ema(values: Sequence[float], period: int) -> Optional[float]:
    if len(values) < period:
        return None
    k = 2.0 / (period + 1)
    e = sum(values[:period]) / period          # SMA seed
    for v in values[period:]:
        e = v * k + e * (1 - k)
    return e


def ema_series(values: Sequence[float], period: int) -> List[Optional[float]]:
    out: List[Optional[float]] = [None] * len(values)
    if len(values) < period:
        return out
    k = 2.0 / (period + 1)
    e = sum(values[:period]) / period
    out[period - 1] = e
    for i in range(period, len(values)):
        e = values[i] * k + e * (1 - k)
        out[i] = e
    return out


def rsi_wilder(closes: Sequence[float], period: int = 14) -> Optional[float]:
    if len(closes) < period + 1:
        return None
    gains = losses = 0.0
    for i in range(1, period + 1):
        d = closes[i] - closes[i - 1]
        gains += max(d, 0.0)
        losses += max(-d, 0.0)
    avg_g, avg_l = gains / period, losses / period
    for i in range(period + 1, len(closes)):
        d = closes[i] - closes[i - 1]
        avg_g = (avg_g * (period - 1) + max(d, 0.0)) / period
        avg_l = (avg_l * (period - 1) + max(-d, 0.0)) / period
    if avg_l == 0:
        return 100.0
    rs = avg_g / avg_l
    return 100.0 - 100.0 / (1.0 + rs)


def adx_wilder(candles: Sequence[Candle], period: int = 14
               ) -> Tuple[Optional[float], Optional[float]]:
    """Return (adx_now, adx_prev) — prev enables the 'rising' check.
    Needs at least 2*period+1 candles for the first ADX value."""
    n = len(candles)
    if n < 2 * period + 1:
        return None, None
    trs: List[float] = []
    pdms: List[float] = []
    ndms: List[float] = []
    for i in range(1, n):
        c, p = candles[i], candles[i - 1]
        tr = max(c.high - c.low, abs(c.high - p.close), abs(c.low - p.close))
        up, dn = c.high - p.high, p.low - c.low
        pdm = up if (up > dn and up > 0) else 0.0
        ndm = dn if (dn > up and dn > 0) else 0.0
        trs.append(tr)
        pdms.append(pdm)
        ndms.append(ndm)

    # Wilder smoothing
    tr14 = sum(trs[:period])
    pdm14 = sum(pdms[:period])
    ndm14 = sum(ndms[:period])
    dxs: List[float] = []

    def _dx(t, p_, n_):
        if t == 0:
            return 0.0
        pdi, ndi = 100 * p_ / t, 100 * n_ / t
        s = pdi + ndi
        return 0.0 if s == 0 else 100 * abs(pdi - ndi) / s

    dxs.append(_dx(tr14, pdm14, ndm14))
    for i in range(period, len(trs)):
        tr14 = tr14 - tr14 / period + trs[i]
        pdm14 = pdm14 - pdm14 / period + pdms[i]
        ndm14 = ndm14 - ndm14 / period + ndms[i]
        dxs.append(_dx(tr14, pdm14, ndm14))

    if len(dxs) < period + 1:
        return None, None
    adx = sum(dxs[:period]) / period
    adx_prev = None
    for i in range(period, len(dxs)):
        adx_prev = adx
        adx = (adx * (period - 1) + dxs[i]) / period
    return adx, adx_prev


def median(values: Sequence[float]) -> Optional[float]:
    if not values:
        return None
    s = sorted(values)
    m = len(s) // 2
    return s[m] if len(s) % 2 else (s[m - 1] + s[m]) / 2.0


def cpr(prev_high: float, prev_low: float, prev_close: float
        ) -> Tuple[float, float, float]:
    """Central Pivot Range → (bottom_central, pivot, top_central).
    Standard formulation: P=(H+L+C)/3, BC=(H+L)/2, TC=2P-BC.
    Returns sorted so bc <= tc regardless of raw ordering."""
    p = (prev_high + prev_low + prev_close) / 3.0
    bc = (prev_high + prev_low) / 2.0
    tc = 2.0 * p - bc
    lo, hi = min(bc, tc), max(bc, tc)
    return lo, p, hi
