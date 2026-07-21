"""Regime gate (blueprint v1.1 §3): runs BEFORE any strategy.

Layers, each independently able to block trading:
  1. Session windows  — outside configured trade windows => blocked.
  2. ADX(14, 5m)      — < adx_block_below => hard NO TRADES (chop);
                        >= adx_min_trend AND rising => trend confirmed.
                        In between => "weak" (Setup1 alone still allowed by
                        research only in its prime windows — encoded here).
  3. Straddle premium — ATM CE+PE premium must be above its session VWAP and
                        rising over the lookback (volatility expanding).
  4. CPR              — day-type classification (info + confluence). UNKNOWN
                        on day 1 (no recorded previous session) and then it
                        does not gate, only reports.
  5. Expiry rules     — no new long options after configured cutoff on expiry.

Every evaluation returns a RegimeDecision with the full reason trail so the
journal shows exactly why the bot did or did not trade.
"""
from __future__ import annotations

import dataclasses as dc
import datetime as dt
from typing import List, Optional

from .config import Config, IST
from .indicators import adx_wilder, cpr


@dc.dataclass
class RegimeDecision:
    allowed: bool
    trend_ok: bool
    reasons: List[str]
    adx: Optional[float] = None
    adx_rising: Optional[bool] = None
    straddle_ok: Optional[bool] = None
    cpr_type: str = "UNKNOWN"       # NARROW | WIDE | UNKNOWN
    day_note: str = ""


class RegimeGate:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.cpr_levels: Optional[tuple] = None   # (bc, pivot, tc)
        self.cpr_type = "UNKNOWN"

    # -- daily setup ----------------------------------------------------------
    def set_previous_ohlc(self, prev: Optional[dict], spot_ref: Optional[float]) -> None:
        if not prev:
            self.cpr_levels, self.cpr_type = None, "UNKNOWN"
            return
        bc, p, tc = cpr(prev["h"], prev["l"], prev["c"])
        self.cpr_levels = (bc, p, tc)
        if spot_ref:
            width_pct = (tc - bc) / spot_ref * 100.0
            narrow = width_pct < float(self.cfg.require("regime.cpr_narrow_pct"))
            self.cpr_type = "NARROW" if narrow else "WIDE"

    # -- helpers --------------------------------------------------------------
    def _in_trade_window(self, now: dt.datetime) -> bool:
        t = now.timetz().replace(tzinfo=None)
        return any(a <= t <= b for a, b in self.cfg.trade_windows())

    def _session_hard_blocks(self, now: dt.datetime, is_expiry_day: bool,
                             reasons: List[str]) -> bool:
        t = now.timetz().replace(tzinfo=None)
        if t < self.cfg.t("session.market_open") or t > self.cfg.t("session.market_close"):
            reasons.append("market closed")
            return True
        if t > self.cfg.t("session.no_new_trades_after"):
            reasons.append("past no-new-trades time")
            return True
        if is_expiry_day and t > self.cfg.t("session.expiry_no_new_longs_after"):
            reasons.append("expiry day: past no-new-longs cutoff")
            return True
        if not self._in_trade_window(now):
            reasons.append("outside trade windows")
            return True
        return False

    # -- main evaluation ------------------------------------------------------
    def evaluate(self, now: dt.datetime, spot_5m_candles, straddle_vwap,
                 straddle_now: Optional[float], straddle_then: Optional[float],
                 is_expiry_day: bool) -> RegimeDecision:
        reasons: List[str] = []
        d = RegimeDecision(allowed=False, trend_ok=False, reasons=reasons,
                           cpr_type=self.cpr_type)

        if self._session_hard_blocks(now, is_expiry_day, reasons):
            return d

        # ADX ---------------------------------------------------------------
        adx, adx_prev = adx_wilder(spot_5m_candles,
                                   int(self.cfg.require("indicators.adx_period")))
        d.adx = adx
        if adx is None:
            reasons.append("ADX warmup — insufficient 5m history")
            return d
        d.adx_rising = (adx_prev is not None and adx > adx_prev)
        block_below = float(self.cfg.require("regime.adx_block_below"))
        min_trend = float(self.cfg.require("regime.adx_min_trend"))
        if adx < block_below:
            reasons.append(f"ADX {adx:.1f} < {block_below} — sideways, NO TRADES")
            return d
        d.trend_ok = adx >= min_trend and bool(d.adx_rising)
        if not d.trend_ok:
            reasons.append(f"ADX {adx:.1f} weak/not-rising — Setup1 prime-window only")

        # Straddle premium vs its VWAP -------------------------------------
        if bool(self.cfg.require("regime.straddle_gate")):
            sv = straddle_vwap.vwap() if straddle_vwap else None
            if sv is None or straddle_now is None:
                reasons.append("straddle gate warmup — no premium/VWAP yet")
                d.straddle_ok = False
                return d
            rising = straddle_then is not None and straddle_now > straddle_then
            above = straddle_now > sv
            d.straddle_ok = above and rising
            if not d.straddle_ok:
                reasons.append(
                    f"straddle {straddle_now:.2f} vs vwap {sv:.2f} "
                    f"(above={above}, rising={rising}) — theta regime, stand down")
                return d

        d.allowed = True
        if not reasons:
            reasons.append("all regime layers green")
        return d
