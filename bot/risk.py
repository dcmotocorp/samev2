"""Risk layer (blueprint v1.1 §2/§4) — final authority over all orders.

Everything rupee-denominated (1-lot launch mode). The RiskManager:
  - approves/rejects entries (limits, cooldowns, spread, cost gate, stops)
  - computes the three-layer stop for an approved entry
  - monitors open positions every tick for exits (structure / catastrophic /
    time / target / momentum-failure / force-flat)
"""
from __future__ import annotations

import dataclasses as dc
import datetime as dt
import time
from typing import List, Optional, Tuple

from .config import Config, IST
from .models import Position, Signal


# ---------------------------------------------------------------------------
class CostModel:
    """Round-trip cost estimator for a long option, from config rates."""

    def __init__(self, cfg: Config):
        c = lambda k: float(cfg.require(f"costs.{k}"))
        self.brokerage = c("brokerage_per_order_rs")
        self.stt_sell = c("stt_sell_pct_of_premium") / 100.0
        self.exch = c("exchange_txn_pct") / 100.0
        self.sebi = c("sebi_fee_pct") / 100.0
        self.stamp_buy = c("stamp_duty_buy_pct") / 100.0
        self.gst = c("gst_pct_on_brokerage_txn") / 100.0

    def buy_costs(self, premium: float, qty: int) -> float:
        turn = premium * qty
        base = self.brokerage + turn * (self.exch + self.sebi)
        return base + turn * self.stamp_buy + (self.brokerage + turn * self.exch) * self.gst

    def sell_costs(self, premium: float, qty: int) -> float:
        turn = premium * qty
        base = self.brokerage + turn * (self.exch + self.sebi)
        return base + turn * self.stt_sell + (self.brokerage + turn * self.exch) * self.gst

    def roundtrip(self, premium: float, qty: int) -> float:
        return self.buy_costs(premium, qty) + self.sell_costs(premium, qty)


# ---------------------------------------------------------------------------
@dc.dataclass
class EntryDecision:
    approved: bool
    reasons: List[str]
    structure_stop: Optional[float] = None
    catastrophic_stop: Optional[float] = None
    target: Optional[float] = None


class RiskManager:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.costs = CostModel(cfg)
        r = lambda k: cfg.require(f"risk.{k}")
        self.lots = int(r("lots"))
        self.stop_min = float(r("structure_stop_min_prem"))
        self.stop_max = float(r("structure_stop_max_prem"))
        self.cat_pct = float(r("catastrophic_stop_pct")) / 100.0
        self.time_stop_s = float(r("time_stop_s"))
        self.fav_min = float(r("favourable_move_min_prem"))
        self.target_pts = float(r("target_premium_points"))
        self.cost_gate_mult = float(r("cost_gate_mult"))
        self.daily_loss = float(r("daily_loss_limit_rs"))
        self.weekly_loss = float(r("weekly_loss_limit_rs"))
        self.max_trades = int(r("max_trades_per_day"))
        cool = r("consecutive_loss_cooldown")
        self.cool_losses = int(cool["losses"])
        self.cool_min = float(cool["cooldown_min"])
        self.day_stop_losses = int(r("consecutive_loss_day_stop"))
        self.max_spread = float(r("max_spread_prem"))
        self.mom_fail = bool(r("momentum_failure_exit"))
        self.mom_window_s = float(r("momentum_failure_window_s"))

        # daily state
        self.day: Optional[dt.date] = None
        self.realized_pnl_today = 0.0
        self.realized_pnl_week = 0.0
        self.trades_today = 0
        self.consecutive_losses = 0
        self.cooldown_until: float = 0.0
        self.halted_reason: Optional[str] = None

    # -- daily lifecycle ------------------------------------------------------
    def roll_day(self, today: dt.date) -> None:
        if self.day is not None and today.isocalendar()[:2] != self.day.isocalendar()[:2]:
            self.realized_pnl_week = 0.0
        self.day = today
        self.realized_pnl_today = 0.0
        self.trades_today = 0
        self.consecutive_losses = 0
        self.cooldown_until = 0.0
        self.halted_reason = None

    # -- entry approval -------------------------------------------------------
    def approve_entry(self, sig: Signal, lot_size: int, ask: Optional[float],
                      bid: Optional[float], opt_1m_low: Optional[float],
                      opt_1m_high: Optional[float], now_ts: float
                      ) -> EntryDecision:
        reasons: List[str] = []
        deny = lambda msg: (reasons.append(msg) or EntryDecision(False, reasons))

        if self.halted_reason:
            return deny(f"halted: {self.halted_reason}")
        if now_ts < self.cooldown_until:
            return deny(f"cooldown until {dt.datetime.fromtimestamp(self.cooldown_until, IST):%H:%M:%S}")
        if self.trades_today >= self.max_trades:
            return deny(f"daily trade cap {self.max_trades} reached")
        if self.realized_pnl_today <= -self.daily_loss:
            self.halted_reason = "daily loss limit"
            return deny("daily loss limit hit")
        if self.realized_pnl_week <= -self.weekly_loss:
            self.halted_reason = "weekly loss limit"
            return deny("weekly loss limit hit")
        if ask is None or bid is None:
            return deny("no live bid/ask for option — refuse to enter blind")
        spread = ask - bid
        if spread > self.max_spread:
            return deny(f"spread {spread:.2f} > max {self.max_spread}")

        qty = self.lots * lot_size
        entry = ask  # paper fills at ask (conservative)

        # structure stop from the option's own recent 1m structure
        ref = opt_1m_low if sig.side == "CE" else opt_1m_high
        # for PE the option premium RISES when spot falls; structure reference
        # for a long option of either type is its own recent premium low.
        struct_ref = opt_1m_low
        if struct_ref is None:
            return deny("no option 1m candle yet — cannot place structure stop")
        risk = entry - struct_ref
        if risk < self.stop_min:
            risk = self.stop_min                      # widen noise-level stops
        if risk > self.stop_max:
            return deny(f"structure risk ₹{risk:.2f} > max ₹{self.stop_max} — SKIP (1-lot rule)")

        structure_stop = round(entry - risk, 2)
        catastrophic = round(entry * (1 - self.cat_pct), 2)
        target = round(entry + self.target_pts, 2)

        rt_cost = self.costs.roundtrip(entry, qty)
        cost_pts = rt_cost / qty
        if self.target_pts < self.cost_gate_mult * cost_pts:
            return deny(f"cost gate: target {self.target_pts} < "
                        f"{self.cost_gate_mult}x cost {cost_pts:.2f} pts")

        reasons.append(f"approved: entry~{entry:.2f} stop {structure_stop:.2f} "
                       f"cat {catastrophic:.2f} target {target:.2f} "
                       f"(risk ₹{risk*qty:.0f}, rt-cost ₹{rt_cost:.0f})")
        return EntryDecision(True, reasons, structure_stop, catastrophic, target)

    # -- exit checks (called on every option tick + heartbeat) ---------------
    def check_exits(self, pos: Position, ltp: Optional[float], bid: Optional[float],
                    now: dt.datetime, rsi_5m: Optional[float]
                    ) -> Optional[str]:
        px = bid if bid is not None else ltp
        if px is None:
            return None
        pos.peak_premium = max(pos.peak_premium, px)
        t = now.timetz().replace(tzinfo=None)

        if t >= self.cfg.t("session.force_flat_at"):
            return "FORCE_FLAT_TIME"
        if px <= pos.catastrophic_stop:
            return "CATASTROPHIC_STOP"
        if px <= pos.structure_stop:
            return "STRUCTURE_STOP"
        if px >= pos.target:
            return "TARGET"
        held = now.timestamp() - pos.entry_ts
        if held >= self.time_stop_s and \
                (pos.peak_premium - pos.entry_premium) < self.fav_min:
            return "TIME_STOP"
        if self.mom_fail and rsi_5m is not None and held <= self.mom_window_s:
            threshold = 45.0 if pos.side == "CE" else 55.0
            premium_expanding = px > pos.entry_premium + self.fav_min
            failed = (rsi_5m < threshold) if pos.side == "CE" else (rsi_5m > threshold)
            if failed and not premium_expanding:
                return "MOMENTUM_FAILURE"
        return None

    # -- post-trade accounting ------------------------------------------------
    def on_trade_closed(self, pos: Position, now_ts: float) -> Optional[str]:
        pnl = pos.net_pnl()
        self.realized_pnl_today += pnl
        self.realized_pnl_week += pnl
        self.trades_today += 1
        if pnl < 0:
            self.consecutive_losses += 1
        else:
            self.consecutive_losses = 0

        if self.realized_pnl_today <= -self.daily_loss:
            self.halted_reason = "daily loss limit"
            return "KILL_SWITCH_DAILY_LOSS"
        if self.consecutive_losses >= self.day_stop_losses:
            self.halted_reason = f"{self.day_stop_losses} consecutive losses"
            return "DAY_STOP_CONSECUTIVE_LOSSES"
        if self.consecutive_losses >= self.cool_losses:
            self.cooldown_until = now_ts + self.cool_min * 60
            return f"COOLDOWN_{int(self.cool_min)}MIN"
        return None
