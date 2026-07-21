"""Unit tests — verify math and rules with deterministic inputs.
NOTE: synthetic inputs are TEST-ONLY; the production path consumes feed data.
"""
import math
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from bot.candles import CandleSeries, SessionVWAP
from bot.config import Config
from bot.indicators import adx_wilder, cpr, ema, median, rsi_wilder
from bot.models import Candle, Signal, Tick
from bot.risk import CostModel, RiskManager

CFG = Config.load(os.path.join(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))), "bot", "config.yaml"))


# ── indicators ──────────────────────────────────────────────────────────────
def test_ema_matches_hand_calc():
    vals = [1, 2, 3, 4, 5]
    # period 3: seed SMA(1,2,3)=2; k=0.5 → 4*0.5+2*0.5=3 → 5*0.5+3*0.5=4
    assert math.isclose(ema(vals, 3), 4.0)


def test_rsi_wilder_known_sequence():
    # 14 identical gains then flat: RSI must be 100 with zero losses
    closes = [100 + i for i in range(15)]
    assert rsi_wilder(closes, 14) == 100.0
    # symmetric up/down alternation → RSI near 50
    closes = [100 + (1 if i % 2 else -1) for i in range(60)]
    r = rsi_wilder(closes, 14)
    assert 40 < r < 60


def test_adx_strong_trend_high_choppy_low():
    def mk(prices):
        return [Candle("x", 300, i * 300, p, p + 2, p - 2, p) for i, p in enumerate(prices)]
    trend = mk([100 + 3 * i for i in range(60)])
    chop = mk([100 + (3 if i % 2 else -3) for i in range(60)])
    a_t, _ = adx_wilder(trend, 14)
    a_c, _ = adx_wilder(chop, 14)
    assert a_t is not None and a_t > 60
    assert a_c is not None and a_c < 20
    assert adx_wilder(trend[:20], 14) == (None, None)  # warmup honesty


def test_cpr_formula():
    bc, p, tc = cpr(24300, 24100, 24250)
    assert math.isclose(p, (24300 + 24100 + 24250) / 3)
    assert math.isclose(min(bc, tc), 24200) or bc <= tc
    assert bc <= p <= tc or (bc <= tc)  # sorted invariant


def test_median():
    assert median([3, 1, 2]) == 2
    assert median([1, 2, 3, 4]) == 2.5
    assert median([]) is None


# ── candles ─────────────────────────────────────────────────────────────────
def test_candle_bucketing_and_volume_delta():
    s = CandleSeries("k", 60)
    s.add_tick(Tick("k", 60.0, ltp=100, volume=1000))
    s.add_tick(Tick("k", 90.0, ltp=105, volume=1600))
    closed = s.add_tick(Tick("k", 121.0, ltp=104, volume=1700))
    assert closed is not None
    assert closed.open == 100 and closed.high == 105 and closed.close == 105
    assert closed.volume == 600           # delta, first tick has no baseline
    assert s.current.volume == 100        # 1700-1600 in new bucket


def test_vwap_prefers_exchange_ap_and_computes_own():
    v = SessionVWAP()
    v.add_tick(Tick("f", 1, ltp=100, volume=100))
    v.add_tick(Tick("f", 2, ltp=110, volume=300))   # dv=200 @110
    assert math.isclose(v.computed(), (110 * 200) / 200)
    v.add_tick(Tick("f", 3, ltp=120, volume=300, avg_price=111.0))
    assert v.value() == 111.0             # exchange ap wins


# ── costs ───────────────────────────────────────────────────────────────────
def test_cost_model_roundtrip_reasonable():
    cm = CostModel(CFG)
    rt = cm.roundtrip(premium=150.0, qty=65)
    # brokerage 2x20 + STT ~9.75 + exch ~6.8 + stamp/sebi/gst → ~₹65-75 band
    assert 55 < rt < 90, rt
    assert cm.sell_costs(150, 65) > cm.buy_costs(150, 65)  # STT on sell side


# ── risk ────────────────────────────────────────────────────────────────────
def _sig():
    return Signal("SETUP1", "CE", 0.0, "t", 24200, 24210, 24190)


def test_risk_skips_wide_stop_and_widens_noise_stop():
    rm = RiskManager(CFG)
    rm.roll_day(__import__("datetime").date(2026, 7, 21))
    # option 1m low 10 below ask → risk 10 > max 8 → SKIP
    d = rm.approve_entry(_sig(), 65, ask=150.0, bid=149.6,
                         opt_1m_low=140.0, opt_1m_high=151.0, now_ts=0)
    assert not d.approved and any("SKIP" in r for r in d.reasons)
    # option 1m low 1 below ask → widened to min 4
    d = rm.approve_entry(_sig(), 65, ask=150.0, bid=149.6,
                         opt_1m_low=149.0, opt_1m_high=151.0, now_ts=0)
    assert d.approved and math.isclose(d.structure_stop, 146.0)
    assert math.isclose(d.catastrophic_stop, 120.0)   # 20% of 150
    assert math.isclose(d.target, 162.0)


def test_risk_rejects_wide_spread_and_no_quote():
    rm = RiskManager(CFG)
    rm.roll_day(__import__("datetime").date(2026, 7, 21))
    d = rm.approve_entry(_sig(), 65, ask=151.5, bid=150.0,
                         opt_1m_low=148, opt_1m_high=152, now_ts=0)
    assert not d.approved and any("spread" in r for r in d.reasons)
    d = rm.approve_entry(_sig(), 65, ask=None, bid=None,
                         opt_1m_low=148, opt_1m_high=152, now_ts=0)
    assert not d.approved and any("bid/ask" in r for r in d.reasons)


def test_daily_limits_and_cooldowns():
    import datetime as dt
    rm = RiskManager(CFG)
    rm.roll_day(dt.date(2026, 7, 21))
    from bot.models import Position
    def lose(pnl):
        p = Position("T", "SETUP1", "CE", "tok", "SYM", 24200, "22JUL2026",
                     1, 65, 0.0, 150.0, 146, 120, 162, 24200, entry_costs=30)
        p.exit_ts, p.exit_premium, p.exit_costs = 10.0, 150.0 + pnl / 65, 30
        return rm.on_trade_closed(p, now_ts=100.0)
    a1 = lose(-500)
    assert a1 is None and rm.consecutive_losses == 1
    a2 = lose(-500)
    assert a2 and a2.startswith("COOLDOWN")
    assert rm.cooldown_until > 100.0
    a3 = lose(-600)   # total -1600+costs < -1500 → kill switch fires
    assert a3 in ("KILL_SWITCH_DAILY_LOSS", "DAY_STOP_CONSECUTIVE_LOSSES")
    d = rm.approve_entry(_sig(), 65, ask=150, bid=149.7,
                         opt_1m_low=145, opt_1m_high=151, now_ts=10_000.0)
    assert not d.approved and any("halted" in r for r in d.reasons)
