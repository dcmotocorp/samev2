"""Engine — orchestrates the full pipeline.

tick → candles/VWAP/straddle → (5m close) regime + Setup1 pending
     → (1m close) Setup1 confirmation → risk approval → paper buy
     → (every option tick + heartbeat) exit checks → paper sell → journal

Clock: in live mode = wall time; in replay mode = last tick timestamp, so
replays are deterministic and time-based rules (time stop, force flat)
behave identically to live.
"""
from __future__ import annotations

import datetime as dt
import time
from typing import Dict, List, Optional, Tuple

from .candles import CandleSeries, SessionVWAP, WeightedSeriesVWAP
from .config import Config, IST, ist_from_epoch
from .daily_store import CandleStore, DailyOHLCStore
from .indicators import rsi_wilder
from .journal import Journal
from .models import Position, Signal, Tick
from .paper import PaperBroker, QuoteView
from .regime import RegimeGate
from .risk import RiskManager
from .strategies.setup1 import Setup1VwapEma

INDEX_KEY = "__NIFTY_INDEX__"


class QuoteStore:
    """Latest bid/ask/ltp per token with timestamps."""

    def __init__(self, clock):
        self._q: Dict[str, Tuple[Optional[float], Optional[float],
                                 Optional[float], float]] = {}
        self._clock = clock

    def update(self, t: Tick) -> None:
        bid, ask, ltp, _ = self._q.get(t.key, (None, None, None, 0.0))
        self._q[t.key] = (t.bid if t.bid is not None else bid,
                          t.ask if t.ask is not None else ask,
                          t.ltp if t.ltp is not None else ltp,
                          t.ts)

    def quote(self, key: str):
        bid, ask, ltp, ts = self._q.get(key, (None, None, None, 0.0))
        age = self._clock() - ts if ts else None
        return bid, ask, ltp, age


class Engine:
    def __init__(self, cfg: Config, journal: Journal, replay: bool = False):
        self.cfg = cfg
        self.j = journal
        self.replay = replay
        self._last_ts: float = 0.0 if replay else time.time()
        self.clock = (lambda: self._last_ts) if replay else time.time

        tf = [int(x) for x in cfg.require("candles.timeframes_s")]
        assert 60 in tf and 300 in tf, "engine expects 1m and 5m timeframes"

        # candle series
        self.spot_1m = CandleSeries(INDEX_KEY, 60)
        self.spot_5m = CandleSeries(INDEX_KEY, 300)
        self.fut_1m: Optional[CandleSeries] = None
        self.fut_5m: Optional[CandleSeries] = None
        self.opt_1m: Dict[str, CandleSeries] = {}     # per option ws_token

        self.fut_vwap = SessionVWAP()
        self._basis = None  # futures-spot basis EWMA (live-derived)
        self.straddle = WeightedSeriesVWAP()
        self._straddle_lastvol: Dict[str, int] = {}   # per-leg cumulative vol

        self.quotes = QuoteStore(self.clock)
        self.broker = PaperBroker(cfg, QuoteView(self.quotes.quote), clock=self.clock)
        self.risk = RiskManager(cfg)
        self.gate = RegimeGate(cfg)
        self.setup1 = Setup1VwapEma(cfg, clock=self.clock)

        self.ohlc_store = DailyOHLCStore(
            f"{cfg.path('candles.persist_dir')}/daily_ohlc.json")
        self.candle_store = CandleStore(cfg.path("candles.persist_dir"))

        # instrument state (populated by attach_instruments)
        self.lot_size: Optional[int] = None
        self.expiry: Optional[str] = None
        self.is_expiry_day = False
        self.strike_interval = int(cfg.require("instrument.strike_interval"))
        self.atm: Optional[int] = None
        self.legs: Dict[str, dict] = {}               # "CE"/"PE" -> option meta
        self.future_token: Optional[str] = None
        self._subscribe_cb = None                     # set by runner (live only)
        self._option_lookup = None                    # fn(strike, expiry, type)

        self.position: Optional[Position] = None
        self._day: Optional[dt.date] = None
        self._session_flat_done = False
        self._last_heartbeat = 0.0
        self._spot_day = {"o": None, "h": None, "l": None, "c": None}

    # ── setup ────────────────────────────────────────────────────────────
    def attach_instruments(self, lot_size: int, expiry: str, is_expiry_day: bool,
                           future_token: Optional[str], option_lookup,
                           subscribe_cb=None) -> None:
        self.lot_size = lot_size
        self.expiry = expiry
        self.is_expiry_day = is_expiry_day
        self.future_token = future_token
        self._option_lookup = option_lookup
        self._subscribe_cb = subscribe_cb
        if future_token:
            self.fut_1m = CandleSeries(future_token, 60)
            self.fut_5m = CandleSeries(future_token, 300)
        self.j.log.info(f"Instruments: lot={lot_size} expiry={expiry} "
                        f"expiry_day={is_expiry_day} future={future_token}")
        self.j.event("INSTRUMENTS", lot_size=lot_size, expiry=expiry,
                     is_expiry_day=is_expiry_day, future=future_token)

    def warmup(self) -> None:
        n = int(self.cfg.require("candles.warmup_sessions"))
        today = dt.datetime.now(IST).date()
        for series in (self.spot_1m, self.spot_5m):
            hist = self.candle_store.load_recent_sessions(
                INDEX_KEY, series.tf_s, n, before=today)
            series.seed(hist)
            self.j.log.info(f"Warmup {series.tf_s}s: {len(hist)} candles loaded")
        prev = self.ohlc_store.previous_session(today)
        spot_ref = self.spot_5m.last().close if self.spot_5m.last() else None
        self.gate.set_previous_ohlc(prev, spot_ref)
        self.j.event("WARMUP", prev_ohlc=prev, cpr_type=self.gate.cpr_type)

    # ── main tick entry ──────────────────────────────────────────────────
    def on_tick(self, t: Tick) -> None:
        self._last_ts = max(self._last_ts, t.ts) if self.replay else self._last_ts
        now = ist_from_epoch(t.ts)
        self._roll_day_if_needed(now.date())
        self.quotes.update(t)

        if t.key == INDEX_KEY:
            self._on_index_tick(t)
        elif self.future_token and t.key == self.future_token:
            self.fut_vwap.add_tick(t)
            self.fut_1m.add_tick(t)
            self.fut_5m.add_tick(t)
            self._update_basis(t)
        elif t.key in self.opt_1m:
            self._on_option_tick(t)

        # heartbeat once per second (time stops / force flat / stale feed)
        if self.clock() - self._last_heartbeat >= 1.0:
            self._last_heartbeat = self.clock()
            self._heartbeat(now)

    # ── index path ───────────────────────────────────────────────────────
    def _on_index_tick(self, t: Tick) -> None:
        if t.ltp is None:
            return
        d = self._spot_day
        d["o"] = d["o"] if d["o"] is not None else t.ltp
        d["h"] = t.ltp if d["h"] is None else max(d["h"], t.ltp)
        d["l"] = t.ltp if d["l"] is None else min(d["l"], t.ltp)
        d["c"] = t.ltp

        new_atm = int(round(t.ltp / self.strike_interval) * self.strike_interval)
        if new_atm != self.atm:
            self._switch_atm(new_atm)

        c1 = self.spot_1m.add_tick(t)
        c5 = self.spot_5m.add_tick(t)
        if c1:
            self.candle_store.append(c1)
            self._on_spot_1m_close(c1)
        if c5:
            self.candle_store.append(c5)
            self._on_spot_5m_close(c5)

    def _update_basis(self, fut_tick: Tick) -> None:
        """EWMA of (futures LTP − spot LTP), from live ticks only. Used to
        express the futures session VWAP in spot terms, since Setup 1 compares
        it against spot price/EMA. Raw comparison would embed the basis."""
        _, _, spot_ltp, age = self.quotes.quote(INDEX_KEY)
        if fut_tick.ltp is None or spot_ltp is None:
            return
        b = fut_tick.ltp - spot_ltp
        self._basis = b if self._basis is None else (0.05 * b + 0.95 * self._basis)

    def spot_vwap(self) -> Optional[float]:
        """Futures session VWAP adjusted to spot terms via live basis."""
        v = self.fut_vwap.value()
        if v is None:
            return None
        return v - self._basis if self._basis is not None else v

    def _switch_atm(self, new_atm: int) -> None:
        self.atm = new_atm
        if not self._option_lookup or not self.expiry:
            return
        legs, tokens = {}, []
        window = int(self.cfg.require("instrument.atm_window_strikes"))
        for delta in range(-window, window + 1):
            strike = new_atm + delta * self.strike_interval
            for ot in ("CE", "PE"):
                meta = self._option_lookup(strike, self.expiry, ot)
                if not meta:
                    continue
                tokens.append(meta["ws_token"])
                if delta == 0:
                    legs[ot] = meta
                if meta["ws_token"] not in self.opt_1m:
                    self.opt_1m[meta["ws_token"]] = CandleSeries(meta["ws_token"], 60)
        self.legs = legs
        # CRITICAL: if a position is open, its leg may no longer be in the new
        # ATM window — keep it subscribed & candled so exits keep firing.
        if self.position and self.position.open:
            held = self.position.ws_token
            if held not in tokens:
                tokens.append(held)
            self.opt_1m.setdefault(held, CandleSeries(held, 60))
        if self._subscribe_cb:
            self._subscribe_cb(tokens)
        self.j.event("ATM_SWITCH", atm=new_atm,
                     ce=legs.get("CE", {}).get("trd_symbol"),
                     pe=legs.get("PE", {}).get("trd_symbol"))

    # ── option path ──────────────────────────────────────────────────────
    def _on_option_tick(self, t: Tick) -> None:
        self.opt_1m[t.key].add_tick(t)
        self._update_straddle(t)
        if self.position and self.position.open and t.key == self.position.ws_token:
            self._check_position_exit(ist_from_epoch(t.ts))

    def _update_straddle(self, t: Tick) -> None:
        ce, pe = self.legs.get("CE"), self.legs.get("PE")
        if not ce or not pe:
            return
        if t.key not in (ce["ws_token"], pe["ws_token"]):
            return
        _, _, ce_ltp, _ = self.quotes.quote(ce["ws_token"])
        _, _, pe_ltp, _ = self.quotes.quote(pe["ws_token"])
        if ce_ltp is None or pe_ltp is None:
            return
        dv = 0
        if t.volume is not None:
            last = self._straddle_lastvol.get(t.key)
            if last is not None:
                dv = max(0, t.volume - last)
            self._straddle_lastvol[t.key] = t.volume
        self.straddle.add(t.ts, ce_ltp + pe_ltp, dv)

    # ── candle-close handlers ────────────────────────────────────────────
    def _on_spot_5m_close(self, bar) -> None:
        now = ist_from_epoch(bar.start + bar.tf_s)
        vwap = self.spot_vwap()
        decision = self.gate.evaluate(
            now, self.spot_5m.closed, self.straddle,
            self.straddle.latest(),
            self.straddle.value_at_or_before(
                self.clock() - float(self.cfg.require("regime.straddle_rising_lookback_s"))),
            self.is_expiry_day)
        self.j.event("REGIME", allowed=decision.allowed, trend_ok=decision.trend_ok,
                     adx=decision.adx, adx_rising=decision.adx_rising,
                     straddle_ok=decision.straddle_ok, cpr=decision.cpr_type,
                     reasons=decision.reasons)
        if not decision.allowed:
            self.setup1.clear()
            return
        if bool(self.cfg.require("setup1.enabled")) and self.fut_5m:
            # tick-ordering: the futures bar for this same bucket may still be
            # "current" (index tick closed the spot bar first). Include it so
            # the volume-spike check reads the aligned bar, not a stale one.
            fut_bars = list(self.fut_5m.closed)
            if self.fut_5m.current is not None and \
                    self.fut_5m.current.start == bar.start:
                fut_bars.append(self.fut_5m.current)
            msg = self.setup1.on_spot_5m_close(
                self.spot_5m.closed, fut_bars, vwap)
            if msg:
                self.j.log.info(msg)
                self.j.event("SIGNAL_5M", detail=msg)

    def _on_spot_1m_close(self, bar) -> None:
        sig = self.setup1.on_spot_1m_close(bar)
        if sig:
            self._try_enter(sig, ist_from_epoch(bar.start + bar.tf_s))

    # ── entry ────────────────────────────────────────────────────────────
    def _try_enter(self, sig: Signal, now: dt.datetime) -> None:
        if self.position and self.position.open:
            self.j.event("SIGNAL_FILTERED", setup=sig.setup, side=sig.side,
                         reason="position already open")
            return
        leg = self.legs.get(sig.side)
        if not leg or self.lot_size is None:
            self.j.event("SIGNAL_FILTERED", setup=sig.setup, side=sig.side,
                         reason="no ATM leg resolved")
            return
        bid, ask, ltp, age = self.quotes.quote(leg["ws_token"])
        opt_series = self.opt_1m.get(leg["ws_token"])
        last_opt = opt_series.last() if opt_series else None
        dec = self.risk.approve_entry(
            sig, self.lot_size, ask, bid,
            last_opt.low if last_opt else None,
            last_opt.high if last_opt else None,
            self.clock())
        self.j.event("ENTRY_DECISION", setup=sig.setup, side=sig.side,
                     symbol=leg["trd_symbol"], approved=dec.approved,
                     reasons=dec.reasons)
        if not dec.approved:
            return
        pos, msg = self.broker.buy(
            sig, leg["ws_token"], leg["trd_symbol"], leg["strike"],
            self.expiry or "", self.risk.lots, self.lot_size,
            dec.structure_stop, dec.catastrophic_stop, dec.target,
            sig.spot_ref)
        self.j.log.info(msg)
        self.j.event("ORDER", detail=msg, filled=pos is not None)
        if pos:
            self.position = pos

    # ── exits ────────────────────────────────────────────────────────────
    def _check_position_exit(self, now: dt.datetime) -> None:
        pos = self.position
        if not pos or not pos.open:
            return
        bid, ask, ltp, age = self.quotes.quote(pos.ws_token)
        rsi5 = rsi_wilder(self.spot_5m.closes(),
                          int(self.cfg.require("indicators.rsi_period")))
        reason = self.risk.check_exits(pos, ltp, bid, now, rsi5)
        if reason:
            ok, msg = self.broker.sell(pos, reason)
            self.j.log.info(msg)
            if ok:
                self.j.trade_closed(pos)
                followup = self.risk.on_trade_closed(pos, self.clock())
                if followup:
                    self.j.log.warning(f"RISK: {followup}")
                    self.j.event("RISK_ACTION", action=followup,
                                 pnl_today=round(self.risk.realized_pnl_today, 2))
                self.position = None

    # ── heartbeat / session lifecycle ────────────────────────────────────
    def _heartbeat(self, now: dt.datetime) -> None:
        if self.position and self.position.open:
            self._check_position_exit(now)
        t = now.timetz().replace(tzinfo=None)
        if (t >= self.cfg.t("session.market_close") and not self._session_flat_done):
            self._end_session(now)

    def _end_session(self, now: dt.datetime) -> None:
        self._session_flat_done = True
        for s in (self.spot_1m, self.spot_5m):
            c = s.force_close()
            if c:
                self.candle_store.append(c)
        d = self._spot_day
        if all(v is not None for v in d.values()):
            self.ohlc_store.record(now.date(), d["o"], d["h"], d["l"], d["c"])
            self.j.log.info(f"Session OHLC recorded: {d}")
        self.j.event("SESSION_END", pnl_today=round(self.risk.realized_pnl_today, 2),
                     trades=self.risk.trades_today, capital=round(self.broker.capital, 2))

    def _roll_day_if_needed(self, today: dt.date) -> None:
        if self._day == today:
            return
        self._day = today
        self._session_flat_done = False
        self._spot_day = {"o": None, "h": None, "l": None, "c": None}
        self.fut_vwap.reset()
        self._basis = None
        self.risk.roll_day(today)
        self.j.event("DAY_ROLL", date=today.isoformat())
