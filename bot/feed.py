"""Feed layer.

- Instruments: extends the repo's ScripMaster to also resolve the current
  NIFTY FUTURE (pInstType=FUTIDX / pOptionType=XX) and to read lot size +
  freeze qty from the master file (verified live: lLotSize=65) — never
  hardcoded.
- LiveFeed: wraps the repo's KotakWebSocket + REST bootstrap into normalised
  Tick objects pushed to a callback. Records every tick to JSONL when
  feed.record_ticks is on (this builds the real-data replay archive).
- ReplayFeed: replays a recorded JSONL tick file deterministically through
  the exact same callback interface — same engine code path as live.
"""
from __future__ import annotations

import datetime as dt
import gzip
import json
import os
import sys
import threading
import time
from typing import Callable, Dict, List, Optional

from .config import Config, IST
from .models import Tick

_REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO not in sys.path:
    sys.path.insert(0, _REPO)


# ── instrument resolution ───────────────────────────────────────────────────
class Instruments:
    """Wraps the repo ScripMaster; adds futures + lot/freeze from master."""

    def __init__(self, session: dict, cfg: Config):
        from nifty_atm_live import ScripMaster, SCRIP_CACHE_FILE  # repo module
        self.cfg = cfg
        self.sm = ScripMaster(session)
        self._cache_file = SCRIP_CACHE_FILE
        self.lot_size: Optional[int] = None
        self.freeze_qty: Optional[int] = None
        self.future_token: Optional[str] = None       # "nse_fo|61093"
        self.future_symbol: Optional[str] = None      # "NIFTY26JULFUT"

    def load(self) -> bool:
        if not self.sm.load():
            return False
        self._parse_futures_and_lot()
        self._sanity_check_lot()
        return True

    # -- futures + lot size straight from the master CSV --------------------
    def _parse_futures_and_lot(self) -> None:
        import csv as _csv
        offset = 315511200  # Kotak expiry offset (same as repo)
        today = dt.datetime.now(IST).date()
        best: Optional[tuple] = None
        underlying = str(self.cfg.require("instrument.underlying")).upper()
        with open(self._cache_file, encoding="utf-8", errors="replace") as fh:
            for row in _csv.DictReader(fh):
                if (row.get("pSymbolName", "").strip().upper() != underlying):
                    continue
                inst = row.get("pInstType", "").strip().upper()
                opt = row.get("pOptionType", "").strip().upper()
                # option rows carry lot size too — grab from any NIFTY row
                lot_raw = (row.get("lLotSize") or row.get("iLotSize") or "").strip()
                if self.lot_size is None and lot_raw.isdigit():
                    self.lot_size = int(lot_raw)
                fq = (row.get("lFreezeQty") or "").strip()
                if self.freeze_qty is None and fq:
                    try:
                        self.freeze_qty = int(float(fq))
                    except ValueError:
                        pass
                if inst != "FUTIDX" or opt in ("CE", "PE"):
                    continue
                try:
                    exp = dt.datetime.fromtimestamp(
                        float(row["pExpiryDate"]) + offset,
                        tz=dt.timezone.utc).date()
                except (KeyError, ValueError):
                    continue
                if exp < today:
                    continue
                cand = (exp, row["pSymbol"].strip(), row.get("pTrdSymbol", "").strip(),
                        lot_raw)
                if best is None or cand[0] < best[0]:
                    best = cand
        if best:
            self.future_token = f"nse_fo|{best[1]}"
            self.future_symbol = best[2]
            if best[3].isdigit():
                self.lot_size = int(best[3])   # prefer futures-row lot size

    def _sanity_check_lot(self) -> None:
        sanity = int(self.cfg.require("instrument.lot_size_sanity"))
        if self.lot_size is None:
            raise RuntimeError("Lot size not found in scrip master — refusing to run")
        if self.lot_size != sanity:
            print(f"  [Instruments] WARNING: master lot size {self.lot_size} != "
                  f"config sanity {sanity}. MASTER WINS. Update config comment.")

    # -- passthroughs --------------------------------------------------------
    def nearest_expiry(self) -> Optional[str]:
        return self.sm.get_nearest_expiry()

    def option(self, strike: int, expiry: str, opt_type: str) -> Optional[dict]:
        row = self.sm.find_option(strike, expiry, opt_type)
        if not row:
            return None
        return {"ws_token": self.sm.ws_token(row),
                "trd_symbol": row.get("_trd_sym") or row.get("pTrdSymbol", ""),
                "strike": strike, "opt_type": opt_type, "expiry": expiry}

    def is_expiry_today(self, expiry: str) -> bool:
        try:
            return dt.datetime.strptime(expiry, "%d%b%Y").date() == \
                dt.datetime.now(IST).date()
        except ValueError:
            return False


# ── tick normalisation ──────────────────────────────────────────────────────
def _f(d: dict, *keys) -> Optional[float]:
    for k in keys:
        v = d.get(k)
        if v not in (None, "", "-"):
            try:
                return float(v)
            except (TypeError, ValueError):
                pass
    return None


def _i(d: dict, *keys) -> Optional[int]:
    v = _f(d, *keys)
    return int(v) if v is not None else None


def normalise(raw: dict, ts: float, index_key: str, src: str = "LIVE"
              ) -> Optional[Tick]:
    exchange = (raw.get("e") or "").strip()
    tk = (raw.get("tk") or "").strip()
    trd = (raw.get("ts") or "").strip()
    is_index = (exchange == "nse_cm" or tk == "Nifty 50"
                or "Nifty 50" in trd or "Nifty 50" in tk)
    if is_index:
        key = index_key
        ltp = _f(raw, "iv", "last_traded_price", "ltp")
    else:
        if not tk:
            return None
        key = tk if "|" in tk else f"{exchange or 'nse_fo'}|{tk}"
        ltp = _f(raw, "ltp", "last_traded_price")
    return Tick(
        key=key, ts=ts, ltp=ltp,
        volume=_i(raw, "v", "volume"),
        bid=_f(raw, "bp", "buy_price", "best_bid"),
        ask=_f(raw, "sp", "sell_price", "best_ask"),
        oi=_i(raw, "oi", "open_interest"),
        avg_price=_f(raw, "ap", "average_price"),
        src=src,
    )


# ── recorder ────────────────────────────────────────────────────────────────
class TickRecorder:
    def __init__(self, record_dir: str):
        os.makedirs(record_dir, exist_ok=True)
        day = dt.datetime.now(IST).date().isoformat()
        self.path = os.path.join(record_dir, f"ticks_{day}.jsonl.gz")
        self._fh = gzip.open(self.path, "at", encoding="utf-8")
        self._lock = threading.Lock()

    def write(self, raw: dict, ts: float) -> None:
        with self._lock:
            self._fh.write(json.dumps({"ts": ts, "d": raw}) + "\n")

    def close(self) -> None:
        with self._lock:
            self._fh.close()


# ── live feed ───────────────────────────────────────────────────────────────
class LiveFeed:
    """Connects auth + websocket + REST bootstrap; emits Tick via on_tick."""

    def __init__(self, cfg: Config, on_tick: Callable[[Tick], None]):
        self.cfg = cfg
        self.on_tick = on_tick
        self.index_key = "__NIFTY_INDEX__"
        self.session: Optional[dict] = None
        self.instruments: Optional[Instruments] = None
        self.ws = None
        self.recorder: Optional[TickRecorder] = None
        self.last_index_tick_ts: float = 0.0
        self._subscribed: set = set()

    def start(self) -> None:
        from kotak_connect import connect            # repo modules
        from kotak_websocket import KotakWebSocket

        self.session = connect()
        self.instruments = Instruments(self.session, self.cfg)
        if not self.instruments.load():
            raise RuntimeError("Scrip master load failed")

        if bool(self.cfg.require("feed.record_ticks")):
            self.recorder = TickRecorder(self.cfg.path("feed.record_dir"))

        self.ws = KotakWebSocket(token=self.session["trade_token"],
                                 sid=self.session["trade_sid"])
        self.ws.on_data = self._on_raw
        self.ws.on_error = lambda e: self.on_tick and None
        self.ws.connect()
        # index subscription (options/futures added by engine once ATM known)
        deadline = time.time() + 15
        while not self.ws.connected and time.time() < deadline:
            time.sleep(0.1)
        if not self.ws.connected:
            raise RuntimeError("WebSocket did not connect within 15s")
        self.ws.subscribe_index(str(self.cfg.require("instrument.index_ws_token")))

    def subscribe(self, ws_tokens: List[str]) -> None:
        fresh = [t for t in ws_tokens if t not in self._subscribed]
        if not fresh:
            return
        self._subscribed.update(fresh)
        self.ws.subscribe_scrips("&".join(fresh))
        if bool(self.cfg.require("feed.rest_bootstrap")):
            threading.Timer(1.5, self._rest_bootstrap, args=[fresh]).start()

    def _rest_bootstrap(self, tokens: List[str]) -> None:
        from nifty_atm_live import fetch_rest_quotes
        quotes = fetch_rest_quotes(self.session, tokens)
        now = time.time()
        for wt in tokens:
            q = quotes.get(wt) or quotes.get(wt.split("|")[-1])
            if q:
                t = normalise(q, now, self.index_key, src="REST")
                if t:
                    self.on_tick(t)

    def _on_raw(self, raw: dict) -> None:
        ts = time.time()
        if self.recorder:
            self.recorder.write(raw, ts)
        t = normalise(raw, ts, self.index_key, src="LIVE")
        if t is None:
            return
        if t.key == self.index_key:
            self.last_index_tick_ts = ts
        self.on_tick(t)

    def stop(self) -> None:
        if self.ws:
            self.ws.close()
        if self.recorder:
            self.recorder.close()


# ── replay feed ─────────────────────────────────────────────────────────────
class ReplayFeed:
    """Replays a recorded tick file through the same on_tick path.
    speed=0 → as fast as possible; speed=1 → real-time pacing."""

    def __init__(self, path: str, on_tick: Callable[[Tick], None],
                 index_key: str = "__NIFTY_INDEX__", speed: float = 0.0):
        self.path = path
        self.on_tick = on_tick
        self.index_key = index_key
        self.speed = speed

    def run(self) -> int:
        opener = gzip.open if self.path.endswith(".gz") else open
        count = 0
        prev_ts: Optional[float] = None
        with opener(self.path, "rt", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                rec = json.loads(line)
                ts, raw = rec["ts"], rec["d"]
                if self.speed > 0 and prev_ts is not None:
                    time.sleep(max(0.0, (ts - prev_ts) / self.speed))
                prev_ts = ts
                t = normalise(raw, ts, self.index_key, src="REPLAY")
                if t:
                    self.on_tick(t)
                    count += 1
        return count
